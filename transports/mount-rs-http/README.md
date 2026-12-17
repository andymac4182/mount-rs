# mount-rs-http

`mount-rs-http` serves named mount-rs drives over HTTP. A drive is a
filesystem with a stable id and its own bearer token. The server is started
with `mount-rs serve-http --config <path>`.

This file is the guide for services that call the API.

- Machine-readable contract: [`openapi.yaml`](openapi.yaml) (OpenAPI 3.1).
  `tests/openapi_conformance.rs` checks it against a running server on
  every change.
- Running the server: [`docs/serve-http-runbook.md`](../../docs/serve-http-runbook.md).
- Configuration file and local demo: [`apps/mount-rs-cli/README.md`](../../apps/mount-rs-cli/README.md#unmounted-http-service).

- Sessions, handles and what a cluster of servers adds:
  [Sessions and handles](#sessions-and-handles) and [Clusters](#clusters)
  below, and [`openapi-cluster.yaml`](openapi-cluster.yaml).

Everything up to "Sessions and handles" describes the file routes (v1). They
behave the same on a single server, on a server with `remote_sessions`, and
on any server of a forwarding cluster, apart from the differences listed
under [Clusters](#clusters).

## Quick start

The server listens on a loopback address unless the operator binds another
one on a private network. In production you reach it through the operator's
TLS reverse proxy or load balancer. The examples use two shell variables:

```sh
BASE=http://127.0.0.1:8080        # or https://files.example.com
TOKEN=demo-memory                 # the token of the drive named "memory"
```

Every example below is accepted by the server as written, in this order, on an
empty drive named `memory`.

Probes (no token):

```sh
curl -i "$BASE/healthz"           # 200 {"status":"ok"}
curl -i "$BASE/readyz"            # 200 {"status":"ready","drives":2}
```

Which drives does this token open?

```sh
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/drives"
# [{"id":"memory"}]
```

Create a directory, including missing parents:

```sh
curl -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"path":"/reports/2026","recursive":true}' \
  "$BASE/v1/drives/memory/ops/mkdir"
# {"path":"/reports/2026","created":"/reports"}
```

Write a file (create or replace):

```sh
curl -H "Authorization: Bearer $TOKEN" -X PUT --data-binary 'hello from mount-rs' \
  "$BASE/v1/drives/memory/fs/reports/2026/hello.txt"
# {"path":"/reports/2026/hello.txt","bytes":19}
```

To upload a local file use `--data-binary @local-file` or `-T local-file`.

Read it, read a byte range, and read only the headers:

```sh
curl -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/drives/memory/fs/reports/2026/hello.txt"
curl -H "Authorization: Bearer $TOKEN" -H 'Range: bytes=0-4' \
  "$BASE/v1/drives/memory/fs/reports/2026/hello.txt"      # 206, "hello"
curl -I -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/drives/memory/fs/reports/2026/hello.txt"      # Content-Length: 19
```

List a directory (optionally gzip-compressed), and list the root:

```sh
curl --compressed -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/drives/memory/entries/reports/2026"
# [{"name":"hello.txt","parent_path":"/reports/2026","file_type":"File"}]
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/drives/memory/entries"
```

List a large directory a page at a time, in name order:

```sh
curl -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/drives/memory/entries/reports?limit=1"
# {"entries":[{"name":"2026","parent_path":"/reports","file_type":"Directory"}]}
# With more entries left: {"entries":[...],"next_cursor":"v1.32303236"}; send it
# back as &cursor=v1.32303236 for the next page.
```

`GET` on the `fs` route of a directory returns JSON metadata, not bytes:

```sh
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/drives/memory/fs/reports/2026"
# {"path":"/reports/2026","stats":{...},"entries":[...]}
```

Metadata without reading content (`stat` follows symlinks, `lstat` does not):

```sh
curl -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/drives/memory/stat/reports/2026/hello.txt"
# {"dev":0,"ino":4,"mode":33206,"nlink":1,"uid":501,"gid":20,"rdev":0,"size":19,...}
curl -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/drives/memory/lstat/reports/2026/hello.txt"
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/drives/memory/statfs"
# {"filesystem_type":16914836,"block_size":4096,"blocks":1048576,...}
curl -i -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/drives/memory/readlink/reports/2026/hello.txt"
# 400 {"error":{"code":"EINVAL","message":"invalid argument"}}: not a symbolic link
```

Rename, truncate, flush:

```sh
curl -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"from":"/reports/2026/hello.txt","to":"/reports/2026/greeting.txt"}' \
  "$BASE/v1/drives/memory/ops/rename"                     # {"ok":true}
curl -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"path":"/reports/2026/greeting.txt","length":5}' \
  "$BASE/v1/drives/memory/ops/truncate"                   # {"ok":true}
curl -i -H "Authorization: Bearer $TOKEN" -X POST \
  "$BASE/v1/drives/memory/ops/sync"                       # 204
```

Delete a file, then the now-empty directory:

```sh
curl -i -H "Authorization: Bearer $TOKEN" -X DELETE \
  "$BASE/v1/drives/memory/fs/reports/2026/greeting.txt"   # 204
curl -i -H "Authorization: Bearer $TOKEN" -X DELETE \
  "$BASE/v1/drives/memory/fs/reports/2026"                # 204
```

## Routes

| Method | Path | Purpose | Success |
| --- | --- | --- | --- |
| `GET`, `HEAD` | `/healthz` | Liveness. No token. | 200 `{"status":"ok"}` |
| `GET`, `HEAD` | `/readyz` | Readiness. No token. | 200 `{"status":"ready","drives":N}` |
| `GET`, `HEAD` | `/v1/drives` | Drive ids the token opens | 200 `[{"id":"..."}]` |
| `GET`, `HEAD` | `/v1/drives/{id}/fs/{path}` | File bytes; JSON metadata for a directory | 200, 206 |
| `PUT` | `/v1/drives/{id}/fs/{path}` | Create or replace a file | 200 `{"path":"...","bytes":N}` |
| `DELETE` | `/v1/drives/{id}/fs/{path}` | Remove a file, symlink or empty directory | 204 |
| `GET`, `HEAD` | `/v1/drives/{id}/entries/{path}` | List a directory | 200 `[{"name","parent_path","file_type"}]` |
| `GET`, `HEAD` | `/v1/drives/{id}/entries/{path}?limit=N[&cursor=C]` | List a directory a page at a time | 200 `{"entries":[...],"next_cursor"?}` |
| `GET`, `HEAD` | `/v1/drives/{id}/stat/{path}` | Metadata, following symlinks | 200 `Stats` object |
| `GET`, `HEAD` | `/v1/drives/{id}/lstat/{path}` | Metadata of the link itself | 200 `Stats` object |
| `GET`, `HEAD` | `/v1/drives/{id}/statfs/{path}` | Filesystem figures | 200 `StatsFs` object |
| `GET`, `HEAD` | `/v1/drives/{id}/readlink/{path}` | Symbolic link target | 200 JSON string |
| `POST` | `/v1/drives/{id}/ops/mkdir` | `{"path","recursive"?,"mode"?}` | 200 `{"path","created"}` |
| `POST` | `/v1/drives/{id}/ops/rename` | `{"from","to"}` | 200 `{"ok":true}` |
| `POST` | `/v1/drives/{id}/ops/truncate` | `{"path","length"}` | 200 `{"ok":true}` |
| `POST` | `/v1/drives/{id}/ops/sync` | No body | 204 |

`{path}` may contain several `/`-separated segments. Leave it out
(`/v1/drives/{id}/fs`, `/v1/drives/{id}/entries`, `/v1/drives/{id}/stat`,
`/v1/drives/{id}/lstat`, `/v1/drives/{id}/statfs`,
`/v1/drives/{id}/readlink`) to address the drive root. The root is a
directory like any other: `PUT` on it is `409 EISDIR`, `DELETE` and
`readlink` are `400 EINVAL`.

## Authentication

Send `Authorization: Bearer <token>` on every `/v1` request. Each drive has
its own token, provisioned by the operator. The scheme name is
case-insensitive; the token is compared exactly.

- A missing header, a malformed header, a wrong token and an unknown drive id
  all return the same `401` with `WWW-Authenticate: Bearer`. You cannot tell
  from the response whether a drive exists.
- A token for drive A is rejected with `401` on drive B.
- The operator can rotate a drive's token. While a rotation is under way
  the drive accepts two tokens, the new one and the one before, and both
  work in every way. (On a server with sessions, a session stays with the
  token that opened it: open a new session with the new token.) Once the
  operator drops the old token it returns the
  same `401` as any wrong token; that is the signal to reload your
  credential. Where the operator has not set the drive up for rotation
  without a restart, the change happens at a restart and there is no period
  in which both work.

## Request ids

Every response the server produces carries an `X-Request-Id` header: on
success and on error, with or without a valid token, including the probes.

- Send your own id to correlate a call with your logs: exactly one
  `X-Request-Id` header of 1 to 128 characters from `A-Z a-z 0-9 . _ -`
  comes back unchanged.
- Anything else (no header, more than one, an empty or longer value, any
  other character) is not an error. The server ignores it and answers with
  an id it generates: 32 lowercase hexadecimal characters.
- The id is in the header only. The JSON error body is unchanged.
- Quote the id when you report a problem; the operator can find the request
  by it when the server's access log is on. The id is not a secret and
  grants nothing.
- A response without the header did not come from the server's routes: it
  was produced by the reverse proxy, or it is the bare `400` sent for a
  request that is not valid HTTP.

```sh
curl -i -H 'X-Request-Id: checkout-7f3a.retry-2' "$BASE/healthz"
# x-request-id: checkout-7f3a.retry-2
```

## Paths

In the URL, each path segment is percent-decoded once and must be valid UTF-8.
Percent-encode spaces, `?`, `#`, `%` and non-ASCII bytes. The query string is
ignored, except `limit` and `cursor` on the `entries` route (see
[Listings](#listings)). In JSON bodies (`mkdir`, `rename`, `truncate`) paths are absolute
(`/a/b`) and are not percent-encoded.

The server rejects these with `400 EINVAL`, before it looks at the token:

| Rejected | Example |
| --- | --- |
| Empty segment (a single trailing `/` is allowed) | `/fs/a//b` |
| `.` or `..` segment, also when percent-encoded | `/fs/%2e%2e/x` |
| Encoded `/`, `\` or NUL inside a segment | `/fs/a%2Fb`, `/fs/a%5Cb`, `/fs/a%00` |
| Bytes that are not UTF-8 after decoding | `/fs/%ff` |
| A segment starting with the reserved prefix `.mount-rs-upload.` (every drive; such names are also never listed) | `/fs/.mount-rs-upload.x` |
| JSON path not starting with `/`, or containing `\` | `{"path":"a/b"}` |

Paths are case-sensitive. A file name cannot contain `/` or `\` through this
API.

## Status codes and errors

Every error response from the server has this JSON body. The one exception is
the `/readyz` not-ready body (see [Health](#health)).

```json
{"error": {"code": "ENOENT", "message": "no such file or directory"}}
```

Branch on the HTTP status and on `code`. `message` is for people and can
change. Errors generated by the reverse proxy (its own 413, 502, 504 and so on)
do not have this body.

| Status | `code` | Meaning | Retry? |
| --- | --- | --- | --- |
| 400 | `EINVAL` | Invalid path, invalid JSON, body sent to `sync`, argument rejected by the filesystem | No |
| 400 | `EINVAL` | `readlink` on something that is not a symbolic link; rename of a directory into itself | No |
| 400 | `EINVAL` | Listing `limit` that is not a whole number in range, `cursor` that is not a `next_cursor`, or either given twice | No |
| 400 | `EXDEV`, `EMLINK`, `ELOOP`, `ENXIO` | Operation not possible on this path | No |
| 400 | `EIO` | The request body could not be read (client aborted the upload) | Yes, resend |
| 401 | `EACCES` | Missing or wrong token, or unknown drive | No; fix the credential |
| 403 | `EACCES`, `EPERM`, `EROFS` | The filesystem denies the operation, or the drive is read-only | No |
| 404 | `ENOENT`, `ENOTDIR` | No such file or directory; a parent is not a directory; listing a file; renaming a directory onto a file; unknown route | No |
| 405 | `ENOTSUP` | Method not supported on this route; see `Allow` | No |
| 406 | `ENOTSUP` | `Accept-Encoding` refuses both `gzip` and `identity` (listings only) | No |
| 409 | `EEXIST`, `ENOTEMPTY`, `EISDIR` | Target exists, directory not empty, or the path is a directory | No |
| 412 | `EPRECONDITION` | `If-Match` or `If-None-Match` does not hold; nothing was changed | No; read the file again |
| 413 | `EFBIG` | Request body larger than the limit; connection closed | No |
| 413 | `EOVERFLOW` | Directory has too many entries, or its listing is too large; connection closed | No |
| 414 | `ENAMETOOLONG` | Name or path too long for the filesystem | No |
| 416 | `EINVAL` | Bad or unsatisfiable `Range`; `Content-Range: bytes */<size>` | No |
| 500 | `EIO`, others | Storage or server failure; outcome of a mutating request is unknown | Idempotent requests, with back-off |
| 501 | `ENOTSUP`, `ENOSYS` | The drive's filesystem does not support the operation | No |
| 503 | `ESTALE`, `EBADF` | The drive is unavailable, usually because it failed closed and needs an operator restart. Files are not gone. Rarely a transient stale-handle race on a healthy drive. No `Retry-After` | Yes, with back-off |
| 503 | `EAGAIN`, `EBUSY` | Transient contention; `Retry-After: 1` | Yes, after `Retry-After` |
| 503 | `EIO` | `server is shutting down`; connection closed | Yes, on a new connection |
| 504 | `ETIMEDOUT` | Server-side request timeout; connection closed; outcome of a mutating request is unknown | Idempotent requests |
| 507 | `ENOSPC`, `EDQUOT` | Storage full or over quota | Not until space is freed |

Other things a client sees:

- **Connection closed with no response.** The server is at its connection
  limit, or it closed an idle keep-alive connection. Retry on a new connection
  with back-off. Through a proxy this usually appears as a 502.
- **Body shorter than `Content-Length` on a download.** The server could not
  finish reading the file, or was shut down. Retry, optionally with `Range`
  from the last byte received.
- **A `404` never means a drive is temporarily unavailable.** An unavailable
  drive answers `503`. A `404` on a file means the file does not exist.

The server checks a request in this order: shutting down (503), path syntax
(400), route (404), drive and token (401), declared body size (413), method
(405), then the operation. A `405` on a drive route is only returned to an
authenticated caller. An unknown route is `404` with or without a token;
that includes an operation name under `/ops/` other than the four above.

## Semantics

### Reading

`GET /v1/drives/{id}/fs/{path}` returns different things for different file
types. Check `Content-Type`, or `HEAD` first.

| `path` is | `Content-Type` | Body |
| --- | --- | --- |
| Regular file (symlinks are followed) | `application/octet-stream` | The bytes. `Accept-Ranges: bytes`, `ETag`. |
| Directory | `application/json` | `{"path","stats","entries"}`. `Range` is ignored. |
| Device, FIFO, socket | `application/json` | `{"path","stats"}` |

`Range` supports one range: `bytes=a-b`, `bytes=a-` or `bytes=-n`. The response
is `206` with `Content-Range: bytes a-b/size`. A malformed range, a unit other
than `bytes`, more than one range, a start at or past the end of the file, or
any range on an empty file returns `416`. The server does not fall back to a
full `200` response. With `If-Range`, the range is honoured only while the
file still has the tag `If-Range` names; otherwise the whole file is sent
with `200`. A date in `If-Range` always gets the whole file.

### Entity tags and conditional requests

A file's `GET`, `HEAD` and `PUT` responses carry an `ETag`. On a split-store
drive the tag is derived from the file's content: it changes whenever the
bytes change, including a rewrite of the same size within the same
millisecond, it stays the same for metadata changes, links and renames, and
it is the same after a restart and from every node of a cluster.
MemoryFs and PersistedFs cache a SHA-256 tag on each version of a
file. The first tag lookup hashes the bytes outside the filesystem
lock. A download keeps the tag for the bytes it pinned. Drivers
without content tags fall back to metadata. A same-size rewrite
can then go undetected within one timestamp tick.
Treat tags as opaque. Directories have no tag.

| Header | On `GET`, `HEAD` | On `PUT`, `DELETE` |
| --- | --- | --- |
| `If-None-Match: <tags>` | `304 Not Modified`, no body, when one matches (weak comparison) | `412` when one matches |
| `If-None-Match: *` | `304` when the file exists | `412` when the path exists: create-only |
| `If-Match: <tags>` | `412` unless one matches strongly | `412` unless one matches strongly: a write or delete based on what you read |
| `If-Match: *` | `412` unless the file exists | `412` unless the path exists |

`If-Match` is evaluated before `If-None-Match`. A `412` changes nothing.
The server checks a conditional `PUT` before reserving upload memory or
staging data, then checks again just before publishing. If the first
check fails, an HTTP/1.1 client using `Expect: 100-continue` gets the
refusal without being asked to send the body. With no `Expect` header
the HTTP/1 listener reads and discards up to 64 MiB or 5 seconds of the
refused upload so clients that finish sending before reading the reply
can receive it. Beyond those limits the connection can still close early.
The final condition check and publication hold exclusive access
against other HTTP PUTs and DELETEs of the same drive ID and path
in this server. Once a replacement changes the tag, a following
request with only the old tag in `If-Match` gets `412`. Two names for
one inode can use different locks. Writers that reach the drive
through a mount are outside this HTTP guarantee.

**One version per file GET.** On the chunked split store, MemoryFs and
its persisted wrappers, the server selects one version before
evaluating conditions and ranges. The length, tag and
successful body refer to that version even if a writer replaces,
truncates or unlinks the file during transfer. The split store keeps
the inode and its immutable block references. Local block reconciliation,
where supported, counts them as live through close or abandonment.
MemoryFs shares the old buffer until the last reader lets it go. Slow
readers can therefore retain storage. The download does not extend a
lease, prevent fencing or protect blocks against external removal.

For an unconditional full GET that fits in one read chunk, a driver can
return the bytes, length and tag together through
`FsDriver::read_file_snapshot`. The split store uses this path for
regular files under an exclusive owner with a trusted heartbeat and
`noatime`. It holds off block reclamation until the read finishes. It
uses a download slot and the request deadline, and finishes storage
work before sending headers. A failed read can therefore return an
HTTP error directly. Larger downloads, ranges and conditional requests
still use an open handle.

A file HEAD on the split store obtains the length and content tag from
one lookup without opening a download. The same lookup checks write
preconditions. Drivers offering independent content tags should implement
`FsDriver::stat_with_content_tag` to return them with the matching stats.

Drivers without `FileHandle::pin_read_version` keep their normal open
handle semantics. In-place writes on those drivers can mix old and new
bytes in one response even when the length matches. Publish immutable
files under new names when you need consistent copies on those drives.
Separate requests, including separate ranges, may select different
versions. Use `If-Match` with the split-store tag to resume a download.

During a streamed download, the request timeout applies separately to each storage
read, closing the file and waiting for the client to take another chunk.
The server releases the final chunk only after the handle closes. If a read
or close fails or times out after headers, the response body fails. The client
may already have received `200` or `206` and must check the complete transfer.
For an empty file or a `304` the close finishes before the response starts.
A pending close keeps its download slot even after a disconnect or timeout.
This bounds cleanup work when storage is slow. The limit applies across all
drives, including multiplexed requests. `HEAD` does not use a download slot.
A client that stops reading for longer than the timeout is disconnected.
An access log can implement `AccessLog::record_download` to receive the
declared length and [body outcome](../../docs/serve-http-runbook.md#access-log)
for file GETs. The default forwards each such record to `record`.

`HEAD` returns the headers `GET` would return and no body, including for error
responses.

### Writing with PUT

The atomicity guarantees below apply to regular paths. The chunked
filesystem also stages a streamed upload through a symbolic link,
preserving the link and publishing the target at commit. A driver
without streamed replacement can update a link target in place.
Opening that target can truncate it. A failed upload through such
a link can leave an empty file or a prefix of the new data.

- **Atomic.** The server receives the whole body, then publishes it in one
  step. Readers see the old content or the new content, never a prefix. A
  request that ends while the body is still being received (disconnect, `413`,
  timeout, shutdown) changes nothing and leaves no partial file. A request
  cut off during the single publication step is either fully published or not
  published at all.
- **Lost response means unknown outcome.** After a `504`, a `500` or a dropped
  connection on `PUT`, the file has either the old content or the complete new
  content. Check the path before retrying. If a concurrent change must
  survive, use a conditional request.
- **Disconnect during publication.** The server keeps waiting for
  a submitted change, including a streamed commit, temporary file
  rename or a handle write that publishes metadata. It retains the
  original deadline, path lock and upload reservation. The driver can learn the
  result even when the client has gone. A disconnect while receiving
  a body or waiting for the path lock still cancels the request.
  For split stores and persisted snapshots, a pending handle write
  finishes only the current call. Other blocked staging writes cancel
  promptly. No further body data is written. Cleanup still runs.
  If the actual deadline expires with the result unknown, a
  split-store drive can still fail closed. Check `/readyz` before
  trying another mutation.
- **Durable before `200`.** A `200` means the content is durable. You do not
  need to call `sync` after a successful `PUT`. Two operator choices change
  this: a drive on memory storage is volatile, and a split-store drive with
  `writeback` enabled acknowledges before the data is durable. Ask the
  operator if you are unsure.
- **Overwrite.** `PUT` replaces an existing file. Send `If-None-Match: *` to
  create only, or `If-Match` with the tag you read to replace only that
  version (see [Entity tags](#entity-tags-and-conditional-requests)).
- **Concurrent PUTs.** Two overlapping `PUT`s to one path leave exactly one of
  the two bodies, never a mix. Without preconditions, which one is not
  defined. With `If-Match`, only a write based on the current tag succeeds.
  An [uncapped write-through journal](../../docs/local-journal.md#concurrent-http-replacements)
  can prepare four unconditional buffered PUTs on one path together.
  Each successful reply gives the tag of the version that request
  published. Reply order does not establish which version is current.
  Writes to different paths can still queue for upload memory or
  at the storage provider. See
  the [concurrent write measurements](../../docs/request-performance.md#buffered-http-writes-sharing-one-drive).
- **Parents.** The parent directory must exist (`404 ENOENT` otherwise). Use
  `mkdir` with `recursive: true` first.
- **Target is a directory** (including the drive root). `409 EISDIR`.
- **Size.** One request body, at most the server's upload limit (5 GiB by
  default). The server buffers a body up to the request limit
  (8 MiB by default). For larger bodies it can stage blocks as
  they arrive and publish them together or write a hidden temporary
  file and rename it over the target. There is no ranged, resumable
  or multipart upload.
- **Send `Content-Length`.** A declared length above the upload limit is
  refused with `413` without storing anything. The server reads and drops up to
  64 MiB (or 5 seconds) of the refused body first, so a client that sends
  its whole body before reading the reply still gets the `413` rather than
  a connection reset; past that the connection is closed. The server also bounds the total upload
  bytes it buffers and admits uploads in arrival order; an upload without
  `Content-Length` reserves the full limit and waits longer under load.
- **Time.** For an upload with a declared size up to the request limit,
  the request timeout (30 s by default) includes the wait for buffer space
  and all work through response headers. For a larger upload or one
  without `Content-Length`, the timeout applies separately to the wait for
  space, receiving each piece, writing to storage and publishing the
  result. A timeout returns `504`.
- **Response.** `{"path":"/a/b","bytes":N}` where `N` is the body length,
  with the new file's `ETag`. Any request `Content-Type` is accepted and
  ignored. It is not stored.

On drives backed by a host directory, a replace creates a new inode (existing
hard links keep the old content, and the old file's owner and group are not
carried over), and a `PUT` through a symbolic link is written in place and is
not atomic.

### Deleting

`DELETE` removes one file, one symbolic link (not its target), or one **empty**
directory. It accepts `If-Match` and `If-None-Match` as `PUT` does. It is not recursive: a non-empty directory returns `409 ENOTEMPTY`.
To remove a tree, list it and delete bottom-up. The drive root cannot be
deleted; the server answers `400 EINVAL`.

### mkdir

`{"path":"/a/b"}` creates one directory; the parent must exist and the path
must not (`409 EEXIST`). `{"path":"/a/b","recursive":true}` creates missing
parents and succeeds if the directory already exists. `created` is the first
directory that was created, or `null`. Optional `mode` is the permission bits
as a decimal integer (493 is `0o755`); only the low nine bits are used.
Unknown JSON properties are ignored.

### rename

`{"from":"/a","to":"/b"}` follows POSIX `rename` semantics as implemented by
the drive's filesystem:

- The move is one step. No reader sees the entry under both names or neither.
- An existing file at `to` is replaced.
- A directory can replace only an empty directory (`409 ENOTEMPTY`).
- A file cannot replace a directory (`409 EISDIR`). A directory cannot replace
  a file (`404 ENOTDIR`).
- A directory cannot be moved into itself (`400 EINVAL`).
- `from` and the parent of `to` must exist (`404 ENOENT`). A rename cannot
  cross drives.

`PUT` to a temporary name followed by `rename` is a valid way to publish under
a final name, but is not required: `PUT` is already atomic.

### truncate

`{"path":"/a","length":N}` sets the size of an existing file to exactly `N`
bytes, cutting it or extending it with zero bytes.

### sync

`POST .../ops/sync` with no body flushes the drive. When it returns `204`,
every change acknowledged before the call is durable. `PUT` does not need it.
Call it after `mkdir`, `rename`, `truncate` or `DELETE` if those must survive a
crash of the server host.

### Metadata

`stat` and `lstat` return the `Stats` object of a path without reading its
content: `size`, `mode` (decimal `st_mode`; `mode & 61440 == 16384` is a
directory, `== 32768` a regular file, `== 40960` a symbolic link), `mtime_ms`
and the other POSIX fields. `stat` follows symbolic links; `lstat` describes
the link itself. `HEAD` on either is a cheap existence check. `statfs` returns
block and file counts as the drive's filesystem reports them; for split-store
and memory drives these are nominal figures, not free space in the backing
storage. `readlink` returns a link target as a JSON string and `400 EINVAL`
for anything that is not a symbolic link.

### Listings

`GET .../entries/{path}` returns an array of
`{"name","parent_path","file_type"}`. `file_type` is one of `File`,
`Directory`, `Symlink`, `BlockDevice`, `CharacterDevice`, `Fifo`, `Socket`.
Without `limit` the order is not guaranteed. `.` and `..` are not included.

Without `limit`, a listing is complete or it fails. A directory with more
entries than the limit (100,000 by default), or whose JSON is larger than
the response limit (32 MiB by default), returns `413 EOVERFLOW`.

#### Pagination

Add `limit` to read a directory a page at a time:

```text
GET /v1/drives/{id}/entries/{path}?limit=1000
GET /v1/drives/{id}/entries/{path}?limit=1000&cursor=<next_cursor of the page before>
```

The response is then an object, not an array:

```json
{"entries": [{"name": "a", "parent_path": "/dir", "file_type": "File"}], "next_cursor": "v1.61"}
```

- `entries` holds at most `limit` entries, ordered by name. The order is the
  byte order of the UTF-8 names (so `B` sorts before `a`, and `10` before
  `9`); it is the same on every drive.
- `next_cursor` is present exactly when more entries follow. Pass it back
  unchanged as `cursor`, with any `limit`, to get the next page. When it is
  absent you have the last page. A page shorter than `limit`, or empty, is
  always the last.
- `limit` is a whole number from 1 to the server's directory entry limit
  (100,000 by default), written in plain decimal digits. `cursor` is an
  opaque string of URL-safe characters: do not build or parse one. A bad
  `limit` or `cursor`, or either given twice, is `400 EINVAL`.
- Only `limit` turns pagination on. A request without it gets the complete
  array described above, and anything else in its query string, including a
  `cursor`, is ignored as it always was.
- `HEAD`, `Accept-Encoding` and every error work as for an unpaginated
  listing. A page whose JSON is larger than the response limit is
  `413 EOVERFLOW`: ask for a smaller `limit`.

What a walk through the pages guarantees, and what it does not:

- Every page reads the directory afresh. The walk is **not a snapshot**.
- An entry that exists under the same name from the first page to the last
  is returned exactly once.
- No name is returned twice.
- An entry created, removed or renamed while you walk may or may not appear.
  One created under a name before your position is not seen; one removed
  after you passed it stays in what you already read; a renamed entry can
  appear under its old name, its new name, both, or neither.
- A cursor is a position in the name order, not a reference to an entry. It
  stays valid if the entry it was taken from is deleted, it does not expire,
  and it survives a server restart.
- A directory that is deleted during the walk answers `404` on the next
  page.

The server checks the entry limit against the entire directory before
filtering internal names or applying the cursor. A directory above
that limit still returns `413 EOVERFLOW`. Memory, SQLite snapshot and
split-store drives scan the names and build entries only for the
requested page. Other drivers can use the default implementation of
`FsDriver::readdir_page_bounded`, which selects a page from a complete
bounded listing. Prefer a `limit` of a few thousand when it fits the
response budget. This reduces repeated scans and round trips.

With `Accept-Encoding: gzip`, listings of 1 KiB or more are returned with
`Content-Encoding: gzip`. Without the header the response is plain JSON. All
listing responses carry `Vary: Accept-Encoding`. File contents and the `fs`
route are never compressed.

## Retries and idempotency

| Request | Idempotent | Retrying after a lost response |
| --- | --- | --- |
| `GET`, `HEAD` | Yes | Safe |
| `PUT` | Yes | Use `If-Match` to protect newer writes or `If-None-Match: *` to create only. After `412`, check the current version. |
| `DELETE` | Effect yes, status no | A `404` means the path is absent. Use `If-Match` to avoid deleting a replacement. |
| `mkdir`, `recursive: true` | Yes | Safe |
| `mkdir`, non-recursive | No | After `409 EEXIST`, check what now occupies the path. |
| `rename` | No | Check both `from` and `to` before retrying. |
| `truncate` | Yes | Check for intervening writes first. |
| `sync` | Yes | Safe |

Idempotency assumes no intervening changes. Another writer can replace
the file, create the directory or remove the path between two attempts.

- After a `504`, a `500` or a dropped connection, the server may still
  be finishing a submitted change. Check the result and use conditional
  requests where available. Writes through symbolic links can leave
  a partial result.
- When a retry is safe, use exponential back-off with jitter for `503`
  and connection failures. Honour `Retry-After` when present. A drive
  that stays at `503 ESTALE` needs the operator.
- Do not retry `4xx` other than a `400 EIO` body-read failure.
- `413`, `503 shutting down` and `504` close the connection. Open a new one.
- Keep idle connections for less than the server's request timeout (30 s by
  default), or be ready to retry a request that hits a connection the server
  has just closed.

## Health

| Route | 200 | 503 |
| --- | --- | --- |
| `/healthz` | `{"status":"ok"}`: the process serves HTTP | Only while shutting down (standard error body) |
| `/readyz` | `{"status":"ready","drives":N}`: no drive has reported a failure | `{"status":"not_ready","drives":N,"failed":M}`: `M` drives have failed closed or lost their storage, or none is configured. While shutting down: the standard error body |

Both are unauthenticated, accept `GET` and `HEAD`, and send
`Cache-Control: no-store` and `X-Content-Type-Options: nosniff`. They never
reveal drive ids. They do not probe an external dependency on each call:
`/readyz` reports what each drive last found out about itself, in the
background. A `503` from `/readyz` says nothing about any one request; a
drive that is not ready answers its requests with the errors in the table
above.

## Metrics

The API has no metrics route. An operator can turn on a separate listener,
on a loopback address, that serves the server's own request counts,
durations and per-drive readiness in the Prometheus text format; see the
runbook's "Metrics" section. Nothing in it names a path or a token.

## Limits

Defaults; the operator can change them.

| Limit | Default | When exceeded |
| --- | --- | --- |
| Upload (`PUT` body) | 5 GiB | `413 EFBIG`, connection closed |
| Request body received in full (`PUT` and JSON) | 8 MiB | JSON: `413 EFBIG`, connection closed. `PUT`: streamed to storage instead |
| Entries in a directory that can be listed, paginated or not | 100,000 | `413 EOVERFLOW`, connection closed |
| Listing response or page (uncompressed JSON) | 32 MiB | `413 EOVERFLOW`, connection closed; paginate, or lower `limit` |
| Listing `limit` | 1 to the directory entry limit | `400 EINVAL` |
| Request time | 30 s | `504 ETIMEDOUT`, connection closed |
| Idle keep-alive, time to send request headers | 30 s | Connection closed without a response |
| Download waiting for a storage read or close | 30 s per operation | Response body fails after headers |
| Download stalled by the client | 30 s without progress | Connection closed |
| Concurrent connections | 256 | New connections closed without a response |
| File download handles, including pending closes | Connection limit | A new GET waits for a slot within its request timeout |
| Drive mutations during PUT, DELETE and `/ops`, including after a disconnect | Connection limit | A new publication waits for a separate slot within its request timeout |
| Buffered upload bytes, all requests | 4 x request body limit | `PUT` waits in arrival order; counts against request time |
| Download size | None | |
| Drive id | 1-64 of `A-Z a-z 0-9 - _ .` | |

Above 256 connections, up to eight accept loops share the limit.
When all slots are busy, each loop can hold one socket for at most
10 ms or the request timeout, whichever is shorter. This allows a
replacement to take the slot of a connection that is closing.
The server only starts HTTP processing once a slot is free.
Otherwise it closes the socket without a response. Use staggered
reconnects and leave spare capacity for probes.

## Not supported at launch

- Files larger than the upload limit; ranged, resumable or multipart
  upload; append.
- Listing a directory with more entries than the directory entry limit,
  even in pages; a snapshot-consistent paginated listing.
- `Last-Modified`, `If-Modified-Since`, `If-Unmodified-Since`.
- Recursive delete; copy; `chmod`, `chown`, `utimes`; creating symbolic or
  hard links.
- More than one byte range per request.
- TLS in the server itself. That is the reverse proxy's or load balancer's
  job.
- CORS headers and browser clients.
- Per-user identity or scopes. A token grants full read and write access to
  its drive.
- Token expiry and revocation lists. A token is valid until the operator
  rotates it.
- Change notifications, locking, and cross-request transactions.
- A consistent snapshot across requests or on every driver.
- Names beginning with `.mount-rs-upload.`.

## Sessions and handles

A server started with `remote_sessions: true` also serves a session
protocol on every drive. A session lets a client hold files open on the
server between requests: read and write at a position, truncate and sync
an open file, and use the path operations the file routes do not have
(`chmod`, `chown`, `utimes`, `link`, `symlink`, `mknod`). It is the protocol
`mount-rs mount` speaks to a remote drive. A service that only reads and
writes whole files does not need it.

The exact requests, responses and schemas are in
[`openapi-cluster.yaml`](openapi-cluster.yaml). This section is the summary.

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/drives/{id}/sessions` | Create a session. No body. `201` with `{"protocol_version":1,"session":"<token>","idle_timeout_ms":60000}`. |
| `DELETE` | `/v1/drives/{id}/sessions` | Close the session named by `x-mount-session` and every handle it holds. `204`. |
| `POST` | `/v1/drives/{id}/sessions/handles` | One JSON operation: `capabilities`, `path`, `open`, `read`, `stat`, `truncate`, `sync`, `close`. |
| `GET` | `/v1/drives/{id}/sessions/handles` | Read from a handle: `x-mount-handle`, `x-mount-position`, `x-mount-length`. `200` with the bytes. |
| `PUT` | `/v1/drives/{id}/sessions/handles` | Write the body to a handle (`x-mount-handle`, optional `x-mount-position`): `200` `{"written":n}`. Or replace a whole file (`x-mount-write-file: <percent-encoded path>`): `204`. |

On a server without `remote_sessions` these paths are `404`.

**Authentication.** Every request carries the drive's bearer token, exactly
as on the file routes. With `remote_sessions` the server refuses to start
unless each drive token is 32 to 256 characters from
`A-Z a-z 0-9 - . _ ~ + / =`. The session routes accept exactly one
`Authorization: Bearer <token>` header.

**The session token.** `POST .../sessions` returns it once: 64 lowercase
hexadecimal characters. Send it in the `x-mount-session` header of every
later request; never put it in a URL. It grants nothing by itself: each
request needs the bearer token too, and a session is usable only with the
token that created it.

**Headers.**

| Header | On | Value |
| --- | --- | --- |
| `x-mount-session` | Every request except create | The session token. Exactly one. |
| `x-mount-handle` | `GET`, `PUT` to a handle | The handle number `open` returned. |
| `x-mount-position` | `GET` (required), `PUT` (optional) | Byte offset. A `PUT` without it writes at the handle's cursor. |
| `x-mount-length` | `GET` | Most bytes to return. |
| `x-mount-write-file` | `PUT` of a whole file | The absolute path, percent-encoded. Not together with `x-mount-handle`. |

**Errors.** The session routes use their own error body,
`{"error":{"code":"ENOENT","syscall":"session"}}`, with no `message`.

| Status | Codes | Meaning |
| --- | --- | --- |
| `400` | `EINVAL` | Malformed request: a query string, a missing or malformed header, a body where none is allowed, JSON that is not a known operation (unknown properties are rejected). |
| `401` | `EACCES` | Missing, malformed, repeated or wrong bearer token. `WWW-Authenticate: Bearer`. |
| `403` | `EACCES` | No such session for this token: never created, closed, expired, or lost when the drive moved to another server. |
| `404` | `ENOENT` | The operation's path does not exist. |
| `405` | `ENOSYS` | Method not allowed on the path. `Allow` lists the methods. Checked before the session. `HEAD` is not served. |
| `408` | `EINTR` | The request body did not arrive within 5 seconds. |
| `409` | `EBADF`, `ESTALE` | Unknown or closed handle; or the drive is no longer served here. |
| `413` | `EFBIG` | A read or write above 65536 bytes, a JSON operation above 8192 bytes. A declared `Content-Length` above `max_request_bytes` gets the file routes' `413` and the connection is closed. |
| `429` | `ENFILE`, `EMFILE` | Too many sessions (`ENFILE`) or too many open handles in this session (`EMFILE`). |
| `500` | any other | The filesystem refused the operation: for example `EEXIST`, `ENOTEMPTY`, `EISDIR`, `ENOTSUP`. **Unlike the file routes, the session routes do not give these their own status. Branch on `code`.** |
| `503` | `EAGAIN` | Shutting down or busy; retry. |

`503` while shutting down and `504` on the server's request timeout carry
the file routes' error body, because the listener produces them.

**Limits.** Defaults; the operator can change the first four.

| Limit | Default | When exceeded |
| --- | --- | --- |
| Sessions in the process (`sessions.max_sessions`) | 4096 | `429 ENFILE` |
| Sessions per drive (`sessions.max_sessions_per_drive`) | 128 | `429 ENFILE` |
| Open handles per session (`sessions.max_handles_per_session`) | 128 | `429 EMFILE` |
| Idle time (`sessions.idle_timeout_seconds`) | 60 s | The session and its handles are closed. |
| One read or write | 65536 bytes (less if `max_request_bytes` is smaller) | `413 EFBIG` |
| One JSON operation | 8192 bytes | `413 EFBIG` |
| Time to send a request body | 5 s | `408 EINTR` |

**Lifetime.** A session lives in the memory of the one server that owns the
drive. It ends when it is closed, when no request has named it for the idle
timeout, when that server stops or restarts, and when the drive moves to
another server. Any request that names the session counts as use; a client
that holds files open sends `{"operation":"capabilities"}` more often than
the idle timeout. After a session has ended, requests that name it get
`403 EACCES` (or `409 ESTALE` if the drive is no longer on that server):
create a new session and open the files again. Writes that were
acknowledged are not lost. A write that was not acknowledged has an unknown
outcome.

**Retries.** Nothing is retried or deduplicated by the server. Positional
reads, `stat`, `capabilities`, read-only path actions, writes at an explicit
position and whole-file writes may be repeated. Writes at the cursor, cursor
reads, `open` with `exclusive` or `truncate`, and mutating path actions must
be reconciled by the client. A `createSession` whose response was lost
leaves a session that expires by itself.

## Clusters

Several servers can serve one set of drives behind one address. Each drive
is served by one server at a time, its *owner*; every server with a
`forwarding` block accepts a request for any drive and passes it to the
owner over an authenticated server-to-server connection. A server with no
drives of its own is an *ingress*. With failover configured, a drive whose
owner stops is taken over by another server. Operators: see the
[cluster chapter of the runbook](../../docs/serve-http-runbook.md#clusters).

A client uses the same URLs, tokens, requests and responses as against a
single server. The differences it can observe are these, all stated in
[`openapi-cluster.yaml`](openapi-cluster.yaml) and checked by the test
named there:

| Situation | Single server | Forwarding cluster |
| --- | --- | --- |
| No server owns the drive just now (owner stopped, failover in progress, route registry unreachable) | Does not arise | `503`, `x-mount-dispatch: not-dispatched`, `Retry-After: 1`, code `EIO`. Nothing was executed. Retry. |
| The owner was given the request and its response was lost | Does not arise (the connection breaks) | `502`, `x-mount-dispatch: unknown`, code `EIO`. A read may be repeated. A write may or may not have been applied: read back, or repeat it with `If-Match` / `If-None-Match`. The server does not replay it. |
| A drive id that no server is configured with | `401` | `503` not-dispatched, as in the first row: the cluster cannot tell an unknown drive from one whose owner is down. |
| A request carrying `x-mount-hop` or `x-mount-owner-route` | Headers ignored | `400`, `x-mount-dispatch: not-dispatched`, code `EIO`. These headers are reserved for the servers. |
| `GET /v1/drives` | Drives whose token matches | Only matching drives that the answering server owns itself; `401` on a server that owns none of them. Do not use discovery through a cluster address. |
| `GET /readyz` | `drives` is the number configured, at least 1 | `drives` is the number the answering server owns itself, and may be 0. |
| A `413` for a directory too large to list | `Connection: close` | No `Connection: close` when forwarded: the client's connection is kept. |
| A response body cut short because the owner failed mid-download | The connection closes early | The same: the connection closes before `Content-Length` bytes were sent. |

The `x-mount-dispatch` header is how a client tells "safe to retry" from
"outcome unknown" without parsing the body. A `503` without that header is
the drive's own (for example a drive that lost its storage lease, `ESTALE`).

Sessions work through any server of the cluster, but live on the owner:
when the drive moves, its sessions are gone and the client must create new
ones, as described above.

## Embedding the crate

The crate exposes `HttpServer`, `HttpServerOptions`, `DriveRegistry` and
`DriveConfig`. A drive is an id, a token and an `Arc<dyn FsDriver>`; the
transport does not mount a filesystem and does not implement one.
`HttpServer::start` refuses any host that is not loopback (`127.0.0.1`, `::1`,
`localhost`) unless `HttpServerOptions::allow_non_loopback` is set.
`HttpServerOptions::access_log` takes an `AccessLog`, which is told about
every request once its response is finished with: request id, method, route
template, the configured drive it named, status, duration and body byte
counts, and never the path or a header. It is off by default and needs no
feature; `mount-rs serve-http` writes these as JSON lines with
`"access_log": true`. The `observability` feature records one `http.request` span and
completion event per request through an application-supplied `Telemetry`
handle; `observability-otlp` also reads the W3C trace context headers. Both are
off by default.

```text
./scripts/cargo-shared test -p mount-rs-http --locked
./scripts/cargo-shared clippy -p mount-rs-http --locked --all-targets -- -D warnings
```
