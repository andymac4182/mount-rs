# mount-rs-fuse parity slice

This package contains a bounded Rust FUSE wire-codec and init-negotiation
slice compared with the pinned mountx oracle source at
[`pithings/mountx/src/fuse`](https://github.com/pithings/mountx/tree/85361a8212ff9bff8e69f62fa8993ef2c2ec51e8/src/fuse),
revision `85361a8212ff9bff8e69f62fa8993ef2c2ec51e8`.

The compared mountx source is [MIT-licensed](https://github.com/pithings/mountx/blob/85361a8212ff9bff8e69f62fa8993ef2c2ec51e8/LICENSE);
this crate remains licensed under Apache-2.0. The checked-in oracle body
corpus is regenerated with `tests/generate_protocol_fixtures.mjs` by setting
`MOUNTX_SOURCE` to that exact revision and running Node with TypeScript
stripping enabled:

```sh
MOUNTX_SOURCE=/path/to/pinned-mountx \
  node --experimental-strip-types \
  transports/mount-rs-fuse/tests/generate_protocol_fixtures.mjs
```

The codec is deliberately separate from `FuseSession`. A decoded or encoded
operation is evidence that its wire shape is represented; it is not a claim
that the native Linux session dispatches that operation or that the package
provides complete mountx API parity.

## Implemented public wire surface

`constants.rs` exposes the protocol 7.41 opcode, notification, flag, POSIX
type, Linux-open, lock, xattr, compatibility-size, and opcode-name constants.
`init.rs` exposes joined/split init flags, version-dependent negotiation,
max-pages/max-write clamping, and conversion to and from the codec's
`FuseInitOut` shape.

`protocol.rs` provides bounded little-endian codecs for request and reply
headers, framing and 8-byte extension blocks, errno replies, versioned
attributes/entries/statfs/init/open/read/write/setxattr layouts, names and
xattr lists, locks, poll/bmap/lseek/fallocate/access/interrupt bodies, and
size-limited `READDIR`/`READDIRPLUS` packing and unpacking.

The typed codec table covers these operations:

`LOOKUP`, `FORGET`, `GETATTR`, `SETATTR`, `READLINK`, `SYMLINK`, `MKNOD`,
`MKDIR`, `UNLINK`, `RMDIR`, `RENAME`, `LINK`, `OPEN`, `READ`, `WRITE`,
`STATFS`, `RELEASE`, `FSYNC`, `SETXATTR`, `GETXATTR`, `LISTXATTR`,
`REMOVEXATTR`, `FLUSH`, `INIT`, `OPENDIR`, `READDIR`, `RELEASEDIR`,
`FSYNCDIR`, `GETLK`, `SETLK`, `SETLKW`, `ACCESS`, `CREATE`, `INTERRUPT`,
`IOCTL`, `BMAP`, `DESTROY`, `POLL`, `BATCH_FORGET`, `FALLOCATE`, `READDIRPLUS`,
`RENAME2`, `LSEEK`, and `SYNCFS`.

The focused tests in `tests/protocol.rs` retain upstream byte fixtures for
`INIT`, `LOOKUP`, `READDIRPLUS`, and `WRITE`, plus the generated
`tests/fixtures/protocol-oracle.txt` body corpus for old/new attributes,
extended xattrs, locks, rename/create, old/new statfs, poll, fallocate, lseek,
batch-forget, and the remaining typed request/reply dispatch entries. The
corpus currently contains 83 deterministic valid body fixtures. Compatibility-
layout and decoder-totality regressions remain in the same test module.

## Exact remaining wire operations

The following named upstream opcodes intentionally have no typed body codec
in this slice and are returned as unsupported by the dispatch helpers:

`NOTIFY_REPLY`, `COPY_FILE_RANGE`, `SETUPMAPPING`, `REMOVEMAPPING`, `TMPFILE`,
`STATX`, and `CUSE_INIT`.

Unknown numeric opcodes can still be framed as raw payloads, but they are not
decoded into a typed body and are not treated as supported operations.

## Exact native-session boundary

The existing `FuseSession` native path remains intact. Its current dispatch
handles `INIT` (modern 7.12+ layout), `MKNOD`, `FLUSH`, `FSYNCDIR`, `SETATTR`,
`DESTROY`, `OPENDIR`, `READDIR`, `READDIRPLUS`, `RELEASEDIR`, `STATFS`,
`FSYNC`, `CREATE`, `READLINK`, `SYMLINK`, `MKDIR`, `UNLINK`, `RMDIR`,
`RENAME`, `LINK`, `LOOKUP`, `GETATTR`, `OPEN`, `READ`, `WRITE`, `ACCESS`,
`RELEASE`, and `SYNCFS`. `SYNCFS` invokes the driver's filesystem-wide
`syncfs()` barrier; durable drivers that do not implement that barrier return
an explicit `ENOSYS` result. `ACCESS` evaluates the request uid/gid against driver metadata;
supplementary groups remain an explicit boundary because this session does not
negotiate or receive them.
`FORGET` and `BATCH_FORGET` remain bookkeeping paths, while
`NOTIFY_REPLY` is ignored without a reply.

With the create flag set, `CREATE` first asks
`FsDriver::try_open_with_create_owner` to publish the caller's uid and gid
when allocating the inode. Memory, snapshot-backed memory and exclusive
split storage without delegation or writeback support this operation.
An open or truncate of an existing file preserves its owner on these
drivers. The CLI and telemetry wrappers forward this operation.

Returning `Ok(None)` means the driver made no changes. In that case the
session uses `open_flags` and a separate `lchown` by name. This fallback
cannot make ownership atomic with creation. An error from the combined
operation ends the request. The session never retries it as an ordinary
open. Without the create flag, the session never changes ownership.

Plain `RENAME2` requests (`flags = 0`) use the same rename implementation.
Flagged exchange/whiteout variants are rejected with `ENOSYS` without mutating
the namespace because the core driver does not expose those semantics.

The native session still returns `ENOSYS` for the other codec-covered
operations, including `IOCTL`, `SETXATTR`, `GETXATTR`, `LISTXATTR`, `REMOVEXATTR`,
`BMAP`, `POLL`, `FALLOCATE`, `LSEEK`, and `COPY_FILE_RANGE`. `GETLK` and
`SETLK` use the session-scoped range-lock table; `SETLKW` is deliberately
non-blocking and returns `EAGAIN` because the serialized mount-free session
cannot safely wait for another owner.
The typed Rust IOCTL codec covers the fixed header and its
declared inline input bytes; the session validates that body before returning
the explicit unsupported result. The N-API `./fuse` codec/session boundary is covered by the
Rust-backed facade; hosted native device/mount, callback, crash/restart, and
durability qualification remain outside this scoped slice.

## Native Linux read queue

The receiver admits at most 16 positional reads to the backend at once.
A buffered read can also cause readahead. Up to 1,024 additional requests
can wait in arrival order. Each waiting request retains a handle, offset,
length and request ID. The worker allocates the reply after admission. A
full queue rejects the next read with `EAGAIN`. A client may see this as
a failed read. The receiver can still process interrupts and `DESTROY`.

For a queued or active read, [an interrupt](https://docs.kernel.org/filesystems/fuse/fuse.html#interrupting-filesystem-operations)
can complete the original request with `EINTR`. If the worker has already
replied, its reply stands. The single receiver ignores late interrupts.
The mount-free dispatcher has no live requests and returns `EAGAIN` for an
unknown target.

After unmount, `FuseMount::session_stats()` returns the final counters
when available. The CLI prints them on a normal exit, including with
per-request logging off. Compare `peak_pending_reads` with the queue limit
and check `rejected_reads` and `interrupted_reads`. These count kernel
requests. One SQLite operation may involve many of them.
See the [read verification test](../../docs/benchmark-prism.md#checking-concurrent-reads)
for a reproducible example.

## Native Linux write grouping

On a driver with stable inode numbers, the receiver can start up to
eight consecutive writes together. Each must already be available, fit
in 64 KiB and use a different device and inode pair. The receiver never
waits for a group to fill. It retains up to 512 KiB of reusable payload
space per mount. Larger writes use the ordinary receive buffer.

Two handles on one file still write in order, including through hard
links. A repeated identity, an ineligible write or any other opcode
ends the group. Each write gets its own result. The receiver finishes
the group before dispatching the next request, including a flush,
release or rename. A stop gives writes that require completion up to
one third of the unmount timeout, capped at one second, to drain.

In the final session statistics, `grouped_writes` counts requests that
ran alongside at least one other write. `peak_write_group` is the
largest such group, or zero if there were none. Storage can still
commit writes separately. Use the [open-file test](../../docs/benchmark-prism.md#writing-through-open-files)
to check offsets and data after remounting.

## Starting child processes with active Linux mounts

When a process serves a FUSE mount and has files open on it, children
can inherit both. During unmount, even an unrelated child can get
stuck in `exec`. Closing a file can wait for a flush while the child's
device descriptor keeps the session alive.

Use [`spawn_child`](src/device.rs) for Tokio commands in that process.
It closes the child's copies of registered devices before Linux closes
the files. The parent continues serving its mounts. This applies to the
specific command. With procfs the child also checks its own descriptor
table for close-on-exec copies of `/dev/fuse`. These can survive a fork
between unregistering a device and closing it. The registry covers up to
1,024 active devices even without procfs. The mount and unmount helpers
already apply this cleanup.

```rust
async fn check_reader() -> std::io::Result<std::process::ExitStatus> {
    let mut command = tokio::process::Command::new("dd");
    command.arg("--version");
    mount_rs_fuse::device::spawn_child(command)?.wait().await
}
```

The Linux [interrupt test](tests/native_mount.rs) starts a reader
while other tests may be opening files or stopping their own mounts.
To exercise the interval between removal from the registry and close,
run the following on a Linux host with procfs and access to `/dev/fuse`.

```sh
./scripts/cargo-shared test --locked -p mount-rs-fuse --lib \
    fork_between_unregister_and_close -- --ignored
```

## Native mount-object scope

The root N-API `mount()` facade returns one transport-neutral `Mounted` object.
Its supported lifecycle surface is `transport`, `mountpoint`, `source`,
`active`, `unmount()`, and `Symbol.asyncDispose`. The async-disposal method is
installed at the JavaScript boundary and delegates to the same idempotent
`unmount()` operation; `test/native.mjs` and the generated declaration cover
that contract.

The facade intentionally does not claim the pinned mountx FUSE object's
transport-specific `session`, `/dev/fuse` `fd`, or
`notifyInvalInode`/`notifyInvalEntry` members. `mount-rs-auto::AutoMount` keeps
the FUSE session and device inside the native serving task, while
`mount-rs-fuse::FuseMount` exposes only mountpoint, mode, active state,
`wait_closed()`, and teardown. The separate `./fuse` entry point is therefore
the supported mount-free session/codec surface; it is not a native mount
handle. Exposing nullable or fabricated FUSE members on the transport-neutral
wrapper would misrepresent the 9P/NFS variants and the current native
ownership boundary. Linux hosted mount/callback/lifecycle qualification is
still required independently of this API-scope decision.

## Native option and callback ledger

The pinned mountx FUSE mount has a wider JavaScript convenience surface than
the native Rust transport. The following decisions are deliberate and are
part of the supported contract; an upstream member not listed as supported
must not be inferred from the wire codec or from a mount-free test.

| Upstream member | mount-rs contract | Evidence or boundary |
| --- | --- | --- |
| `fsname` / `source` | Supported. Rust `MountOptions.fsname`, `FuseMount::source()`, automatic `source`, and root N-API `Mounted.source` expose the configured source. | The source-parity regression and pinned mountx source audit cover this mapping. |
| `subtype`, `defaultPermissions`, `allowOther`, `readOnly`, `maxRead`, `mountOptions`, `device`, `initTimeout`, `unmountTimeout` | Supported on the direct Rust Linux `MountOptions` path. The root N-API automatic facade exposes only the common `readOnly` and `unmountTimeoutMs` controls; it does not claim a nested FUSE-options object. | Native option validation is fail-closed. `max_frame` is independent of `maxRead` and must fit a modern `FUSE_WRITE` frame plus one page (`4176` bytes minimum). |
| `readers` | Not supported as a public option. The Rust device uses one event-driven `AsyncFd` receive loop and bounds backend positional reads at 16 tasks. Each reply is one atomic device write, so replies take no lock (a byte-stream descriptor passed to `FuseDevice::from_owned_fd` serializes them inside the device). | This is a different concurrency model from the upstream libuv threadpool reader knob; no threadpool-sized reader claim is made. |
| `signals` | Not supported as a library-owned process policy. Rust and the root N-API facade do not install process-wide signal handlers; callers own signal routing and invoke `unmount()` or async disposal. | Avoids global handler ownership and preserves embedding-process signal policy. |
| `tap` | Not supported on the live native device. The supported deterministic byte seam is the mount-free `record`/`replay` and N-API transcript surface. | Native device bytes remain owned by the serving task; no live callback is exposed. |
| request-level `onError` | Supported for the mount-free session observation boundary only. The live Rust mount has no per-request callback; backend errors become FUSE replies, while transport/session-terminal failures use `FuseMountHooks.on_transport_error`. | Keeps request error observation separate from terminal device failure reporting. |
| `onTransportError` | Supported. Rust reports the first terminal `Read`, `Write`, `Protocol`, or `Task` failure exactly once with callback-panic isolation; the root N-API automatic facade forwards an owned callback. | Native callback-event execution still requires the hosted Linux `/dev/fuse` gate. |
| live `session`, `fd`, `closed`, and invalidation methods on root `Mounted` | Not supported on the transport-neutral root wrapper. The supported root surface is `transport`, `mountpoint`, `source`, `active`, `unmount()`, and async disposal; direct Rust exposes `wait_closed()`, and mount-free `FuseSession`/notification encoders remain available under `./fuse`. | The serving task retains the native session/device, so fabricated or nullable FUSE members would misrepresent 9P/NFS mounts. |

The library does not claim automatic process crash/restart supervision or
stale-mount recovery. Those are deployment/supervisor responsibilities and
remain hosted Linux lifecycle gates rather than local protocol evidence.

### Externally mutable volumes

Rust callers can select `MountOptions { uncached: true, ..Default::default() }`.
This sets attribute, entry and negative-entry TTLs to zero and emits
`FOPEN_DIRECT_IO` for file OPEN and CREATE, without `FOPEN_KEEP_CACHE`. It also
removes writeback-cache and direct-I/O mmap negotiation flags. Existing local
mount defaults remain unchanged. Direct session users can call
`FuseSessionOptions::without_kernel_cache()`.

This mode avoids relying on kernel data/attribute caches when other clients can
modify the volume. It is a prerequisite, not proof of cross-mount coherence:
remote sessions, inode/handle identity, invalidation, concurrent operations and
native Linux tests still matter. It does not configure NFS or 9P, and no CLI
remote filesystem driver is supplied by this option. Shared mmap behavior is
not enabled in this mode.
