# mount-rs-nfs

This crate provides the mountx NFS transport boundary for NFSv3, MOUNTv3, and
the implemented NFSv4.1 COMPOUND/session service over ONC RPC/TCP.
`Nfs3Session` and `Nfs4Session` are byte-oriented and can be tested without a
kernel mount; `NfsServer` adds TCP record marking and filesystem-backed NFS
operations through `mount-rs-core::FsDriver`. `mount_nfs` is the separate
native macOS/Linux lifecycle bridge around that server.

## NFSv3 reply scheduling

The NFSv3 TCP reader can finish a local GETATTR or READ immediately when the
driver provides a current, validated handle view. It writes up to 64 such
replies together. It flushes before waiting for more requests or permits,
and when the task runs out of cooperative budget. Slow calls run separately.
A pending write keeps its buffers and permits until flush or cancellation.
A failed writer stops admission on that connection before returning permits.

The read path caches up to 128 validated handle bindings on an uncapped
local handle table. Rename, replacement and removal invalidate affected
bindings. A positive `max_handles` keeps the existing LRU path. Each worker
that handles small reads can also reuse up to 64 free 4 KiB reply frames
(at most 272 KiB including slot storage, excluding allocator overhead).
Frames awaiting a socket write or flush are separate from this free list.
Set `max_in_flight` per connection to bound the number of outstanding calls.

Drivers can opt into detached attributes when their descriptor stat preserves
the same inode and metadata mapping that callers see through a path. A wrapper
that remaps attributes and exposes raw descriptors must leave the option off.
After a rename the server can still return data from a retained descriptor
while omitting optional attributes it cannot verify.

## Rootless wire tests

The crate's wire tests bind `127.0.0.1:0`, use an in-process `MemoryFs`, and
exercise MOUNT, CREATE, WRITE, and READ over TCP. They run as an ordinary user
on macOS and Linux. Passing them proves RPC/XDR/session behavior only; it is
not native kernel-mount verification.

The server does not start `rpcbind`/portmap and does not register a dynamic
port. It serves MOUNTv3/NFSv3 and NFSv4.1 on the same explicitly selected TCP
address. The NFSv4.1 service uses AUTH_NONE/AUTH_SYS, session slots, replay
cache, stateids, common namespace operations, OPEN/CLOSE, READ/WRITE, and the
filesystem-backed attributes exposed by `FsDriver`.

The shared router and direct v3/v4 sessions reject malformed `AUTH_SYS`
credential bodies with RPC `AUTH_BADCRED` before protocol dispatch;
unsupported authentication flavors still receive `AUTH_TOOWEAK`.
`AUTH_NONE` accepts a nonempty opaque body, whose contents RFC 5531 leaves
undefined while recommending a zero length. This is wire-format validation,
not proof of the sender's identity: `AUTH_SYS` values are client-supplied and
require a separately trusted deployment boundary.

`NfsServer::clients()` returns live accepted `NfsConnection` objects in arrival
order; each exposes a stable id, peer, shared v3/v4 sessions, and bounded
`close`/`wait_closed`
lifecycle operations. Closing one connection tears down only its TCP serving
task; the server-owned protocol state remains available to other clients.
`wait_closed` registers before checking completion, so a close racing that
check cannot strand a waiter; already closed connections also return promptly.
Close also interrupts a reader waiting for an in-flight slot, so a queued RPC cannot
hold connection teardown behind a blocked earlier request. The rootless wire
suite also proves that a v4.1 session can be used again after an
orderly TCP transport reconnect while this server process remains alive, and
that multiple v3 calls can be pipelined on one connection within the configured
in-flight bound. With `max_in_flight=1`, a second pipelined v3 RPC stays
undispatched until the first completes, then both replies arrive. A blocked v3
reply writer also retains its in-flight permit: an in-memory test fills a
16-byte output buffer, keeps a second call queued, then stops the connection
and observes bounded writer cancellation without dispatching that call.
This is userspace backpressure and close evidence, not native socket ordering.
A backend-blocked v3 RPC does not hold a later fast RPC on the same connection
behind it: replies are matched by XID and may complete in worker
completion order, with the focused real-TCP test asserting that neither reply
is lost. Two independent v4.1 sessions also complete concurrent
distinct-file OPEN/WRITE/READ round trips. This is rootless in-process
userspace concurrency evidence. A restart-boundary test reuses the backend
with a replacement server and confirms that the old v4 session is rejected
with `NFS4ERR_BADSESSION`; both halves of the eight-byte write verifier
contribute to its session identity, avoiding the observed rapid-replacement
alias. Concurrent `NfsServer::listen()` calls share one bound listener, and
`close()` is serialized with bind so a lifecycle race cannot leave an
untracked listener running after teardown begins. Closing the server is
terminal: a later Rust `listen()` call returns `NotConnected` instead of the
address of a listener that has already stopped.

Call `NfsServer::close().await` before dropping a server that shares its
filesystem with another live mount. Closing drains retained NFSv3 file
handles through each backend's asynchronous `close` method. Dropping the
server only aborts transport tasks; an unclosed handle can keep a local inode
reference until the shared filesystem shuts down. The CLI's normal unmount
path awaits server close before shutting down its filesystem.
Direct users of `Nfs3Session` must call `destroy().await` for the same reason,
check that it returns `true`, and retry while the session and Tokio runtime
remain live if a backend close did not finish. `NfsServer::close()` reports an
error in that case and can also be retried.
Server close gives serving requests 200 ms to finish, then aborts any that
remain. The session awaits cleanup of descriptors returned by a backend open
before an aborted request registered them. A driver that allocates a
descriptor inside its own `open_flags` future must release that allocation if
the future is canceled before it returns the handle.

The rootless process-restart gate also starts a real child server over a
`HostFs` root, writes a `FILE_SYNC` NFSv3 payload, force-terminates that child,
and recovers the file through MOUNT/LOOKUP/READ from a replacement server.
The replacement also rejects the pre-crash file handle with `NFS3ERR_STALE`,
making the boundary explicit: backend data is recoverable, while handles remain
process-local. A companion NFSv4.1 child-process case establishes a session,
force-terminates the child, and verifies that a replacement rejects the old
session with `NFS4ERR_BADSESSION` and the old root handle with
`NFS4ERR_STALE`. These are process-crash classification checks; they do not
claim power-loss durability or persistent NFSv4 lease, replay, or file-handle
state.

The shared file-handle table accepts `max_handles` through
`NfsSessionOptions`/`NfsServerOptions` (and `maxHandles` through the N-API
server options). A positive value is a soft LRU cap: the root and the entry
currently being returned are protected, and live NFSv4.1 open state pins its
handle entry so the cap cannot silently break share reservations or locks.
NFSv3 retained regular-file descriptors also pin their handle entries until
server close, preserving old file handles after a peer replaces a path.
When every candidate is pinned the table may exceed the cap until state is
released; with no value, the table remains uncapped for compatibility.
In shared mode, visiting many distinct regular files can retain one backend
descriptor and handle-table entry per file until close. `max_handles` does
not bound this growth while those entries are pinned.

A real-TCP cross-version regression checks both directions of this shared
table: v3 MOUNT/CREATE handles match v4.1 PUTFH/LOOKUP/GETFH results, v4.1
REMOVE makes the old v3 file handle stale, and v4.1 OPEN/CREATE produces the
same handle that v3 LOOKUP returns. This is one-server userspace evidence,
not cross-process handle persistence or native-client ordering.

The same wire test now opens and writes a v4.1 file, removes its namespace
entry through v3, confirms v3 LOOKUP returns `NFS3ERR_NOENT`, then reads the
exact bytes through the held v4.1 stateid and closes it. This is live
open-unlink state retention, not recovery of the open across server restart.
The same session's `TEST_STATEID` reply reports the open state valid before
`CLOSE` and `NFS4ERR_BAD_STATEID` afterward, so successful close is not merely
an acknowledged no-op.

NFSv4.1 channel and state ceilings are available through
`NfsSessionOptions.nfs4` and the nested N-API `nfs4`/`Nfs4StateKnobs` option:
`idmap`, `leaseSeconds`, `maxSessions`, `maxForeSlots`, `maxOperations`,
`maxRequestSize`, `maxCachedResponseSize`, `maxOpensPerFile`, `seed`,
`maxLocksPerFile`, and `requireReclaimComplete`. The channel-size and count
values are clamped during `CREATE_SESSION`; operation, session, open-state,
and lock-range limits are enforced by the v4 state machine. When enabled,
`requireReclaimComplete` gates both `OPEN` and `LOCK` state establishment
until the client sends `RECLAIM_COMPLETE`. The defaults match the pinned
oracle's 90-second lease, 64 fore slots/operations, 1 MiB request ceiling,
64 KiB replay cache, 256 opens per file, and 1024 lock ranges per file.
Lease expiry is enforced at NFSv4 request boundaries: an expired client loses
its sessions, locks, open states, and pinned backend handles before the next
COMPOUND is dispatched. Rust callers can also invoke
`Nfs4Session::sweep_expired`; `Nfs4Clock` provides deterministic monotonic
time injection for Rust tests. N-API callers can additionally provide the
synchronous `nfs4.now` JavaScript callback; its millisecond results are
anchored to a monotonic Rust `Instant`, and invalid/throwing/Promise results
retain the last observed instant. `idmap` supports a deterministic static map:
Rust callers use `Nfs4IdMap`'s `with_user`/`with_group` builders, while N-API
callers provide `domain`, `users`, and `groups` name-to-id records. Mapped
names are qualified with the configured domain, unmapped ids retain numeric
form, and incoming names from a different domain return `NFS4ERR_BADOWNER`.
Both Rust and N-API callers may also provide synchronous `nameOf`/`idOf`
callbacks; they take precedence over the static entries for that request.

## Synthetic writer admission and teardown

The opt-in `sparse-handle-clear` experiment skips empty read slots while
`FileHandleTable::clear` owns the same table cell used to fill them. It leaves
directory snapshots and the default build unchanged. Test both builds on
one revision, sequentially from the repository root. These offline checks
use synthetic data without a mount, socket or external service.

```sh
set -eu
nfs_phase_checks() {
    ./scripts/cargo-shared test --release --locked --offline -p mount-rs-nfs --lib "$@" -- \
        --test-threads=1 handles::tests::clear session::writer_timing::writer_phase_boundaries \
        read_slot_collision_does_not_retire_an_unrelated_live_alias \
        retired_descriptor_waits_for_a_borrowed_registry_snapshot \
        retired_descriptor_can_be_retried_when_its_final_lease_outlives_the_runtime \
        namespace_drains_every_reader_before_remove_and_cleanup \
        v4_remove_waits_for_a_v3_lookup_between_stat_and_bind
}
nfs_phase_checks
nfs_phase_checks --features sparse-handle-clear
```

For a quiet measurement window, keep both release builds warm. Run two
matched pairs in opposite orders and save raw samples outside the checkout.

```sh
set -eu
nfs_results=$(mktemp -d)
printf 'NFS results in %s\n' "$nfs_results"
nfs_phase_run() {
    name=$1
    arm=$2
    shift 2
    ./scripts/cargo-shared test --release --locked --offline -p mount-rs-nfs --lib "$@" -- \
        --exact --ignored --nocapture --test-threads=1 \
        session::writer_timing::bench_writer_phases handles::tests::bench_handle_clear_density \
        >"$nfs_results/$name.log"
    awk -F, -v arm="$arm" '/^NFS_WRITER,/ {
        if (NF != 12 || ($2 != "arm" && $2 != arm)) bad=1
        print
        n++
    } END { if (bad || n != 16385) exit 1 }' "$nfs_results/$name.log" >"$nfs_results/$name-writer.csv"
    awk -F, -v arm="$arm" '/^NFS_CLEAR,/ {
        if (NF != 5 || ($2 != "arm" && $2 != arm)) bad=1
        print
        n++
    } END { if (bad || n != 4097) exit 1 }' "$nfs_results/$name.log" >"$nfs_results/$name-clear.csv"
}
nfs_phase_run 1-base base
nfs_phase_run 1-sparse sparse --features sparse-handle-clear
nfs_phase_run 2-sparse sparse --features sparse-handle-clear
nfs_phase_run 2-base base
```

Each writer case warms 128 times and records 4,096 verified operations.
A fresh `MemoryFs` session completes LOOKUP before each v3 REMOVE or session
destroy. Both reader counts use the same single-thread Tokio spawn and join.
With four readers, four fixed threads acquire the guards. The caller releases
them after the actual writer future first returns pending. No extra read
attempt can wake that writer. REMOVE is a control with cleanup after timing.

`total_ns` sums submission through first gate poll (`submit_ns`), admission
(`wait_ns`), work after admission (`service_ns`) and result delivery
(`join_ns`). The wait includes the synthetic hold and release handshake.
`resume_ns` is the part after the final release, zero for an unheld gate.
`clear_ns` is the handle-table portion of destroy service, zero for REMOVE.
Do not add either subset twice. The isolated clear probe fixes 128 indexed
names and varies occupied slots across 0, 1, 64 and 128, with 64 warmups
and 1,024 measured clears per occupancy. Setup and validation are untimed.

Report nearest-rank p50, p95 and p99 per case and run, including index zero.
Compare sparse to base within each pair. Check the full-slot cost alongside
the empty-slot result before changing defaults. These timings include test
instrumentation and do not measure mounted or TCP throughput.

## Loopback TCP benchmark

The `nfs_tcp` example starts a fresh `MemoryFs` and `NfsServer` on
`127.0.0.1:0` per row. Run these commands from the repository root.

```sh
./scripts/cargo-shared test --locked -p mount-rs-nfs --example nfs_tcp
./scripts/cargo-shared run --locked --release -p mount-rs-nfs --example nfs_tcp -- --smoke
./scripts/cargo-shared run --locked --release -p mount-rs-nfs --example nfs_tcp -- --full
./scripts/cargo-shared run --locked --release -p mount-rs-nfs --example nfs_tcp -- --full --large
./scripts/cargo-shared run --locked --release -p mount-rs-nfs --example nfs_tcp -- --full --window
```

The default smoke run checks 512 GETATTR or READ calls per row on the
current-thread, one-worker and four-worker Tokio servers. It uses one
connection at depth 1 and four at depth 8. The test runs both file sizes
without a throughput threshold. The full run checks 65,536 calls per row
across the current-thread server and multi-thread servers with 1, 2, 4
and 8 workers, 1 and 4 connections, and depths 1, 8, 32, 64 and 128.
Depth limits both client requests outstanding and server calls in flight
**per connection**. Each connection warms up with at least 64 calls.

READ returns the entire 4 KiB file by default. Add `--large` to either
mode for a 4 KiB read at offset 4096 in a 1 MiB file. The verifier checks
the data, file size, EOF flag, transaction IDs and server counters. It
accepts replies in any order and checks for extra bytes at shutdown.

The client and server share one host and use separate runtimes. Four
client workers refill free slots as replies arrive by default. CSV throughput spans
the start signal to the final verified reply. The p50 and p99 include
time from the start of each TCP batch write through verification of its
individual replies, pooled across connections. Wire byte counts include
RPC record markers. These closed-loop measurements include client and
loopback costs and exclude setup, warmup and kernel mounting.

Add `--window` to test client request grouping without changing the server.
The first write is immediate. Subsequent writes refill all available slots
when at least half the connection depth is free, rounded down with a minimum
of one. A short final group waits only for the slots it needs. No timer is
used. Depth one behaves the same in both modes.

With `--window` the CSV appends `refill`, `refill_threshold`, `credit_p50_ns`
and `credit_p99_ns`. The last two include time waiting for a group to form.
The initial slots are available at the start of the connection's measured
loop. Each verified reply frees one more slot in issue order, even when
responses arrive out of order. Compare both latencies and throughput before
choosing a workload. The default CSV columns are unchanged.

## Native macOS/Linux mount lifecycle

For a private macOS NFSv3 mount, directory enumeration skips recognizable
AppleDouble metadata under `.git/refs` and `.git/logs/refs`. This keeps Git
from treating metadata generated by the macOS kernel as ref names. The
kernel can still look up and read those files by name to access their
extended attributes. These private mounts use `nordirplus` because the
macOS READDIRPLUS cache can infer that an omitted name does not exist.
Ordinary `._` files keep their normal listings. Shared views, separately
served NFS exports, and mounts configured with `rdirplus` keep their
original directory and mount behavior.

On macOS, the native regression checks ref enumeration, direct sidecar
lookup, and xattr reads after unmounting and mounting again.

```sh
MOUNT_RS_NFS_NATIVE_TEST=1 ./scripts/cargo-shared test --locked -p mount-rs-nfs \
  --test native_mount native_git_directory_listing_preserves_xattrs_after_remount -- --ignored
```

`nfs_client_probe` reports host prerequisites and `mount_nfs` starts the
in-process NFSv3 or Linux NFSv4.1 server selected by `NfsMountOptions` before
invoking the platform's `mount(8)`. Teardown is idempotent and retryable: it
checks the mount table, tries `umount`, and then uses `umount -f` (plus
Linux-only `umount -l`) within the configured deadline. `unmount_all_nfs`
provides process-local cleanup for application shutdown; the crate does not
install signal handlers, so signal policy remains with the host application.

Native verification is a separate manual host-client test. Linux requires
privilege; macOS can run it rootlessly when the process owns the writable empty
mount point. In both cases the host must have an NFS client:

* Linux needs the distribution NFS client tools (`nfs-common` on Debian-family
  systems or `nfs-utils` on Fedora-family systems), plus root or the equivalent
  `CAP_SYS_ADMIN` mount capability. The native helper reports this as a
  prerequisite; a rootless Linux wire test is not a native mount test.
* macOS uses its built-in `/sbin/mount_nfs` client; Homebrew NFS packages are
  not required. Run the harness as the ordinary user who owns its temporary
  mountpoint (root is also accepted, but is not needed), and grant Full Disk
  Access to the terminal or process if macOS privacy/security policy requires
  it.

The native helper uses an ephemeral loopback TCP port and supplies both
`port=` and `mountport=` for NFSv3, so `rpcbind`/portmap is not needed. Linux
NFSv4.1 uses `vers=4.1,proto=tcp,port=...` and does not add the v3
`mountport=`/lock controls. The export path is `/` by default. For a manual
mount outside the helper, use a reachable fixed bind address/port and the same
explicit TCP options. These prerequisites do not claim that native mounting
has been run or passed here.

The ignored integration harness can be deliberately enabled on a prepared
host; it performs a real kernel mount only when explicitly selected. The v3
case runs on both supported platforms and covers directory rename, `stat`,
`mkdir`, `readdir`, file rename, truncate, and hard-link/readback. The v4.1
case is compiled and run only on Linux and covers the same operations plus
nested directories, offset read/write with `sync_all`, cross-directory rename,
and a 256-entry directory listing:

```text
# macOS or Linux: NFSv3
MOUNT_RS_NFS_NATIVE_TEST=1 ./scripts/cargo-shared test -p mount-rs-nfs --test native_mount -- --ignored --exact native_loopback_mount_round_trip --nocapture

# Linux only: NFSv4.1
MOUNT_RS_NFS_NATIVE_V4_TEST=1 ./scripts/cargo-shared test -p mount-rs-nfs --test native_mount -- --ignored --exact native_loopback_mount_v4_1_round_trip --nocapture
```

On macOS the first command is the native verification command: run it without
`sudo` when the test creates its own temporary directory, or run the same
command as root only when the CI job intentionally provides a root test. The
helper emits the platform-correct v3 options `vers=3,proto=tcp,port=...,`
`mountport=...,nolocks,soft,timeo=...,retrans=...,nobrowse`; it does not use
Linux's `nolock`, and it does not require `rpcbind`. A failure from
`mount_nfs`, a privacy refusal, or teardown is a real native-test failure, not
an implicit pass. This NFS validation does not establish SQLite hosting or
other storage support on macOS.

The normal crate tests remain rootless and do not invoke `mount(8)`.
Both native cases may run concurrently on Linux: the harness claims a distinct
empty temporary mountpoint for each case, including when the clock returns the
same timestamp to both test threads.

## Deliberate scope gaps

NFSv4.1 is not full upstream parity yet. Byte-range LOCK/LOCKT/LOCKU now have
real process-local state, conflict/denial replies, range release, and
stateid lifecycle handling, but they are advisory to this in-process service:
there is no blocking wait, backend/kernel lock integration, or persistent
lease/lock recovery. Delegations and callback-channel operations, ACL policy,
pNFS/layout/offload operations, persistent lease/reply state across process
restart, and the other RFC operations outside the common filesystem/session
path remain gaps. It does not claim Linux-kernel native mount interoperability
from the rootless wire test. macOS remains v3-only here until its v4
minor-version behavior is verified, and native Linux CI is not wired by this
crate.

UDP transport, portmapper registration, NLM/NSM locking, and persistent
cross-process file-handle recovery remain unimplemented. The two-client v4.1
round-trip qualifies concurrent clients and sessions served by one
`NfsServer` process, but does not qualify native-client ordering. Running
multiple server processes against one backend is outside the supported scope:
there is no cross-process session, lease, replay, or handle arbitration. File
handles and
exclusive-create verifiers are process-local unless the caller supplies a
stable handle verifier. A caller can reconnect to a still-running server and
reuse the tested session. A completed, cached v4.1 `REMOVE` reply also survives
that TCP reconnect: retrying its slot/sequence returns the original body
without re-executing the operation. A same-slot retry that reaches the server
while the original is blocked now gets prompt `NFS4ERR_DELAY` before the
per-RPC lease-sweep lock; a premature next sequence is rejected with
`NFS4ERR_SEQ_MISORDERED`. Once the original completes, its reply is cached.
For a completed cached reply, a retry whose decoded `AUTH_SYS` credentials
identify a different effective user receives `NFS4ERR_SEQ_FALSE_RETRY` instead
of the other user's cached body. A same-user retry can still receive that
original body even when its operation arguments differ; neither retry
re-executes the mutation. `AUTH_SYS` is not cryptographic authentication.
Completed replies that fit the negotiated cache bound are retained even when
`SEQUENCE.cachethis` is false, so their same-slot retries cannot repeat a
mutation. For `cachethis=false` replies larger than the negotiated cache
bound, the server instead retains a compact successful-`SEQUENCE` plus
`NFS4ERR_RETRY_UNCACHED_REP` marker when it fits. `cachethis=true` oversized
replies can also return a cached `NFS4ERR_REP_TOO_BIG_TO_CACHE` on a read-only
`READDIR` tail, preserving earlier successful operations when the error
reply fits. Other `cachethis=true` variable-size results, bounds too small
even for the error or retry marker, and restart-spanning replay remain outside
this guarantee.
The exclusive lease-sweep lock is now taken only when a client has expired;
otherwise independent slots of the same live session can overlap on separate
TCP connections. A controlled rootless test proves this for two `GETATTR`
COMPOUNDs while one backend call is blocked. An injected-clock wire test also
checks that an expired lease waits for the blocked call before sweeping and
rejecting the next slot. `NfsConnection` close/wait state does not provide
automatic reconnect, lease recovery, or crash-durable session/reply state.
If a v4.1 request is canceled after slot admission but before COMPOUND
completion and reply caching, the server invalidates that session rather than
permitting an uncertain-effect operation to run again under the same
slot/sequence. A
rootless test deletes a file before connection cancellation, observes
`NFS4ERR_BADSESSION` on a changed-target retry, and creates a replacement
session for the same client. `CREATE_SESSION` echoes its request sequence, so
this replacement handshake works with a noninitial value. This is fail-closed
recovery, not preservation of the canceled reply, uncached completed-reply
handling, or durable replay. The restart-boundary test therefore classifies
v4 session/lease/replay state as
process-local. A host-backed forced-process-restart test now proves that one
NFSv4.1 `FILE_SYNC4` write can be reopened and read through a fresh session
after rejecting the old session and file handle. This is process-crash data
recovery on one host, not power-loss durability or persistent v4 lease,
replay, or handle state.

The N-API boundary now also supports the upstream synchronous NFSv4
`idmap.nameOf`, `idmap.idOf`, and `now` callbacks. Callback results must be
immediate strings, uint32-compatible numbers, or millisecond numbers;
Promises and other invalid results are treated as unavailable (numeric owner
fallback, `NFS4ERR_BADOWNER`, or the last clock instant). The callback
references are retained by the server and released on close. Rust callback
panics are isolated. Dedicated Rust callback tests and the live N-API server
exercise `EXCHANGE_ID`/`CREATE_SESSION`, owner `GETATTR`, owner `SETATTR`, and
clock calls; release build, generated typecheck, and the pinned NFS codec
differential remain separate evidence gates.

Rust callers can install `NfsSessionHooks`; the N-API
`NfsServerOptions.onError` callback receives an `Error` plus the decoded
`NfsRpcCall` for XDR/dispatch failures, or `undefined` for ordinary NFS status
failures. Callback-channel operations, native Linux NFSv4.1, hosted lifecycle,
and crash/durability qualification remain explicit production gates.

Shared NFSv3 WRITE and COMMIT preserve backend path-resolution errors.
An I/O or permission failure does not invalidate an otherwise live inode
handle; genuinely stale handles still return `NFS3ERR_STALE`.
For local investigation, `MOUNT_RS_TRACE_FAILURES=1` independently enables
up to 16 exceptional WRITE/COMMIT records per process on stderr. Each
record retains the original filesystem code and backend context, limits
details to 2,048 UTF-8 bytes, and escapes controls. Output is best effort,
may include caller paths, and is disabled by default. Request phase tracing
remains controlled separately by `MOUNT_RS_TRACE_REQUESTS`.
