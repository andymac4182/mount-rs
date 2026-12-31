# Production readiness

Status of the work to make mount-rs safe to run in production: what was
fixed, what was checked and left alone, how each was verified, and what risk
remains. Scope was limited to production risks: data loss or corruption,
hangs, leaks, errors that make a caller retry forever or give up wrongly, and
anything that stops CI being a trustworthy gate.

## CI as a gate

Four jobs failed on every run of `main`, so no pull request could be judged
by its checks. #50 and #57 address them.

**These fixes are not yet proven.** #49 to #57 were merged on 2026-11-11
without waiting for their checks, at the owner's instruction. Before the
merge, #50's own runs had passed every job they reached except the ones
noted under "Flaky jobs" below and the Intel macOS job. Whether `main` is
green is decided by its CI run after these merges, not by this document.

| Job | Cause | Resolution |
|-----|-------|------------|
| `rust (windows-latest)` | Dead code in the cluster HTTP/3 test off Unix | Unix-only items gated |
| `Observability qualification (windows-latest)` | A delegated SQLite hand-off test needs concurrent local backing, which is Unix-only; then the disk cache report test, because the disk cache refuses to open off Unix | Quarantined on non-Unix, with the reason at each test |
| `node (macos-latest)`, `node (macos-15-intel)` | The provider matrix compiled the CLI inside a 120 s test case. On Intel macOS the enclosing step's 10-minute limit then expired during that build, and the NFS conformance suite's 3-minute fixture build also ran over | The CLI is built once before the timed cases; the step limit is 25 minutes; the fixture build limit is 20 minutes (#57) |
| `w26-ozone-evidence` | The TiDB job wrote its log into the checkout, and the evidence step refuses a dirty checkout | Log and artifact moved to the runner's temp directory |

The quarantines hide no behaviour that is supported on those platforms: the
delegated SQLite hand-off and the disk cache both return `ENOTSUP` off Unix
by design.

## Fixed

| Item | Failure mode | Change | Verification |
|------|--------------|--------|--------------|
| FUSE unmount hang (#49) | A helper process forked for unmount inherited the `/dev/fuse` descriptors. `exec` closes a file on the mount, which sends a flush the stopped session never answers, and the connection cannot abort while the child holds a descriptor. Unmount hung, as did the `native-fuse` CI job | Device descriptors are registered and closed in the child before `exec`; unmount and stop are explicit lifecycles | New unit tests; 150 of 150 native FUSE runs on 4 CPUs in a Linux container (it reproduced within 20 before) |
| 9P teardown (#49) | Teardown could run twice or be skipped when unmount and drop raced | One serialised, idempotent teardown | Unit tests; Linux container tests |
| Chunked owner lease (#49) | A fence could be read with another lease's deadline; a failed check-in left the scope draining | Fence and deadline published together; fallible steps run before the grant is dropped | New unit test |
| NFSv4 client restart (#49) | A restarted client's old state was dropped before the new instance was confirmed, against RFC 8881 §18.35 | The old instance is retired when `CREATE_SESSION` confirms the new one | New wire test |
| Node P9 and S3 server wrappers (#49) | `listen` and `close` could race and leak a server | Hand-over happens under the state lock; a failed close restores the server | Workspace tests only, no race test |
| Host disk cache fault (#51) | A fault in the cache's own index or data file failed `put` after the backing store had the block, and failed `get` instead of reading the backing store | A cache fault is a miss; `delete` still fails while the index is broken | New test that fails without the change |
| SQLite VFS lock level (#52) | After a failed upgrade from SHARED to EXCLUSIVE the file kept the reserved lock and reader gate while the handle recorded SHARED, so SQLite's unlock was dropped and other connections saw `SQLITE_BUSY` | The unlock after a failed upgrade reaches the file | New test that fails without the change |
| PGlite writer lease refusal (#53) | A concurrent-mode volume refused the legacy writer lease with `EAGAIN`, the answer for "wait for the holder", for a lease that can never be granted | Returns `EBUSY`, as SQLite does | Existing ignored test tightened to assert the code; run against the PGlite test server |
| NFS handle table (#54) | Every operation scanned a list of every handle to mark one as used, so operations slowed in proportion to the files ever seen | Recency kept in an ordered map | New test: 100,000 handles decoded once each took 362 s before and under 1 s after (debug build) |
| NFS and WebDAV accept loops (#55) | One failed `accept()` ended the listener; the mount stayed attached but the client's next reconnect hung | The failure is reported and the loop keeps accepting, pausing 10 ms to 1 s between failures | New tests drive the retry with injected `EMFILE`; real descriptor exhaustion was not exercised |
| PGlite and TiDB liveness (#56) | A connect that never completed, or a peer that vanished without closing, hung a statement and everything queued behind it | PGlite: 30 s connect timeout, 60 s keepalive idle. TiDB: 60 s TCP keepalive. Values in the connection string win | New unit tests for the defaults; a PGlite test connects through the new path |
| NFSv4 per-request session copy | Every `SEQUENCE` cloned the whole session state under the lock | Only the three fields the request needs are copied | Workspace tests; not benchmarked, the change only removes a clone |

Every Rust change was preceded by
`./scripts/cargo-shared test --workspace --all-targets --locked` and clippy
with `-D warnings` on macOS. #52 and #53 shared one such run, as did #54,
#55 and #56, with the changes together in the tree. The same run was
repeated on `main` after all of them were merged.

## Checked and left alone

| Item | Why no change |
|------|---------------|
| Blob cache dirty flag stuck after a failed put | The flag makes reads bypass the cache until a flush succeeds. Staying set after a failure costs speed, not correctness |
| Commit outcome: "possibly committed" against "definitely failed" | The chunked filesystem replays an operation only on `EAGAIN` and fails closed on anything else. Every provider was read for a path that returns `EAGAIN` after a commit that may have applied; none was found. SQLite, PGlite, FoundationDB, SlateDB and the memory provider derive `EAGAIN` only from explicit pre-commit comparisons or a known non-commit; TiDB routes every explicit commit through an "outcome unknown" error |
| Node delegated mount `creation_uncertain` | Deliberate: when native mount creation was cancelled or failed part-way, ownership is not released because a mount may exist. Two tests pin this |
| Node `Filesystem` admitting operations during shutdown | Operations admitted while shutdown runs reach the chunked filesystem, whose shutdown takes the operation gate and sets `closed`. They complete before it or get `EBADF` after it |
| Peer connection handed back while draining | Only reachable when a peer sends a planned HTTP/3 GOAWAY. mount-rs servers use the immediate-close `serve` and never send one. The code is vendored, and the obvious change would shut down the draining connection's in-flight streams |

## Scoped down

- The owner lease is still validated three times on a forwarded read; only
  the torn read of fence and deadline was fixed.
- The Node server wrappers were fixed in place, without a shared lifecycle
  type and without a test that races `listen` against `close`.
- NFSv4 keeps its parallel slot vectors.
- Writer-lease refusal codes still differ between providers for a
  concurrent-mode volume: SQLite, PGlite and TiDB `EBUSY`, FoundationDB
  `ENOTSUP`. All are permanent errors.

## Remaining risk

- **FUSE helper fix covers this crate's own children only.** A child process
  spawned by other code in the same process (an embedding application, a
  Node addon) still inherits the device descriptors and can hang the same
  way.
- **TiDB autocommit publishes** treat a server error as a known non-commit
  only when its code is 9007 (write conflict), 1205 (lock wait timeout) or
  1213 (deadlock). Each was provoked for an autocommit statement against
  TiDB v8.5.7 by live tests that `scripts/test-tidb.sh` runs
  (`actual_tidb_autocommit_conflicts_are_known_non_commits` for 9007 and
  1205, `actual_tidb_autocommit_deadlock_is_a_known_non_commit` for 1213),
  and in one contended run 142 of 320 statements reported 9007; in every
  case the rows showed that no statement which reported the error had
  committed. The deadlock test sets two autocommit statements against each
  other under fair locking, and one of the two reported 1213 in every round
  of the local runs. Every other server error from an autocommit publish is
  reported as an unknown outcome and is not retried. That includes 9006 (GC
  life time) and any other code whose message says "write conflict" or "try
  again later"; until this change those were treated as known non-commits
  by their text. 9006 is provoked for an autocommit statement by
  `actual_tidb_gc_life_time_error_is_an_unknown_autocommit_outcome`, which
  the `tidb-gc-life-time` job runs on a single-node v8.5.7 cluster of its
  own; the row is unchanged afterwards. That test needs about 22 minutes,
  because TiDB accepts no GC life time below ten minutes. It shows one way
  TiDB raises 9006, before the statement commits, not that 9006 can never
  follow a commit, so the provider still reports it as an unknown outcome.
  The classification of the three codes still rests on TiDB closing the
  connection, rather than returning one of them, when a commit is
  undetermined. Statements inside an explicit transaction, and block writes
  that repeat to the same result, keep the broader
  match, because retrying one of them is safe either way.
- **SlateDB**: if a publish future is cancelled while persisting, the
  provider is not marked failed and its in-memory revision may lag a write
  that committed. Not verified, not fixed.
- **SQLite VFS**: if re-taking the shared lock fails with an I/O error after
  a refused exclusive lock, the lock files report PENDING without holding
  the shared lock.
- **Windows** has no disk cache and no delegated SQLite hand-off; tests for
  both are skipped there.
- **Flaky jobs seen during this work**: `windows-node` (a WebDAV step at its
  20 s limit), not changed; and `ozone-compositions` (its 1,000-IOPS check),
  investigated and changed as described below.
- **The `ozone-compositions` IOPS failures**: three on 2026-11-17/18, all
  `mount-rs-split-sqlite-r2`, at 672, 695 and 869 IOPS (runs
  [44166961015](https://github.com/andymac4182/mount-rs/actions/runs/44166961015)
  attempt 1,
  [44238156692](https://github.com/andymac4182/mount-rs/actions/runs/44238156692)
  attempt 1 and
  [44221575072](https://github.com/andymac4182/mount-rs/actions/runs/44221575072)).
  Fourteen other runs that day measured SQLite at 2,374 to 9,149 and PGlite
  at 1,789 to 9,987. Rebuilding each failure's timeline from its raw samples
  shows one window of 1.0 to 1.5 s inside the measurement, and normal speed
  before and after it. In that window a whole 64-wide batch of writes
  finished within a millisecond of each other (at 949, 1,450 and 615 ms),
  and then the following unlinks did the same. Unlinks only publish SQLite
  metadata and touch no block storage, so the waiting was on the SQLite
  connection's thread, which runs commits one at a time with
  `synchronous=FULL` and a rollback journal, several fsyncs per commit.
  PGlite, measured second against the same Ozone, never stalled. No
  operation timed out or failed, the stalled unlinks rule out the S3
  client's retries, and the SQLite provider's own busy retry (a 250 µs to
  20 ms backoff, for contention between connections, of which this
  provider opens one) is far too short. The most likely cause is fsync latency on the runner's disk right
  after the job compiled, linked and wrote to Ozone. That has not been
  shown directly: the artifacts carry no host I/O data. The runner now
  takes `--flush-writeback`, which the Ozone gate passes. It runs `sync`
  before each timed window, so the window does not also pay to write back
  what earlier steps left in the page cache. Each result records what the
  sync drained, the host's I/O, CPU and memory pressure-stall time across
  the window, each operation's start offset and the slowest operations,
  and a result below target prints a `STORAGE_IOPS_SLOW` line. The 1,000
  threshold, the workload and the harness's refusal of a lower minimum are
  unchanged. If the gate fails again, that record says whether the host
  stalled.
- **Linux-only behaviour** was verified in a container for FUSE and 9P only.
  The other changes were tested on macOS and by CI.

## Gaps found outside the audit

Found by a read-only survey after the audit items. The three rated high
were verified and fixed in part (#54, #55, #56); what is left of them is
listed first. The rest have not been verified further or started.

| Gap | Failure mode | Severity |
|-----|--------------|----------|
| NFS file-handle table has no default cap (`transports/mount-rs-nfs/src/handles.rs`) | A crawl over a large tree grows memory without bound. A default cap would return stale-handle errors for files a client may still have open, so it needs a decision | High |
| PGlite statements have no timeout; PGlite does not reconnect | A server that is alive but stalled hangs one statement, and every operation queues behind it. A timeout would fail the mount closed when the backend is merely slow, so its value is a deployment decision. TiDB now bounds every round trip (120 s by default, `statement_timeout_ms` in the connection URL); a write that times out is reported with an unknown outcome and is not retried | High |
| Exclusive (writeback) mode publishes namespace changes only on fsync, shutdown or reconcile | Creates and renames made without fsync are lost on SIGKILL, OOM or power loss | Medium |
| A remote mount rejects every operation after one transport error, and the CLI never checks its keepalive worker | A network blip leaves the mount attached and returning `EIO`, with no log or exit | Medium |
| The mount CLI wires no transport error hooks | A filesystem that failed closed shows up only as `EIO` to applications | Medium |

The S3 gateway now shares an input byte limit across concurrent
requests it must buffer before dispatch. The default is 512 MiB per
session. Decoding, response buffers and driver memory need additional
headroom.

The survey did not examine 9P fid tables, the FUSE inode table, WebDAV lock
tables or the Node bindings in depth.

One gap from this list is closed. `/readyz` reported health only for
split-store drives, so a `sqlite`-kind or `host` drive that had lost its
storage stayed in rotation. `serve-http` now looks at a `host` drive's root
directory and a `sqlite` drive's database file every two seconds, off the
request path, and a `sqlite` drive is also not ready while its last save
failed. A `memory` drive has no storage to lose and always reports ready.
The runbook's "Health checks" section has the details and the limits.

## Local journal provider

The [local journal](local-journal.md) is opt-in for private drives
on one Unix host. Each volume needs a single owner, a trusted local
filesystem and enough space for block turnover and metadata checkpoints.
The [request measurements](request-performance.md#local-journals-on-1000-drives)
cover local HTTP, process restarts and lease recovery. There is no
replication or automatic failover. Test restore procedures on separate
storage before deploying. The tests do not cover sudden power loss.

## TiDB provider

Where the TiDB provider stands against the items
[`maturity.md`](maturity.md) requires. The provider's label was raised to
Validated on the evidence of run 44141640175, the last rows of the table
under "What has run where". Every test named here needs an
actual TiDB and fails, instead of skipping, without one. "Durable" means the
harness's three PD, three TiKV and one TiDB topology on the pinned v8.5.7
images.

| Item | State | Evidence |
|------|-------|----------|
| A stalled server hung one statement, and everything queued behind it (rated High below) | Closed by #130 | Every statement, `COMMIT`, rollback and connect has a client deadline. `actual_tidb_stalled_commit_times_out_with_unknown_outcome` and `actual_tidb_stalled_autocommit_publication_times_out_with_unknown_outcome` stall the acknowledgement through a proxy and require an unknown outcome with no replay; `actual_tidb_max_execution_time_interrupts_reads_but_not_writes` and `actual_tidb_sessions_carry_the_statement_limits` pin what TiDB's own limit covers. Run by `scripts/test-tidb.sh`, so by the `tidb`, `tidb-rustfs` and `ozone-tidb` jobs |
| Writer lease on a concurrent-mode volume was refused with `EOVERFLOW` | Closed by #130 | Returns `EBUSY`. Pinned by the live tests in `providers/mount-rs-tidb/tests/concurrent.rs` and by `delegated_directory_authority_fences_old_and_stale_clients`; same jobs |
| Autocommit conflict errors were classified as non-commits without a live check | Closed for 9007, 1205 and 1213; 9006 is reported as an unknown outcome | `actual_tidb_autocommit_conflicts_are_known_non_commits` provokes 9007 and 1205, and `actual_tidb_autocommit_deadlock_is_a_known_non_commit` provokes 1213, each for an autocommit statement; both check from the rows that no statement which reported the error had committed. `scripts/test-tidb.sh` runs each by its exact name and fails if it did not run. Only those three codes are known non-commits; 9006 and every other server error from an autocommit publish is an unknown outcome (`only_verified_codes_make_an_autocommit_error_a_known_non_commit`) |
| Error 9006 for an autocommit statement was provoked only by an opt-in local test | Closed | The `tidb-gc-life-time` job runs `actual_tidb_gc_life_time_error_is_an_unknown_autocommit_outcome` alone on a single-node TiDB of its own (`MOUNT_RS_TIDB_GC_LIFE_TIME_ONLY=1`), because it lowers GLOBAL GC settings for about 22 minutes. It fails, rather than skips, unless the statement ends in 9006 with the row unchanged, and prints `TIDB_GC_LIFE_TIME_PASS` |
| Simultaneous crash of every TiDB component | Closed | `providers/mount-rs-tidb/tests/crash_restart.rs` with `MOUNT_RS_TIDB_CRASH=1`. A writer publishes as fast as it can while one `docker kill --signal KILL` stops all three PD, three TiKV and the TiDB container, which are then all started again. Every acknowledged publication must survive, the in-flight one must be present exactly or absent, the writer must get a non-retryable error and not replay, every referenced block must read back, and the dead lease must be fenced once a successor takes over. Run by the `tidb` and `tidb-rustfs` jobs on the durable topology, between the ordered restarts and the persisted phase; a pass prints `TIDB_CRASH_RESTART_PASS` |
| SIGKILL of the mounting process while SQLite is hosted | Closed | `apps/mount-rs-cli/tests/native_tidb_sqlite_crash.rs`, run by `scripts/test-tidb-rustfs-consumers.sh` in the `tidb-rustfs` job, with TiDB blocks and with RustFS blocks. The real `mount-rs` process (default exclusive mode, 30 s lease) is killed while SQLite is inside a transaction on a `DELETE`-journal and a `WAL` database (`synchronous=FULL`). A remount is refused until the lease expires. Then `PRAGMA integrity_check` must be `ok`, every committed transaction present and the interrupted one all there or absent. Linux FUSE only; each case prints `TIDB_SQLITE_MOUNT_CRASH_PASS` |
| Tests that no script ran | Closed by #130 | `shared_pool`, `lost_block_ack_rustfs`, the SDK `tidb` tests and the cluster `tidb_sessions_preserve_handles_and_reopen_persisted_writes` test are run by `scripts/test-tidb.sh` and `scripts/test-tidb-rustfs-consumers.sh` |
| Restart, fencing, concurrent publication, ambiguous commit | Covered before #130 | `actual_tidb_split_store_contract` and `actual_tidb_provider_clock_fencing_and_concurrent_publication` before and after TiDB, TiKV and PD restarts; `actual_tidb_commit_outcome_is_ambiguous_and_not_replayed`. A run counts only when it ends with `TIDB_ACCEPTANCE evidence=durable-multinode-restart` |
| Composition with another provider's blocks | Covered | `actual_tidb_chunked_rustfs_contract` and `actual_tidb_rustfs_lost_block_ack_preserves_commit_and_retry` (RustFS, `tidb-rustfs` job); the Ozone composition in the `ozone-tidb` job |
| Differential traces | Closed by #130 | `scripts/check-trace-parity.mjs` has a `chunked-tidb` backend. The `tidb` job runs it against the pinned mountx oracle (`MOUNT_RS_TIDB_TRACE=1`) and cannot skip it |
| A real TLS handshake, including rejected ones | Closed by #130 | `tidb-tls` job, `scripts/test-tidb-tls-local.sh`: the provider contract over a verified session, and four refusals (unrelated authority, public roots only, wrong host name, plaintext). A pass prints `TIDB_TLS_HANDSHAKE_ACCEPTANCE` |
| Mounted SQLite hosting (`REQUIREMENTS.md`) | Closed after #130 | `tests/native_tidb_sqlite.rs`: `native_fuse_hosts_sqlite_on_tidb_metadata_and_tidb_blocks` and `native_fuse_hosts_sqlite_on_tidb_metadata_and_rustfs_blocks`, run by `scripts/test-tidb-rustfs-consumers.sh` in the `tidb-rustfs` job before and after the component restarts. Linux FUSE only |
| Config validators and the new URL parameters | Checked | `scripts/verify-w08-production-config.mjs`, `scripts/verify-w26-ozone-production-config.mjs` and `scripts/test-tidb-tls.sh` in validate-only mode accept `tls_ca_file` and `statement_timeout_ms`, and still refuse `verify_ca=false` or `verify_identity=false` beside them. A step in the `tidb-tls` job keeps this true |
| 1,000-IOPS lane with Ozone blocks | Passing | See below |

### What has run where

CI on Linux, durable topology, by manual dispatch of the CI workflow
(`gh workflow run ci.yml`), which runs the same jobs as a push:

| Job | Revision | Result | Run and job |
|-----|----------|--------|-------------|
| `tidb` | `26cb1cdc` (#130 as merged) | Pass: `TIDB_ACCEPTANCE evidence=durable-multinode-restart`; `TRACE_EVIDENCE PASS` for seeds 4182, 1, 42, 65535 and 4294967295 on `chunked-tidb`, 621 operations each, against mountx `85361a82` | [44111099561 / 134136607609](https://github.com/andymac4182/mount-rs/actions/runs/44111099561/job/134136607609) |
| `tidb-rustfs` | `26cb1cdc` | Pass: `TIDB_CHUNKED_RUSTFS_REOPEN_PASS`, the lost-acknowledgement, SDK and cluster tests, `RUSTFS_COMBO_PASS` | [44111099561 / 134136608023](https://github.com/andymac4182/mount-rs/actions/runs/44111099561/job/134136608023) |
| `tidb-tls` | `26cb1cdc` | Pass: TLS 1.3 session, four `TIDB_TLS_REJECTED` cases, `TIDB_TLS_HANDSHAKE_ACCEPTANCE` | [44111099561 / 134136608010](https://github.com/andymac4182/mount-rs/actions/runs/44111099561/job/134136608010) |
| `tidb-tls-compile` | `26cb1cdc` | Pass | [44111099561 / 134136607918](https://github.com/andymac4182/mount-rs/actions/runs/44111099561/job/134136607918) |
| `ozone-tidb` | `26cb1cdc` | Pass: 2,566 IOPS against the 1,000 target | [44111099561 / 134136607791](https://github.com/andymac4182/mount-rs/actions/runs/44111099561/job/134136607791) |
| `tidb-rustfs` | `16818d44` (adds the SQLite-hosting test) | Pass: four `TIDB_SQLITE_HOSTING_PASS`, two before and two after the component restarts, SQLite 3.45.1, 19.6 s and 18.4 s per pair | [44114932613 / 134150333065](https://github.com/andymac4182/mount-rs/actions/runs/44114932613/job/134150333065) |
| `tidb` | `16818d44` | Pass: `TIDB_ACCEPTANCE evidence=durable-multinode-restart` | [44114932613 / 134150334955](https://github.com/andymac4182/mount-rs/actions/runs/44114932613/job/134150334955) |
| `ozone-tidb` | `16818d44` | **Fail**, before TiDB was started: the Ozone-only `real_ozone_gateway_failure_is_bounded` took 15.03 s against its 15 s limit | [44114932613 / 134150333098](https://github.com/andymac4182/mount-rs/actions/runs/44114932613/job/134150333098) |
| `tidb` | `031050cc` (`main` after #148) | Pass: `TIDB_ACCEPTANCE evidence=durable-multinode-restart`; five `TRACE_EVIDENCE PASS` | [44141640175 / 134245706049](https://github.com/andymac4182/mount-rs/actions/runs/44141640175/job/134245706049) |
| `tidb-tls` | `031050cc` | Pass: `TIDB_TLS_HANDSHAKE_ACCEPTANCE`, four `TIDB_TLS_REJECTED`, with the URL-parameter step | [44141640175 / 134245706134](https://github.com/andymac4182/mount-rs/actions/runs/44141640175/job/134245706134) |
| `tidb-rustfs` | `031050cc` | Pass: `TIDB_CHUNKED_RUSTFS_REOPEN_PASS`, `RUSTFS_COMBO_PASS`, four `TIDB_SQLITE_HOSTING_PASS`, `TIDB_FAILOVER_PASS`, `TIDB_STANDBY_OPEN_CONTENTION attempts=1866 owner_writes=5873` | [44141640175 / 134245706570](https://github.com/andymac4182/mount-rs/actions/runs/44141640175/job/134245706570) |
| `tidb-tls-compile` | `031050cc` | Pass | [44141640175 / 134245706338](https://github.com/andymac4182/mount-rs/actions/runs/44141640175/job/134245706338) |
| `ozone-tidb` | `031050cc` | Pass: 3,738 IOPS against the 1,000 target | [44141640175 / 134245706208](https://github.com/andymac4182/mount-rs/actions/runs/44141640175/job/134245706208) |
| `tidb` | `e0f956b9` (`main` after #156) | Pass: `TIDB_ACCEPTANCE evidence=durable-multinode-restart`; the autocommit conflict tests, with `ERROR 1213` in each of three deadlock rounds | [44206434960 / 134499868948](https://github.com/andymac4182/mount-rs/actions/runs/44206434960/job/134499868948) |
| `tidb-tls`, `tidb-tls-compile`, `tidb-rustfs` | `e0f956b9` | Pass | [44206434960](https://github.com/andymac4182/mount-rs/actions/runs/44206434960) |
| `ozone-tidb` | `e0f956b9` | Pass: 3,624 IOPS against the 1,000 target | [44206434960 / 134499894374](https://github.com/andymac4182/mount-rs/actions/runs/44206434960/job/134499894374) |
| `tidb` | `e6bf1ea7` (#164 before merge) | Pass: `TIDB_CRASH_RESTART_PASS topology=durable` after every PD, TiKV and TiDB container was killed at once, then `TIDB_ACCEPTANCE evidence=durable-multinode-restart` | [44252877749 / 134628774306](https://github.com/andymac4182/mount-rs/actions/runs/44252877749/job/134628774306) |
| `tidb-rustfs` | `e6bf1ea7` | Pass: `TIDB_CRASH_RESTART_PASS topology=durable`; two `TIDB_SQLITE_MOUNT_CRASH_PASS` (TiDB blocks and RustFS blocks), each with 8 committed transactions per database, the kill inside `BEGIN DELETE 9`, `integrity=ok`, and 15 and 14 refused remounts before the lease expired | [44252877749 / 134628775110](https://github.com/andymac4182/mount-rs/actions/runs/44252877749/job/134628775110) |
| `tidb-gc-life-time` | `e6bf1ea7` | Pass: `TIDB_GC_LIFE_TIME_PASS code=9006 classification=unknown-outcome committed=false elapsed_seconds=1320`; the job took 24 min 22 s | [44252877749 / 134628774351](https://github.com/andymac4182/mount-rs/actions/runs/44252877749/job/134628774351) |
| `tidb-tls`, `ozone-tidb` | `e6bf1ea7` | Pass | [44252877749](https://github.com/andymac4182/mount-rs/actions/runs/44252877749) |
| `tidb`, `tidb-rustfs`, `tidb-tls`, `tidb-tls-compile`, `tidb-gc-life-time` | `e0ee93a0` (`main` after #162) | Pass, every job of the run on its first attempt | [44270883958](https://github.com/andymac4182/mount-rs/actions/runs/44270883958) |
| `ozone-tidb` | `e0ee93a0` | Pass: 4,332 IOPS against the 1,000 target | [44270883958 / 134686903948](https://github.com/andymac4182/mount-rs/actions/runs/44270883958/job/134686903948) |

Run 44141640175 was a manual dispatch on `main`. The push run for the next
commit, `d69d11f0`
([44157532696](https://github.com/andymac4182/mount-rs/actions/runs/44157532696)),
passed the same five jobs.

Elsewhere:

- **macOS, single-node TiDB v8.5.7** (before #130 merged): clippy, the
  provider tests, the single-node harness, the TLS lane and five trace
  seeds.
- **Linux container, single-node TiDB v8.5.7 and RustFS**: both mounted
  SQLite-hosting cases (SQLite 3.40.1, 163 s for the pair on a 4 GiB
  Docker host), inside the TiDB/RustFS harness.

### The `ozone-tidb` 1,000-IOPS gate

The gate is the `MOUNT_RS_TIDB_IOPS=1` step of `scripts/test-tidb.sh`, set
only by the `ozone-tidb` job. It runs `benchmarks/storage/runner.mjs` for
`mount-rs-split-tidb-r2` through the Node addon: durable TiDB metadata,
Apache Ozone blocks through its S3 gateway, 400 write, read and delete
lifecycles of a 4,096-byte payload, 64 at a time. IOPS is the count of
successful operations divided by the wall time of those lifecycles. The job
fails below 1,000, and the harness refuses a lower minimum or different
workload settings.

It failed on the hosted runs the W04, W05 and W26 ledgers record from
September 2026, at 14 to 463 IOPS, and those ledgers still list it as open.
It passed on each of the five most recent runs of `main` that reached it:
3,813 (`87a7d276`), 5,116 (`f891abc3`), 1,850 (`015039a6`), 3,657
(`f4ad0f0c`) and 5,017 (`90ce382e`), and at 2,566 on #130 as merged. The threshold and workload were not
changed. The September figures predate the metadata work of 2026-09-24
(per-inode revisions, skipping unchanged namespaces, fewer reads); which
change moved the figure was not determined. The passing runs differ by a
factor of 2.8 on shared runners, so the gate has margin, but the figure is
not a capacity number.

The `ozone-compositions` job runs the same workload for SQLite and PGlite
metadata over Ozone and has its own history of failures; see "Remaining
risk". Its gate syncs the host's page cache before each timed window
(`--flush-writeback`). This gate does not: its metadata is in TiDB, not in
a local file with a synchronous commit, and it has not failed this way.

The same workload has not been measured with RustFS blocks: the
`tidb-rustfs` job runs a 64-operation soak, not this benchmark. The gate
therefore says nothing about TiDB with any block store other than Ozone.

### Still open for TiDB

- The Ozone-only phase hit its 15 s limit in the run above and again in
  [ozone-foundationdb](https://github.com/andymac4182/mount-rs/actions/runs/52730608989/job/163199494768).
  The stopped-gateway HEAD used the data client's randomized retries, which
  can outlast that limit. It now uses one signed health check with a 3 s
  connect timeout and an 8 s request timeout. The outer 15 s guard still
  requires an error and rejects a successful response or `NotFound`.
  Data reads and the concurrent-writer qualification keep their retry policies.
- Power loss and host fsync are not tested. The crash tests above use
  SIGKILL, which leaves the page cache and the disks alone, so data a TiKV,
  PD or the host had written but not yet fsynced survives them. Testing
  that needs hardware, or a block device that drops unsynced writes.
- The mount-crash test covers the default exclusive mode only, not
  `ownership_mode: "exclusive"` (writeback) or shared mode.
- The mounted SQLite-hosting test runs on Linux FUSE only. macOS NFS with
  TiDB is covered by the separate opt-in
  `apps/mount-rs-cli/tests/native_two_process_tidb.rs`, which no CI job
  runs.
- The W08 release policy workflow, which carries the TiDB deployment
  policy checks, failed on every push to `main` from #112 on: it asked for
  release version 0.1.0 after the CLI moved to 0.2.0. #133 made it read
  the version from the crate. An equivalent change passed by manual
  dispatch
  ([44116198478](https://github.com/andymac4182/mount-rs/actions/runs/44116198478));
  a push run on `main` with #133 had not completed when this was written.
- If TiDB's temporary directory is on a filesystem that is more than about
  90% full, TiDB refuses the provider's index DDL with error 8256 and the
  first open of a volume fails with `EIO`. Seen on a local Docker host; the
  message names the directory.

## Locks

Production code holds no `std::sync::Mutex` or `RwLock`. Exclusion is done
by in-house types:

- `TurnCell`: a waiter spins, then yields; only for short sections.
- `ParkCell`: `TurnCell` for sections that can be long. A waiter queues
  and parks its thread instead of spinning.
- `TurnLock`: a waiter queues; may be held across an await.
- `TurnGate`: the queue of a `TurnLock` with no value inside it.
- `DrainGate`: many shared holders or one exclusive holder, which waits
  for the shared ones to leave.
- Three one-off guards: `Turn` in the vendored `quinn-proto`, and the
  try-turns on the RAM and disk indexes in `mount-rs-block-cache`.

Every field of every one of these was audited, and each one that guarded
nothing a cheaper primitive could not guard was removed.

| Removed | Replaced by |
|---------|-------------|
| Node binding: driver slot, file handle, ten server callbacks, key-value callbacks, reconcile and delegation slots | An atomic pointer swap |
| Node binding: the list of pending JavaScript calls, which grew by one entry per call and was never pruned | A generation counter that every pending call watches |
| Request and error counters in the NFS, 9P, S3 and WebDAV sessions and the SQLite statement trace | Atomic counters over a fixed set of keys |
| Task and shutdown handles taken once at close (NFS, FUSE, PGlite, blob cache, peer transport) | An atomic take |
| 9P listen address, FUSE first transport error | A write-once cell |
| Catalog snapshot cache | An atomic pointer, replaced only by a newer revision |
| Key-value file handle position and closed flag | Atomics ordered by the entry lock already held |
| Persisted snapshot version, 9P serve task, WebDAV accept task | Moved inside the lock that was always held around them |
| NFS directory snapshot map and its eviction order (two cells that could disagree) | One cell |
| Node stream request holders (run once; the body stream is not `Sync`) | `TakeCell`, a take-once atomic pointer |
| Node S3 server slot, NFS `destroyed` flag | An atomic, with each side writing its own flag before reading the other's |
| Node shutdown attempt result and its waiter list | A watched value |
| NFS per-connection task list, which grew for the server's lifetime | A task set owned by the accept loop, which forgets each connection as it ends |
| S3 debug in-flight table | A flag carried by the request |
| 9P listener slot | An atomic take |
| 9P connection write half, locked only by its one writer task | Owned by that task, which hands it back when stopped |
| Peer identity install gate | A compare-and-swap on the slot it guarded |
| Peer listener counter registry, blob-cache active scope | An atomic pointer to a replaced-whole value |
| Node JavaScript call result and waker | A one-shot channel whose sender is taken once |
| Node shutdown state machine | A compare-and-swap between phases, with the callback in its own slot |
| 9P and S3 assertion logs | `AppendLog`, a push-only list read without a lock |
| Blob-cache flush gate | Nothing: the write gate already orders flushes, and cache fills are keyed by a content-checked id |
| PGlite state-store client | An atomic pointer; closing swaps it out and waits for the connection to end |
| S3 connection shutdown list | Each connection owns a waiter on the shared shutdown signal. A late subscriber observes the stop flag. |
| Node open-handle callback list | `AppendLog` with a snapshot at shutdown |
| Live-mount registries (automatic transport, native NFS), SQLite trace registry, CLI drive metrics map | An atomic pointer to a list or map replaced whole |
| Authenticator policy cache, one lock held across every key fetch | One atomic snapshot per policy, read without waiting; a turn is taken only by a caller that must fetch |
| Chunked block cache per-block fill turn (`DrainGate` that never had a shared holder) | `TurnGate`; the exclusion stays, the unused shared half goes |
| SQLite storage connection (metadata and block stores), which was held through fsync and SQLite's busy wait on the caller's thread | One owner per connection. Workers take the connection by value and run one job at a time. Large HTTP deployments share workers across drives. A panic poisons just that connection. |
| Service session handle table, taken on every remote handle read and write | A fixed table of 1,024 atomic slots with an atomic id, count, closed flag and revision. An insert publishes then re-checks; close and a revision change set their flag then sweep, so each handle is closed exactly once |
| Blob cache: list of puts waiting for a flush | An immutable list behind an atomic pointer: a put prepends, flush takes the whole list, delete swaps in a filtered copy |
| Blob cache: map of fetches in flight | A slot table probed by key hash. The per-key gate stays; a full probe window gives an unshared fetch, which is safe because fills are keyed by a content-checked id |
| Blob cache: peer connection map, a queueing lock taken by every request | One atomic slot per peer, read without waiting; a gate is taken only to dial |
| Blob cache: scope registrations (were inside the index lock) | An atomic pointer to a map replaced whole |
| Cluster task join turn | A forwarder task publishes the join result once; joiners watch for it |
| CLI owner-service and remote-runtime task handles | The same forwarder: close waits on a watched result instead of holding a lock across the join |
| Tunnel transport: connection turnover counters | One packed atomic word |
| Tunnel transport: refusal log limiter | An atomic window per key, replaced by compare-and-swap |
| Tunnel transport: dial-gate map, draining list, server diagnostics map, published connection pool | An atomic pointer to a small, bounded collection replaced whole |
| Memory metadata store state, which serialised whole namespaces inside a spinning cell | An atomic snapshot replaced by compare-and-swap; the work is done outside and retried if another writer got in first |
| SQLite VFS: name registry, WAL region map | An atomic pointer to a map replaced whole, with retired entries kept on a push-only list |
| NFS: client table, mount table, exclusive-create table, provisional handles | Atomic maps replaced whole (changed per connection or mount, not per call) and per-entry compare-and-swap |
| NFS handle verifier and stable-inode flag | A plain field and an atomic |
| 9P: in-flight request table, taken twice per request | A sparse three-level table of atomic slots indexed by tag |
| 9P: negotiated message size, generation and destroyed flag | Atomics, so a request no longer takes the session cell to read them |
| 9P: byte-range lock table | An atomic client counter and an atomic persistent map of per-path lock lists; a lock or unlock rewrites one path, not the map |
| 9P: server connection registry | An atomic persistent map. An empty slot means closed, so an insert cannot land after close |
| 9P: unmount lock | Merged into the release lock that was always taken with it |
| WebDAV: method counters | 64 write-once slots with atomic counts; counting no longer allocates |
| WebDAV: connection task registry | A watched generation: each connection subscribes before it is spawned, and abort-all bumps it |
| WebDAV: lock table, swept on every write request | An atomic snapshot. Readers filter expired locks without writing; LOCK, refresh and UNLOCK are one compare-and-swap each |
| HTTP server task handle | A write-once listener with a supervisor that publishes the join result. This also fixed a bug: with port 0, two racing listens could report the port of the listener that was dropped |
| FSKit handle table | A plain map: the worker is already used through `&mut` |
| Node: 9P server state | An atomic slot; one closer at a time claims the listener and only it clears the slot |
| Node: WebDAV lifecycle lock | Removed; the closed flag moved into the transport's own lifecycle lock, which was already taken |
| Chunked block cache `io_gate`, which made every delete wait for all in-flight reads and puts | 64 delete counters, bumped inside the index turn. A fill or put records its counter before the backing call and is not cached if it moved |
| SQLite snapshot store connection, held through a durable commit on a runtime thread | Load and save are each a job on a dedicated or pooled worker. |
| SQLite block-store group-commit turn | A lock-free queue of puts drained by the owner thread into one transaction. Reads go on a priority lane that runs before the next commit. Puts are as fast as before and four-thread cached reads about 15% faster; under mixed load puts are about twice as fast and the slowest 1% of reads rise from about 0.1 ms to about 0.9 ms, because twice as many commits get through |
| Catalog connection pool, 8 SQLite connections each behind a lock | One owner per open Unix catalog. Up to eight already waiting requests can use one fresh query. Transactions run in order and separate read groups. See [measurements](request-performance.md#quic-clients-with-separate-drives). |
| PGlite client, one lock across each transaction | An owner task that runs whole operations in arrival order; a caller that goes away cancels its transaction. At parity against a real server. Found a deadlock under the old lock: a durable publish called flush while holding it and never returned |
| FoundationDB client network start and stop locks | A lease counter and write-once cells (`NetworkGate`), with 13 race tests on fake start and stop actions. The native path is type-checked here but not run: this machine has no FoundationDB client library, so the live-cluster CI jobs are its first run |
| Blob cache Redis discovery connection | An owner task; the caller's deadline still covers queueing, connect and the exchange. At parity for one caller, faster for eight |
| FUSE reply writer | Nothing on the kernel device, where one write is one whole message. Parity, and 8% faster with 16 requests in flight; 10 of 10 native mount runs on Linux |
| NFS reply writer | A queue of framed replies and an atomic slot holding the socket: the call that takes the socket writes everything queued, up to 16 frames per write. One call at a time is at parity; small replies are 28% faster at depth 16 and 91% faster at depth 64 |
| Node FUSE session | An owner task fed in JavaScript call order. `handle()` is at parity one at a time and about 25% faster 16 at once |
| Node S3 and WebDAV body streams | A combining queue: a pull that finds the body idle runs in place; one that does not is queued and run in order. About 15% faster |
| kv state (attributes, directory set, open-file table, counters) | Atomic counters, an atomic snapshot of persistent maps, per-path attributes updated in place, and a bucketed open-file table. Eight callers: stat 30 times faster, open and close 12 times, rename 70 times. One caller: parity, except open and close 17% slower (1.75 to 2.05 microseconds) |
| Fault injector state (test support), a spinning cell held while cloning and sorting up to a million events | An atomic snapshot: the decision, its sequence number and its event are published in one compare-and-swap; the trace walks an immutable list |
| WebDAV response handle close gate | One atomic state, open, closing or closed. Each response has one owner, which closes it once and may retry, so nothing has to wait: a close that fails or is cancelled puts the state back to open, and a close that meets another in flight is refused instead of being told Ok |
| FUSE device stream-reply lock, which kept a reply written in pieces to a byte-stream descriptor together | Removed with the case it served. `from_owned_fd` refuses a descriptor that is not message framed (the kernel device, `SOCK_SEQPACKET`, `SOCK_DGRAM`), so every reply is one `write(2)`. Only this crate's tests used a byte stream; they now use message sockets |
| Node standalone 9P fid table (`new P9FidTable()`) | Thread confinement: an `Rc<RefCell>`. Every method on it is synchronous and runs on the JavaScript thread that owns it, and the type cannot be sent to another thread |
| Chunked block cache and host disk cache write gates, which made a flush wait for puts in flight and hold back new ones | Removed. They guarded no cache state. A flush covers every put acknowledged before it was called, which is the `BlockStore` contract and the backing store's to keep, as it is for an uncached store; the gates added a stronger promise nothing could rely on across stores, at the cost of stalling every put behind a flush |
| NFS retained-handle map | An atomic snapshot over a persistent map. Per-request lookups are a load; a racing insert is settled by one compare-and-swap, the loser closing its own descriptor and taking the winner's; each close is claimed by compare-and-swap on the entry, as the provisional-close table already did |
| NFS directory listing cache (`DirectorySnapshots`) | A fixed table of atomically swapped slots, one listing each, with a use stamp per slot; a new directory takes an empty slot or the least recently used one by compare-and-swap. At the default 64 directories, eight callers read 13 to 19 times faster (1.3 to 2.0 against 24 to 25 microseconds) and store about twice as fast; one caller reads at parity and stores 0.4 to 0.5 microseconds slower (2.2 against 1.8 for a cached directory), which is over the usual 100 nanosecond allowance and was accepted for the many-caller gain. Choosing a slot reads every stamp, so at 1,000 directories a store is slower than the lock was for one caller (5.0 against 2.1 microseconds) and for eight (about 130 against 41): keep `snapshot_cache` near its default. For callers storing one directory at the same moment the cache may briefly hold it twice; a read returns the newest, and each storer removes the older ones. Two persistent-map versions built earlier were 37 to 87% slower for one caller and were not used. Benchmark: `handles::tests::bench_directory_snapshots` |
| SQLite VFS process-local WAL-index state (lock slots and mapped pages) | The eight SQLite SHM lock slots are one atomic word, a byte each, so a lock over several slots is judged and installed by a single compare-and-swap with nothing to roll back; a connection's own holdings answer every "do I hold this" question. Mapped pages are an append-only published list: a caller that loses the race to add a page drops its own and takes the winner's. At most 254 shared holders per slot; the next is told busy |
| Cluster client handle gate (`mount-rs-remote`), which made a close wait on the client for the handle's calls | Removed as a duplicate. The owner's per-handle gate already orders cursor moves, writes and close and makes close wait for admitted calls, and the client gate could not do more, since a cancelled call released it while the request still ran on the owner. The client keeps an atomic open, closing or closed state; a second close is sent to the owner, not answered locally, and a failed or cancelled close leaves the handle open to retry. A close now waits on the wire, so cancelling one that is waiting cancels a sent request |
| Remote client handle gate (`mount-rs-remote-client`), which made a close wait on the client for the handle's calls | Removed. A call behind the close finds the handle gone on the server and gets `EBADF`; one ahead of it is ordered against the close by the provider's own handle, where that ordering has to hold anyway because the server closes handles in its own sweeps. Reading every provider handle for this found one that did not hold it: a key-value handle could acknowledge a write into a buffer its close had already dropped. That is fixed in the handle (it checks again under the file's lock) |
| Node `PathLock` state (readers, the writer, the gate and the ticket-ordered writer queue) | A combining owner: callers post reserve, acquire, cancel and release messages to a lock-free inbox, and whichever caller finds it idle applies them, its own inline when nothing is queued. Measured against the lock: one caller 36 against 30 ns for a read and 45 against 36 ns for a write; eight callers 320 ns against 14,000 to 19,000 for reads and 190 against 330 to 710 for writes. A mix of one write in eight was slower in two of three runs (175 against 62 to 68 ns). A reader now takes its place when `read()` is called, not when its future is first polled, which closes a race in which a writer polled first could gate a reader issued before it (16 in 20,000 rounds before, none after). Benchmark: `utilities::tests::bench_path_lock` |
| Blob cache write gate, which kept a flush from clearing the dirty mark over a put still inside the backing store | Three counters. A put counts itself in flight before it takes a generation number; a flush reads the generation, then the in-flight count, and records that generation as flushed only if nothing was in flight, so it never claims a put its barrier may not cover. A flush that overlaps a put leaves the store dirty for the next one. Flushes no longer wait for puts |
| Blob cache index (`LocalCache.state`) | One immutable value replaced by compare-and-swap, over a persistent hash trie, with recency stamps in atomics beside it so a hit writes nothing shared; only the winning attempt's files are unlinked. Measured against the lock on 1,024 resident blocks: a hit 24 against 48 ns for one caller and 0.5 against 23 microseconds for eight; insert with eviction 5.4 against 8.7 microseconds for one caller, and 120 to 126 against 96 to 97 for eight, the one case that is slower, because a losing attempt reruns its scan. Benchmark: `local::tests::profile_index` |
| Blob cache disk turn (`LocalCache.disk_io`), which made every disk insert, eviction and invalidation take turns | Narrowed, not removed: write-once file names, `{key}.{generation}`, so no two inserts touch the same name and inserts no longer take turns with each other. What is left is the `files` gate in the table below, which only an invalidation takes exclusively. An earlier attempt, a disk-writer thread, had measured slower and was reverted; this one does not: one inserter 0.23 ms median either way, eight inserters 5.4 to 5.9 thousand a second against 3.9. Caches in the old layout are adopted at startup; an older binary ignores the new names. Benchmark: `local::tests::profile_disk_inserts` |
| Chunked pending access times gate | One atomic slot per inode with an atomic time; the sweep closes a slot by compare-and-swap |
| HTTP metrics request counts and duration histograms (`HttpMetrics.counts`), a map taken once by every finished request and held for the whole of a scrape | One atomic counter per series. Each route template has a fixed block: methods by status classes, and the duration buckets with one more for requests over every bound. The blocks are in a list ordered by template, replaced whole by compare-and-swap the first time a template is counted; the templates are the server's constants, so that stops. A histogram's count is the sum of its buckets as read, not a counter of its own, so a scrape beside a request cannot show a bucket above the count. A request finishing during a scrape may be in one family and not yet in another, as it may between two scrapes. Test: `requests_recorded_beside_a_scrape_are_all_counted_and_each_scrape_is_consistent` |
| HTTP metrics drive list (`HttpMetrics.drives`) | An atomic list replaced whole. It is added to while the server starts and read at each scrape |
| Cluster membership reload turn (`PeerMembership.reload`), which kept two reloads from leaving one's directory with the other's pins | A reload replaces the directory by compare-and-swap against the one its change was worked out from, then sets the pins from whichever directory is installed, again if the directory moved meanwhile. The reload that sets the pins last therefore set them from the directory that stays. While reloads overlap a reader can see one's directory with another's pins; it applies both, as it already did between the two steps of one reload, so it can refuse a peer but not admit one both refuse. The server has one reloader task, so this is for a second caller of the public API. Test: `reloads_at_once_leave_the_pins_of_the_directory_that_stayed` |
| Cluster owner router change turn (`OwnerHttpRouter.changes`) | `insert` and `remove` copy the served set and swap the copy in by compare-and-swap, deciding again if another change got in first: a volume still has one handler, and one removal is given it. Requests already read a snapshot. Test: `changes_to_the_router_at_once_all_take_effect_and_a_volume_has_one_owner` |

Fixed keys mean a client can no longer grow a counter map: undefined NFS and
MOUNT procedure numbers are counted as `unknown`, and WebDAV counts at most
64 distinct method names before using `OTHER`.

**Every lock that remains** has a written failure: the interleaving that
goes wrong if the lock is taken away or replaced by atomics, a
compare-and-swap or a copied snapshot. A proof pass read every access site
of every lock and had to produce either a removal plan or that
counterexample. The plans were then built and tested (the table above); the
counterexamples are below. A lock with no counterexample was removed.

`python3 scripts/lock-inventory.py` lists every lock field, static and
type alias in production code and fails if one is not named in a row for
its crate below, so a new lock cannot be added without a reason written
here. It also fails on any production line that names a standard-library
or `parking_lot` lock at all, whether or not the line is a field, so a
local variable or a renamed import is caught too. CI runs it. Production
code names no standard-library, `parking_lot` or `tokio` lock; every mention
of one is in test code.

That is a statement about lock types, not about everything that makes a
caller wait or excludes one. Outside it, and not in the table below:

- `tokio` semaphores used only as budgets (in-flight requests, cache workers and
  fills, local write bytes), and `tokio` channels, `watch` and `Notify`,
  which keep their waiters behind an internal lock of their own.
- Try-only atomic claims that never wait: the combining queues (`Serial` in
  the Node binding, the chunked mutation queue's runner flag), the 9P and
  Node "already serving" flags, the NFS reply writer's idle slot, and the
  SQLite VFS lifecycle word.
- The two index turns in `mount-rs-block-cache` and quinn's `Turn`, listed
  below under their own names.

**Kind** says what the lock is for:

- **S**: several values change together and must agree.
- **C**: a collection where a check and the change must be one step.
- **A**: held across an await or a blocking call on purpose, so a second
  caller waits for the first or one exchange owns a connection.
- **R**: a resource that is not safe to share.
- **D**: de-duplication only. Nothing breaks without it; the same work is
  done many times.

| Crate | Lock | Kind | What goes wrong without it |
|-------|------|------|----------------------------|
| apps/mount-rs-cli | `TokenCheck.watch` | A | Two reads of the same token file could complete out of order and reinstate an old token. Only one reader handles a drive. Others skip a busy file and check the next drive. |
| apps/mount-rs-cli | `TokenIndex.active` | A | When distinct tokens are required, simultaneous rotations on two drives could both claim the same token. Check and publish one set together. File reads, logging and request authorization stay outside this lock. |
| bindings/mount-rs-napi | `HandleState.close_gate` | A | Held across the JavaScript close. With a flag, a second closer returns "closed" while the first close is still running; if that close rejects, the handle is open and the second caller was told otherwise |
| bindings/mount-rs-napi | `native_delegation_mounts` | A | A mount passes the "no active mounts" check and awaits the mount; a scope check-in sees an empty list and checks the directory in; the mount is then recorded: a live delegated mount over a directory that is not checked out |
| bindings/mount-rs-sqlite-vfs | `StorageVolume.state` | A | Held across provider round trips. A delete and a commit both publish from revision R; one is rejected and marks the volume failed: a healthy volume fails for good on a benign race |
| crates/mount-rs-blob-cache | `RepositoryFile.stream` | S | Concurrent reads can associate one stream position with another read's prefetch task. A seek could then cancel the wrong task or start duplicate work. |
| crates/mount-rs-blob-cache | flight `Entry.turn`, `PeerLink.dial` | D | Two misses on one block both go to peers and the backing store; two requests to one peer both dial |
| crates/mount-rs-blob-cache | `LocalCache.files` | A | Inserts hold it shared and an invalidation exclusively, so only invalidation waits. Without it an insert renames its file into place; an invalidation of that block finds nothing to remove and returns; the process dies before the insert indexes or removes the file: the next start adopts a cached copy of an invalidated block. A first version of this change had no gate and a review found exactly that; with the gate taken out of both invalidations, `an_invalidation_waits_for_an_insert_whose_file_is_not_yet_indexed` fails. Having the insert re-check an invalidation count after indexing closes the race in a running process but not the crash between rename and re-check, and a durable invalidation record would cost a synced write per invalidation |
| crates/mount-rs-block-cache | block cache `Index` turn | S | With a retried compare-and-swap, a losing insert has already published its block to the lock-free front: a block served from cache after its delete |
| crates/mount-rs-block-cache | cache `Fill.turn` | D | 21 concurrent misses on one block make 21 backing reads; a test asserts 1 |
| crates/mount-rs-block-cache | `Database.fills` | A | Compaction republishes locators from a snapshot. A concurrent inline reservation could evict a row while its locator is being copied back. |
| crates/mount-rs-block-cache | `HotCache.queue` | S | The queue reserves bytes before a promotion copies its payload. It skips pending copies during eviction and prevents double charging a record. A busy queue skips promotion. Copies and RAM hits run outside the lock. |
| crates/mount-rs-block-cache | `Reads.admission` | A | When no worker has a spare read slot, independent permit waits can strand earlier readers behind several batches while later callers use newly advertised slots. One small reader waits on the semaphore at a time. The next one checks the queue again. The turn ends before the read completes. |
| crates/mount-rs-block-cache | `Reads.pending` | S | Async readers skip a busy queue. Blocking workers drain and retire follower slots atomically. No file access or callbacks under the lock. |
| crates/mount-rs-block-cache | `Database.batch` | S | Readers and fills skip a busy group when sharing or publishing a weak permit. Worker admission, SQLite and channel operations run outside the lock. |
| crates/mount-rs-block-cache | `Descriptors.lru` | S | Two concurrent hits could reorder or evict the same retained descriptor and exceed the shared capacity. Open and read happen outside this section. |
| crates/mount-rs-block-cache | `Segments.writer` | S | An append and relocation must agree on record offsets and which segment owns a live record before removing the old file. Only blocking workers take this lock. |
| crates/mount-rs-block-cache | disk cache `io` | A | A fill reserves space; a delete removes the entry and syncs the directory; the fill's rename lands; the backing delete completes; a crash before the stale file is unlinked: restart re-indexes a cached copy of a deleted block |
| crates/mount-rs-block-cache | disk cache `Shared` turn | S | With a retried compare-and-swap, a losing reservation has already removed a key from the read index; the index and the entry table disagree and `make_room` panics |
| crates/mount-rs-cluster | coalesce `Entry.turn` | D | N requests on a cold route make N registry lookups |
| crates/mount-rs-cluster | `Slot.gate` | A | Two closes both pass the open check and both call `close()`. With a flag, close runs while a read is still inside the handle, and two cursor reads interleave on one cursor |
| crates/mount-rs-cluster | `path_operations` | A | A path call passes the closing check and is inside the driver; close finds no handles and returns; the server releases the volume lease while that call is still writing |
| crates/mount-rs-remote-client | `renew_lock` | A | Two renewals fetch tokens expiring at 100 and 200. The server applies them in one order and the client stores them in the other, so the client believes 200, stops renewing, and at 100 the server closes its handles |
| crates/mount-rs-remote-client | `WorkerInner.metadata` | A | A worker encoding a delta could use the previous base while a load changes the expected revision, or send a publication with a token superseded by an in-flight renewal. The turn spans the complete exchange and local update. |
| crates/mount-rs-service | `WorkerSession.state` | A | Two publications could append parts to the same transfer or release the writer before its receipt and committed revision are recorded. Immutable reads take a retention pin before leaving the turn. |
| crates/mount-rs-service | `Receipts.older` | R | A cancelled lookup or spill may still be running on a blocking thread when the next request enters. Serialize access to the session's temporary SQLite connection through transaction completion. |
| crates/mount-rs-service | `SessionAccess.drain` | A | Disconnect could finish the last sync and admit a new client while a write by the old client still awaits the provider. Closing seals admission and waits for every admitted request. |
| crates/mount-rs-service | `BranchService.writers` | A | Checkout, dispatcher registration and shutdown span awaits. A concurrent shutdown could miss a newly registered writer and leave its lease or journal attached. |
| crates/mount-rs-service | `type.ProvisionedViews` | A | Serializes checkout and publication of the session's pinned views across the repository await. Revision changes and session shutdown use the same lock to retire pins without racing publication. |
| crates/mount-rs-service | `PolicySlot.refresh` | A | Two requests both see the last fetch as a minute old and both fetch, breaking "at most one key fetch a minute" before authentication. With a compare-and-swap the loser cannot wait, so a valid token signed by the rotated key is rejected |
| crates/mount-rs-service | `SessionHandles.interrupted` | S | An aborted stream can lose a close after taking the handle out of its slot. Hold only while queuing or taking interrupted close futures. Teardown polls them outside the lock. |
| filesystems/mount-rs-branches | `Catalog.db` | R | One SQLite connection runs transactions on blocking workers. Interleaving two transactions could publish only part of a head change. |
| filesystems/mount-rs-branches | `Catalog.queues` (type `Queues`) | C | Two first landings on a target could each install a different queue. Weak entries keep the registry independent of branch lifetime. |
| filesystems/mount-rs-branches | per-target `Queue` | A | Landings on one target take turns through planning and publication. The blocking commit keeps its turn if the caller cancels. An advisory file lock coordinates other processes. |
| filesystems/mount-rs-branches | `BranchMetadata.cached` | S | Incremental page updates require a namespace and its exact base revision together. Mixing two loads could skip a changed page. |
| filesystems/mount-rs-branches | `PreviewBlocks.staged` | C | Concurrent inserts into a replay preview must reserve space and install a unique block ID in one step to stay within the staging limit. |
| filesystems/mount-rs-branches | `ViewHandle.in_flight` | A | Close waits for positional and cursor reads to finish before it releases the handle's revision pin. Positional reads may run together. |
| filesystems/mount-rs-branches | `ViewHandle.view` | S | A reader clones the retained view while close takes it once. Releasing the last reference can touch the catalog and happens outside the cell. |
| filesystems/mount-rs-branches | `ViewHandle.cursor` | A | Two unpositioned reads could fetch the same bytes and both advance the cursor. The read and the actual byte count must agree. |
| filesystems/mount-rs-chunked | `StateCell.mutex` | S | The handle-transition counter is read then added to. Two deciders both see it even and both add, leaving it even while both still decide; a lock-free open then takes a reference to an inode that unlink has just dropped (`ESTALE` on an open handle) |
| filesystems/mount-rs-chunked | `ChunkedInner.reuse_writes` | A | A scan waiting on the lifecycle gate would stall new reads for the entire upload and sync. First drain block writers alone so GETs can still read the published revision. The lifecycle gate then drains readers before any page changes hands. |
| filesystems/mount-rs-chunked | `ChunkedInner.reuse_worker` | A | A concurrent start can install a replacement while shutdown is joining the old worker. A cancelled join must leave its handle for the next closer. Close the slot before draining the lease. |
| filesystems/mount-rs-chunked | `gate` | A | A write and a mutation batch both snapshot revision r. The batch publishes r+1; the write publishes expecting r, is rejected, and fails the volume closed: a healthy single owner poisons itself. The test shows the mirror image, where the write publishes first and the mutation is the one rejected |
| filesystems/mount-rs-chunked | `static.TURNS` (type `Turns`) | C | Two coordinators could both miss a weak entry and install different gates for the same backing and inode. Lookup, pruning and insertion finish before waiting for a turn. |
| filesystems/mount-rs-chunked | `publication_turn` | D | Local batches would repeatedly prepare writes against the same namespace revision or inode version and discard the losing work. Renames, creates, truncations and whole-file retries take the same turn as a batch before refreshing the namespace. A namespace operation that waits 250 ms can attempt publication independently. Compare-and-swap still arbitrates publication across processes. |
| filesystems/mount-rs-chunked | `lease_gate` | A | A publisher takes the cached lease token; the heartbeat renews it; the publish goes out with the old token, is rejected, and fails the volume closed |
| filesystems/mount-rs-chunked | `lifecycle` | A | A write holds it shared while uploading blocks. Without the drain, shutdown releases the lease and returns; the write then fails after its blocks are stored (orphan blocks), and reads still call the block store after shutdown returned |
| filesystems/mount-rs-chunked | `ChunkedHandle.gate` | A | Two cursor reads both load position p and both store p+n (the same bytes twice). Two closes both pass the closed check and both release the reference: the inode is reaped under an open handle |
| filesystems/mount-rs-chunked | `StreamedWrites.active` | C | Uploads add extents to the map while reconciliation reads it. A read that interleaves with an insert misses blocks an unpublished upload has stored; reconciliation reclaims them and the upload's single publication then names missing blocks |
| filesystems/mount-rs-chunked | `StateCell.downloads` | C | A replacement removes the old layout from the live namespace. Reconciliation between two frames must still see the blocks of every open download. The map owns the layouts until close or drop and readers hold their own reference during I/O. |
| filesystems/mount-rs-host | `HostHandle.state` | A | Two cursor reads both read the position, read the same range and both store. The kernel cursor cannot stand in on Windows. A close by swap returns while a worker still holds the descriptor |
| filesystems/mount-rs-kv | `Interrupted.writes` | S | A cancelled rename must register both affected names together. Otherwise a later operation can miss a pending provider callback for one of them. |
| filesystems/mount-rs-kv | `Deferred.write` | A | Multiple waiters can try to finish the same interrupted provider operation. Only one may poll its future at a time. |
| filesystems/mount-rs-kv | `Deferred.draining` | A | A waiter could proceed while the recovery worker is still completing the interrupted write. Waiters share the completion barrier. |
| filesystems/mount-rs-kv | `OpenTable.gates` | A | A directory move can race publication of a new child under its old name. The gates cover lookup through publication and include ancestors. |
| filesystems/mount-rs-kv | each `OpenEntry.file` | S | Two cursor writes on one handle both load the position and both write at p. A copied snapshot would copy the whole file on every write. The same section joins a handle to the open file against the last close removing it, and clears the dirty mark with the copy it saves |
| filesystems/mount-rs-kv | each `OpenEntry.saving` | A | Two flushes of one file snapshot in order but reach the store out of order: the older save lands last and the file is marked clean. This was a bug; the gate is the fix |
| filesystems/mount-rs-memfs | `MemoryFs.inner` | S | Two cursor writes both load the position and write at p. Reserving the position first breaks short reads (the cursor ends past end of file and the next write leaves a hole). The node map and the quota counters also change in the same step |
| filesystems/mount-rs-memfs | `HandleState.version` | S | The handle holds one version of the bytes and metadata under the filesystem lock. Close releases that version even when the caller keeps a reference to the closed handle. |
| filesystems/mount-rs-memfs | `CopyWait.gate` | A | A reader can still be copying a page when a writer retires the published source. The source holds the exclusive admission until the last copy finishes. A writer waits outside the filesystem state guard and rechecks the inode before changing the bytes. |
| filesystems/mount-rs-memfs | `ReadHistory.idle_gate` | S | One spare drain gate can be reused after the source and every waiter release it. The state guard protects the spare, and the uniqueness check prevents a writer for another inode from borrowing a gate that still has waiters. |
| filesystems/mount-rs-persist | `SaveGate.lock` | A | Save 1 snapshots; save 2 snapshots a superset and writes; save 1's write lands last: an acknowledged write is gone after restart. A versioned store turns that into a conflict error on a write that already succeeded in memory |
| filesystems/mount-rs-versioned | `ViewLifetime.state` | A | Two begins both copy the pin and both renew it. The first rotates the pin; the second fails its exact-expiry check and closes a healthy view |
| filesystems/mount-rs-versioned | `HistoricalFileHandle.admission` | A | Two closes both see "open" and both release: the view pin is released under another open handle. A flag cannot stand in, because a close that fails at the provider leaves the handle open and a second closer must wait to learn which. Reads hold it shared, so a close does not return while a read is still running. The view's own operation count, not this, is what keeps the pin under a read |
| providers/mount-rs-journal | `SHARED` | D | Simultaneous first opens could each start their own pool, multiplying the configured thread and byte budgets. Hold one turn through creation, then retain a weak pointer so the last drive can release the pool. |
| providers/mount-rs-journal | `Writer.pending` | S | A worker sees an empty queue while a submitter sees an active worker. Both leave and the put never runs. Claim the append turn and update the queue together, then release the cell before disk I/O. |
| providers/mount-rs-journal | `Tracker.state` | S | A scan could return a range to the free list while a cancelled put is still writing it. Check for an active writer and replace the free ranges and valid block set together. |
| providers/mount-rs-journal | `JournalMetadata.inner` and its weak handle `Reclaimer.0` | A | A cancelled publication may still be syncing on a worker. Starting another commit or scanning an old revision could lose a change or recycle a live page. The worker owns the turn until completion and a busy scan skips that pass. |
| providers/mount-rs-object-store-blocks | cache `ObjectStoreBlockCache.state` | S | The section publishes to and retracts from the lock-free front. With compare-and-swap, A inserts X; B removes X and retracts nothing; A then publishes X: X is in the front but not the index and is served for ever |
| providers/mount-rs-packed-blocks | `Inner.writer` | A | A concurrent seal could clear a block added during upload. One writer owns the batch until publication or failure. |
| providers/mount-rs-packed-blocks | `Inner.pending` | S | A block, its position and the byte count must enter and leave the staging map together. A reader pins the bytes before the pack drains. |
| providers/mount-rs-packed-blocks | `Inner.cached` | S | A conditional read must use a catalog and a validator from the same root. Cloning or replacing the snapshot keeps them together. |
| providers/mount-rs-slatedb | `SlateDbMetadataStore.state` | A | Held across the persisted write. A publish starts writing {rev 6, fence 3}; the lease expires and an acquire writes {rev 5, fence 4}; the publish lands second. Disk says fence 3, and after reopen fence 4 is issued twice. In the test the same overlap shows as the publish's acknowledged revision being overwritten |
| providers/mount-rs-sqlite | `Lane.queue` and `Ready.queue` share one cell per pooled connection | S | A worker sees no waiting job. A submitter sees no idle connection and queues a job. The worker returns the connection to idle. The queued job can now wait forever. Taking or returning the connection and checking the queue must happen together. Workers release the cell before any database work or wake-up. |
| providers/mount-rs-writeback | `Journal.connection` | R | Acknowledgements and recovery use the same SQLite connection. A concurrent receipt cannot join another worker's transaction. |
| providers/mount-rs-writeback | `Queue.namespace_gate` | A | A namespace edit or maintenance barrier must finish before another publishes. A blocking journal operation keeps this turn if its caller goes away. |
| providers/mount-rs-writeback | `Queue.admission` | A | Two admissions could consume the same remaining budget or enqueue journal records out of order. Maintenance also waits for accepted blocks to become visible. |
| providers/mount-rs-writeback | `Queue.state` | S | Claims, retries and receipts update the dirty map, ordered sequence and byte charges together. Otherwise a sync could report success while an older block remains dirty. |
| providers/mount-rs-writeback | `Queue.next_upload` | S | Concurrent workers must reserve disjoint intervals in the shared upload budget. Each sleeps after releasing the cell. |
| transports/mount-rs-9p | `ConnectionRegistry.interrupted` | S | Concurrent connection teardown and recovery must agree on which interrupted sessions still need destruction. The registry keeps each connection available until recovery finishes. |
| transports/mount-rs-9p | `MountState.release` | A | The monitor is inside `server.close`, awaiting client closes with the socket file still present; an unmount sees its own `server.close` return at once (the server is already marked closed) and removes the directory before the socket file is gone: `ENOTEMPTY`, and unmount reports failure for a mount that is gone. A failed release must also be retryable, so a write-once flag does not fit |
| transports/mount-rs-9p | `P9Server.adoption` | A | Held across the `mount` subprocess. Two mounts on one shared server both snapshot the client set and both run `mount`; each adopts the first connection not in its snapshot, so both adopt the same one. One mount then watches the other's kernel connection (its `active()`, `wait_closed` and monitor answer for the wrong mount) and one kernel connection has no monitor at all. A connection carries nothing that names its mount, so there is no cheaper way to pair them |
| transports/mount-rs-9p | `SessionInner.state` | S | Two opens of one fid both pass the "not open" check and both open a backend handle; the first is never closed. A copied snapshot copies an unbounded fid table per walk step |
| transports/mount-rs-9p | `path_lock` | A | A walk reads fid path `/a` and stats `/a/x`; a rename moves `/a` to `/b` and rewrites fid paths; the walk then stores `/a/x`: a fid naming a path that no longer exists |
| transports/mount-rs-http | `WRITE_LOCKS` lookup in `WriteBucket` | S | Concurrent arrivals for one drive and path must find the same gate. Each bucket holds weak references and releases its turn before any I/O. |
| transports/mount-rs-http | `WriteTarget.gate` | A | A fair semaphore reserves all four permits for the final precondition check, publication and any ETag lookup. Without exclusivity, `concurrent_writes_conditioned_on_one_tag_have_one_winner` saw 11 winners in one run and 2 in another. Only buffered, unconditional replacements that return their own committed tag on a driver allowing overlap can take one permit. A later lookup could return another writer’s tag. |
| transports/mount-rs-nfs | `writer_timing::Gate` | A | Test-only alias for the striped path gate. The timing test holds readers on the same gate as the writer so it can observe actual queueing. |
| transports/mount-rs-nfs | `FileHandleTable.state` | S | One call inserts handle N unpinned; another call's limit check evicts N; the first then pins a missing entry: `ESTALE` on a file just looked up. That defeats split atomics, not one atomically published table, which was built and measured slower: see below |
| transports/mount-rs-nfs | NFSv4 `state` (`Nfs4Session`, `InFlightSlot`) | S | Two retransmissions of one (session, slot, sequence) both see nothing in flight and both run a non-idempotent operation. Two LOCK owners both find no conflict and both insert overlapping exclusive ranges |
| transports/mount-rs-nfs | `listen_lock` | A | Two closes: the second finds the accept task already taken, skips the connection drain and destroys the session, closing retained descriptors while the first close is still draining connections whose READ and WRITE hold no path lock. Two listens both read the address and both bind: `EADDRINUSE` on a fixed port, two listeners on port 0. Taken once per listen and once per close |
| transports/mount-rs-nfs | native `unmount_lock` | A | A forced unmount is in progress; a graceful one finishes and marks the mount gone; the forced one marks it mounted again: a retry runs `umount` on whatever now sits at that mount point |
| transports/mount-rs-nfs | `path_lock` (`SharedNfsState`, `Nfs3Session`, `Nfs4Session`) | A | LOOKUP stats P; REMOVE unlinks P; LOOKUP binds a handle to P. The next CREATE at P reuses the id, so the old handle addresses a different file |
| transports/mount-rs-nfs | `RetainedHandles.openers` | A | A cold open can finish after shutdown starts. The opener enters before checking the destroyed flag and stays until it registers the descriptor or a provisional close. Teardown drains these opens before collecting descriptors to close. |
| transports/mount-rs-nfs | `RetainedHandles.readers` | A | Closing a descriptor during a read or stat can invalidate that operation. Published registry versions share one admission and asynchronous users hold their own. Teardown seals the registry and waits for the last user before closing, or returns an incomplete result for retry. |
| transports/mount-rs-s3 | per-key conditional-put gate (`ConditionalPutEntry`) | A | The final condition check and publication share a turn with every writer to that path. A plain PUT, copy, delete or multipart completion could otherwise invalidate the precondition. |
| transports/mount-rs-s3 | `ConditionalPutLockRegistry.locks` | S | Register, count users and remove an idle gate under a short turn on one of 64 maps. Two arrivals must get the same gate. No map turn overlaps the await for that gate or a disk operation. |
| transports/mount-rs-s3 | `StagingSlots` | S, A | A short map lookup chooses one turn per driver. That turn makes concurrent uploaders join the same byte budget, even when the first upload needs to measure staging on disk. No turn is held to receive a body. |
| transports/mount-rs-s3 | `S3Server.drain` | A | A second close could remove multipart files while the first caller was still waiting for requests. The server retains the join handle until the task completes. |
| transports/mount-rs-webdav | `lifecycle` | A | The server can restart. A listen passes its checks and awaits bind; a close finds nothing and returns Ok; the listen stores its task: close returned Ok and the server is accepting |
| vendor/tunnel-transport | `DialEntry` in `DialLocks` | A | Callers that miss the pool together would each dial and spend a connection permit. One caller takes the turn for that destination. The directory stores weak references so a cancelled dial cannot remove a turn that another caller still needs. |
| vendor/quinn-proto | `TokenMemoryCache` | S | A map with its order list. Two lock-free versions were built and measured slower: see below |
| vendor/quinn-proto | `BloomTokenLog`, `QlogStream` | S, R | Not compiled in this workspace (their features are off). A filter turnover racing an insert accepts a replayed token; the qlog writer is used through `&mut` |

**Checked by experiment.** Each row above was first argued from the code.
Each lock below was then neutralised in a throwaway edit (the acquisition
made a no-op, or the guard dropped at once), the named test was seen to
fail, and the code was restored. "New" tests were written for this; the
others already existed. A stress test races threads because the guarded
step has nowhere to park a caller.

| Lock | Test | Seen without the lock |
|------|------|-----------------------|
| RAM cache `Fill.turn` | `concurrent_misses_share_fill_and_cancelled_leader_releases_waiters` | Every waiter went to the backing store |
| RAM block cache index turn | `fills_and_puts_racing_deletes_never_leave_a_deleted_block_cached` (stress) | A block cached after its delete returned |
| chunked `StateCell.mutex` | `lock_free_opens_and_closes_stay_consistent_with_unlinks` (stress) | `ESTALE` reading an open handle |
| chunked `gate` | new `a_handle_write_cannot_publish_between_a_mutations_snapshot_and_its_publication` | Metadata revision conflict |
| chunked `lease_gate` | `heartbeat_renewal_cannot_replace_the_lease_during_publication` | The heartbeat ran during a publication |
| chunked `lifecycle` | new `shutdown_waits_for_a_write_that_is_uploading_blocks` | Shutdown returned during the upload |
| chunked `ChunkedHandle.gate` | new `cursor_reads_on_one_handle_take_turns`, new `two_closes_of_one_handle_release_one_reference` (stress) | Two reads returned one range; two closes released another handle's reference |
| `DiskCachedBlockStore.io` | `delete_waits_for_a_read_in_flight_so_its_fill_cannot_outlive_the_delete` | A cached copy of a deleted block left on disk |
| disk cache index turn | `concurrent_read_fill_clear_and_delete_preserve_bytes_and_bounds` (stress) | Size bound exceeded; aborts |
| host `HostHandle.state` | new `concurrent_cursor_reads_on_one_handle_each_get_their_own_range` (stress), new `close_waits_for_a_read_that_holds_the_descriptor` | Two reads returned one range; with close not waiting for the handle, close returned while a read held the descriptor |
| blob cache flight `Entry.turn` | `hundred_simultaneous_cold_reads_coalesce_to_one_backing_get` | 64 fetches instead of 1 |
| blob cache `PeerLink.dial` | `concurrent_requests_dial_a_peer_once_and_replace_a_closed_connection_once` | 64 dials instead of 1 |
| blob cache `LocalCache.files` | `an_invalidation_waits_for_an_insert_whose_file_is_not_yet_indexed` | Invalidation returned with the file on disk |
| cluster coalesce `Entry.turn` | new `concurrent_requests_on_a_cold_route_make_one_registry_lookup` (needs `--features http3`; CI runs it in the `cluster-http3` job) | 8 registry lookups instead of 1 |
| cluster `Slot.gate` | new `a_second_close_waits_for_the_first_and_the_handle_is_closed_once`, `close_waits_for_a_read_that_is_inside_the_handle`, `cursor_reads_enter_the_handle_one_at_a_time` | Handle closed twice; closed under a read; two cursor reads inside together |
| cluster `path_operations` | `close_waits_for_admitted_path_operation` | Close finished under a path operation |
| remote client `renew_lock` | new `a_renewal_waits_for_the_one_in_flight_and_agrees_with_the_server` | Client scheduled renewal by a token the server had replaced |
| service `PolicySlot.refresh` | new `two_requests_for_a_policy_with_no_keys_share_one_fetch`, `two_requests_refused_by_stale_keys_share_one_fetch_and_both_get_the_new_keys` | Two fetches; the request that did not fetch kept stale keys |
| kv `OpenEntry.file` | new `cursor_writes_racing_on_one_handle_each_land_at_their_own_offset` (stress), `an_open_never_lands_on_a_buffer_the_last_close_dropped` (stress) | Lost cursor writes; a second buffer for one file |
| kv `OpenEntry.saving` | `overlapping_flushes_of_one_file_reach_the_store_in_order` | Older bytes stored last |
| kv re-check that the handle is still open | new `a_write_overtaken_by_the_whole_close_is_refused_not_lost` and two like it for truncate and read | A write acknowledged after close returned, missing from the store |
| memfs `MemoryFs.inner` | new `cursor_writes_racing_on_one_handle_each_land_at_their_own_offset` (stress) | Lost cursor writes |
| persist `SaveGate` | new `a_newer_save_waits_for_the_older_one_in_flight` | The newer save finished first |
| versioned `ViewLifetime.state` | new `a_second_operation_waits_for_the_first_ones_pin_renewal` | The first operation lost its pin |
| versioned `HistoricalFileHandle.admission` | new `a_second_close_of_one_handle_does_not_release_another_handles_pin`, `positional_reads_overlap_without_releasing_close_or_cursor_admission` | Pin released under an open handle; close returned during reads |
| object-store blocks `ObjectStoreBlockCache.state` | new `racing_inserts_and_removes_leave_the_front_agreeing_with_the_index` (stress) | A block served from a payload the index had replaced |
| slatedb `SlateDbMetadataStore.state` | new `an_acquire_waits_for_a_publish_whose_write_is_in_flight` | The acknowledged revision was overwritten |
| sqlite-vfs `StorageVolume.state` | new `a_delete_waits_for_a_commit_that_is_publishing` | The commit was refused as busy |
| NFS `unmount_lock` | new `a_second_unmount_waits_for_one_in_its_force_ladder` | An unmount reported success with the mount still marked mounted |
| NFS `listen_lock` | new `concurrent_listens_from_real_threads_bind_one_listener` (stress), `a_second_close_waits_for_the_first_to_drain_its_connections` | Four listeners bound; session destroyed during a drain |
| NFS path locks (v3, v4, shared) | new `v3_remove_waits_for_a_v3_lookup_between_stat_and_bind` and three like it for the other pairings | A handle still bound to the removed name |
| NFS `Nfs4Session.state` | new `concurrent_retransmissions_of_one_slot_sequence_run_the_request_once` (stress), `concurrent_conflicting_locks_from_two_owners_grant_exactly_one` (stress) | A request run twice; one exclusive range granted to two owners. With `InFlightSlot`'s drop not taking the lock, `session_slot_sequence_wraps_to_zero`, `concurrent_retransmissions_of_one_slot_sequence_run_the_request_once` and `compound_opens_keep_files_with_equal_low_fileid_bits` fail: the slot is never released |
| 9P `MountState.release` | new `a_second_release_waits_for_the_one_closing_the_server` | The second release failed on a directory not yet emptied |
| 9P `P9Server.adoption` | new `native_linux_concurrent_mounts_on_one_server_adopt_distinct_connections` (Linux native job only) | Two mounts adopted one kernel connection |
| 9P `SessionInner.state` | new `concurrent_set_open_admits_one_caller_per_fid` (stress) | A fid opened by two callers |
| 9P `path_lock` | new `rename_waits_for_a_walk_under_the_renamed_directory`, `remove_waits_for_a_rename_of_its_parent_and_removes_the_new_path` | A fid naming a path the rename removed |
| S3 conditional-put gate | `conditional_puts_serialize_compare_and_swap_checks` | A second precondition saw the old ETag |
| WebDAV `lifecycle` | new `close_waits_for_a_listen_that_has_not_stored_its_task` (skips where `localhost.` does not resolve) | Close returned with the server still accepting |
| napi `HandleState.close_gate` | `js-driver.mjs` ("second close must wait for the first"; needs the built addon and `MOUNTX_SOURCE`) | The second close ran while the first was still in JavaScript |
| napi `native_delegation_mounts` | new delegated FUSE mount race in `chunked.mjs` (Linux, `MOUNT_RS_NAPI_NATIVE_MOUNT=1`) | With the gate released while the mount is created, a check-in landed in between and the mount stayed up over a checked-in directory (5 of 5 runs) |
| quinn `BloomTokenLog` | new `concurrent_uses_of_one_token_accept_it_once` (needs the `bloom` feature; run from a standalone copy, see below) | The process aborted (SIGTRAP) in the token set |
| quinn `QlogStream` | new `concurrent_events_reach_the_trace_whole` (needs the `qlog` feature; standalone copy) | About 130 of 8,001 records lost or interleaved |
| tunnel dial gate | `concurrent_cold_checkouts_share_one_connection_and_close_removes_the_slot` | Every caller dialled and the pool ran out of permits, so inserting by compare-and-swap would not be enough |

The quinn tests run from a copy of `vendor/quinn-proto` made its own
workspace (append `[workspace]` to its `Cargo.toml`, copy in the root
`Cargo.lock`), with `cargo test --release --features qlog --lib`. Nothing
in this workspace enables `bloom` or `qlog`, so CI does not build either
lock.

**Kept because the replacement measured slower.** For each of these the
removal was built, tested and benchmarked against the lock, then reverted.
The benchmark is in the tree as an ignored test.

The rule: a replacement goes in if one caller is no slower than run-to-run
noise, or if one caller loses under 100 ns an operation and eight callers
gain. Both locks below fail it on both counts: one caller loses more than
100 ns and eight callers are slower too. The rule was set aside once, for
the NFS directory listing cache in the table of removed locks: one caller
loses 0.4 to 0.5 microseconds on a store, over the allowance, but eight
callers read 13 to 19 times faster, so the lock was removed and the cost is
recorded there. No lock is kept whose replacement won for eight callers.

| Lock | Replacement built | Measured | Benchmark |
|------|-------------------|----------|-----------|
| NFS `FileHandleTable.state` | One atomically published table of persistent maps, with a use stamp per entry and eviction inside the compare-and-swap loop | One caller doing bind-and-pin, decode, unpin on 4,096 handles: 0.73 to 0.93 microseconds under the lock, 2.5 to 3.3 without, since the pin and its release each copy a map path and publish a version. Binding a new name at the handle limit: about 1 microsecond against 70 to 76, since choosing the victim reads every stamp. Eight callers on the hot path measured 3 to 6 times faster without the lock in one session and a third slower in a repeat (102 to 109 microseconds against 75 to 76), so no gain for many callers is claimed. The one-caller loss is about 2 microseconds, far over the 100 nanosecond allowance | `handles::tests::bench_handle_table` |
| quinn `TokenMemoryCache` | Hashed buckets replaced by compare-and-swap, with `arc-swap` and with epoch reclamation | Repeated with nine rounds of each. The better of the two, epoch reclamation, against the lock: an evicting insert by one caller takes 371 to 375 ns against 128 to 169, a loss of over 200 ns where 100 is allowed; eight callers do 0.85 to 0.88 million evicting inserts a second against 2.7 to 3.1 million, and 6.4 to 6.7 million plain inserts against 7.3 to 11 million. Only a lookup is level (one caller) or about level (eight). The `arc-swap` version is slower than that on every operation. So the replacement loses for one caller and for eight | `token_memory_cache::tests::token_cache_bench` |

One cost showed up in every replacement that publishes with `arc-swap` on a
write path: a store takes about 50 nanoseconds for each thread in the
process that has used `arc-swap` (88 ns alone, about 500 ns with eight
other threads, 1.7 microseconds with 32), while a load stays near 10 ns.
An atomic snapshot is therefore a good trade where reads dominate and a
poor one where the lock's whole section is shorter than one publish.

The first round of this work kept eleven locks on an estimate that an
owner task or a snapshot would be slower. Measured, eight of them were not:
they are in the removed table above. The estimate was wrong most often
where the lock was held across slow work, because the replacement also
batches or stops callers queueing.

The Node open-handle callback list and retired SQLite VFS list are
push-only. They hold a small entry per handle or registration until
the driver or process ends. The S3 server releases each connection's
waiter with its socket.

**Behaviour that changed with the removals:**

- Chunked block cache: a delete no longer waits for in-flight reads and
  puts. A read racing a delete can return "not found" where it used to
  finish first. A block is never served from cache after its delete
  returns.
- Service session handles: ids are no longer consecutive, and at most
  1,024 are open per session, as before.
- 9P: clearing the in-flight table (on version negotiation, reset or
  destroy) visits the slots one by one, not in one step.
- WebDAV: the "lock table poisoned" error is gone. With a clock that runs
  backwards an expired lock can reappear until the next write.
- Node 9P server: while a close is running the getters still report the
  server.
- SQLite block store: a put that finds fewer puts queued than the last
  commit carried waits up to 250 microseconds on the owner thread for more
  to arrive. A read can overtake a put that has not been acknowledged.
- Fault injector: a trace read while outcomes are being recorded can show
  an outcome as pending or final.

**Bugs found under the old locks and fixed**, each with a test that failed
before:

- kv: an open racing the last close could land on a buffer the close had
  dropped; the next open built a second buffer and a write was lost.
- kv: two flushes of one file could reach the store out of order.
- HTTP: with port 0, two racing listens could report the dropped
  listener's port.
- 9P: an invalid lock type was accepted.
- Node 9P: a second listen on port 0 could bind a second server and
  replace the first.
- Node: overlapping calls from JavaScript did not run in call order. Four
  overlapping `next()` calls damaged an S3 body in 3 of 3 runs, and a
  LOOKUP issued after the MKDIR of the same name ran first in 45 of 3,000
  pairs. Calls now run strictly in call order.
- kv: an open could keep contents it read from the store before another
  buffer for the same path was saved, and then save over the newer write.
- kv: a close could drop a buffer while a later save of it was still in
  flight, so the next open read the store too early.
- PGlite: a durable publish deadlocked on its own flush.

Later regression tests also cover a path truncate overtaken by a
complete open, write and close in the key-value driver. Path truncation
now joins the current buffer. A cancelled flush restores the dirty
mark. The persisted filesystem reports an interrupted save until a
confirmed snapshot covers the request. Both WebDAV and S3 retain
their listener task across cancelled closes. The S3 gateway now
coordinates unconditional writes with conditional publication.

FSKit still sets its shutting-down flag only after `shutdown()`
returns. A blob-cache flush can still re-cache a block deleted
during the flush, leaving a stale presence indication.

**Sections that were too long for a spinning lock** are now `ParkCell`:
the same exclusion, with waiters parked in arrival order.

| Where | What is held |
|-------|--------------|
| Blob cache local store | An eviction scan over every entry |
| Memory filesystem state | Serialising the whole filesystem for a snapshot |
| Key-value state and open files | Whole-file copies |
| NFS handle table and directory snapshots | `forget` and `remap` full scans, and a deep copy for READDIR |
| NFSv4 state, NFS retained handles | Scans of every client, open and lock; spawning in a loop |
| 9P session state | A scan of every known path per walk step |
| Chunked state cell | Was also scanning the whole namespace in `reconcile_blocks` and folding over every orphan on each lock and unlock; the scan now runs outside the cell and the fold is a running count |
| SQLite VFS WAL region, Node path lock | Lock-range checks; waiter lists |

The host disk cache turn no longer unlinks files or syncs the directory
inside the turn: it forgets the keys, and the worker that holds `io`
unlinks and syncs afterwards.

The authenticator's policy cache was a `TurnLock` held across an OIDC key
fetch, so every request queued behind one slow issuer. Keys are now an
atomic snapshot per policy. A request whose keys are cached never waits; a
request that needs a fetch waits only for its own policy's.
