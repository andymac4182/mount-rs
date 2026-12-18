# Running PRISM on mount-rs

[PRISM](https://github.com/facebookresearch/prism) times operations on a mounted
filesystem. Use it to measure workspace creation, coding steps, tool calls
and coordination between processes. The [research paper](https://arxiv.org/abs/2607.21746)
explains why the filesystem calls in an application matter alongside bandwidth.

For 1,000 independent drives, use the
[HTTP benchmark](request-performance.md). Each of those clients has a private
drive, credential and storage directory. PRISM's private workspaces in the
runs below are directories on one shared mount. A step can make thousands
of filesystem calls. Count it once and keep its rate separate from HTTP
requests/s, FUSE requests/s and physical disk IOPS.

Choose a workload by the question you need to answer.

| Question | Start here |
| --- | --- |
| How many agents can share a workspace volume? | [Coding steps and tool calls](#measuring-work-on-a-mount) |
| How long does a checkout or status take? | [Git worktrees and status](#checking-git-worktrees-and-status) |
| Are database writers waiting on each other? | [SQLite and WAL](#sqlite-databases-stored-on-a-mount) |
| Where does the delay come from at 32 writers? | [Open files](#writing-through-open-files) and [atomic replacement](#locating-the-delay-with-32-writers) |
| Did a new build help? | [Compare matched reports](#compare-two-release-builds) and [measure allocation costs](#repeating-the-allocation-checks) |

## Quick start on Linux

Use a Linux host or guest with Python 3.10 or newer, Git, a working Rust
toolchain, access to `/dev/fuse` and `fusermount3`. Run as a regular user
from the mount-rs checkout. Use a private local filesystem with enough space
for the source tree, all workspaces, metadata, old file versions and the
PRISM output. The upstream runner reads Linux `/proc/self/mountinfo`, even
for a one-process run. A macOS checkout alone cannot run this test.

```sh
set -eu
lab=$(mktemp -d)
git clone https://github.com/facebookresearch/prism.git "$lab/prism"
git -C "$lab/prism" checkout --detach 1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a
python3 -m venv "$lab/venv"
py="$lab/venv/bin/python"
"$py" -m pip install "$lab/prism"
"$py" -m prism_bench --version

./scripts/cargo-shared build --locked --release -p mount-rs-cli
build=$(./scripts/cargo-shared metadata --format-version 1 --no-deps --locked |
    "$py" -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
binary="$build/release/mount-rs"
"$binary" --probe
"$py" scripts/bench-prism.py --binary "$binary" --out "$lab/smoke"
cat "$lab/smoke/phases.csv"
```

The [launcher](../scripts/bench-prism.py) starts a fresh mount-rs process per
trial and checks that PRISM actually saw FUSE. The smoke run copies and scans
32 files, then performs four synthetic coding steps on each target. Its
purpose is to verify the path to storage. Use a longer run for comparisons.
The smoke test runs on the local filesystem and journal by default. Add `--drivers local memory host sqlite journal`
to exercise every supported launcher configuration.

Each output directory must be new. It holds the binary digest, per-run
configuration and logs, the original PRISM records and a summary CSV.
Keep the raw records private. They can contain hostnames, mount options
and paths. Temporary stores live under the output directory by default.
Use `--scratch` to place them on another local filesystem with space. A
failed run makes the launcher exit nonzero. Review the log before using
any other rows. Never assume a missing run completed with zero latency.

## Measuring work on a mount

For a comparison, first install the fio benchmark and GNU dd. On each
target [cross-check PRISM against fio and dd](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/docs/guides.md#cross-check-a-target-against-fio-and-dd)
using a fresh output directory.

```sh
"$py" scripts/bench-prism.py --profile selfcheck --binary "$binary" \
    --drivers local memory journal --out "$lab/preflight"
cat "$lab/preflight/selfcheck.csv"
```

This is a substantial workload. Each of 12 rounds writes and reads
three files using direct I/O in 1 MiB requests. Each file uses an eighth
of the free space the mount reports, capped at 1 GiB. Check actual RAM
and disk capacity too. For example, a driver reporting 4 GiB free gets
three 512 MiB files per round. Allow for copies, metadata and retained
blocks. Run a single driver at a time with `--drivers NAME` if necessary.
The launcher exits nonzero if either direction fails or the target is
unsupported. When upstream returns exit 5, `selfcheck.csv` keeps both rows,
including the read or write that passed. `selfcheck_exit` is 5 on **both**
rows. Check the per-operation verdict, the interval for the PRISM/fio
ratio (`ratio_low` and `ratio_high`) and the writeback error count. A row
marked `inconclusive` can indicate wide variation even on local disk.
Inspect `stdout.log` for samples in execution order and `stderr.log` for
setup and teardown problems. A missing row is never a pass.

Use both directions with exit 0 before comparing rates on that target.
Passing covers this sequential I/O pattern alone. GNU dd reads and writes
zero-filled data in this check. A backend that represents zeros as sparse
ranges may do less storage work than with the other tools.

The [upstream agents-per-node plan](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/examples/plans/agents-per-node.yaml)
calls for a calibration on local disk. Set the per-agent iteration limit
to at least 1.5 times the single-agent local steps/s times the planned
duration in seconds, rounded up. Use the same limit on each target.
If a timed steady phase has a nonzero `exhausted_ranks`, increase the
limit and re-run the group. A larger limit needs more memory for plans.

```sh
"$py" scripts/bench-prism.py --drivers local --profile session \
    --agents 1 --seconds 10 --iterations 60000 --out "$lab/calibrate"
steps=$("$py" - "$lab/calibrate/phases.csv" <<'PY'
import csv, math, sys
with open(sys.argv[1]) as f:
    steady, = (r for r in csv.DictReader(f) if r["phase"] == "steady")
if int(steady["exhausted_ranks"] or 0):
    sys.exit("Increase calibration iterations and retry in a new output directory")
print(max(30000, math.ceil(1.5 * float(steady["ops_per_s"]) * 60)))
PY
)
"$py" scripts/bench-prism.py --binary "$binary" --out "$lab/session" \
    --drivers local memory journal --profile session --agents 1 8 32 \
    --seconds 60 --iterations "$steps" --repeat 3
"$py" scripts/bench-prism.py --binary "$binary" --out "$lab/tools" \
    --native-plan --drivers local memory journal --profile tools --agents 1 8 \
    --seconds 180 --repeat 3
"$py" scripts/bench-prism.py --binary "$binary" --out "$lab/checks" \
    --drivers local memory journal --profile checks --repeat 3
```

Use `--agents` for session and tools, and `--ranks` for SQLite and Git.
Only session accepts `--iterations`. The `--seconds` option sets the timed
phase for session, tools and SQLite. Other profiles use fixed amounts
of work and reject these controls.

Start with `--agents 1` to size each run. At 32 agents the session job
creates 32,000 workspace files plus the seed tree on a single mount. Journal
metadata can outgrow the compact format and switch to ordinary checkpoints.
Time setup and teardown as well as the measured phases before choosing
`--timeout` (seconds per process). For interactive tools use 180 seconds to
collect enough samples for p99. Run a separate experiment with
`--think-scale 0` to test back-to-back tool calls.

To reproduce the one-rank case of upstream's
[Git clone plan](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/examples/plans/git-clone.yaml),
start with local disk and the memory driver. Check memory and time for
untimed setup and teardown before adding backends.

```sh
"$py" scripts/bench-prism.py --binary "$binary" --out "$lab/clone" \
    --profile git --drivers local memory --repeat 3
```

PRISM runs five clones per trial from a seeded 10,000-file, 64 MiB
repository. They use `--no-hardlinks`. The plan requests a cold client
page cache. A backend's own caches can still be warm. The seed is random
binary data, so the Git pack can be larger than a source tree's pack.
The upstream plan also includes 8 and 64 ranks on shared storage.

By default the order rotates across repetitions. `local` runs on the scratch filesystem
directly. `memory` includes the kernel, FUSE and the mount-rs memory driver
and loses state on exit. `journal` uses a [private local journal](local-journal.md)
with paired checkpoints, page reuse starting at 64 MiB, 64 KiB chunks and
a block cache bounded by 1 MiB and 16 entries. `sqlite` and `host` select
the corresponding mount-rs drivers. All FUSE runs use normal client
caching. Mount startup and shutdown are outside PRISM's timers.

| Profile | Work per rank | What to compare |
| --- | --- | --- |
| selfcheck | 12 rounds of direct reads and writes by PRISM, fio and dd | Read and write verdicts and relative differences from fio |
| [session](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/docs/agent.session.md) | One rank starts private workspaces on a 1,000-file, 16 MiB tree. Each step looks up the tree, reads 20 files, replaces two via rename and appends 256 bytes. No think time or peer reads. | Slowest startup, aggregate steady steps/s, p50 and p99 per step |
| [tools](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/docs/agent.tools.md) | Agents clone a seeded `repo-small@1` repository. Each turn runs a real program from `bash-only@1` with `public-openhands@1` pauses scaled by 0.1. | Slowest clone and p50 and p99 per turn. Rates include think time. Turn latency excludes it. |
| sqlite | One SQLite writer per rank using private databases or one database shared on a host | Committed transactions/s, p99 per transaction, read progress, retries and integrity |
| git | Five cold clones of a 10,000-file repository by default. Also supports status and worktree checkouts. | Median command time per trial |
| metadata | Separate create, stat, rename and delete scenarios with 1,000 names each | Operations/s and p99 for each call type |
| pages | List 256 names repeatedly and read 128 separate 1 MiB files once | Scans/s, whole-file reads/s and p99 |
| replace | One writer replaces a 4 KiB file 500 times while three readers verify it | Whole versions, no missing names or stale handles |
| checks | Two local ranks test replacement, close-to-open visibility, task ownership, atomic append and fcntl locks | Verified outcomes and violations. A lost claim can return ENOENT. |

Use the [timing protocol](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/docs/timing-protocol.md)
when interpreting a phase. Keep timing quality with the measurements. A
blank percentile means too few samples. PRISM does setup, verification
and teardown outside measured phases. In the session profile a step
includes closing writes. The default PRISM close policy does not add
an explicit fsync to each operation. Different storage drivers can do
different work at that boundary.

### Checking Git worktrees and status

Use [PRISM's Git workflow](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/docs/workflow.git_clone.md)
to separate a checkout from a status scan. These examples keep the
seed and tree size the same and generate an upstream report per mode.
Use a new output directory for each run.

```sh
for mode in clone worktree
do
    "$py" scripts/bench-prism.py --binary "$binary" --out "$lab/git-$mode" \
        --native-plan --profile git --drivers local memory journal --ranks 1 \
        --git-mode "$mode" --git-files 1000 --git-bytes 16777216 \
        --git-cache cold --git-events 5 --repeat 3
done
for index in fresh stale
do
    "$py" scripts/bench-prism.py --binary "$binary" --out "$lab/status-$index" \
        --native-plan --profile git --drivers local memory journal --ranks 1 \
        --git-mode status --git-index "$index" --git-files 1000 \
        --git-bytes 16777216 --git-cache cold --git-events 5 --repeat 3
done
```

* `clone` copies the Git objects and checks out the files.
* `worktree` checks out files from a shared object store. PRISM adds
  the empty worktrees in setup. Its timer covers `git reset --hard`.
* `status` runs `git status --porcelain` on an existing checkout. With
  a fresh index Git can match files using metadata. With a stale index
  Git must read the contents. PRISM checks the initial index state,
  disables optional index writes, requires clean output and verifies
  the worktree afterward.

One operation is one full Git command. Use the median command time
(`p50_ns`) for the relevant phase. Five commands per process are too
few for p99 at one rank. A status operation reports zero payload bytes
even when Git rereads files. For those reads, inspect the Git processes'
`child.io` fields in the raw phase. The launcher checks the command
count, bytes and child exits and records the tree size in `phases.csv`.

For more concurrent checkouts, use `--ranks 1 8` and start with a
smaller tree. All ranks use one mount. With `--git-cache cold`, setup
can build a separate repository or worktree per event. Check free
space, setup time and residency in each record before scaling up. Cache
preparation can leave names and attributes warm even when the file data
is cold. Use `--git-cache warm` in a separate set to time repeat visits.
The `--seconds` flag controls timed scenarios. A Git trial always uses
a fixed number of events.

### Directory scans and buffered reads

Use the `pages` profile to separate directory costs from file reads.
It runs two native PRISM scenarios with one process and fixed work.

```sh
"$py" scripts/bench-prism.py --binary "$binary" --out "$lab/pages" \
    --native-plan --profile pages --drivers local memory journal --repeat 5
```

* [`metadata.list`](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/docs/metadata.list.md)
  runs 256 complete scans of a directory with 256 names. It checks the
  entry count. There is no separate application stat per entry. The
  kernel can still ask for attributes and cache them.
* [`data.read`](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/docs/data.read.md)
  reads 128 files of 1 MiB each once, in 128 KiB requests. This phase's
  files/s and MiB/s have the same numerical value. PRISM checks the
  cold client page cache before timing. A failed cache check means the
  trial cannot be used. The driver and storage caches may still be warm.

### SQLite databases stored on a mount

The `sqlite` profile runs PRISM's experimental
[`swarm.sqlite`](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/docs/swarm.sqlite.md).
Here SQLite runs **inside the client** and opens files on the mount.
For example, `--profile sqlite --drivers journal` puts a SQLite database
on the local journal via FUSE. `--drivers sqlite` instead selects the
SQLite storage driver behind FUSE. To compare HTTP server configurations,
use the [separate drive test](request-performance.md).

```sh
for mode in private-wal private-delete host-wal
do
    "$py" scripts/bench-prism.py --binary "$binary" --native-plan \
        --profile sqlite --sqlite-mode "$mode" --drivers local memory journal \
        --ranks 1 8 --transactions 200 --repeat 3 --out "$lab/db-$mode"
done
```

Each rank runs one writer in a separate process. The private modes
give each writer its own database on the same filesystem. They compare
WAL with a DELETE rollback journal. In `host-wal` all writers use one
database on this host. Each rank also starts one reader that waits one
second between reads. Start with one or two ranks to check resource use.
To test 32 writers, use `--ranks 32` and a new output directory.

The unit is **committed transactions**. Each one increments a counter
and inserts a 256-byte row under `synchronous=FULL`. The fixed workload
above requires 200 commits per rank. Afterward PRISM opens the databases
again to check identity, integrity, counts and row contents. Under
`host-wal` it also checks that readers see consistent data. Check
`sqlite_reads`, `sqlite_read_p99_ns`, `sqlite_busy_retries` and
`sqlite_reader_busy_retries` in `phases.csv`. A blank cell means the
aggregate was unavailable. The individual transaction logs under
`*-swarm/` include per-rank retries. In these profiles `checked` counts
only PRISM's separate POSIX properties and can be zero on success.

Check `max_ns` alongside `p99_ns` for a shared database. A writer
waiting for its first transaction can account for much less than 1%
of the samples. Its wait may be invisible at p99 even when it lasts
seconds. Inspect each rank's timing and the report's imbalance warnings.
A zero SQLite retry count can include time spent inside SQLite's busy
handler before it returns control to the benchmark.

| Columns in `phases.csv` | What to inspect |
| --- | --- |
| `sqlite_min_commits`, `sqlite_max_commits` | Fewest and most commits by a single writer. For fixed work both must equal the requested transaction count. |
| `sqlite_first_p50_ns`, `sqlite_first_max_ns` | Median and slowest first transaction across ranks. Compare with the whole run's p99. |
| `sqlite_wait_p50_ns`, `sqlite_wait_p99_ns`, `sqlite_wait_max_ns` | Time from transaction start through successful `BEGIN IMMEDIATE`, including any retries. |
| `sqlite_hold_p50_ns`, `sqlite_hold_p99_ns`, `sqlite_hold_max_ns` | Time after acquiring the lock through the update, insert and commit. |
| `sqlite_waits_over_1s`, `sqlite_waits_over_10s` | Counts of long acquisitions, even when the overall p99 is short. |
| `sqlite_wait_share` | Sum of lock wait times divided by the sum of wait and hold times. Concurrent writers can wait at the same time. |
| `sqlite_starved` | Number of writers whose longest single wait took at least half their own measurement window. Even a writer that finishes all its commits can count here. |
| `sqlite_jain_fairness` | Jain's index of acquisitions per second across writers. One means equal rates. Blank for a single writer. |

[PRISM calculates these statistics](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/coord.py#L3273-L3330)
from each writer's time through its last transaction. On fixed work,
compare the first transaction and the longest wait with the lock hold
time. In a timed run, also compare the minimum and maximum commits.
An individual writer can spend most of a run waiting even if the
aggregate rate is high and the typical transaction is quick.

With one session per rank, PRISM reports the lock breakdown only for
the shared database. The wait and hold maxima can come from different
transactions. Inspect the slowest operations in the raw record to see
whether they happened at the start of each writer's work.

To use the 60-second database jobs from the
[agent home plan](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/examples/plans/agent-home.yaml),
use `--sqlite-mode private-wal` or `--sqlite-mode host-wal` with
`--seconds 60 --transactions 30000`. The upstream rank counts are 1, 16
and 64. Size the guest before increasing ranks. The launcher rejects
a timed run if any rank uses up its transaction budget. Raise the limit
for every target and repeat the group if that happens.

### Running a native plan

Add `--native-plan` to a profile other than `selfcheck` to have PRISM
expand and report the selected jobs. For a small end-to-end test, run

```sh
"$py" scripts/bench-prism.py --binary "$binary" --out "$lab/planned" \
    --native-plan --profile smoke --drivers local memory journal --repeat 3
```

Use the same flag with the calibrated `session` command above in a fresh
directory. Keep `plan.yaml`, `jobs/`, the per-run records and
`report/disclosure.json` with `report/index.html`. The launcher generates a
[PRISM plan](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/docs/qualification.md)
for the selected drivers and parameters. It checks every expanded job
before mounting the first driver, runs the jobs in PRISM's order using
`--job`, then checks that each record carries the expected job ID. The
report uses `--plan` so it can show gaps and mismatched work. Review
`expansion/`, `report-log/` and the individual trial logs if the command
exits nonzero. A report can include unsuccessful trials. These plans
set no pass threshold for speed.

For a session sweep, the upstream report pairs each FUSE target with
the local control at the same agents per node. Check `agent_cost` for
the difference in median and p99 step time. Check `agent_scaling` for
work exhaustion, slow agents, degraded timing and unverified CPU
allocations. Without evidence that the CPU allocation held for the
entire phase, the sweep cannot establish a scaling limit.

## Reading the results

### Compare two release builds

Save the first release binary before building the second. Set
`old_binary` to that saved executable and `binary` to the new one.
Use the same guest, mount configuration, disks and cache conditions.
Record the Git revisions and keep each launcher's `manifest.json` for
the binary hash. For example, from the checkout containing both scripts
run the following after the Linux setup above.

```sh
for variant in before after; do
    exe="$old_binary"
    if [ "$variant" = after ]; then exe="$binary"; fi
    "$py" scripts/bench-prism.py --binary "$exe" --out "$lab/$variant" \
        --native-plan --profile pages --drivers local memory journal --repeat 5
done
"$py" scripts/compare-prism.py "$lab/before" "$lab/after" > "$lab/comparison.csv"
cat "$lab/comparison.csv"
```

The [comparison script](../scripts/compare-prism.py) checks each
`report/summary.json` against the launcher's `phases.csv`. A PRISM
record can exist even if the mount-rs checks failed after it was
written. The script also checks workload parameters, job coverage,
mount options and PRISM source, then checks the lower medians against
the individual phase records. A missing p99 in any repetition leaves
that column blank. Match `cell` to the native report for the exact workload.
Rates count completed operations per second, including agent steps or
commits as appropriate, even if PRISM also displays bytes per second.
`rate_kind` identifies the unit and latencies are in milliseconds. `rate_ratio` divides the new median rate by the earlier one.
A ratio needs at least three repeats with no timing or workload caveat.
Startup always has a blank ratio. Use the time to the last ready agent in the
`max_ms` columns.

The summaries alone cannot check the identities of the machines, the
physical disks, or which builds were run. Check those separately.
Inspect the full reports for variation and run the builds in reverse
order as well before attributing a small difference to code.

### Inspect one report

The launcher keeps the same PRISM target template for each backend while
creating a different storage directory and mount for each repetition. This
lets upstream group repeated measurements. Give its report command only the
upstream record files from a single experiment. After the session sweep
without `--native-plan`, use

```sh
"$py" -m prism_bench report --out "$lab/session-report" \
    "$lab"/session/agent.session-*/agent.session-*.json
```

Open `$lab/session-report/index.html` locally. Keep the dashboard and
`disclosure.json` with the original records. The per-phase CSV contains
wall times and latencies in nanoseconds. For startup, compare the maximum
latency, which is the last agent to finish. For steady work compare median
rates across repetitions and inspect the p50 and p99 at the same agent
count. PRISM uses the [lower median](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/summary.py#L822)
for each metric. For four valid runs it selects the second smallest
value. Use three or five repeats to avoid that ambiguity. The reported
p99 across repeats is a median of run p99s. Inspect every run for stalls
and errors.

Keep the per-rank files and agent subdirectories beside their records.
The report uses these files to break down step time. For a session,
`agent_cost.part_cost_ms` shows how much time each part of a step adds
relative to the local control. Check `search`, `edit` and `note` before
attributing a slow step to a file read or write.

For `tools`, inspect the command mix before deciding what to optimize.
`repo-small@1` takes its tree shape from pytest. The commands follow
`bash-only@1` from the SWE-smith mini agent trajectories and the pauses
follow `public-openhands@1` from the OpenHands Feedback Dataset. The
[source tables](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/docs/agent-profiles.md)
give the revisions and MIT licenses of all three inputs. PRISM creates
the file contents locally. Its repository search recursively greps
Python files, while the session profile reads a sample of files.

This prints call counts and latency in milliseconds from a native
`tools` plan. The class percentiles use pooled histograms. A missing
p99 means the report cannot estimate it from those samples. For time
spent by class, sum `class_span_ns` in each rank's `r*-steady.json`
file under the original job directories. Avoid counting the copies
in the report a second time. With concurrent agents the spans overlap.

```sh
"$py" - "$lab/tools/report/summary.json" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    report = json.load(f)
print("target agents command calls p50_ms p99_ms")
for cell in report["cells"]:
    if cell["scenario"] != "agent.tools" or cell["phase"] != "steady":
        continue
    for name, row in sorted(cell["tool_classes"].items()):
        latency = [row[k] for k in ("p50_ns", "p99_ns")]
        print(cell["target_label"], cell["agents"], name, row["calls"],
              *("n/a" if ns is None else round(ns / 1e6, 3) for ns in latency))
PY
```

A coordination test can report `status=ok` even if a property that PRISM
does not assume for a given mount failed. The launcher also checks the
actual observations. For example, a reader of a file repeatedly replaced
by rename must always see one complete version of the file. The launcher
rejects a missing name, a partial version or missing verification.
`coord.claim` explicitly allows the losing rank to find a name gone.

The local runs here are engineering tests. A public comparison under
[PRISM's run rules](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/docs/run-rules.md)
also needs a selfcheck against fio on each target, the same plan on two
different days, a disclosure and all attempts. Do not describe a single
guest or an abbreviated run as a qualified comparison with another service.

The [upstream profiles](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/docs/agent-profiles.md)
derive the small tree from pytest, the command mix from the
SWE-smith mini-swe-agent-plus trajectories and the pauses from OpenHands
Feedback. Upstream lists the MIT license and the revision for each source.
`agent.tools` uses synthetic content and executes real tools on it.

## Checking concurrent reads

We saw `disk I/O error` during a read-only check after a 32-writer
`swarm.sqlite` phase. That run failed validation. The original run did
not capture a kernel trace, so its cause remains unconfirmed.

[The read probe](../scripts/bench-fuse-reads.py) isolates the read path.
Each reader gets a private database containing 200 rows with distinct
payloads. SQLite closes and checkpoints it on local disk. The probe
copies the resulting image to a new file and calls `fsync`. Before each
round readers ask Linux to discard their file's cached pages with
`POSIX_FADV_DONTNEED`, then wait at a barrier. Cache eviction is advisory.

```sh
"$py" scripts/bench-fuse-reads.py --binary "$binary" --out "$lab/blocks" \
    --driver journal --mode pread --readers 96 --cycles 6
"$py" scripts/bench-fuse-reads.py --binary "$binary" --out "$lab/db" \
    --driver journal --mode immutable --readers 32 --cycles 16
"$py" scripts/bench-fuse-reads.py --binary "$binary" --out "$lab/ro-wal" \
    --driver journal --mode wal --readers 64 --cycles 10
```

Use `--driver memory` to remove journal I/O and `--driver local` to
bypass FUSE. `pread` checks every 4 KiB block and EOF. `immutable` and
`wal` use SQLite in read-only mode and check identity, integrity, the
counter and every row. Only `immutable` tells SQLite it may skip locking
and change detection. Each attempt is a full file or database check.
This is a stress test outside PRISM. It does not measure IOPS.

Inspect `run.json` for the workload and binary digest, `observed.json`
for errors seen under pressure and `reads.json` for the subsequent serial
checks. The probe exits unsuccessfully on any bad attempt, even if a
later read succeeds. A worker crash or timeout can leave an incomplete
report and must also count as a failure. On a FUSE mount check
`mount.log` for the peak queue size and rejected reads. The launcher
owns the mount in a separate process from the readers so it can still
shut down the server if a reader exits unexpectedly.

### Burst results on Linux

We compared `5bb8d0f6` with the read queue and interrupt fix on a single
Debian 13 arm64 guest (Linux 6.12.95, three virtual CPUs, 3 GiB RAM).
We alternated the order of the release builds across four trials. The
[raw counts](benchmarks/prism-fuse-read-bursts.csv) include one row per
trial. Peak queue depth counts pending kernel requests after the change.

| Driver | Mode | Readers | Attempts per build | Failed before | Failed after | Peak queue |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| journal | `pread` | 32 | 1,536 | 102 | 0 | 35 |
| journal | `pread` | 96 | 2,304 | 1,031 | 0 | 81 |
| journal | `immutable` | 32 | 2,048 | 557 | 0 | 37 |
| journal | `immutable` | 256 | 3,072 | 2,111 | 0 | 100 |
| memory | `pread` | 96 | 2,304 | 17 | 0 | 43 |

The previous build failed 3,818 of 11,264 checks. We saw 1,150
`BlockingIOError` exceptions from `pread`, 1,654 `SQLITE_IOERR_READ`
exceptions and 1,014 failed SQLite assertions. The recorded assertion
examples include `integrity_check` reporting inaccessible pages. Reading
the same files serially afterward matched every byte and passed SQLite
verification on both builds. We found no persistent damage in this test.

Every check passed after the change. The memory driver uses the same
FUSE receiver as the journal. A separate local control passed all 1,536
checks.

We also ran 6,656 read-only WAL checks on the updated server at 32,
64 and 128 readers. All passed. An earlier WAL probe on a previous build
had terminated a reader with `SIGBUS` and left requests blocked until
we stopped the mount. We omitted the older build from this part of the
rerun. Across all the updated FUSE runs the mount queued 102,846 of
172,629 read requests. At most 102 waited at once. None were rejected.

The old receiver ran 16 reads and held 16 more before rejecting excess
work with `EAGAIN`. A caller cannot count on a transparent retry. The
[updated receiver](../transports/mount-rs-fuse/README.md#native-linux-read-queue)
holds up to 1,024 pending descriptors. Only 16 reads can run at
once, which limits the number of reply buffers in use. A full queue can
still return errors.

We separately interrupted a blocked direct read through a real Linux
mount. The earlier server hit the test deadline. It aborted the original
operation and returned `EAGAIN` on the interrupt. Linux can
[requeue the interrupt](https://docs.kernel.org/filesystems/fuse/fuse.html#interrupting-filesystem-operations)
while it waits for the original reply. The new server answers the
cancelled read with `EINTR` unless its reply already won the race.
The native test also checks that the mount remains usable afterward.

After these changes we repeated the PRISM 32-writer private WAL case
three times, with 200 transactions per writer. All 19,200 transactions
and the final database checks passed. The mount recorded 570 queued
reads out of 2,987 and a peak queue of 17. This demonstrates that the
workload can exceed the previous queue limit. It does not establish the
cause of the earlier PRISM failure.

## What the replacement test caught

A lookup can precede an atomic rename while the read-only open for that
lookup follows it. The session used to discard the last pathname for the
old inode. The reader could then get `ENOENT` even though the live name
was always present. The updated session keeps a guarded read handle until
both the last lookup and the last reader release it when the driver can
pin the original file. A new lookup still returns the replacement. If no
pin is available, the session reports a stale lookup for read-only opens,
attributes and access checks. [Linux 6.12 can revalidate the path](https://github.com/torvalds/linux/blob/v6.12/fs/namei.c#L3716-L3732)
in that case. Revalidation has a limited retry budget. Write opens never
use a shared read handle.

The [verification counts](benchmarks/prism-fuse-checks.csv) come from
upstream PRISM 0.1.0 at the revision in the quick start. A Debian 13
arm64 VM ran Linux 6.12 with three virtual CPUs, 3 GiB RAM and local ext4.
We built the Linux CLI in release mode with Rust 1.95.0. Each test used
one mount and ran its processes on this single guest.

| Target | First test, failures / observations | Updated, one reader | Updated, three readers |
| --- | ---: | ---: | ---: |
| ext4 | 0 / 1,340 | 0 / 4,214 | 0 / 175,756 |
| memory | 33 / 244 | 0 / 941 | 0 / 13,586 |
| journal | 65 / 269 | 0 / 679 | 0 / 11,440 |
| host | 80 / 289 | 0 / 841 | 0 / 12,161 |
| SQLite | 38 / 237 | 0 / 694 | 0 / 11,735 |

One reader checks versions while a writer replaces a 64 KiB file 100
times. The three-reader test uses 500 replacements of a 4 KiB file.
Both counts include a final verification per reader. Readers loop freely
so a slower writer can result in more observations. The counts describe
file consistency.

The first test used one repetition. The CSV labels the unmodified build
at `77c9b19b` as `release` and the intermediate build with guarded reads
as `fusefix`. The latter already fixed memory and journal mounts. It provided
the first test for host and SQLite, which lacked that mechanism. The
`retryread` build added path revalidation. It passed the single-writer
checks, but 32 writers could replace the name again during the retry.
The last two columns use `pinclose`, which also pins the file on host
and SQLite. Each column totals three repetitions per target.

All 75 two-process trials and all 15 four-process trials passed on
`pinclose`. These tests exercise file consistency on one kernel. They
cannot establish power-loss durability or cross-machine cache coherence.

## Racing writers on a single name

The PRISM replacement workload gives each file one writer. The separate
[many-writer probe](../scripts/bench-fuse-replace.py) checks the case where
multiple renames can land between the reader's lookup, open and any retry.
It reuses the fresh-mount code above and needs only the Python standard
library. Run the current release by itself with

```sh
"$py" scripts/bench-fuse-replace.py --binary "$binary" --out "$lab/writers" \
    --writers 32 --steps 32 --readers 4 --repeat 4 \
    --drivers local memory journal host sqlite
```

To measure changes, add `--baseline /path/to/previous/mount-rs` and use a new
output directory. Every pair runs in reverse order on alternate repetitions.
The exit code is nonzero if **either** build has a violation. Check
`writes.csv`, the binary digests in `manifest.json` and per-run `events.json`.
The local control bypasses both executables. Use `--readers 0` for a
separate write-only run. It still checks the final contents and listing.

Each of 32 threads writes and closes a distinct 4 KiB temporary file,
then renames it to `live`. It repeats this 32 times. Over the same interval,
four readers continuously open, read and close `live`. Each read must
return exactly one whole version. The final version must be the last
write of one of the writers, with no extra files left. Per-write time
starts at opening the temporary file and ends when rename returns. It
includes close and excludes payload generation. Each thread waits for
the last operation to finish before starting the next one. There is no
extra fsync in the probe.

The [paired measurements](benchmarks/prism-fuse-writers.csv) compare
`release` and `pinclose` in the same Debian guest. Each side completed
4,096 replacements per target. The first two columns give missing reads
over all read attempts. No read returned a partial version or a stale
handle in these pairs. The right columns give the median of four trial
rates and the median of the four per-trial p99s. Both include trials
where readers failed.

| Target | Original missing / attempts | Updated missing / attempts | Replacements/s | p99 per replacement (ms) |
| --- | ---: | ---: | ---: | ---: |
| ext4 | 0 / 136,547 | 0 / 217,473 | 2,628.6 → 1,508.2 | 67.0 → 97.0 |
| memory | 7,627 / 31,610 | 0 / 27,907 | 584.0 → 2,115.7 | 123.5 → 67.4 |
| journal | 6,463 / 27,389 | 0 / 23,720 | 109.4 → 119.0 | 650.6 → 848.3 |
| host | 9,521 / 34,203 | 0 / 32,092 | 285.9 → 370.2 | 259.1 → 243.9 |
| SQLite | 7,162 / 29,408 | 0 / 25,417 | 28.2 → 28.7 | 2,998.7 → 2,280.5 |

The original session lost the name of a replaced inode. A failed read
can finish with less work than a successful one, so the two builds can
impose different reader loads. The local ext4 pairs repeat the same
code on both sides and show how far rates can move within this guest.
The host was also running other work. Journal p99 increased in this
set even though its median rate rose. The variation in the control is
large enough to make the timing comparison inconclusive.

A retained read handle costs resources until the kernel releases the
last lookup and file handle. The host driver keeps a file descriptor
open and verifies the opened file's identity. On SQLite the session's
internal read reference can close without saving the whole filesystem
again. Normal handles and explicit sync calls retain their barriers.
The Linux session also reuses one receive buffer per mount. Previously
each wait for a kernel request allocated a new buffer just over 1 MiB.

In a [separate write-only run](benchmarks/prism-fuse-solo.csv), the
same two executables handled 32 writers with no competing readers.
We used four pairs on each target with the same operation count and
alternating order. Each trial verified the final file and directory.
The table shows original → updated medians across trials.

| Target | Replacements/s | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| ext4 | 13701.85 → 11983.33 | 2.094 → 2.225 | 6.313 → 10.171 |
| memory | 3415.56 → 3854.05 | 9.295 → 8.342 | 11.902 → 13.116 |
| journal | 323.09 → 340.46 | 91.536 → 86.979 | 196.505 → 170.436 |
| host | 1558.72 → 1589.28 | 19.097 → 18.673 | 37.834 → 34.552 |

A write-only run removes the large and variable number of reader
operations. This changes the work, and the two sets also ran at
different times. Do not subtract their latency values to estimate
the cost of a single read.

### Locating the delay with 32 writers

Use `--breakdown` to split each replacement into open, write, close
and rename. This uses three additional clock reads and collects samples
in the client. Keep a separate run without it for throughput. For
example, hold total replacements at 256 on each fresh mount while
changing writer count. Set `baseline` to the previous release executable
or omit the two `--baseline` arguments for a single build.

```sh
for n in 1 8 32
do
    "$py" scripts/bench-fuse-replace.py --binary "$binary" \
        --baseline "$baseline" --drivers local memory journal --readers 0 --repeat 6 \
        --writers "$n" --steps "$((256 / n))" --breakdown \
        --out "$lab/stages-$n"
done
for layout in files directories
do
    "$py" scripts/bench-fuse-replace.py --binary "$binary" \
        --baseline "$baseline" --drivers local memory journal --readers 0 --repeat 6 \
        --writers 32 --steps 8 --layout "$layout" --breakdown \
        --out "$lab/stages-$layout"
done
```

The default `shared` layout replaces one destination. `files` replaces a
different destination per writer in the same directory. `directories`
puts each writer's temporary and destination in its own directory.
For the last two layouts use `--readers 0`. The probe checks the exact
last payload of every writer and the resulting directory contents.
Each test uses a single filesystem. Separate directories share the
mount's session and storage.

Each run directory contains `stages.csv` when requested. `start_ns` is
relative to the release of the start barrier. Each row's four durations
sum to `total_ns`. For a slow replacement, inspect that row's durations.
Adding four independent p99s would mix different writes. All durations
include scheduling and queueing visible to the client. Writeback can
move work from one call to another, including close.

The [180 trial summaries](benchmarks/prism-stages.csv) compare
`77c9b19b` with the build containing the journal validation change
on the same Debian guest. The table shows the newer build. Both
builds passed final contents and listing checks in all trials.
Each cell is the median of six runs. In flight is the sum of the
replacement durations divided by wall time between barriers. For each
run, divide the sum of a stage's durations by the sum of replacement
durations to get its share. These separate medians need not add to 100%.
The `tail_*` columns give means for the **same rows** at or above that
run's p99, just three rows per run here.

| Target | Writers | Layout | Replacements/s | p99 (ms) | In flight | Open | Write | Close | Rename |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| journal | 1 | shared | 888.4 | 2.03 | 1.0 | 18.6% | 48.8% | 12.6% | 20.2% |
| journal | 8 | shared | 860.4 | 14.89 | 7.9 | 45.6% | 6.4% | 1.9% | 46.1% |
| journal | 32 | shared | 556.2 | 80.29 | 31.4 | 48.0% | 1.4% | 0.4% | 50.2% |
| journal | 32 | files | 569.2 | 71.36 | 31.5 | 48.7% | 1.4% | 0.4% | 49.6% |
| journal | 32 | directories | 625.4 | 59.32 | 31.5 | 30.9% | 23.0% | 19.5% | 26.4% |
| memory | 1 | shared | 3,253 | 0.44 | 1.0 | 36.8% | 12.5% | 12.7% | 37.9% |
| memory | 8 | shared | 3,945 | 2.68 | 7.9 | 49.0% | 2.3% | 2.3% | 46.3% |
| memory | 32 | shared | 4,016 | 9.50 | 30.3 | 47.8% | 0.7% | 0.6% | 50.9% |
| memory | 32 | files | 4,066 | 9.16 | 30.1 | 47.7% | 0.6% | 0.6% | 51.0% |
| memory | 32 | directories | 20,109 | 3.91 | 26.5 | 37.4% | 14.3% | 13.3% | 34.9% |
| ext4 | 1 | shared | 17,671 | 0.19 | 1.0 | 31.8% | 5.5% | 2.0% | 58.9% |
| ext4 | 8 | shared | 18,516 | 1.83 | 7.0 | 54.6% | 2.8% | 1.4% | 41.7% |
| ext4 | 32 | shared | 14,011 | 6.44 | 24.2 | 52.7% | 3.1% | 2.1% | 41.0% |
| ext4 | 32 | files | 20,295 | 4.49 | 24.9 | 43.3% | 6.8% | 4.2% | 43.9% |
| ext4 | 32 | directories | 21,786 | 3.68 | 26.6 | 38.7% | 20.9% | 15.9% | 24.3% |

For the shared journal destination with 32 writers, throughput went
from 400.7 to 556.2 replacements/s and p99 from 100.36 to 80.29 ms
across the two builds. This includes all the intervening FUSE and
journal changes. On the newer build the mean time spent on the write
rose from 0.55 to 0.79 ms between one and 32 writers. Opening the
temporary file and renaming it each rose from about 0.2 ms to over
27 ms. Most of the extra time was in these two calls, including on the
slowest replacements.

Changing only the destination name helped little on either FUSE mount.
Giving each writer its own parent directory improved the median rate by
5.0× in memory and 1.12× on the journal, relative to the shared name.
[Linux 6.12 takes an exclusive parent directory lock](https://docs.kernel.org/6.12/filesystems/directory-locking.html)
for creation and same-directory rename. The
[mount loop](../transports/mount-rs-fuse/src/mount.rs) can run positional
reads concurrently but awaits each of these mutations in order. Each
journal mount also shares one writer and its sync costs. The directory
experiment changes both the tree shape and which parent locks contend.
It localizes the delay without measuring time held or waiting on any
individual lock. For independent drives, measure separate mounts or
use the HTTP test.

## Isolating FUSE rename costs

Repeated edits to a temporary file exercise the FUSE session's path index.
Run the [release example](../transports/mount-rs-fuse/examples/rename_index.rs)
to measure just this index. Use the same example on both revisions.

```sh
./scripts/cargo-shared run --locked --release -p mount-rs-fuse --example rename_index
```

The [two paired runs](benchmarks/prism-fuse-index.csv) compare the index
in [77c9b19b](https://github.com/andymac4182/mount-rs/blob/77c9b19bd6e75ff1a69a9196f1e29c58baab6781/transports/mount-rs-fuse/src/inodes.rs)
with an ordered path index. The host was an Apple M1 Pro running macOS
27.0 and Rust 1.95.0. The new index went first in pair A and second in
pair B. Each cell below is the median time per operation over ten batches.
Each rename moves one name back and forth within a directory. Each lookup
finds the same known path. Both operate entirely in memory, with no FUSE
device, filesystem driver or storage I/O in the timed section.

| Unrelated names | Old rename | Ordered rename | Old lookup | Ordered lookup |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 605 ns | 476 ns | 43 ns | 18 ns |
| 1,000 | 227 µs | 778 ns | 51 ns | 80 ns |
| 32,000 | 7.09 ms | 1.05 µs | 45 ns | 116 ns |

The old code inspected the entire path table twice for every rename. It
constructed a prefix string inside both scans. The ordered index searches
for the exact source and destination and visits descendants in prefix
order. Single path queries took longer in the larger tables. Revalidating
an unchanged name can now reuse its existing entry. This benchmark does
not measure the extra backend work of retaining a displaced inode.

## Allocation cost of a FUSE request

The kernel can send large frames even when most requests are small.
Allocating a full frame on every receive cost over 1 MiB for a read of a
4 KiB file. One open, read and close can involve several kernel requests.
The session now reserves one receive buffer. It processes only the bytes
returned by the kernel and gives queued reads their own request data
before reusing the buffer.

The [allocation counters](benchmarks/prism-fuse-allocations.csv)
compare two builds with the journal sync change below. Only the receive
loop differs. `fresh` uses `transports/mount-rs-fuse/src/mount.rs` from
`77c9b19b` and `reuse` uses the loop from `1084e1d5`. Both builds used
the same Rust allocator counters. Each row gives the medians over four
paired trials in alternating order. MB means 1,000,000 bytes.

| Work per trial | Driver | Requested MB, fresh → reuse | Reduction | Sampled peak live MB, fresh → reuse |
| --- | --- | ---: | ---: | ---: |
| 256 reads | memory | 806.62 → 0.27 | 99.97% | 1.144 → 1.144 |
| 256 reads | journal | 808.43 → 2.08 | 99.74% | 1.191 → 1.191 |
| 256 overwrites | memory | 1,341.69 → 0.56 | 99.96% | 1.144 → 1.145 |
| 256 overwrites | journal | 1,346.75 → 5.62 | 99.58% | 1.270 → 1.268 |
| 32 writers, 256 replacements | memory | 2,899.72 → 3.55 | 99.88% | 1.273 → 1.288 |
| 32 writers, 256 replacements | journal | 2,870.46 → 14.70 | 99.49% | 1.441 → 1.443 |
| PRISM smoke | memory | 2,329.67 → 5.41 | 99.77% | 2.282 → 2.282 |
| PRISM smoke | journal | 2,337.91 → 13.22 | 99.43% | 1.893 → 1.894 |

Each fresh mount starts with a 4 KiB file. Each read or overwrite opens
the file, transfers 4 KiB and closes it. The writers use eight steps
each and no competing readers. The smoke sample covers the whole
upstream process, including setup, four steps, verification and teardown.
Counters cover only the server. Reallocations count the entire requested
new size, even if the allocation stays in place. The sampler counts live
requested bytes at the endpoints and approximately every 10 ms. It can
miss short spikes and excludes allocator overhead, the kernel and the
client. RSS can differ.

For example, in the journal read trials the earlier loop typically
made 769 allocations above 1 MiB. The updated loop made none in the
measurement window. It had already allocated the receive buffer at
startup. The live memory needed by that buffer stayed roughly the same.
Use an uninstrumented build for latency and throughput.

### Allocations with logging off

The CLI used to copy the path, format flags and wrap each handle to
log operations even on a quiet mount. When logging and request tracing
are both off, the CLI now returns the original handle and skips that work.
It still records driver and handle traces when `MOUNT_RS_TRACE_REQUESTS=1`.

[Four alternating pairs per driver](benchmarks/prism-quiet-allocations.csv)
compare `f1d6a45d` with the change to the CLI watch layer. The columns
show medians from the same four workloads as above. The replacement
workload uses 32 writers with no readers. MB is decimal. These are
server allocation counters collected separately from timing.

| Driver | Work per trial | Allocation calls | Requested MB | Sampled peak live MB |
| --- | --- | ---: | ---: | ---: |
| memory | 256 reads | 5,632 → 3,840 | 0.267 → 0.168 | 1.144 → 1.144 |
| memory | 256 overwrites | 9,972 → 7,413 | 0.556 → 0.368 | 1.144 → 1.144 |
| memory | 256 replacements | 45,403 → 37,246 | 3.403 → 2.972 | 1.264 → 1.275 |
| memory | PRISM smoke | 29,442 → 24,573 | 5.002 → 4.649 | 2.282 → 2.283 |
| journal | 256 reads | 8,217 → 6,168 | 2.082 → 1.923 | 1.186 → 1.186 |
| journal | 256 overwrites | 22,268 → 19,453 | 5.632 → 5.384 | 1.270 → 1.270 |
| journal | 256 replacements | 82,808 → 74,461 | 13.191 → 12.702 | 1.440 → 1.441 |
| journal | PRISM smoke | 42,637 → 37,351 | 12.562 → 12.070 | 1.867 → 1.853 |

The savings are mostly in short-lived allocations. The sampled live peak
moved by less than 1% in every row. On an additional pair of mounts per
driver with tracing enabled, both builds emitted driver and handle events.
All 16 mounts in the measured comparisons ran with tracing off.

## Disk syncs on a journal mount

The [server syscall counts](benchmarks/prism-journal-sync.csv) compare
`1084e1d5` with the same code after the [journal lease check](local-journal.md)
changed. A read-only close used to sync blocks, persist a lease renewal
and sync the log. A live, trusted lease now needs only the first and last
of those calls. Explicit fsync still adds its own barrier.

| Work, repeated 20 times | Earlier syncs | Updated syncs |
| --- | ---: | ---: |
| Open, read 4 KiB and close | 60 | 40 |
| Open, read 4 KiB, fsync and close | 120 | 80 |
| Open, overwrite 4 KiB and close | 100 | 80 |
| Create a temporary file, write 4 KiB, close and rename over the destination | 160 | 140 |
| Rename an existing file | 20 | 20 |
| Delete an existing file | 20 | 20 |

These are calls to fsync or fdatasync by the server. One call can
result in zero, one or many physical I/Os. The counts cover a fresh
mount, one client, no competing writers and no scheduled heartbeat
during measurement. The probe seeded the live file and 20 files to
delete, then ran each row of the CSV in order. It used unbuffered file
handles, verified the read data and checked every write length. The
create group created empty files. The rename group moved the same file
back and forth. A checkpoint can also sync a temporary file and its
directory. To inspect the calls on a disposable test server, run
`strace -ff -ttt -T -yy -e trace=fsync,fdatasync -p "$server_pid" -o "$lab/sync"`
on Linux. Measure elapsed time separately with tracing disabled.

### Repeating the 32-writer test after the lease change

We ran six alternating pairs on the same Linux guest for each target,
with 32 writers and 32 steps per writer. Each build completed 6,144
replacements per target in [the four-reader test](benchmarks/prism-journal-busy.csv)
and another 6,144 [without readers](benchmarks/prism-journal-solo.csv).
These runs used release binaries without tracing or allocation counters.
The baseline is `1084e1d5`. The candidate includes the lease change and
removes an unused namespace snapshot during sync. Ext4 bypasses both
binaries. The table gives the median rate and the median of per-trial
p99 latencies. The last column counts pairs with a higher rate on the
candidate side.

| Target | Readers | Replacements/s | p99 (ms) | Faster pairs |
| --- | ---: | ---: | ---: | ---: |
| ext4 | 4 | 6,067 → 3,799 | 33.2 → 54.0 | 2/6 |
| journal | 4 | 66.0 → 100.4 | 1,116.4 → 611.6 | 5/6 |
| ext4 | 0 | 6,195 → 7,696 | 42.2 → 28.1 | 1/6 |
| journal | 0 | 113.4 → 139.8 | 514.6 → 494.3 | 3/6 |

Readers on the journal returned 36,089 complete versions with the
baseline and 37,081 with the candidate. There were no failed reads.
The journal p99 with readers fell in five of six pairs. Even the
unchanged ext4 control varied widely. Without readers only half the
journal pairs improved throughput. The syscall reduction is reproducible
independently of timing. The speedup on another host remains uncertain.

The new journal build also passed the 75 two-process and 15 four-process
coordination trials across all five targets. It had no violations in
3,264 one-reader and 57,937 three-reader replacement checks on the four
FUSE drivers. These counts include the final read by each reader.

## Publishing file ownership at creation

With commit `895206ea`, a FUSE create request could open an existing file
and then change its owner to the caller. A regression test reproduced the
problem with the original uid and gid of 41 and 51 changing to 43 and 53.
The [updated CREATE path](../transports/mount-rs-fuse/README.md)
applies the owner when allocating a new file on memory, persisted memory
and exclusive, non-delegated split stores without writeback. Existing
files retain their owner even on truncate. Other drivers can still require
a separate ownership change by name.

On a fresh journal mount we repeated [the sync probe](benchmarks/prism-create-sync.csv)
with that commit and the new CREATE path. For 20 empty file creates this
removed 20 metadata syncs, bringing the total from 81 to 61. Both trials
included one checkpoint. For 20 replacements the total went from 140 to
120. Reads stayed at 40, explicit fsync with read and close at 80 and
overwrites at 80. The probe ran without concurrent writers.

To time the same change, we ran the 32-writer probe separately with
the same build pair and fresh mounts. The [four-reader](benchmarks/prism-own-busy.csv)
and [write-only](benchmarks/prism-own-solo.csv) journal tests each ran
six alternating pairs, 1,024 replacements per trial. The shorter
[memory and SQLite tests](benchmarks/prism-own-sqlite.csv) ran four pairs
of 256 replacements each. These tables use the midpoint of the two
central observations for even counts. These are measurements from
`bench-fuse-replace.py`. The PRISM dashboards use their own summary rule.

| Target | Readers | Replacements/s | p99 (ms) | Faster pairs |
| --- | ---: | ---: | ---: | ---: |
| journal | 4 | 332.0 → 345.5 | 148.8 → 145.9 | 5/6 |
| ext4 | 4 | 15,796 → 14,183 | 4.8 → 7.7 | 1/6 |
| journal | 0 | 354.1 → 477.8 | 180.1 → 103.9 | 6/6 |
| ext4 | 0 | 16,220 → 14,749 | 8.8 → 8.7 | 2/6 |
| memory | 0 | 4,299 → 4,246 | 9.0 → 9.1 | 0/4 |
| SQLite | 0 | 140.1 → 155.7 | 265.7 → 248.0 | 3/4 |

The journal p99 fell in five of six write-only pairs and four of six
pairs with readers. Readers saw 35,699 complete versions on the old
journal build and 36,299 on the new build, with no missing, stale or
partial reads. The unchanged ext4 control slowed down in most pairs.
Compare the two builds within this test. Absolute rates varied between
test sessions even on the same binary.

The new build passed all 75 two-process and 15 four-process coordination
trials. The four FUSE targets returned complete files on all 3,228
one-reader and 49,156 three-reader replacement checks. PRISM marked
nine of the 90 phases as degraded for timing. We used these trials only
for the consistency checks.

The memory build lost all four short pairs. We checked that result
again at two longer durations. At [2,048 replacements per trial](benchmarks/prism-own-memory.csv)
its median fell from 4,931 to 4,160/s and it won 3 of 10 pairs. At
[8,192 per trial](benchmarks/prism-own-large.csv) it ran at 4,033/s
against 4,045/s and won 5 of 12. Its p99 there fell from 14.1 to
10.9 ms. Ext4 in the same test ran at 16,187 and 16,369/s. The
ownership change fixes correctness on this driver. We saw no consistent
memory throughput gain.

In [four more pairs with allocation counters enabled](benchmarks/prism-owner-allocations.csv),
the journal server requested 14.68 → 13.18 MB for 256 replacements.
Allocation and reallocation calls fell from about 90,247 to 82,750.
The sampled live peak stayed near 1.44 MB. The memory drive requested
3.56 → 3.43 MB, with a peak near 1.25 MB on both builds. The total
requested over a trial includes buffers that have already been freed.

## Validating a journal edit

On a previously validated volume, changing a name in one directory
used to validate the other directories too. The journal can now
[check a small file edit](../providers/mount-rs-journal/src/metadata/validation.rs)
by inspecting the changed nodes, verifying the affected directory
entries and balancing the change in each file's link count. This
includes open files whose last name has been removed. A changed directory
hierarchy, an edit outside the supported shape or an uncertain result
triggers a full check. Initial publication, recovery and the block
reference checks retain their previous validation rules.

Run the validation measurement separately from PRISM on a quiet machine.

```sh
./scripts/cargo-shared test --release --locked -p mount-rs-journal --lib \
    measure_file_edits -- --ignored --nocapture
```

The [four alternating pairs](benchmarks/prism-validation.csv) time just
the validation of a namespace after adding one regular file. The number
of files is the count on the volume before the edit. The wide parent
(inode 1) contains all but one file and a subdirectory. The small parent
(inode 3) is that subdirectory, containing one file. Each cell is the
median time per validation across four batches, in microseconds.
The benchmark excludes tree construction, encoding, disk sync, scheduling
of the mount and client calls.

| Files | Full check, wide parent | Updated, wide parent | Full check, small parent | Updated, small parent |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 0.663 | 0.089 | 0.629 | 0.067 |
| 1,000 | 200.107 | 5.573 | 198.045 | 0.325 |
| 8,192 | 2,014.510 | 27.365 | 2,121.391 | 0.385 |
| 32,000 | 10,378.788 | 204.463 | 10,968.321 | 0.519 |

A wide directory still costs more to validate. The journal checks the
surviving names in order and checks that any appended name is unique.
This table cannot establish an end-to-end speedup.

### What changed on a mounted drive

The [allocation trials](benchmarks/prism-validation-allocations.csv)
compare the quiet build `346db8c0` and the validation change with the
same instrumentation. Across four pairs, the median requested for
256 journal replacements fell from 12.706 to 11.870 MB. The sampled
live peak stayed near 1.44 MB. PRISM smoke fell from 11.926 to
11.192 MB. Journal reads and overwrites used the same requested bytes
on both builds.

On the new build, 75 two-process and 15 four-process PRISM coordination
tests passed. Across the four FUSE drivers we observed 3,354 one-reader
and 49,281 three-reader checks of complete file versions with zero
violations. Twelve phases had degraded timing. A separate syscall
trace matched every count in the updated column of the
[create probe](benchmarks/prism-create-sync.csv).

The following 32-writer timings are from six alternating pairs with
the same two revisions, without allocation counters or tracing. Each
trial ran 1,024 replacements [with four readers](benchmarks/prism-vld-busy.csv)
or [without readers](benchmarks/prism-vld-solo.csv). Each build and
reader count used a new mount. Ext4 is the unchanged local control.

| Target | Readers | Replacements/s | p99 (ms) | Faster pairs |
| --- | ---: | ---: | ---: | ---: |
| journal | 4 | 383.3 → 391.4 | 114.9 → 108.0 | 3/6 |
| ext4 | 4 | 14,684 → 14,591 | 6.3 → 6.3 | 2/6 |
| journal | 0 | 581.1 → 535.5 | 79.2 → 92.6 | 1/6 |
| ext4 | 0 | 15,724 → 15,860 | 8.5 → 8.9 | 3/6 |

With readers, all 36,740 journal reads before and 36,282 after
returned complete files. The journal's median rate rose slightly
with readers, but fell in five of six pairs without readers. Even
with 32 writers this test has only one live name, one temporary per
writer and any previously opened versions still being read.


In a [longer test](benchmarks/prism-vld-more.csv) without readers we
ran ten alternating pairs with 128 steps per writer. Both builds passed
40,960 replacements on each target. On the journal the median rate rose
from 554.2 to 569.5 replacements/s, p99 fell from 117.2 to 110.9 ms and
six pairs got faster. The two slowest runs on the new build fell to
351.6 and 433.2 replacements/s. Dividing **all** replacements by total
elapsed time across the ten runs gives 554.6 before and 525.5 after.
Ext4's median moved from 14,708 to 14,586 replacements/s. These tests
support lower validation cost and fewer requested bytes. They leave
throughput on a small, busy directory unresolved.

## Keeping both syncs on one worker

A search of a [repository generated by agent.tools](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/src/prism_bench/scenarios/agent_tools.py#L448-L453)
helps explain the cost of opening files. We built its `repo-small@1`
tree with seed 0, cloned it with `--no-hardlinks`, ran one recursive
`grep -rn --include='*.py'` and traced two more searches for the same
token. Each warm search opened, flushed and released all 274 Python
files. The two searches together made 2,564 FUSE requests, with
zero file data reads. They still required 1,096 journal syncs. These
counts describe the command probe in a Linux guest with a warm page
cache. Cache invalidation and search scope can change them.

We compared `e9764e91`, which dispatched block and metadata syncs
separately, with [combined dispatch](local-journal.md). One worker
performs both syncs when the provider recognizes its open block store.
Compare the syscall counts with
[separate jobs](benchmarks/prism-pair-separate.csv) and
[one job](benchmarks/prism-pair-joined.csv). In 20 read closes, the
server issued 20 block syncs and 20 metadata syncs in that order on
both builds. On the second build, the same thread handled both syncs
for each of the 20 closes.
Overwrite and replacement still have separate publication barriers.

The [handle probe](../scripts/bench-fuse-sync.py) includes open, a
4 KiB transfer and close in every latency measurement. It warms
each file, checks every read, alternates write contents and verifies
the final data. `read_sync` adds an explicit fsync before closing.
Set `baseline` to the previous Linux release executable and `binary`
to the new one.

```sh
"$py" scripts/bench-fuse-sync.py --baseline "$baseline" --binary "$binary" \
    --drivers local journal --ops 1024 --repeat 12 --out "$lab/handles"
```

[Results](benchmarks/prism-pair-handles.csv) are medians of 12 trials
per build on a three-CPU Linux arm64 guest. We reversed build and
target order on alternate trials and rotated the operations. Each
trial used a fresh mount. The p99 column is the median of trial p99s.

| Journal operation | Operations/s before → after | p99 in µs before → after | Faster pairs |
| --- | ---: | ---: | ---: |
| Read | 4,227 → 5,000 | 371 → 302 | 11/12 |
| Read with explicit fsync | 2,284 → 2,823 | 653 → 560 | 12/12 |
| Overwrite | 1,274 → 1,360 | 1,741 → 1,569 | 10/12 |

The local ext4 control moved less than 1% in median read and write
rate. Its explicit sync rate dropped from 22,083 to 20,546/s. The
two labels run identical code on that control. Storage timing varied.
In [four allocation trials](benchmarks/prism-pair-allocations.csv),
median allocation calls per journal read fell from 24.1 to 18.1 and
requested bytes fell from 7,513 to 7,082. The live peak stayed near 1.19 MB.

The 32-writer results were mixed. Across six pairs of 1,024 replacements,
median journal throughput with [four readers](benchmarks/prism-pair-busy.csv)
rose from 394 to 414/s, with p99 rising from 108 to 111 ms. All 72,841
journal reads returned complete files. With [no readers](benchmarks/prism-pair-solo.csv),
median throughput was 551 → 546/s and p99 was 105 → 102 ms.

We repeated the 32-writer test with 4,096 replacements per trial,
ten pairs and the same order reversal. Rates are replacements/s.
Pooled rates divide total replacements by total time across the ten trials.

| Journal workload | Median before → after | Pooled before → after | Median p99 in ms before → after | Faster pairs |
| --- | ---: | ---: | ---: | ---: |
| [Writers only](benchmarks/prism-pair-more.csv) | 465 → 478 | 444 → 461 | 125 → 119 | 6/10 |
| [With four readers](benchmarks/prism-pair-many.csv) | 320 → 356 | 315 → 361 | 190 → 174 | 9/10 |

All 467,264 concurrent journal reads returned complete files. The
unchanged ext4 control moved from 11,382 to 12,732/s with writers
alone and from 12,646 to 11,599/s with readers. The writer-only
result is inconclusive. The longer trials with readers showed a more
consistent gain, though the shorter trials above had a worse tail.

## Buffer reuse for FUSE reads and directory scans

On the Linux prepared-read path, the driver can now read directly
into the reply after its 16-byte header. Short reads trim the reply to
the returned length. The directory encoder sizes the current page
before binding any names, reuses one path buffer and appends each set
of attributes directly to the reply.

We compared `25c3ffb9` with this change in the same three-CPU Linux
guest. In [four pairs](benchmarks/prism-reads-allocations.csv) the
journal requested 50.80 → 34.02 MB to stream one 16 MiB file. The
sampled peak rose from 2.99 to 3.19 MB. A short run can miss live
buffers between samples. We repeated the test with 24 passes per
trial and eight pairs per driver, reversing order each time.

[Longer allocation runs](benchmarks/prism-reads-long.csv) give the
following medians. The scan test lists and checks 256 names 128 times.
The stream test reads and checks 384 MiB per trial and asks Linux to
discard the test file's clean cache pages before each pass. The kernel
can ignore this hint. MB below means one million bytes.

| Driver and work | Allocator calls before → after | Requested MB before → after | Sampled peak MB before → after |
| --- | ---: | ---: | ---: |
| Journal scans | 311,808 → 201,856 | 36.88 → 29.04 | 1.94 → 1.93 |
| Memory scans | 443,648 → 333,696 | 33.81 → 25.97 | 1.44 → 1.44 |
| Journal stream | 95,473 → 92,342 | 1,219.27 → 816.61 | 3.23 → 3.22 |
| Memory stream | 16,008 → 12,897 | 807.68 → 405.02 | 18.46 → 18.33 |

The longer run saved about one allocation of the payload size per
128 KiB read. Journal live bytes at the end of the stream grew by
896 bytes on both builds. The counter samples live allocations at
roughly 10 ms intervals. It misses some peaks and excludes kernel
memory and allocator overhead. These samples do not establish an
improvement in process RSS.

In the separate 32-writer test, the effect on replacement latency
varied with the run length. Every cell shows a median across trials.
P99 is a median of trial p99 values. A faster pair counts a higher
replacement rate on the updated build.

| Replacements per trial | Readers | Replacements/s before → after | p99 in ms before → after | Faster pairs |
| ---: | ---: | ---: | ---: | ---: |
| [1,024](benchmarks/prism-reads-solo.csv) | 0 | 489 → 450 | 108 → 109 | 2/6 |
| [1,024](benchmarks/prism-reads-busy.csv) | 4 | 326 → 328 | 172 → 147 | 3/6 |
| [4,096](benchmarks/prism-reads-more.csv) | 0 | 555 → 559 | 124 → 95 | 8/10 |
| [4,096](benchmarks/prism-reads-many.csv) | 4 | 407 → 421 | 134 → 111 | 5/10 |

The longer trials with no readers had a lower p99 in nine of ten pairs.
With four readers it was six of ten. All 546,455 journal reads across
both run lengths saw complete files. A short test with just writers was
slower on the new build. The unchanged ext4 control also varied. In long
trials it moved from 14,234 to 13,831/s for writers alone and 12,683
to 13,057/s with readers. These results support the allocation savings
more clearly than a general claim about write throughput.

## Borrowing paths during lookup

The memory and chunked drivers now borrow an absolute path when it
is already normalized. They can look up the last name in that string
and copy it only when a directory needs to keep it. A path rewritten
to follow a symlink remains owned. Tests cover the root, missing names,
multibyte characters, symlink chains and errors after following a link.

In [six pairs per driver](benchmarks/prism-paths-allocations.csv), we
compared `3dddd2c0` with this change. The builds traded places in each
successive trial. These medians cover 128 checked directory listings
of 256 names, 256 file reads or 256 replacements by 32 writers.

| Driver and work | Allocator calls before → after | Requested MB before → after |
| --- | ---: | ---: |
| Journal scans | 201,856 → 135,808 | 29.04 → 27.13 |
| Memory scans | 333,696 → 135,808 | 25.97 → 18.74 |
| Journal reads | 4,622 → 4,108 | 1.813 → 1.805 |
| Memory reads | 3,845 → 2,560 | 0.169 → 0.140 |
| Journal writers | 64,693 → 58,668 | 11.59 → 11.57 |
| Memory writers | 34,794 → 21,611 | 2.83 → 2.54 |

Journal scans saved two calls per entry on average, and memory scans
saved six. The median sampled peaks stayed within 1 KB of the earlier
values for both scans. Streaming 384 MiB on the journal still requested
about 817 MB. The effect of fewer path copies depends on the share of
time and memory spent handling names.

### Checking listings and reads with PRISM

The [90 runs](benchmarks/prism-pages.csv) used ordinary release builds
on the same Linux guest, without the allocation counters. We first
ran five repetitions on `25c3ffb9`, then five on `3dddd2c0` with buffer
reuse, then five with borrowed paths as well. All records passed.
This order can pick up changes in machine load. The controls also
varied, especially on reads. Treat the figures as local diagnostics.

`metadata.list` lists the same directory containing 256 files 256 times
without requesting a stat for each name. `data.read` uses the cold
buffered profile and reads 128 files of 1 MiB once each, with 128 KiB
requests. PRISM counts one read operation per file. Each column shows
the median rate and the median of the individual run p99s.

| Work | Initial rate/s | Buffers rate/s | Paths rate/s | Initial p99 ms | Buffers p99 ms | Paths p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ext4 listings | 12,343 | 12,399 | 12,423 | 0.104 | 0.106 | 0.115 |
| Memory listings | 1,999 | 2,106 | 2,435 | 0.715 | 0.778 | 0.606 |
| Journal listings | 2,020 | 2,192 | 2,108 | 0.677 | 0.802 | 0.812 |
| ext4 files | 905 | 1,282 | 1,397 | 3.507 | 1.730 | 1.373 |
| Memory files | 942 | 1,043 | 689 | 4.570 | 4.004 | 7.478 |
| Journal files | 424 | 429 | 421 | 6.234 | 5.318 | 4.253 |

The memory driver listed directories faster in all five runs with
borrowed paths than in any of the five buffer-only runs. On the
journal the listing rates overlapped. Median file throughput changed
little on the journal, while memory ranged from 129 to 1,464 files/s
with borrowed paths. The memory file result needs a steadier host.

### Checking replacement latency after path reuse

In eight alternating pairs, 32 writers replaced a common name with
4 KiB files. We measured with and without four concurrent readers.
Both series used 4,096 replacements per trial. To investigate a higher
p99, we ran eight pairs per reader count with 8,192 replacements per trial
and collected separate timings for open, write, close and rename.
The two builds used the same ext4 control code.

| Target | Readers | Writes | Median replacements/s before → after | Median p99 ms before → after | Faster pairs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Journal | 0 | [4,096](benchmarks/prism-paths-more.csv) | 520 → 500 | 114.9 → 139.6 | 4/8 |
| Journal | 4 | [4,096](benchmarks/prism-paths-many.csv) | 393 → 380 | 128.2 → 154.7 | 2/8 |
| Journal | 0 | [8,192](benchmarks/prism-paths-wide.csv) | 495 → 505 | 130 → 134.6 | 6/8 |
| Journal | 4 | [8,192](benchmarks/prism-paths-wider.csv) | 396 → 395 | 131.9 → 132.1 | 5/8 |
| ext4 | 0 | [4,096](benchmarks/prism-paths-more.csv) | 10,743 → 11,442 | 12.1 → 9.9 | 5/8 |
| ext4 | 4 | [4,096](benchmarks/prism-paths-many.csv) | 11,596 → 11,869 | 7.7 → 8.6 | 5/8 |
| ext4 | 0 | [8,192](benchmarks/prism-paths-wide.csv) | 11,025 → 10,510 | 11.9 → 11.2 | 2/8 |
| ext4 | 4 | [8,192](benchmarks/prism-paths-wider.csv) | 11,504 → 11,123 | 9.7 → 10.2 | 3/8 |

All 1,136,675 journal reads returned complete versions. In the shorter
writer-only runs the new build had a higher p99 in seven pairs. In the
longer runs it had a lower p99 in five. The percentage change within
each pair varied widely. In the longer writer-only runs p99 changed by
−40.7% to +121.7%, with a median change of −16.4%. Comparing the two
columns of medians can give a different answer from comparing each
pair in turn.

Open and rename accounted for about 98% of total replacement time
in the two long series on both journal builds. With four readers the
median p99 was about 132 ms on each build, and the new build was
faster in five of the eight pairs. The shorter series showed a higher
p99. These runs support keeping the allocation reduction. They leave
the effect on journal write latency uncertain.

## Reusing the request buffer for replies

The native Linux receiver used to decode a frame up to four times.
It now decodes the header once. When serial dispatch finishes reading
the request, the receiver can reuse that memory for the reply header
and body. It writes only the initialized prefix. Larger replies get a
separate buffer. Parallel reads still own their reply storage.

We measured the read queue and reply changes together against
`5bb8d0f6`. We used identical allocator instrumentation on both
Linux arm64 builds and alternated the order for six pairs. The
[per-window counters](benchmarks/prism-replies-allocations.csv)
cover memory and journal mounts. These are medians on the journal,
before and after. The smoke window includes setup, verification and
teardown. The first two cases reopen the file every time.

| Work per window | Allocation calls | Bytes requested |
| --- | ---: | ---: |
| 256 reads of a hot 4 KiB file | 4,108 → 3,339 | 1,804,896 → 1,788,392 |
| 256 overwrites of a 4 KiB file | 16,377 → 15,098 | 5,237,728 → 5,184,600 |
| 256 replacements by 32 writers | 58,559.5 → 55,618 | 11,553,927.5 → 11,367,091.5 |
| 128 scans of 256 names | 135,808 → 134,656 | 27,126,144 → 25,002,368 |
| 24 passes over a 16 MiB file | 92,230 → 92,135.5 | 816,608,036 → 816,603,576 |
| One PRISM smoke run | 25,851 → 23,647 | 9,726,926 → 9,591,875 |

A journal directory scan requested 16,592 fewer bytes on average.
Reopening a hot file for reading used about three fewer allocation
calls per open. Streaming reads changed little. The journal's median
peak live bytes changed by less than 1% in each case. These counts
measure allocations inside the server. They exclude the kernel, client
and any memory retained by the system allocator after a free.

### Rechecking 32 writers after queueing reads

With allocation profiling off, 32 writers used temporary 4 KiB files
to replace one path. Each build ran 8,192 replacements per trial in eight alternating
pairs per target and reader count. We checked every stage duration and
final file. The table shows medians and the number of pairs in which
the new build was faster or had a lower p99. The ext4 control runs the
same code for both labels.

| Target | Readers | Replacements/s before → after | p99 ms before → after | Higher rate | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| journal | [0](benchmarks/prism-replies-solo.csv) | 557 → 563 | 112.2 → 105.8 | 4/8 | 6/8 |
| memory | [0](benchmarks/prism-replies-solo.csv) | 3,838 → 3,868 | 11.6 → 11.3 | 3/8 | 5/8 |
| ext4 | [0](benchmarks/prism-replies-solo.csv) | 12,576 → 13,581 | 10.7 → 7.8 | 5/8 | 6/8 |
| journal | [4](benchmarks/prism-replies-busy.csv) | 398 → 398 | 134.8 → 158.3 | 6/8 | 3/8 |
| memory | [4](benchmarks/prism-replies-busy.csv) | 5,470 → 5,878 | 9.8 → 9.3 | 5/8 | 4/8 |
| ext4 | [4](benchmarks/prism-replies-busy.csv) | 10,951 → 11,621 | 11.9 → 10.0 | 5/8 | 5/8 |

All 753,015 journal reads returned complete versions. There were no
missing names or stale handles. Without readers, journal throughput
improved in half the pairs. With four readers the two median rates
were nearly identical, but the median p99 increased by 23.6 ms. The
median of the eight paired changes in p99 was +14.5%. The updated
build queued none of its 47,134 kernel reads in that series. The test
does not explain the higher p99.

The journal spent about 98% of the total replacement time in open and
rename with both builds and both reader counts. The ext4 control also
varied between runs. These results support the reduction in allocations
and the read reliability fix. They give no clear evidence of faster
file replacement.

In [ten more pairs with four readers](benchmarks/prism-replies-recheck.csv),
we checked 163,840 journal replacements and 951,568 complete reads.
The new build again queued no reads. This time it ran faster in eight
pairs, and p99 was lower in seven. Median throughput rose from 289 to
333/s and p99 fell from 324 to 243 ms. The median paired change in p99
was −22.9%, the opposite direction from the first series. Combining
all the elapsed time per build gives just 261 versus 266 replacements/s.
The identical ext4 control also varied, from 10,971 to 9,736/s and
10.6 to 11.7 ms at p99. The inconsistent results leave the effect on
tail latency unresolved.

Both journal builds averaged 31.94 replacements in flight at the median
trial. Open and rename again accounted for about 49% each of the time
spent across all writers, including waiting. Writing the 4 KiB payload
accounted for only 1.2%. Grouping writes on open descriptors has little
room to improve this case.

### Repeating the allocation checks

To measure allocations separately, compile the
[CLI counter](../apps/mount-rs-cli/examples/http_allocations.rs)
and use the [FUSE allocation probe](../scripts/bench-fuse-allocations.py)
on Linux. Use the same example source in both builds and set
`old_meter` to the previously saved executable to compare two builds.
Omit `--baseline "$old_meter"` for a single build.

```sh
./scripts/cargo-shared build --release --locked -p mount-rs-cli --example http_allocations
"$py" scripts/bench-fuse-allocations.py --binary "$build/release/examples/http_allocations" \
    --baseline "$old_meter" --drivers memory journal --repeat 6 --pages \
    --stream-passes 24 --prism --out "$lab/allocations"
```

The output includes `alloc.csv`, per-operation size buckets and both
binary hashes when comparing. The `smoke` window includes the full
PRISM run with preparation, verification and teardown. For throughput
and latency use the ordinary release binaries in the timing commands.

## Writing through open files

A database issues many writes between open and close. To isolate those
writes, [the positional write probe](../scripts/bench-fuse-writes.py)
opens one descriptor per writer and starts the threads at a barrier.
Each `pwrite` adds a distinct 4 KiB page containing the writer and step
numbers. Each trial ends with `fsync` and close on every descriptor.
The probe checks all the bytes and file lengths. For journal and SQLite
it then starts a new mount process on the same storage and checks again.
An error in either pass invalidates the trial.

Set `old_binary` to a saved release build. Omit `--baseline` to check
one build. Use a new output directory for each command.

```sh
"$py" scripts/bench-fuse-writes.py --binary "$binary" --baseline "$old_binary" \
    --drivers local memory journal --writers 1 8 32 --steps 128 --repeat 6 \
    --out "$lab/open-writes"
cat "$lab/open-writes/writes.csv"
```

`writes_s` covers barrier release through the last write. Per-call
latency excludes data generation. `through_close_ns` also includes worker
shutdown, final syncs and closes. Add `--sync-each` to time a write and
a sync as one operation. With `--shared`, the writers interleave
non-overlapping pages on the same inode. These are application calls
in a separate diagnostic. Use [PRISM's SQLite scenario](#sqlite-databases-stored-on-a-mount)
for transaction latency, locking and verification.

### Grouping writes on separate files

The Linux receiver used to wait for each write to finish before reading
the next request. Now it can [run up to eight ready writes together](../transports/mount-rs-fuse/README.md#native-linux-write-grouping).
An exclusive journal owner can also publish overlapping file edits
together. Each write prepares immutable blocks and completes its block
barrier first. Under the publication lock, the filesystem checks that
each inode still has the same length and block layout. A conflict or
full queue sends that write through the serial path, which recalculates
append offsets. A publication error reaches the caller without a retry.

[Six alternating pairs](benchmarks/prism-open-writes.csv) per cell ran
on a Linux 6.12 arm64 guest with three CPUs, 3 GiB of RAM and ext4.
The release builds have SHA-256 prefixes `0c34d885f491` (before) and
`776a64768119` (after). The table shows medians of the individual trials.
The last columns count the pairs in which the new build won. The CSV
adds kernel write counts from the first mount's log to `writes.csv`.
Zeroes for local disk mean there was no FUSE mount. The old receiver
ran writes serially and had no group counters.

| Target | Writers | Writes/s before → after | p99 ms before → after | Higher rate | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| journal | 1 | 1,005 → 1,270 | 3.096 → 1.653 | 4/6 | 4/6 |
| journal | 8 | 1,382 → 2,993 | 11.381 → 6.148 | 6/6 | 6/6 |
| journal | 32 | 1,156 → 4,173 | 57.332 → 16.128 | 6/6 | 6/6 |
| memory | 32 | 145,178 → 140,531 | 0.536 → 0.652 | 3/6 | 3/6 |
| ext4 | 32 | 170,557 → 141,199 | 1.319 → 1.500 | 3/6 | 2/6 |

On the journal with 32 writers, 24,575 of 24,576 writes on the new
build ran in groups. The median time through the last close fell from
3.55 s to 0.99 s. All 62,976 journal pages across both builds and all
writer counts passed both checks. One writer never formed a group.
The local control used the same ext4 path for both labels and varied
between trials. This test shows the clearest gains with several open
files on the journal. [Replacing one name](#racing-writers-on-a-single-name)
also needs directory operations that still run in order.

In [eight longer single-writer pairs](benchmarks/prism-write-one.csv)
with 512 writes per trial, the median rate was 922 before and 908 after.
The new build was faster in four pairs and had a lower p99 in three.
Median p99 went from 3.50 to 3.57 ms. The median of each pair's change
in p99 was +18%, with large swings in both directions. Treat the
single-writer result in the shorter test with caution.

### Syncing each write and sharing an inode

We repeated the journal test with the same binaries and two changes
tested separately. The first adds a barrier to every timed operation.
The second gives each writer a descriptor on one file. We used six
alternating pairs per row and verified all 33,792 pages after remount.

```sh
"$py" scripts/bench-fuse-writes.py --binary "$binary" --baseline "$old_binary" \
    --drivers journal --writers 8 32 --steps 32 --repeat 6 --sync-each \
    --out "$lab/write-sync"
"$py" scripts/bench-fuse-writes.py --binary "$binary" --baseline "$old_binary" \
    --drivers journal --writers 32 --steps 48 --repeat 6 --shared \
    --out "$lab/write-shared"
```

| Operation | Writers | Operations/s before → after | p99 ms before → after | Higher rate | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Write and fsync](benchmarks/prism-write-sync.csv) | 8 | 1,162 → 2,008 | 12.97 → 7.65 | 6/6 | 5/6 |
| Write and fsync | 32 | 736 → 1,998 | 82.77 → 39.38 | 6/6 | 6/6 |
| [Shared file write](benchmarks/prism-write-shared.csv) | 32 | 873 → 910 | 118.10 → 96.24 | 3/6 | 3/6 |

In the 32-writer sync test the receiver grouped 6,092 of 6,144 writes.
On the shared file it grouped zero of 9,216. The shared-file medians
moved in a favorable direction, but the pair counts show no consistent
improvement.

### Interrupting the server during a burst

Use the [recovery check](../scripts/check-fuse-recovery.py) on Linux as
an unprivileged user. It starts a new journal server and uses a new
private directory for each trial. It sends `SIGKILL` only to the child
it started. Allow about ten seconds per trial for the lease alone.

```sh
"$py" scripts/check-fuse-recovery.py --binary "$binary" \
    --writers 32 --steps 64 --after 1 4 8 11 16 20 --out "$lab/recovery"
cat "$lab/recovery/recovery.jsonl"
```

Each writer writes 64 distinct pages to its own file without a separate
`fsync` or close. After a barrier, each attempts one more page. The
numbers after `--after` set the reply count that triggers the kill in
each trial. Other successful replies can still arrive, and those count
as acknowledged too. The check fails if every reply succeeds. It
requires at least one interruption in each trial.

The first owner has an eight-second lease. The check waits nine seconds
after the child exits, then opens the same storage on a new mount with a
different owner. It checks every file, length, page number and writer ID.
A missing reply can leave the last page either absent or completely
written. Any other content or a lost acknowledged page fails the check.
This tests process termination on a running kernel. Power loss and loss
of the backing device are outside the test.

[Six interruptions per build](benchmarks/prism-write-recovery.csv)
verified 12,367 acknowledged pages on `776a64768119` and 12,371 on
`736211015eae`. These builds used immediate and grouped worker
submission respectively. Of 222 interrupted writes, none left a
partial page or additional data in these trials. Applications should
still treat a lost reply as an unknown outcome.

### Allocation cost of sharing a commit

The allocation probe accepts `--write-steps N`. It runs one, eight and
32 threads in turn, each writing N new 4 KiB pages on one open file.
It starts the counter after all files are open and stops before the
final syncs, closes and reads. The mount still holds the earlier files
from the other tests. This matters for the memory driver's peak.

```sh
"$py" scripts/bench-fuse-allocations.py --binary "$build/release/examples/http_allocations" \
    --baseline "$old_meter" --drivers memory journal --repeat 6 --pages \
    --stream-passes 24 --prism --write-steps 64 --out "$lab/alloc-write"
```

[Six pairs](benchmarks/prism-write-allocations.csv) compared instrumented
versions of the two servers in the open-file test. Divide the median
allocation calls and requested bytes by `count` in each window.
`peak_live` measures the peak for the whole server in that window.
This excludes the kernel, client and memory the allocator keeps after
a free. The two allocation builds have SHA-256 prefixes `d0ac6815212d`
and `319f0112618b`.

| Target | Writers | Calls/write before → after | Bytes/write before → after | Peak live MiB before → after |
| --- | ---: | ---: | ---: | ---: |
| journal | 1 | 50.47 → 49.47 | 87,658 → 87,666 | 2.71 → 2.77 |
| journal | 8 | 50.95 → 43.82 | 81,669 → 81,930 | 2.74 → 3.27 |
| journal | 32 | 61.19 → 51.37 | 113,538 → 112,898 | 2.96 → 3.83 |
| memory | 32 | 2.11 → 1.39 | 8,184 → 8,726 | 27.63 → 27.71 |

With 32 writers, the journal used 16% fewer allocation calls but
requested nearly as many bytes. More block writes were live together.
The new receiver also holds reusable payload buffers. At eight writers
the requested bytes increased slightly. The memory driver used fewer
calls and requested 6.6% more bytes.

### Reusing the reconstructed block

A write into one fixed-size chunk may preserve bytes to the left,
right or both. The chunked driver builds the complete block in a scratch
buffer. The journal queue and cache used to allocate another copy. The
[write path](../filesystems/mount-rs-chunked/src/lib.rs) now passes the
existing allocation to stores that support shared blocks. The cache and
queue keep the same size checks. Fully overwritten chunks still borrow
the caller's bytes, and a zero-filled block leaves a hole. Validating
a fixed-size layout also avoids constructing a new chunker and a copy
of its settings.

[Another six pairs](benchmarks/prism-write-reuse.csv) used the same
command, with `319f0112618b` as the baseline and `2bdd58a41126` as
the new allocation build. Both group independent writes. The table
shows medians of the journal windows. Percentages are medians of the
six paired changes in bytes per write.

| Writers | Calls/write before → after | Bytes/write before → after | Fewer bytes | Peak live MiB before → after |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 49.47 → 43.59 | 87,666 → 52,590 | 40.0% | 2.77 → 2.77 |
| 8 | 44.07 → 37.88 | 81,957 → 46,852 | 42.8% | 3.30 → 2.91 |
| 32 | 51.26 → 45.37 | 112,858 → 77,803 | 31.1% | 3.92 → 3.53 |

All six 32-writer pairs used fewer calls, fewer bytes and less peak
live memory. Peak live bytes still exceeded the earlier serial build
in the first experiment. Each writer grows its file by 64 pages, with
16 pages per chunk. Of every 16 writes, the last 15 rebuild a partial
chunk. Avoiding those copies alone saves an average of 34,560 bytes
per write. The 32-writer memory control changed by less than 0.2% in
requested bytes in each pair. On the journal, repeatedly overwriting
an entire 4 KiB file saved four calls and 396 bytes per operation.

### Checking elapsed time after sharing blocks

These [open-file tests](#writing-through-open-files) ran without the
allocation counter. Both builds grouped writes. The baseline was
`776a64768119` and the version sharing the scratch buffer was
`c5ceca98042f`. Each pair ran in alternating order on fresh journal
mounts. Steps count 4 KiB writes per writer. The sync rows used private
files and an extra `fsync` after every write. Every page was verified
again after remounting.

| Files | Writers | Steps | Writes/s before → after | p99 ms before → after | Higher rate | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| private | 1 | [128](benchmarks/prism-reuse-private.csv) | 1,319 → 1,345 | 4.7 → 3.9 | 4/6 | 4/6 |
| private | 8 | [128](benchmarks/prism-reuse-private.csv) | 2,837 → 2,711 | 9.7 → 9.4 | 2/6 | 2/6 |
| private | 32 | [128](benchmarks/prism-reuse-private.csv) | 3,698 → 2,935 | 39.1 → 80.9 | 1/6 | 2/6 |
| shared | 32 | [48](benchmarks/prism-reuse-shared.csv) | 864 → 848 | 136.2 → 103.8 | 4/6 | 4/6 |
| sync each | 8 | [32](benchmarks/prism-reuse-barrier.csv) | 2,358 → 2,174 | 9.6 → 32.0 | 3/6 | 2/6 |
| sync each | 32 | [32](benchmarks/prism-reuse-barrier.csv) | 2,901 → 2,305 | 52.9 → 75.9 | 1/6 | 3/6 |
| private | 1 | [512](benchmarks/prism-reuse-single.csv) | 1,160 → 1,206 | 4.5 → 3.1 | 4/8 | 6/8 |
| private | 32 | [256](benchmarks/prism-reuse-long.csv) | 3,902 → 3,803 | 23.3 → 38.7 | 2/8 | 1/8 |
| private | 8 | [512](benchmarks/prism-reuse-through.csv) | 3,305 → 3,258 | 8.1 → 10.5 | 3/4 | 3/4 |
| private | 32 | [512](benchmarks/prism-reuse-through.csv) | 4,097 → 4,633 | 27.2 → 22.2 | 3/4 | 2/4 |

At 32 writers, the 128-step and 256-step tests often ran more slowly
with sharing. At 256 steps the median paired change was −5.9% in rate
and +83.7% in p99. The 512-step tests reversed the throughput result
in three of four pairs. Fewer bytes allocated did not reliably give a
faster write or a shorter wait.

We also [sampled the server](benchmarks/prism-reuse-barriers.csv) on
the same guest, this time checking pages before unmount only. In three
pairs we traced just `fsync` and `fdatasync` from worker startup through
worker exit, excluding the final explicit sync and close. For 2,048 writes on 32 files, median sync
counts on the block pack went from 558 to 511 and on the metadata log
from 528 to 498. The traces slow down the server and can affect grouping.
Both builds often needed more than one sync of each file for eight writes.

In eight pairs of 12,288 writes without tracing, median minor page faults
fell from 119,438 to 48,837. Both versions wrote about 449 MiB according
to the server's `/proc/PID/io`. Median throughput fell from 2,223 to
2,059 writes/s and p99 rose from 94 to 112 ms. Guest-wide I/O pressure
varied substantially. Those counters include other tasks and cannot
attribute any particular pause to the journal.

### Starting the journal worker after polling ready writes

Even in a group of eight FUSE writes, the first block reaching an
idle journal could start a worker before the second write ran.
The [journal queue](../providers/mount-rs-journal/src/blocks.rs) can
now collect the blocks that are ready during the same call to
[`poll`](../src/storage/write_group.rs). At the end of that call it
posts the worker, including when some writers still need a read or
a lock to make progress. Neither a timer nor a minimum batch size
delays the first write. The queue keeps its existing page limit.
Responses still depend on completing both the block write and the
metadata commit. A cancelled first waiter cannot strand the rest of
the queue.

[Open-file results](benchmarks/prism-wave-steps.csv) compare two
baselines with a candidate that shares the block and defers the
worker until the end of the poll (`736211015eae`). The grouped
baseline (`776a64768119`) has the previous copy and immediate
submission. The sharing baseline (`c5ceca98042f`) already shares
the block. Its comparison isolates the effect of deferring submission.
Each series used fresh mounts, reversed order on even trials and
verified every page again after remounting. In total 498,176 pages
matched. The last two columns count pairs won by the candidate.

| Baseline | Files | Writers | Steps | Writes/s before → after | p99 ms before → after | Higher rate | Lower p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| grouped | private | 1 | 128 | 808 → 877 | 4.5 → 3.1 | 4/6 | 4/6 |
| grouped | private | 8 | 128 | 2,029 → 2,139 | 11.6 → 10.2 | 3/6 | 4/6 |
| grouped | private | 32 | 128 | 3,181 → 3,617 | 28.8 → 20.8 | 4/6 | 3/6 |
| grouped | sync each | 8 | 32 | 2,149 → 2,329 | 5.9 → 6.7 | 4/6 | 2/6 |
| grouped | sync each | 32 | 32 | 1,930 → 2,263 | 37.3 → 30.4 | 4/6 | 4/6 |
| grouped | private | 32 | 256 | 3,379 → 4,463 | 31.9 → 21.8 | 6/8 | 7/8 |
| grouped | shared | 32 | 48 | 641 → 528 | 159.1 → 307.3 | 4/6 | 3/6 |
| grouped | private | 1 | 512 | 623 → 734 | 7.3 → 5.8 | 4/8 | 4/8 |
| grouped | private | 8 | 512 | 2,065 → 1,837 | 32.7 → 68.2 | 3/4 | 2/4 |
| grouped | private | 32 | 512 | 1,995 → 3,080 | 101.2 → 91.0 | 4/4 | 3/4 |
| sharing | private | 32 | 256 | 1,107 → 1,497 | 136.0 → 103.3 | 4/6 | 4/6 |

At 32 writers and 256 steps, median paired changes were +33.6% in
throughput and −36.4% in p99 against the grouped baseline. With the
same block sharing in both builds they were +19.0% and −11.7%.
Compare within each pair. The VM host also ran other work, including
a build during part of the shared-file control. Across the two series,
the absolute rates differed more than the change under test. For the
shared file, the server grouped zero of 9,216 candidate writes. The
single-writer and eight-writer cases show no consistent latency win.

We [traced syncs](benchmarks/prism-wave-barriers.csv) again, four pairs
of 2,048 writes each on private files. Relative to the grouped baseline,
median sync counts on the block pack fell from 544.5 to 471.5 and on
the metadata log from 525 to 465. Both counts exceed the 256 syncs
per backing file needed if every group held eight writes. In eight
untraced pairs of 12,288 writes the median server CPU time fell from
3.56 to 3.03 seconds and minor faults from 88,930 to 48,875. The two
versions still wrote about 448 MiB each. These counters cover the
write interval before the explicit final sync, with readback before
unmount only.

[Six allocation pairs](benchmarks/prism-wave-bytes.csv) per baseline
used the same 64-step protocol as above. For 32 writers the candidate
(`b5a70231f787`) used 44.01 calls and 77,710 requested bytes per
write, down from 51.09 calls and 112,863 bytes on the grouped
baseline (`319f0112618b`). Median peak live memory fell from 3.90
to 3.64 MiB. Against the sharing baseline (`2bdd58a41126`), calls
per write fell from 45.05 to 43.88 with a change of only −0.1% in
requested bytes. A single writer requested 177 more bytes per write
in this implementation. Allocation counts and timings come from
separate builds.

### Verifying which writes can share the worker

A release build on macOS exposed an early submission in the preceding
prototype. With a single-thread Tokio runtime, the comparison between
a wake handle and its clone returned false on all 500 calls. As documented for
[`Waker::will_wake`](https://doc.rust-lang.org/std/task/struct.Waker.html#method.will_wake),
a negative result is possible for two handles to the same task. Here
the data pointer stayed the same and the function table changed.

The queue now compares the identity of the borrowed poll context. It
never dereferences the stored address or keeps it across a suspension.
This also keeps a new context that reuses the wake handle out of the
group. A busy worker can still process newly queued writes on its next
turn. A single write on an idle queue can start immediately.

The [two journal tests](../providers/mount-rs-journal/src/blocks.rs)
exercise cancellation of the first waiter and failure of an entire
group. The original macOS build failed 14 of 120 repetitions. Thirteen
times the worker had already taken at least one write. Once a write
completed before the injected failure. After the change both tests passed
in all 300 repetitions with the journal package alone and another
300 with the same combination of packages as the original failure.

### When a reader and an unmount overlap

To run the five opt-in kernel tests in parallel, use an isolated Linux
host with GNU dd and the FUSE prerequisites from the quick start. A
process blocked in a kernel request can outlive a test runner timeout.

```sh
MOUNT_RS_RUN_NATIVE_FUSE=1 ./scripts/cargo-shared test --release --locked \
    -p mount-rs-fuse --test native_mount -- --ignored --test-threads=5
./scripts/cargo-shared test --release --locked -p mount-rs-fuse --lib \
    fork_between_unregister_and_close -- --ignored
```

Two different failures showed up after the read workload finished or
the backend stopped.

* In one run all 64 readers and the concurrent stat loop got the right
  answers, but the session reported a transport error. Linux can
  [drop the waiter for a reply](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dev.c#L1887-L1899)
  before the unmount helper returns. In a diagnostic build we paused
  for 5 ms before replying to RELEASE after the last of 8,192 direct
  reads. In 4 of 30 runs the daemon reported ENOENT on a successful
  close reply after the mount had disappeared. Repeating with the fix
  exercised that race 37 times in 200 runs. All 200 passed.
  [The session](../transports/mount-rs-fuse/src/mount.rs) now recognizes
  that reply and [ENODEV on device read](https://man7.org/linux/man-pages/man4/fuse.4.html)
  during unmount. Failed closes, flushes, data replies and errors on
  active mounts keep their previous error handling.
* When a test injected a backend panic, a reader and four children
  remained in `request_wait_answer` after the timeout. A child can
  inherit both a file on a mount and the device that must answer its
  flush. An early fix closed registered devices in the child, but a
  fork can happen between unregistering a device and closing it.
  Holding that interval open in the second test above reproduced the
  inherited descriptor 25 times in 25 attempts. The
  [child process helper](../transports/mount-rs-fuse/README.md#starting-child-processes-with-active-linux-mounts)
  now also checks the child's actual descriptors through procfs.
  All 300 repeats closed the device before exec and kept an explicitly
  inherited descriptor open. This checks the inheritance window
  directly. We could not trace each child of the original stalled
  process to that window.

With both fixes, the five kernel tests passed 100 times with one to
five test threads. Then 200 groups of three simultaneous test processes
passed another 3,000 cases, including 4,915,200 direct reads. Neither
series left a FUSE connection in the guest. This exercises teardown on
one host. It does not measure how many active mounts a host can serve.

## Testing a shared filesystem

To exercise an existing shared mount, run upstream directly from the
same environment. Supply a new writable directory on the intended mount
and put the records on local disk.

```sh
"$py" -m prism_bench run agent.session --target "$shared_directory" \
    --set agents_per_rank=8 --set total_bytes=16777216 --set peer_reads=0 \
    --set duration_s=60 --set iterations="$steps" --out "$lab/shared" --json
```

Use [multiple real nodes](https://github.com/facebookresearch/prism/blob/1a215e48b5092d0e1ac73c8ac3369fcd17ffa37a/docs/quickstart.md#run-several-ranks)
and a filesystem supported for that topology to evaluate cross-node
behavior. Match the PRISM revision, parameters, driver, caching, sync
contract, machine and network before comparing to an external result.
[Archil's post](https://x.com/jhleath/status/2133593485261603250) does
not specify a reproducible plan in the accompanying text.
