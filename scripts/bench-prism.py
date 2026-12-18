"""Run upstream PRISM on fresh Linux mount-rs FUSE mounts and a local control."""

import argparse
from contextlib import contextmanager
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time


DRIVERS = ("local", "memory", "host", "sqlite", "journal")
PROFILES = ("smoke", "selfcheck", "session", "tools", "git", "metadata", "pages", "checks", "replace", "sqlite")
SQLITE_MODES = ("private-wal", "private-delete", "host-wal")


def jobs(profile, agents, seconds, iterations, think_scale=0.1, *,
         ranks=(1,), sqlite_mode="private-wal", transactions=200, git=None):
    """Only translate parameters. PRISM does the IO, timing and verification."""
    if profile == "selfcheck":
        yield "selfcheck", 1, {}
    elif profile == "smoke":
        yield "agent.session", 1, dict(
            num_files=32, total_bytes=524288, iterations=4, duration_s=None, peer_reads=0
        )
    elif profile == "session":
        # Upstream examples/plans/agents-per-node.yaml, one rank on one node.
        for n in agents:
            yield "agent.session", 1, dict(
                num_files=1000, total_bytes=16777216, start_method="copy", search="pick",
                search_files=20, edit_files=2, note_size=256, peer_reads=0, think_ms=0,
                keep=False, iterations=iterations, duration_s=seconds, share="private",
                agents_per_rank=n,
            )
    elif profile == "tools":
        for n in agents:
            yield "agent.tools", 1, dict(
                tree_profile="repo-small@1", mix="bash-only@1", think_profile="public-openhands@1",
                think_scale=think_scale, duration_s=seconds, agents_per_rank=n,
            )
    elif profile == "sqlite":
        # SQLite is the client here, independent of the mount's storage.
        # Use fixed work unless the caller requests a stonewall.
        share, journal = sqlite_mode.split("-")
        params = dict(share=share, journal=journal, synchronous="full", row_size=256,
                      busy_timeout_ms=30000, txns_per_rank=transactions, duration_s=seconds)
        if share == "host":
            params.update(readers_per_rank=1, read_interval_ms=1000)
        for n in ranks:
            yield "swarm.sqlite", n, params
    elif profile == "git":
        # Default to the one-rank case of examples/plans/git-clone.yaml.
        for n in ranks:
            yield "workflow.git_clone", n, {"num_files": 10000, "cache": "cold", **(git or {})}
    elif profile == "pages":
        # Exercise directory replies and file data separately. A cold
        # buffered read makes one pass so no second pass can hit page cache.
        yield "metadata.list", 1, dict(files_per_rank=256, listings=256,
                                       stat_entries=False, duration_s=None)
        yield "data.read", 1, dict(files_per_rank=128, file_size=[1048576], block_size=131072,
                                   cache="cold", io_mode="buffered", duration_s=None)
    elif profile == "metadata":
        for op in ("create", "stat", "rename", "delete"):
            yield f"metadata.{op}", 1, dict(files_per_rank=1000)
    elif profile == "replace":
        # More readers and shorter writes in the lookup / open race.
        yield "coord.replace", 4, dict(replaces=500, file_size=4096, placement="same_node")
    elif profile == "checks":
        # Two processes on the same kernel mount do not test cross-node caching.
        yield "coord.replace", 2, dict(replaces=100, placement="same_node")
        yield "coord.pingpong", 2, dict(rounds=100, pairing="same_node")
        yield "coord.claim", 2, dict(tasks_per_rank=100)
        yield "coord.append", 2, dict(records_per_rank=100)
        yield "coord.lock", 2, dict(ops_per_rank=100, duration_s=None)


def config(driver, work, target):
    spec = {"kind": driver}
    if driver == "sqlite":
        # A brand new SQLite virtual root otherwise starts as uid/gid 0.
        spec.update(database=str(work / "state.db"), uid=os.getuid(), gid=os.getgid())
    elif driver == "host":
        (work / "host").mkdir()
        spec["root"] = str(work / "host")
    elif driver == "journal":
        spec = {"kind": "splitstore", "storage": {
            "local_journal": {
                "directory": str(work / "journal"),
                "paired_checkpoints": True,
                "reuse_after_bytes": 64 * 1024 * 1024,
            },
            "owner": "prism",
            "chunk_size_bytes": 65536,
            "block_cache": {"max_bytes": 1048576, "max_entries": 16},
        }}
    return {"version": 1, "transport": "fuse", "quiet": True,
            "mountpoint": str(target), "driver": spec}


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def attached_fuse(target, mountinfo):
    # stat(2) can fail with ENOTCONN after the daemon dies. Check the
    # kernel mount table without touching the disconnected mountpoint.
    name = os.fsencode(target.parent.resolve() / target.name)
    for byte in (b"\\", b" ", b"\t", b"\n"):
        name = name.replace(byte, b"\\%03o" % byte[0])
    for line in mountinfo:
        mount, _, fs = line.partition(b" - ")
        fields = mount.split()
        if len(fields) >= 5 and fields[4] == name and fs.split():
            return fs.split()[0].split(b".")[0] in (b"fuse", b"fuseblk")
    return False


@contextmanager
def mounted(binary, driver, scratch, output, *, env=None, backing=None):
    with mount_session(binary, driver, scratch, output, env=env, backing=backing) as (target, _):
        yield target


@contextmanager
def mount_session(binary, driver, scratch, output, *, env=None, backing=None, crash_lease_ms=None):
    """Only the explicit journal recovery check expects a killed server."""
    if crash_lease_ms is not None and (
        driver != "journal" or backing is None or crash_lease_ms < 1000
    ):
        raise ValueError("a crash check requires retained journal storage and a lease")
    # A caller checking a restart can retain storage separately from
    # the mountpoint. Cleanup below only owns the fresh work directory.
    if backing is not None and driver not in ("journal", "sqlite"):
        raise ValueError("only journal and sqlite support a retained store")
    # Never recursively clean across a live mount or reuse a user path as one.
    work = Path(tempfile.mkdtemp(prefix="mrs-prism-", dir=scratch))
    target = work / "mnt"
    target.mkdir()
    proc = None
    try:
        if driver != "local":
            path = output / "mount.json"
            root = work if backing is None else backing
            spec = config(driver, root, target)
            if crash_lease_ms is not None:
                spec["driver"]["storage"].update(lease_ttl_ms=crash_lease_ms, owner="before-crash")
            path.write_text(json.dumps(spec, indent=2) + "\n")
            with (output / "mount.log").open("xb") as log:
                proc = subprocess.Popen(
                    [binary, "mount", "--config", path], stdout=log, stderr=log,
                    stdin=subprocess.DEVNULL, start_new_session=True, env=env,
                )
            deadline = time.monotonic() + 30
            while not target.is_mount():
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"FUSE did not mount. See {output / 'mount.log'}")
                time.sleep(0.05)
        yield target, proc
    finally:
        if proc is not None:
            stop(proc)
            if proc.returncode and sys.platform == "linux":
                with open("/proc/self/mountinfo", "rb") as table:
                    attached = attached_fuse(target, table)
            else:
                attached = target.is_mount()
            if attached:
                subprocess.run(["fusermount3", "-u", target], check=True, timeout=15)
            # A failed rmdir preserves the directory for inspection.
            target.rmdir()
        shutil.rmtree(work)
        expected = 0 if crash_lease_ms is None else -signal.SIGKILL
        if proc is not None and proc.returncode != expected:
            raise RuntimeError(f"mount-rs exited {proc.returncode}. See {output / 'mount.log'}")


def run_command(command, output, timeout, env=None):
    (output / "command.json").write_text(json.dumps(command) + "\n")
    with (output / "stdout.log").open("xb") as stdout, (output / "stderr.log").open("xb") as stderr:
        proc = subprocess.Popen(
            command, stdout=stdout, stderr=stderr, start_new_session=True, env=env,
        )
        try:
            return proc.wait(timeout=timeout)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()


def selfcheck(driver, target, output, timeout, trial):
    """Ask upstream to cross-check its data rates against fio and dd."""
    if driver != "local" and not target.is_mount():
        raise ValueError("missing FUSE mount before selfcheck")
    command = [sys.executable, "-m", "prism_bench", "selfcheck", "--target", str(target), "--json"]
    result = run_command(command, output, timeout)
    # With --json, upstream emits complete comparisons on stdout even for
    # exit 5. Preserve both directions for diagnosis and fail the run below.
    if result not in (0, 5):
        raise RuntimeError(f"PRISM selfcheck exit {result}. See {output}")
    report = json.loads((output / "stdout.log").read_text())
    if result:
        error = report.get("error", {})
        if error.get("kind") not in ("selfcheck_inconclusive", "selfcheck_out_of_band"):
            raise RuntimeError(f"unexpected selfcheck failure. See {output}")
        checks = error["details"]
    else:
        if Path(report["target"]) != target or report["verdict"] != "pass" or report["rounds"] != 12:
            raise ValueError(f"incomplete or failed selfcheck in {output}")
        checks = report["checks"]
    if (
        (driver != "local" and not target.is_mount())
        or sorted(c["name"] for c in checks) != ["read", "write"]
        or checks[0]["file_size"] <= 0 or checks[1]["file_size"] != checks[0]["file_size"]
        or any(len(c["samples"][tool]) != 12 for c in checks for tool in ("prism", "fio", "dd"))
        or (not result and (
            report["file_size"] != checks[0]["file_size"]
            or any(c["verdict"] != "pass" or c["writeback_errors"] for c in checks)
        ))
    ):
        raise ValueError(f"incomplete or failed selfcheck in {output}")
    return [
        dict(driver=driver, trial=trial, operation=c["name"], file_size=c["file_size"],
             rounds=12, verdict=c["verdict"], rel_diff_fio=c["rel_diff_fio"],
             rel_diff_dd=c["rel_diff_dd"], ratio_low=c["interval"][0], ratio_high=c["interval"][1],
             writeback_errors=len(c["writeback_errors"]), selfcheck_exit=result)
        for c in checks
    ]


def target_variable(driver):
    return f"MOUNT_RS_PRISM_{driver.upper()}"


def rotations(groups, drivers, repeat):
    """Balance the order of short comparisons without a qualification plan."""
    for group, (scenario, ranks, params) in enumerate(groups):
        for trial in range(1, repeat + 1):
            offset = (trial - 1 + group) % len(drivers)
            for driver in drivers[offset:] + drivers[:offset]:
                yield scenario, ranks, params, trial, driver, None


def native_plan(groups, drivers, repeat, profile):
    """JSON is valid YAML. Let upstream validate the plan and assign job IDs."""
    tasks = []
    for scenario, ranks, params in groups:
        # A single matrix keeps all levels of the same sweep together.
        matrix = {}
        fixed = {"ranks": ranks}
        if scenario in ("swarm.sqlite", "workflow.git_clone"):
            if tasks:
                continue
            matrix["ranks"] = [n for _, n, _ in groups]
            fixed = {}
        elif "agents_per_rank" in params:
            if tasks:
                continue
            matrix["agents_per_rank"] = [p["agents_per_rank"] for _, _, p in groups]
            params = {k: v for k, v in params.items() if k != "agents_per_rank"}
        for driver in drivers:
            tasks.append(dict(name=f"{scenario}-{driver}".replace(".", "-"), scenario=scenario,
                              params=params, matrix=matrix, target=driver, **fixed))
    return {
        "schema": "prism.plan/v1", "name": f"mount-rs-{profile}",
        "intent": f"Measure {profile} on fresh mounts in one Linux environment.",
        "targets": {d: "$" + target_variable(d) for d in drivers},
        "defaults": {"repeat": repeat}, "jobs": tasks,
    }


def planned_trials(groups, drivers, repeat, profile, out, timeout):
    plan = native_plan(groups, drivers, repeat, profile)
    path = out / "plan.yaml"
    path.write_text(json.dumps(plan, indent=2) + "\n")
    logs = out / "expansion"
    logs.mkdir()
    command = [sys.executable, "-m", "prism_bench", "plan", "expand", str(path),
               "--out", str(out), "--json"]
    if run_command(command, logs, timeout):
        raise RuntimeError(f"PRISM plan expansion failed. See {logs}")
    expanded = json.loads((logs / "stdout.log").read_text())
    # Check the full schedule before starting the first mount. Keep the
    # upstream order, including the zero-based repeat index in each job.
    pending = {(s, r, p.get("agents_per_rank"), t, "$" + target_variable(d)): (s, r, p, t, d)
               for s, r, p, t, d, _ in rotations(groups, drivers, repeat)}
    trials = []
    for entry in expanded["jobs"]:
        job = Path(entry["path"])
        spec = json.loads(job.read_text())
        key = (spec["scenario"], spec["ranks"], spec["params"].get("agents_per_rank"),
               spec["repeat_index"] + 1, spec["target"])
        if (entry["job_id"] != spec["job_id"] or job != out / "jobs" / spec["job_id"] / "job.json"
                or key not in pending or spec["params"] != pending[key][2]):
            raise ValueError(f"unexpected or duplicate PRISM job {job}")
        trials.append((*pending.pop(key), job))
    if pending:
        raise ValueError(f"missing {len(pending)} PRISM jobs")
    return trials


def run_prism(driver, target, output, scenario, ranks, params, timeout, job=None):
    # PRISM groups by path_template. The env var names a stable target
    # across trials, while its value points at a fresh disposable mount.
    target_key = target_variable(driver)
    prism = [sys.executable, "-m", "prism_bench"]
    command = prism + ["run", scenario, "--out", str(output), "--json"]
    if job:
        command.extend(["--job", str(job)])
    else:
        command.extend(["--target", f"${target_key}"])
        for key, value in params.items():
            arg = value if isinstance(value, str) else json.dumps(value)
            command.extend(["--set", f"{key}={arg}"])
    if ranks > 1:
        command = prism + ["launch", "--ranks", str(ranks), "--"] + command
    result = run_command(command, output, timeout, env={**os.environ, target_key: str(target)})
    records = list(output.glob(f"{scenario}-*.json"))
    if result or len(records) != 1:
        raise RuntimeError(f"PRISM exit {result}, {len(records)} records. See {output}")
    record = json.loads(records[0].read_text())
    if job and record.get("job_id") != job.parent.name:
        raise ValueError(f"PRISM record does not match {job}")
    return record


def measurements(record, target, driver, trial, scenario, ranks, params):
    """Reject an incomplete run, a changed workload, or a silent fallback to local disk."""
    fs = record["target"]
    if (
        record["scenario"] != scenario
        or record["ranks"]["world_size"] != ranks
        or any(record["params"][key] != value for key, value in params.items())
        or Path(fs["path"]) != target
        or (driver != "local" and fs["fs_type"].split(".")[0] != "fuse")
        or record["status"] != "ok" or record.get("error") is not None
        or not record["findings_complete"]
        or record["writeback_errors"]
        or record["teardown"] != "done"
    ):
        raise ValueError(f"unexpected or incomplete PRISM record {record['run_id']}")
    phases = [p for p in record["phases"] if p["kind"] == "measured"]
    # In coord.claim an ENOENT is the expected loser of a rename race. PRISM
    # checks that exactly one rank owns each claimed task after both ranks stop.
    allowed = {"ENOENT"} if scenario == "coord.claim" else set()
    checks = record["semantics"]
    if (scenario.startswith("coord.") and not checks) or any(
        check["violations"] or not check["checked"] for check in checks
    ):
        raise ValueError(f"missing or failed semantics checks in {record['run_id']}")
    if not phases or any(p["ops"] <= 0 or set(p["errno_counts"]) - allowed for p in phases):
        raise ValueError(f"missing phases or IO errors in {record['run_id']}")
    if params.get("duration_s") and any(p["exhausted_ranks"] for p in phases):
        raise ValueError(f"work exhausted before timeout in {record['run_id']}. Increase the iteration limit")
    if scenario == "metadata.list" and (
        len(phases) != 1 or phases[0]["name"] != "list" or phases[0]["ops"] != params["listings"] * ranks
    ):
        raise ValueError(f"incomplete directory scans in {record['run_id']}")
    if scenario == "data.read":
        size, = params["file_size"]
        files = params["files_per_rank"] * ranks
        if (
            len(phases) != 1 or phases[0]["name"] != f"read-{size}"
            or phases[0]["ops"] != files or phases[0]["bytes"] != files * size
        ):
            raise ValueError(f"incomplete dataset read in {record['run_id']}")
    extra = {}
    if scenario == "workflow.git_clone":
        mode = params.get("mode", "clone")
        events = params.get("events", 5)
        size = 0 if mode == "status" else params.get("total_bytes", 64 * 1024 * 1024)
        if len(phases) != 1 or phases[0]["name"] != mode:
            raise ValueError(f"missing Git {mode} phase in {record['run_id']}")
        phase = phases[0]
        child = phase.get("child") or {}
        if (
            phase["ops"] != ranks * events or phase["bytes"] != ranks * events * size
            or child.get("children") != ranks * events or child.get("groups_live") != 0
        ):
            raise ValueError(f"incomplete Git {mode} in {record['run_id']}")
        extra.update(git_files=params.get("num_files", 10000), git_events=events,
                     git_cache=params["cache"], git_index=params.get("index", "fresh") if mode == "status" else "",
                     git_tree_bytes=params.get("total_bytes", 64 * 1024 * 1024))
    if scenario == "swarm.sqlite":
        if len(phases) != 1 or phases[0]["name"] != "txn":
            raise ValueError(f"missing SQLite transactions in {record['run_id']}")
        count = phases[0]["ops"]
        limit = params["txns_per_rank"] * ranks
        if count > limit or (params["duration_s"] is None and count != limit):
            raise ValueError(f"unexpected SQLite transaction count in {record['run_id']}")
        writers = phases[0].get("per_rank") or []
        progress = [writer["ops"] for writer in writers]
        if (
            sorted(writer["rank"] for writer in writers) != list(range(ranks))
            or sum(progress) != count or min(progress) <= 0 or max(progress) > params["txns_per_rank"]
        ):
            raise ValueError(f"unexpected SQLite writer progress in {record['run_id']}")
        extra["sqlite_min_commits"] = min(progress)
        extra["sqlite_max_commits"] = max(progress)
        # The first transaction can wait behind thousands of short commits
        # without changing the p99 of the whole run.
        onset = phases[0].get("onset_latency") or {}
        if onset.get("n") != ranks or onset.get("max_ns") is None:
            raise ValueError(f"missing SQLite first transactions in {record['run_id']}")
        extra["sqlite_first_p50_ns"] = onset.get("p50_ns")
        extra["sqlite_first_max_ns"] = onset["max_ns"]
        hazards = phases[0].get("hazards") or {}
        locks = hazards.get("lock_wait") or {}
        if params["share"] == "host" and (
            locks.get("contenders") != ranks or locks.get("acquisitions") != count
        ):
            raise ValueError(f"missing SQLite lock measurements in {record['run_id']}")
        if params["share"] == "host":
            share, fairness, starved = (locks.get(k) for k in ("wait_share", "jain_fairness", "starved"))
            if (
                type(starved) is not int or not 0 <= starved <= ranks
                or type(share) not in (int, float) or not 0 <= share <= 1
                or (ranks > 1 and (type(fairness) not in (int, float) or not 0 < fairness <= 1 + 1e-12))
            ):
                raise ValueError(f"invalid SQLite lock fairness in {record['run_id']}")
        for field in ("wait_p50_ns", "wait_p99_ns", "wait_max_ns", "waits_over_1s", "waits_over_10s",
                      "hold_p50_ns", "hold_p99_ns", "hold_max_ns", "wait_share", "jain_fairness", "starved"):
            extra["sqlite_" + field] = locks.get(field)
        sqlite = hazards.get("sqlite") or {}
        if params["share"] == "host" and (
            sqlite.get("writers") != ranks or sqlite.get("readers") != ranks or not sqlite.get("reads")
        ):
            raise ValueError(f"missing SQLite writers or readers in {record['run_id']}")
        extra["sqlite_mode"] = f"{params['share']}-{params['journal']}"
        # PRISM omits aggregate reader and retry statistics for private
        # databases with one writer per rank. Preserve missing values.
        for field in ("busy_retries", "reads", "reader_busy_retries", "read_p99_ns", "read_max_ns", "wal_bytes_max"):
            extra["sqlite_" + field] = sqlite.get(field)
    for p in phases:
        latency = p["latency"] or {}
        yield {
            "driver": driver, "fs_type": fs["fs_type"], "trial": trial,
            "scenario": scenario, "ranks": ranks, "agents": params.get("agents_per_rank", ""),
            "phase": p["name"], "ops": p["ops"], "wall_ns": p["wall_ns"],
            "ops_per_s": p["ops_per_s"], "p50_ns": latency.get("p50_ns"),
            "p99_ns": latency.get("p99_ns"), "max_ns": latency.get("max_ns"),
            "exhausted_ranks": p["exhausted_ranks"], "quality": p["timing_quality"],
            "checked": sum(c["checked"] for c in checks), "lost_claims": p["errno_counts"].get("ENOENT", 0),
            "verify_ns": record["verify_ns"], "source_digest": record["tool"]["source_digest"],
            "run_id": record["run_id"],
            **extra,
        }


def complete_report(directory, jobs):
    """Require one matching successful record per requested job."""
    if not all((directory / name).is_file() for name in ("index.html", "disclosure.json", "summary.json")):
        return False
    summary = json.loads((directory / "summary.json").read_text())
    runs = summary["runs"]
    return (
        summary["verdict"] == "pass" and not summary["missing_jobs"] and not summary["failed_phases"]
        and not summary["writeback"] and len(runs) == len(jobs)
        and {run["job_id"] for run in runs} == {job.parent.name for job in jobs}
        and all(run["status"] == "ok" and not run["wrong_work"] for run in runs)
    )


def positive(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="release mount-rs executable")
    parser.add_argument("--out", type=Path, required=True, help="new directory for PRISM records and logs")
    parser.add_argument("--scratch", type=Path, help="existing parent for temporary stores (default: output directory)")
    parser.add_argument("--drivers", choices=DRIVERS, nargs="+", default=["local", "journal"])
    parser.add_argument("--profile", choices=PROFILES, default="smoke")
    parser.add_argument("--native-plan", action="store_true",
                        help="expand a PRISM plan, run its jobs in order and generate the upstream report")
    parser.add_argument("--agents", type=positive, nargs="+", help="agents per rank in session and tools (default 1)")
    parser.add_argument("--seconds", type=positive,
                        help="steady phase duration. Defaults to 60 for session and tools, fixed work for sqlite")
    parser.add_argument("--ranks", type=positive, nargs="+", help="processes in sqlite or git (default 1)")
    parser.add_argument("--git-mode", choices=("clone", "worktree", "status"), help="default clone")
    parser.add_argument("--git-index", choices=("fresh", "stale"), help="status only (default fresh)")
    parser.add_argument("--git-files", type=positive, help="files per checkout (default 10000)")
    parser.add_argument("--git-bytes", type=positive, help="bytes in the Git tree (default 67108864)")
    parser.add_argument("--git-events", type=positive, help="commands per rank (default 5)")
    parser.add_argument("--git-cache", choices=("cold", "warm", "as-is"), help="client cache (default cold)")
    parser.add_argument("--sqlite-mode", choices=SQLITE_MODES,
                        help="client database sharing and journal mode (default private-wal)")
    parser.add_argument("--transactions", type=positive, help="commits per sqlite rank (default 200)")
    parser.add_argument("--iterations", type=positive, help="step limit per agent in session (default 30000)")
    parser.add_argument("--think-scale", type=float, choices=[0.0, 0.1], default=None,
                        help="tools only. Use 0 for back-to-back calls or 0.1 for scaled pauses (default)")
    parser.add_argument("--repeat", type=positive, default=1)
    parser.add_argument("--timeout", type=positive, default=1800, help="wall time limit per PRISM process in seconds")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("PRISM requires Linux mount information")
    if args.agents and args.profile not in ("session", "tools"):
        if args.profile in ("sqlite", "git"):
            parser.error(f"use --ranks for {args.profile}")
        parser.error("--agents applies only to session and tools")
    if args.seconds and args.profile not in ("session", "tools", "sqlite"):
        parser.error("--seconds applies only to session, tools and sqlite")
    if args.iterations and args.profile != "session":
        parser.error("--iterations applies only to session")
    agents = args.agents or [1]
    if len(set(args.drivers)) != len(args.drivers) or len(set(agents)) != len(agents):
        parser.error("specify each driver and agent count only once")
    if args.profile != "sqlite" and (args.sqlite_mode or args.transactions):
        parser.error("--sqlite-mode and --transactions apply only to sqlite")
    git = dict(mode=args.git_mode, index=args.git_index, cache=args.git_cache,
               events=args.git_events, num_files=args.git_files, total_bytes=args.git_bytes)
    git = {k: v for k, v in git.items() if v is not None}
    if git and args.profile != "git":
        parser.error("Git options apply only to git")
    if args.git_index and args.git_mode != "status":
        parser.error("--git-index requires --git-mode status")
    if args.ranks and args.profile not in ("sqlite", "git"):
        parser.error("--ranks applies only to sqlite and git")
    if args.ranks and len(set(args.ranks)) != len(args.ranks):
        parser.error("specify each rank count only once")
    if args.native_plan and args.profile == "selfcheck":
        parser.error("run selfcheck separately before the plan")
    if args.think_scale is not None and args.profile != "tools":
        parser.error("--think-scale applies only to tools")
    if args.drivers != ["local"] and not (args.binary and args.binary.is_file()):
        parser.error("--binary is required for mount-rs drivers")
    out = args.out.resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    scratch = args.scratch.resolve(strict=True) if args.scratch else out
    binary = args.binary.resolve() if args.binary else None
    manifest = {"args": sys.argv[1:]}
    if binary:
        with binary.open("rb") as src:
            h = hashlib.sha256()
            for chunk in iter(lambda: src.read(1024 * 1024), b""):
                h.update(chunk)
            manifest["binary_sha256"] = h.hexdigest()
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    seconds = args.seconds if args.profile == "sqlite" else args.seconds or 60
    groups = list(jobs(args.profile, agents, seconds, args.iterations or 30000,
                       args.think_scale if args.think_scale is not None else 0.1,
                       ranks=args.ranks or [1], sqlite_mode=args.sqlite_mode or "private-wal",
                       transactions=args.transactions or 200, git=git))
    if args.native_plan:
        trials = planned_trials(groups, args.drivers, args.repeat, args.profile, out, args.timeout)
    else:
        trials = rotations(groups, args.drivers, args.repeat)
    records = []
    failures = 0
    summary = "selfcheck.csv" if args.profile == "selfcheck" else "phases.csv"
    with (out / summary).open("x", newline="") as stream:
        writer = None
        for scenario, ranks, params, trial, driver, job in trials:
            label = f"{scenario}-{params.get('agents_per_rank', ranks)}-{trial}-{driver}"
            output = out / label
            output.mkdir()
            print(f"Running {label}", flush=True)
            try:
                with mounted(binary, driver, scratch, output) as target:
                    if scenario == "selfcheck":
                        rows = selfcheck(driver, target, output, args.timeout, trial)
                    else:
                        record = run_prism(driver, target, output, scenario, ranks, params, args.timeout, job)
                        rows = list(measurements(record, target, driver, trial, scenario, ranks, params))
            except (RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
                print(f"FAILED {label} {exc}", file=sys.stderr, flush=True)
                failures += 1
                continue
            finally:
                if job:
                    records.extend(output.glob(f"{scenario}-*.json"))
            if scenario == "selfcheck" and rows[0]["selfcheck_exit"]:
                print(f"FAILED {label} PRISM selfcheck exit {rows[0]['selfcheck_exit']}. See {output}",
                      file=sys.stderr, flush=True)
                failures += 1
            for row in rows:
                if writer is None:
                    writer = csv.DictWriter(stream, fieldnames=list(row))
                    writer.writeheader()
                writer.writerow(row)
                if scenario == "selfcheck":
                    print(row["operation"], row["verdict"], row["rel_diff_fio"], flush=True)
                else:
                    print(row["phase"], row["ops"], row["ops_per_s"], row["quality"], flush=True)
            stream.flush()
    if args.native_plan:
        logs = out / "report-log"
        logs.mkdir()
        if records:
            command = [sys.executable, "-m", "prism_bench", "report", "--plan", str(out / "plan.yaml"),
                       "--out", str(out / "report"), *map(str, records)]
            jobs_run = [trial[-1] for trial in trials]
            if run_command(command, logs, args.timeout) or not complete_report(out / "report", jobs_run):
                print(f"Failed or incomplete PRISM report. See {logs}", file=sys.stderr)
                failures += 1
        else:
            print("No PRISM records to report", file=sys.stderr)
            failures += 1
    return int(failures > 0)


def terminate(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    sys.exit(main())
