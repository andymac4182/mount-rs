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
PROFILES = ("smoke", "selfcheck", "session", "tools", "git", "metadata", "checks", "replace")


def jobs(profile, agents, seconds, iterations, think_scale=0.1):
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
    elif profile == "git":
        # The one-rank case of examples/plans/git-clone.yaml.
        yield "workflow.git_clone", 1, dict(num_files=10000, cache="cold")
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


@contextmanager
def mounted(binary, driver, scratch, output):
    # Never recursively clean across a live mount or reuse a user path as one.
    work = Path(tempfile.mkdtemp(prefix="mrs-prism-", dir=scratch))
    target = work / "mnt"
    target.mkdir()
    proc = None
    try:
        if driver != "local":
            path = output / "mount.json"
            path.write_text(json.dumps(config(driver, work, target), indent=2) + "\n")
            with (output / "mount.log").open("xb") as log:
                proc = subprocess.Popen(
                    [binary, "mount", "--config", path], stdout=log, stderr=log,
                    stdin=subprocess.DEVNULL, start_new_session=True,
                )
            deadline = time.monotonic() + 30
            while not target.is_mount():
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"FUSE did not mount. See {output / 'mount.log'}")
                time.sleep(0.05)
        yield target
    finally:
        if proc is not None:
            stop(proc)
            if target.is_mount():
                subprocess.run(["fusermount3", "-u", target], check=True, timeout=15)
            # A failed rmdir preserves the directory for inspection.
            target.rmdir()
        shutil.rmtree(work)
        if proc is not None and proc.returncode != 0:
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
    if result:
        raise RuntimeError(f"PRISM selfcheck exit {result}. See {output / 'stderr.log'}")
    report = json.loads((output / "stdout.log").read_text())
    checks = report["checks"]
    if (
        (driver != "local" and not target.is_mount())
        or Path(report["target"]) != target or report["verdict"] != "pass"
        or report["rounds"] != 12 or report["file_size"] <= 0
        or sorted(c["name"] for c in checks) != ["read", "write"]
        or any(c["verdict"] != "pass" or c["writeback_errors"] for c in checks)
    ):
        raise ValueError(f"incomplete or failed selfcheck in {output}")
    return [
        dict(driver=driver, trial=trial, operation=c["name"], file_size=report["file_size"],
             rounds=report["rounds"], verdict=c["verdict"], rel_diff_fio=c["rel_diff_fio"],
             rel_diff_dd=c["rel_diff_dd"])
        for c in checks
    ]


def run_prism(driver, target, output, scenario, ranks, params, timeout):
    # PRISM groups by path_template. The env var names a stable target
    # across trials, while its value points at a fresh disposable mount.
    target_key = f"MOUNT_RS_PRISM_{driver.upper()}"
    prism = [sys.executable, "-m", "prism_bench"]
    command = prism + ["run", scenario, "--target", f"${target_key}", "--out", str(output), "--json"]
    for key, value in params.items():
        arg = value if isinstance(value, str) else json.dumps(value)
        command.extend(["--set", f"{key}={arg}"])
    if ranks > 1:
        command = prism + ["launch", "--ranks", str(ranks), "--"] + command
    result = run_command(command, output, timeout, env={**os.environ, target_key: str(target)})
    records = list(output.glob(f"{scenario}-*.json"))
    if result or len(records) != 1:
        raise RuntimeError(f"PRISM exit {result}, {len(records)} records. See {output}")
    return json.loads(records[0].read_text())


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
        }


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
    parser.add_argument("--agents", type=positive, nargs="+", default=[1], help="agents per rank in session and tools")
    parser.add_argument("--seconds", type=positive, default=60, help="steady phase duration in session and tools")
    parser.add_argument("--iterations", type=positive, default=30000, help="step limit per agent in session")
    parser.add_argument("--think-scale", type=float, choices=[0.0, 0.1], default=None,
                        help="tools only. Use 0 for back-to-back calls or 0.1 for scaled pauses (default)")
    parser.add_argument("--repeat", type=positive, default=1)
    parser.add_argument("--timeout", type=positive, default=1800, help="wall time limit per PRISM process in seconds")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("PRISM requires Linux mount information")
    if len(set(args.drivers)) != len(args.drivers) or len(set(args.agents)) != len(args.agents):
        parser.error("specify each driver and agent count only once")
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
    failures = 0
    summary = "selfcheck.csv" if args.profile == "selfcheck" else "phases.csv"
    with (out / summary).open("x", newline="") as stream:
        writer = None
        for group, (scenario, ranks, params) in enumerate(
            jobs(args.profile, args.agents, args.seconds, args.iterations,
                 args.think_scale if args.think_scale is not None else 0.1)
        ):
            for trial in range(1, args.repeat + 1):
                offset = (trial - 1 + group) % len(args.drivers)
                for driver in args.drivers[offset:] + args.drivers[:offset]:
                    label = f"{scenario}-{params.get('agents_per_rank', ranks)}-{trial}-{driver}"
                    output = out / label
                    output.mkdir()
                    print(f"Running {label}", flush=True)
                    try:
                        with mounted(binary, driver, scratch, output) as target:
                            if scenario == "selfcheck":
                                rows = selfcheck(driver, target, output, args.timeout, trial)
                            else:
                                record = run_prism(driver, target, output, scenario, ranks, params, args.timeout)
                                rows = list(measurements(record, target, driver, trial, scenario, ranks, params))
                    except (RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
                        print(f"FAILED {label} {exc}", file=sys.stderr, flush=True)
                        failures += 1
                        continue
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
    return int(failures > 0)


def terminate(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    sys.exit(main())
