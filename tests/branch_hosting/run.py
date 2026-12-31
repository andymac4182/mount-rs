#!/usr/bin/env python3
"""Exercise real database processes on private, mounted branch Drives."""

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from cluster import Cluster

HERE = Path(__file__).resolve().parent


def report(**record):
    print(json.dumps(record, sort_keys=True), flush=True)


def binary_hash(binary):
    with binary.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def report_run(binary, root, **settings):
    report(run=str(root), gate=Path(sys.argv[0]).stem, binary_sha256=binary_hash(binary),
           kernel=os.uname().release, **settings)


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def workload(args, mount, phase, label, *, owner=None):
    path = mount / args.engine
    if args.engine == "pglite":
        command = ["node", args.pglite]
    else:
        command = [sys.executable, "-B", HERE / (args.engine + ".py")]
        if args.engine == "sqlite":
            command += ["--journal", args.journal, "--synchronous", args.synchronous]
        else:
            command += ["--bin-dir", args.bin_dir, "--timeout", str(args.timeout)]
            if args.engine == "mysql":
                command += ["--check-pages"]
    command += ["--root", path, "--phase", phase, "--transactions", str(args.transactions)]
    start = time.monotonic()
    report(start=phase, engine=args.engine, host=label)
    # Let the engine harness handle its own timeout and clean up children.
    identity = {}
    if owner is not None:
        identity = dict(user=owner.pw_uid, group=owner.pw_gid, extra_groups=[])
    child = subprocess.Popen(command, stdout=subprocess.PIPE, text=True, start_new_session=True,
                             **identity,
                             env={**os.environ, "PGLITE_BRANCH_TIMEOUT_MS": str(1000 * args.timeout)})
    try:
        output, _ = child.communicate(timeout=args.timeout * 4 + 60)
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=30)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=10)
    require(child.returncode == 0, f"{args.engine} {phase} exited {child.returncode}: {output[-1600:]}")
    result = json.loads(output.strip().splitlines()[-1])
    report(host=label, elapsed_seconds=round(time.monotonic() - start, 3), workload=result)


@contextmanager
def hosted(c, node, name="main", cached=True, *, seed=False):
    gateway = c.gateway(node, name, cached)
    status_dir = c.path("worker-status")
    status_dir.mkdir()
    gateway["branch_worker_status_directory"] = str(status_dir)
    with c.serve(node, gateway) as server:
        live = json.loads(c.command("branch-worker-status", gateway).stdout)
        require(not live["stopped"] and live["workers"][0]["last_acknowledged_revision"] > 0,
                "missing live coordinator position")
        with c.mount(node) as path:
            yield path
    activity, stats = server.activity(), server.stats()
    require(len(activity) == 1 and activity[0]["drained"], "missing successful worker drain")
    receipt = activity[0]["receipt"]
    head = c.branch("status", name)["head"]
    require(receipt["repository"] == c.repository and receipt["branch_id"] == head["id"]
            and receipt["revision"] == head["revision"] and receipt["fence"] > 0,
            "drain receipt disagreed with the coordinator head")
    final_status = json.loads(c.command("branch-worker-status", gateway).stdout)
    require(final_status["stopped"] and final_status["workers"][0]["receipt"] == receipt,
            "operator status disagreed with shutdown receipt")
    require(len(stats) == int(cached), "unexpected cache configuration")
    require(all(item["cache_errors"] == 0 for item in stats), "gateway reported a cache error")
    if cached and node == "west" and name == "main":
        require(stats[0]["peer_hits"] > 0, "handoff did not exercise the peer cache")
    if not cached and not seed:
        require(activity[0]["activity"]["blocks_read"] > 0, "no backing reads on cold reopen")
    report(host=node, branch=name, cache=stats, workers=activity, requests=server.operations())


def exercise(c, args):
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "east", cached=not args.uncached, seed=True) as source:
            workload(args, source, "seed", "east")
            if args.bench:
                workload(args, source, "bench", "east")
        # Both the mount and writer are stopped. Only a published, closed
        # database can be used as a golden image.
        c.fork("clone")
    # Restart the catalog, move main to another host, and modify its clone
    # on the original host. Each client has its own kernel mount and token.
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "east", "clone", not args.uncached) as clone:
            with hosted(c, "west", cached=not args.uncached) as original:
                workload(args, clone, "mutate", "east")
                workload(args, original, "verify", "west")
                if args.bench and args.engine == "sqlite":
                    workload(args, original, "verify-bench", "west")
    # A cache can still return the right bytes after an incomplete upload.
    # Both heads must survive a fresh coordinator, gateways and mounts with
    # no worker caches. Verify the source again after the clone's last sync.
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "west", "clone", cached=False) as clone:
            workload(args, clone, "verify-mutated", "west")
            if args.bench and args.engine == "sqlite":
                workload(args, clone, "verify-bench", "west")
        with hosted(c, "east", cached=False) as original:
            workload(args, original, "verify", "east")
            if args.bench and args.engine == "sqlite":
                workload(args, original, "verify-bench", "east")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--engine", choices=["sqlite", "pglite", "postgres", "mysql"], required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--bin-dir", type=Path)
    parser.add_argument("--pglite", type=Path, default=HERE.parent / "pglite" / "branch-hosting.mjs")
    parser.add_argument("--transport", choices=["nfs", "fuse"], default="nfs")
    parser.add_argument("--journal", choices=["DELETE", "WAL"], default="DELETE")
    parser.add_argument("--synchronous", choices=["FULL", "EXTRA"], default="FULL")
    parser.add_argument("--block-bytes", type=int, default=16384)
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--transactions", type=int, default=32)
    parser.add_argument("--packed", action="store_true")
    parser.add_argument("--uncached", action="store_true")
    parser.add_argument("--deferred", action="store_true")
    parser.add_argument("--buffered", action="store_true")
    parser.add_argument("--bench", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or (args.engine in ("postgres", "mysql") and not args.bin_dir):
        parser.error("run as an unprivileged user, supply --bin-dir for postgres and mysql")
    if not (1 <= args.timeout <= 3600 and 1 <= args.transactions <= 1024):
        parser.error("timeout must be 1..3600, transactions must be 1..1024")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix=args.engine + "-", dir=args.work_dir)).resolve()
    options = dict(journal=args.journal, synchronous=args.synchronous) if args.engine == "sqlite" else {}
    report_run(args.binary, root, engine=args.engine, bench=args.bench, transactions=args.transactions,
               deferred=args.deferred or args.buffered, buffered=args.buffered, cached=not args.uncached,
               transport=args.transport, packed=args.packed, block_bytes=args.block_bytes, **options)
    c = Cluster(args.binary, root, args.transport, args.block_bytes, args.packed,
                args.deferred, args.buffered)
    exercise(c, args)
    report(result="pass", engine=args.engine)


if __name__ == "__main__":
    def stop(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    main()
