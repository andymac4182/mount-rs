#!/usr/bin/env python3
"""Withhold a completed COMMIT's final barrier reply and lose the serving stack."""
import argparse
import multiprocessing
import os
from pathlib import Path
import signal
import sys
import tempfile

from cluster import Cluster, run
from faults import replacement
from partition import link
from run import report, report_run, require
import sqlite


def writer(pipe, path, journal, sync):
    with sqlite.connect(path, journal, create=True, synchronous=sync) as db:
        db.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)")
        db.execute("INSERT INTO ledger VALUES (1, 7)")
        # Keep an established WAL open. A new WAL could sync just its header.
        db.execute("BEGIN IMMEDIATE")
        db.execute("UPDATE ledger SET amount=amount-2 WHERE id=1")
        db.execute("INSERT INTO ledger VALUES (2, 2)")
        pipe.send("ready")
        require(sqlite.receive(pipe) == "go", "missing commit signal")
        db.execute("COMMIT")
        pipe.send("acknowledged")
        pipe.recv()


def verify(root, journal, sync, recovered):
    path, _ = sqlite.database(root / "ledger", "verify")
    with sqlite.connect(path, journal, synchronous=sync) as db:
        sqlite.integrity(db)
        rows = [(1, 5), (2, 2)]
        if recovered:
            rows.append((3, 11))
        require(db.execute("SELECT * FROM ledger ORDER BY id").fetchall() == rows,
                "expected every change from the committed transfer exactly once")
        if not recovered:
            db.execute("INSERT INTO ledger VALUES (3, 11)")
        sqlite.checkpoint(db, journal)


def crash_during(c, journal, sync, workload, barrier, occurrence=1):
    """Freeze a synchronous SQLite call at a successful gateway operation."""
    with c.serve("catalog", c.coordinator()) as catalog, c.serve("east", c.gateway("east")) as gateway:
        root, config = c.mount_config("east")
        baseline = None

        def completed():
            # Success is logged after the dispatcher's sync barrier, before
            # writing the reply. Do not depend on guessing a packet number.
            return baseline is not None and gateway.operations()[barrier] >= baseline + occurrence

        with link(config, "replies", drop_after=completed) as cut:
            with c.launch("mount-remote", config, f"mounted {root}") as client:
                require(os.path.ismount(root), "missing kernel mount")
                path, _ = sqlite.database(root / "ledger", "seed")
                ctx = multiprocessing.get_context("spawn")
                parent, child = ctx.Pipe()
                process = ctx.Process(target=workload, args=(child, path, journal, sync), daemon=True)
                process.start()
                child.close()
                try:
                    require(sqlite.receive(parent) == "ready", "missing transaction")
                    baseline = gateway.operations()[barrier]
                    parent.send("go")
                    require(cut.wait(30), "server never logged the expected successful barrier")
                    require(process.is_alive() and not parent.poll(0.2), "SQLite call already returned")
                    report(completed=barrier, occurrence=occurrence, acknowledged=False)
                finally:
                    # The writer may be blocked in the kernel. Kill the client
                    # before joining it. No service gets a clean shutdown.
                    process.kill()
                    try:
                        client.stop(crash=True)
                        gateway.stop(crash=True)
                        catalog.stop(crash=True)
                    finally:
                        process.join(timeout=10)
                        parent.close()
                        run("fusermount3", "-uz", root)
                require(process.exitcode == -signal.SIGKILL, "writer exited before the crash")
                require(not os.path.ismount(root), "mount still present")


def exercise(c, journal, sync):
    barrier = "unlink" if journal == "DELETE" else "handle_datasync"
    crash_during(c, journal, sync, writer, barrier)
    with c.serve("catalog", c.coordinator()):
        with replacement(c, c.gateway("west", cached=False)) as fresh:
            verify(fresh, journal, sync, False)
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", cached=False)):
        with c.mount("east") as fresh:
            verify(fresh, journal, sync, True)
    report(result="pass", cold_reopens=2, ledger=[[1, 5], [2, 2], [3, 11]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--journal", choices=["WAL", "DELETE"], required=True)
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux FUSE user")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="ack-")).resolve()
    sync = "EXTRA" if args.journal == "DELETE" else "FULL"
    report_run(args.binary, home, journal=args.journal, synchronous=sync, packed=args.packed)
    exercise(Cluster(args.binary, home, "fuse", packed=args.packed, buffered=True), args.journal, sync)
