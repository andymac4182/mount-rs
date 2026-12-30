#!/usr/bin/env python3
"""Exercise a bounded read retry under a real SQLite DELETE exclusive lock."""
import argparse
import multiprocessing
import os
from pathlib import Path
import sqlite3
import sys
import tempfile

from cluster import Cluster
from concurrency import check_snapshot
from run import hosted, report, report_run, require
import sqlite


def reader(pipe, path):
    try:
        with sqlite.connect(path, "DELETE", synchronous="EXTRA") as db:
            db.execute("PRAGMA busy_timeout=0")
            pipe.send("ready")
            for action in ("ROLLBACK", "COMMIT"):
                require(sqlite.receive(pipe) == action, "missing writer lock")
                try:
                    check_snapshot(db)
                except sqlite3.OperationalError as error:
                    require(error.sqlite_errorcode == sqlite3.SQLITE_BUSY and not db.in_transaction,
                            "reader failed to discard the blocked transaction")
                else:
                    raise RuntimeError("read bypassed the exclusive writer")

                # Signal from inside the retry path. The writer cannot finish
                # until this second attempt encountered the exclusive lock.
                signalled = False

                def observe(statement):
                    nonlocal signalled
                    if statement == "ROLLBACK" and not signalled:
                        signalled = True
                        pipe.send("retry")

                db.set_trace_callback(observe)
                total, retries = check_snapshot(db, busy_seconds=30)
                db.set_trace_callback(None)
                require(retries > 0 and not db.in_transaction, "reader skipped retry")
                pipe.send(dict(action=action, expired="SQLITE_BUSY", retries=retries, total=total))
    except Exception as error:
        pipe.send({"error": str(error)})
    finally:
        pipe.close()


def exercise(path):
    ctx = multiprocessing.get_context("spawn")
    with sqlite.connect(path, "DELETE", create=True, synchronous="EXTRA") as db:
        db.executescript("""
            CREATE TABLE balance(total INTEGER NOT NULL);
            INSERT INTO balance VALUES (0);
            CREATE TABLE events(action TEXT NOT NULL);
        """)
        parent, child = ctx.Pipe()
        process = ctx.Process(target=reader, args=(child, path), daemon=True)
        process.start()
        child.close()
        reports = []
        try:
            require(sqlite.receive(parent) == "ready", "reader unavailable")
            for expected, action in enumerate(("ROLLBACK", "COMMIT")):
                db.execute("BEGIN EXCLUSIVE")
                db.execute("UPDATE balance SET total=1")
                db.execute("INSERT INTO events VALUES (?)", (action,))
                parent.send(action)
                require(sqlite.receive(parent) == "retry", "no blocked read retry")
                db.execute(action)
                result = sqlite.receive(parent)
                require(result["action"] == action and result["total"] == expected, "wrong snapshot")
                reports.append(result)
            process.join(timeout=15)
            require(process.exitcode == 0, "reader did not close normally")
        finally:
            parent.close()
            if process.is_alive():
                process.kill()
                process.join(timeout=15)
    return reports


def verify(path):
    with sqlite.connect(path, "DELETE", synchronous="EXTRA") as db:
        sqlite.integrity(db)
        require(check_snapshot(db) == (1, 0), "invalid final count")
        require(db.execute("SELECT action FROM events").fetchall() == [("COMMIT",)],
                "unexpected event after rollback")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--buffered", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux FUSE user")
    os.umask(0o077)
    work = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="busy-")).resolve()
    report_run(args.binary, work, journal="DELETE", synchronous="EXTRA", sqlite=sqlite3.sqlite_version,
               buffered=args.buffered, transport="fuse")
    cluster = Cluster(args.binary, work, "fuse", deferred=True, buffered=args.buffered)
    with cluster.serve("catalog", cluster.coordinator()), hosted(cluster, "east") as root:
        database, _ = sqlite.database(root / "busy", "seed")
        for result in exercise(database):
            report(**result)
        verify(database)
    for host in ("west", "east"):
        with cluster.serve("catalog", cluster.coordinator()), hosted(cluster, host, cached=False) as root:
            database, _ = sqlite.database(root / "busy", "verify")
            verify(database)
    report(result="pass", cold_reopens=2, events=["COMMIT"])
