#!/usr/bin/env python3
"""Crash a fresh SQLite checkout with a hot journal or a partially copied WAL."""
import argparse
import os
from pathlib import Path
import sqlite3
import sys
import tempfile

from cluster import Cluster
from faults import replacement
from lost_ack import crash_during
from run import report, report_run, require
import sqlite


ROWS = 48


def bodies(version):
    # One fixed-size, non-overflow BLOB per leaf page. The two versions have
    # the same layout. Their disjoint bytes identify copied pages before
    # SQLite gets a chance to replay the journal or finish a checkpoint.
    return [(i, sqlite.payload(version * ROWS + i, 3072)) for i in range(1, ROWS + 1)]


def writer(pipe, path, journal, sync):
    with sqlite.connect(path, journal, create=True, synchronous=sync) as db:
        db.execute("PRAGMA cache_size=512")
        db.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, body BLOB NOT NULL)")
        db.execute("BEGIN IMMEDIATE")
        db.executemany("INSERT INTO ledger VALUES (?, ?)", bodies(0))
        db.execute("COMMIT")
        sqlite.checkpoint(db, journal)
        db.execute("BEGIN IMMEDIATE")
        db.executemany("UPDATE ledger SET body=? WHERE id=?", [(b, i) for i, b in bodies(1)])
        if journal == "WAL":
            db.execute("COMMIT")
        pipe.send("ready")
        require(sqlite.receive(pipe) == "go", "missing crash signal")
        if journal == "WAL":
            sqlite.checkpoint(db, journal)
        else:
            db.execute("COMMIT")
        pipe.send("unexpected completion")
        pipe.recv()


def inspect(path, journal):
    # Read raw bytes only. Even a read-only SQL query can trigger recovery.
    database = path.read_bytes()
    wal = journal == "WAL"
    sidecar = Path(str(path) + ("-wal" if wal else "-journal")).read_bytes()
    old, new = (sum(body in database for _, body in bodies(v)) for v in (0, 1))
    protected = sum(body in sidecar for _, body in bodies(int(wal)))
    report(original=old, updated=new, sidecar_rows=protected, sidecar_bytes=len(sidecar))
    require(protected == ROWS and old + new == ROWS, "incomplete versions or journal")
    if wal:
        require(old > 0 and new > 0, "did not interrupt a partial checkpoint")
    else:
        require(new == ROWS, "database changes were not published before the crash")


def verify(root, journal, sync, recovered):
    path, _ = sqlite.database(root / "ledger", "verify")
    if not recovered:
        inspect(path, journal)
    expected = bodies(int(journal == "WAL"))
    marker = (ROWS + 1, b"reopened")
    with sqlite.connect(path, journal, synchronous=sync) as db:
        sqlite.integrity(db)
        rows = db.execute("SELECT id, body FROM ledger ORDER BY id").fetchall()
        require(rows == (expected + [marker] if recovered else expected), "wrong recovered version")
        if not recovered:
            db.execute("INSERT INTO ledger VALUES (?, ?)", marker)
        sqlite.checkpoint(db, journal)


def exercise(c, journal, sync):
    if journal == "WAL":
        # Eager publication makes the first few copied pages durable. Stop
        # before the remainder can be copied from the committed WAL.
        crash_during(c, journal, sync, writer, "handle_write", 4)
    else:
        # SQLite on Linux syncs the rollback journal twice, then the main
        # database. Suppress the database sync reply before journal unlink.
        crash_during(c, journal, sync, writer, "handle_datasync", 3)
    with c.serve("catalog", c.coordinator()):
        with replacement(c, c.gateway("west", cached=False)) as root:
            verify(root, journal, sync, False)
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", cached=False)):
        with c.mount("east") as root:
            verify(root, journal, sync, True)
    report(result="pass", cold_reopens=2, recovered_rows=ROWS, marker=True,
           version="committed" if journal == "WAL" else "original")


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
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="interrupted-")).resolve()
    sync = "EXTRA" if args.journal == "DELETE" else "FULL"
    buffered = args.journal == "DELETE"
    report_run(args.binary, home, journal=args.journal, synchronous=sync, packed=args.packed,
               sqlite=sqlite3.sqlite_version, publication="buffered" if buffered else "eager")
    exercise(Cluster(args.binary, home, "fuse", packed=args.packed, buffered=buffered), args.journal, sync)
