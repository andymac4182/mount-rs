#!/usr/bin/env python3
"""Repeated SQLite page reuse, rollbacks, checkpoints and cold owner changes."""
import argparse
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import resource
import sqlite3
import sys
import tempfile
import time

from cluster import Cluster
from run import hosted, report, report_run, require
import sqlite


def event(n):
    # The same key repeatedly grows, shrinks and disappears. Coprime periods
    # make each slot exercise both sides of a page and chunk boundary.
    slot = n * 19 % 67
    size = (53, 4024, 4093, 4107, 16367, 16401)[n % 6]
    return slot, b"" if n % 7 == 0 else sqlite.payload(n, size)


def change(db, n):
    slot, data = event(n)
    db.execute("BEGIN IMMEDIATE")
    db.execute("INSERT INTO ledger VALUES (?, ?, ?)", (n, slot, hashlib.sha256(data).digest()))
    db.execute("DELETE FROM items WHERE slot=?", (slot,))
    if data:
        db.execute("INSERT INTO items VALUES (?, ?, ?)", (slot, n, data))
    if n % 11 == 0:
        db.execute("SAVEPOINT discard")
        db.execute("DELETE FROM items")
        db.execute("ROLLBACK TO discard")
        db.execute("RELEASE discard")


def verify(db, count):
    sqlite.integrity(db)
    state = {}
    rows = db.execute("SELECT n, slot, digest FROM ledger ORDER BY n")
    for n in range(1, count + 1):
        slot, data = event(n)
        require(next(rows, None) == (n, slot, hashlib.sha256(data).digest()), f"bad commit {n}")
        if data:
            state[slot] = (n, data)
        else:
            state.pop(slot, None)
    require(next(rows, None) is None, "unexpected committed transaction")
    actual = {slot: (n, data) for slot, n, data in db.execute("SELECT slot, n, data FROM items")}
    require(actual == state, f"changed or missing payload at {count}")


@contextmanager
def database(mount, journal, seed=False, cache_pages=24, *, spill=True):
    path, create = sqlite.database(mount / "hot", "seed" if seed else "verify")
    sync = "FULL" if journal == "WAL" else "EXTRA"
    with sqlite.connect(path, journal, create=create, synchronous=sync) as db:
        db.execute(f"PRAGMA cache_size={cache_pages}")
        require(sqlite.scalar(db, "PRAGMA cache_size") == cache_pages, "wrong page cache budget")
        db.execute("PRAGMA cache_spill=" + ("ON" if spill else "OFF"))
        require(bool(sqlite.scalar(db, "PRAGMA cache_spill")) == spill, "wrong page spill policy")
        if seed:
            db.executescript("""
                CREATE TABLE ledger(n INTEGER PRIMARY KEY, slot INTEGER NOT NULL, digest BLOB NOT NULL);
                CREATE TABLE items(slot INTEGER PRIMARY KEY, n INTEGER NOT NULL REFERENCES ledger(n),
                                   data BLOB NOT NULL);
                CREATE UNIQUE INDEX by_event ON items(n);
            """)
        yield db
        sqlite.checkpoint(db, journal)


def commit_groups(samples):
    # Keep the timing loop unchanged. When both schedules coincide the
    # committed transaction includes the savepoint, so count it there.
    groups = {}
    for n, ns in enumerate(samples, 1):
        label = "savepoint" if n % 11 == 0 else "after_rollback" if n % 23 == 0 else "ordinary"
        groups.setdefault(label, []).append(ns)
    return {key: dict(count=len(values), total_ms=sum(values) / 1_000_000, commit_ms=sqlite.latencies(values))
            for key, values in groups.items()}


def exercise(c, journal, count, cache_pages, *, profile_commits=False, spill=True):
    with c.serve("catalog", c.coordinator()), hosted(c, "east") as root:
        marker = root / "old"
        original = sqlite.payload(0, 16401)
        marker.write_bytes(original)
        # Keep a handle to an unlinked inode through receipt turnover and
        # reuse the same pathname. Ask for the old bytes only at the end.
        with (marker.open("rb", buffering=0) as old,
              database(root, journal, seed=True, cache_pages=cache_pages, spill=spill) as db):
            marker.unlink()
            marker.write_bytes(b"new")
            samples = []
            started = time.monotonic()
            for n in range(1, count + 1):
                if n % 23 == 0:
                    change(db, -n)
                    db.execute("ROLLBACK")
                change(db, n)
                start = time.perf_counter_ns()
                db.execute("COMMIT")
                samples.append(time.perf_counter_ns() - start)
                if journal == "WAL" and n % 16 == 0:
                    if n % 128:
                        result = db.execute("PRAGMA wal_checkpoint(RESTART)").fetchone()
                        require(result[0] == 0 and result[1] == result[2] > 0, "checkpoint failed")
                    else:
                        sqlite.checkpoint(db, journal)
                if n % 256 == 0:
                    verify(db, n)
                    report(verified_through=n, elapsed_seconds=time.monotonic() - started)
            elapsed = time.monotonic() - started
            verify(db, count)
            if hasattr(os, "posix_fadvise"):
                os.posix_fadvise(old.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            require(old.read() == original and marker.read_bytes() == b"new", "unlinked inode changed")
            profile = {}
            if profile_commits:
                peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                profile = dict(commit_groups=commit_groups(samples),
                               peak_rss_bytes=peak_rss if sys.platform == "darwin" else peak_rss * 1024)
            report(commits=count, rollbacks=count // 23, committed_savepoints=count // 11,
                   checkpoints=count // 16 if journal == "WAL" else 0, unlinked=True,
                   commit_ms=sqlite.latencies(samples), seconds=elapsed, **profile)
    for host in ("west", "east"):
        with c.serve("catalog", c.coordinator()), hosted(c, host, cached=False) as root:
            require((root / "old").read_bytes() == b"new", "wrong replacement on cold reopen")
            with database(root, journal, cache_pages=cache_pages) as db:
                verify(db, count)
                if host == "west":
                    count += 1
                    change(db, count)
                    db.execute("COMMIT")
    report(result="pass", cold_reopens=2, final_count=count)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--journal", choices=("WAL", "DELETE"), required=True)
    parser.add_argument("--transactions", type=int, default=512)
    parser.add_argument("--cache-pages", type=int, default=24)
    parser.add_argument("--no-cache-spill", action="store_true")
    parser.add_argument("--block-bytes", type=int, choices=(4096, 16384), default=16384)
    parser.add_argument("--transport", choices=("fuse", "nfs"), default="fuse")
    parser.add_argument("--profile-commits", action="store_true",
                        help="separate ordinary, savepoint and post-rollback commit latency")
    parser.add_argument("--packed", action="store_true")
    parser.add_argument("--buffered", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or not 32 <= args.transactions <= 16384:
        parser.error("use an unprivileged account and 32..16384 transactions")
    if (args.transport, sys.platform) not in (("fuse", "linux"), ("nfs", "darwin")):
        parser.error("use Linux FUSE or macOS NFS")
    if args.transport == "nfs" and args.journal != "DELETE":
        parser.error("use DELETE on macOS NFS")
    if not 8 <= args.cache_pages <= 32768:
        parser.error("use 8..32768 SQLite cache pages")
    os.umask(0o077)
    work = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="soak-")).resolve()
    report_run(args.binary, work, journal=args.journal, transactions=args.transactions, packed=args.packed,
               cache_pages=args.cache_pages, buffered=args.buffered, sqlite=sqlite3.sqlite_version,
               profile_commits=args.profile_commits, cache_spill=not args.no_cache_spill,
               transport=args.transport, block_bytes=args.block_bytes,
               synchronous="FULL" if args.journal == "WAL" else "EXTRA")
    exercise(Cluster(args.binary, work, args.transport, block_bytes=args.block_bytes,
                     deferred=True, buffered=args.buffered, packed=args.packed),
             args.journal, args.transactions, args.cache_pages,
             profile_commits=args.profile_commits, spill=not args.no_cache_spill)
