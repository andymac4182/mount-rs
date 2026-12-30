#!/usr/bin/env python3
"""Keep a WAL reader across a concurrent commit, checkpoint and online backup."""
import argparse
from contextlib import closing
import multiprocessing
import os
from pathlib import Path
import sqlite3
import tempfile

from cluster import Cluster
from run import report, report_run, require
import sqlite


def verify(db, versions):
    sqlite.verify(db, "base")
    rows = db.execute("SELECT id, payload FROM versions ORDER BY id").fetchall()
    require(rows == [(i, sqlite.payload(i, 16385)) for i in versions], "snapshot mismatch")


def append(db, version):
    db.execute("BEGIN IMMEDIATE")
    db.execute("INSERT INTO versions VALUES (?,?)", (version, sqlite.payload(version, 16385)))
    db.execute("COMMIT")


def reader(pipe, source, destination):
    try:
        with sqlite.connect(source, "WAL") as db:
            db.execute("BEGIN")
            verify(db, [1])
            pipe.send("pinned")
            require(sqlite.receive(pipe) == "committed", "missing writer acknowledgement")
            verify(db, [1])
            # Back up exactly the existing read transaction, including its
            # application ID. Never copy the database and WAL separately.
            with closing(sqlite3.connect(destination.as_uri() + "?mode=rw", uri=True)) as copy:
                copy.execute("PRAGMA synchronous=FULL")
                db.backup(copy, pages=3)
                verify(copy, [1])
            try:
                db.execute("INSERT INTO versions VALUES (99, X'00')")
            except sqlite3.OperationalError as exc:
                require(exc.sqlite_errorcode == sqlite3.SQLITE_BUSY_SNAPSHOT, str(exc))
                db.execute("ROLLBACK")
            else:
                raise RuntimeError("a stale reader upgraded to a writer")
            verify(db, [1, 2])
            pipe.send("advanced")
    except Exception as err:
        pipe.send({"error": str(err)})
    finally:
        pipe.close()


def capture(source, destination):
    sqlite.initialize(source, "WAL")
    with sqlite.connect(source, "WAL") as writer:
        writer.execute("CREATE TABLE versions(id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
        append(writer, 1)
        sqlite.checkpoint(writer, "WAL")
        ctx = multiprocessing.get_context("spawn")
        local, remote = ctx.Pipe()
        child = ctx.Process(target=reader, args=(remote, source, destination), daemon=True)
        child.start()
        remote.close()
        try:
            require(sqlite.receive(local) == "pinned", "missing reader snapshot")
            append(writer, 2)
            busy, frames, copied = writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            require(busy == 1 and frames > copied, "checkpoint overwrote an active snapshot")
            local.send("committed")
            require(sqlite.receive(local) == "advanced", "reader could not advance")
            child.join(timeout=10)
            require(child.exitcode == 0, "reader did not exit cleanly")
        finally:
            local.close()
            if child.is_alive():
                child.kill()
                child.join(timeout=10)
        sqlite.checkpoint(writer, "WAL")
        append(writer, 3)
        sqlite.checkpoint(writer, "WAL")
        verify(writer, [1, 2, 3])
    return frames


def exercise(c):
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east")):
        with c.mount("east") as root:
            source, _ = sqlite.database(root / "source", "seed")
            destination, _ = sqlite.database(root / "backup", "seed")
            frames = capture(source, destination)
            report(pinned_frames=frames, upgrade="SQLITE_BUSY_SNAPSHOT", checkpoint="drained")
    # A restart must recover the two points in time independently. Write on
    # the backup to prove it is a working database and isolated from source.
    for node in ("west", "east"):
        with c.serve("catalog", c.coordinator()), c.serve(node, c.gateway(node, cached=False)):
            with c.mount(node) as root:
                source, _ = sqlite.database(root / "source", "verify")
                destination, _ = sqlite.database(root / "backup", "verify")
                with sqlite.connect(destination, "WAL") as copy:
                    if node == "west":
                        verify(copy, [1])
                        append(copy, 4)
                    verify(copy, [1, 4])
                    sqlite.checkpoint(copy, "WAL")
                with sqlite.connect(source, "WAL") as db:
                    verify(db, [1, 2, 3])
    report(result="pass", source=[1, 2, 3], backup=[1, 4], cold_reopens=2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("use an unprivileged Linux FUSE user")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="snapshot-")).resolve()
    report_run(args.binary, root, sqlite=sqlite3.sqlite_version, packed=args.packed)
    exercise(Cluster(args.binary, root, "fuse", packed=args.packed, buffered=True))
