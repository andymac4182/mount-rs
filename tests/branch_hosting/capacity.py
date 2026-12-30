#!/usr/bin/env python3
"""Force ENOSPC on a disposable Linux tmpfs containing only this repository."""
import argparse
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import sys
import tempfile

from cluster import Cluster, run
from faults import replacement
from run import report, report_run, require
import sqlite

MIB = 1024 * 1024


def available(path):
    fs = os.statvfs(path)
    return fs.f_bavail * fs.f_frsize


def check_scratch(path):
    # Do not fill a workstation, /tmp or an arbitrary work directory.
    mount = path.resolve(strict=True)
    fs = os.statvfs(mount)
    matches = [row for row in Path("/proc/self/mountinfo").read_text().splitlines()
               if row.split()[4] == str(mount) and " - tmpfs " in row]
    require(len(matches) == 1 and os.path.ismount(mount)
            and mount.stat().st_uid == os.getuid()
            and 4 * MIB <= fs.f_blocks * fs.f_frsize <= 32 * MIB
            and not any(mount.iterdir()),
            "supply an empty private 4..32 MiB tmpfs mount owned by the test user")
    return Path(tempfile.mkdtemp(dir=mount, prefix="quota-"))


def native_integrity(c):
    for filename in ("blocks.sqlite3", "revisions.sqlite3"):
        path = c.repo / filename
        with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as store:
            sqlite.integrity(store)


def exercise(c, scratch, journal):
    reserve = scratch / "reserve"
    with c.serve("catalog", c.coordinator()) as catalog, c.serve("east", c.gateway("east")) as east:
        root, config = c.mount_config("east")
        with c.launch("mount-remote", config, f"mounted {root}") as client:
            require(os.path.ismount(root), "not a kernel mount")
            path, _ = sqlite.database(root / "quota", "seed")
            sqlite.initialize(path, journal)
            try:
                with sqlite.connect(path, journal) as db:
                    db.execute("PRAGMA cache_size=4096")
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("UPDATE state SET stage='failed'")
                    db.execute("INSERT INTO items VALUES (2, 1, randomblob(2097152))")
                    with reserve.open("xb") as f:
                        space = available(scratch)
                        require(space >= 2 * MIB, "too little room for the test")
                        os.posix_fallocate(f.fileno(), 0, space - MIB)
                    before = available(scratch)
                    try:
                        db.execute("COMMIT")
                    except sqlite3.DatabaseError as error:
                        code = getattr(error, "sqlite_errorcode", 0)
                        require((code & 255) in (sqlite3.SQLITE_IOERR, sqlite3.SQLITE_FULL),
                                f"unexpected database failure {error}")
                        left = available(scratch)
                        require(left < before // 2, "fault occurred before capacity pressure")
                        report(commit="denied", code=code, before=before, space_left=left)
                    else:
                        raise RuntimeError("SQLite acknowledged a write larger than available space")
            finally:
                # Preserve the failed authority exactly as it was on error.
                # Do not give a background retry space to finish before restart.
                client.stop(crash=True)
                run("fusermount3", "-uz", root)
                east.stop(crash=True)
                catalog.stop(crash=True)
                reserve.unlink(missing_ok=True)
    native_integrity(c)
    with c.serve("catalog", c.coordinator()):
        with replacement(c, c.gateway("west", cached=False)) as root:
            path, _ = sqlite.database(root / "quota", "verify")
            with sqlite.connect(path, journal) as db:
                sqlite.verify(db, "base")
                sqlite.checkpoint(db, journal)
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE resumed(tx INTEGER PRIMARY KEY)")
                db.execute("INSERT INTO resumed VALUES (3)")
                db.execute("COMMIT")
                sqlite.verify(db, "base")
    native_integrity(c)
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", cached=False)):
        with c.mount("east") as root:
            path, _ = sqlite.database(root / "quota", "verify")
            with sqlite.connect(path, journal) as db:
                sqlite.verify(db, "base")
                require(db.execute("SELECT * FROM resumed").fetchall() == [(3,)],
                        "post-recovery transaction missing")
    report(result="pass", native_integrity=True, rollback=True, resumed=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--scratch-tmpfs", type=Path, required=True)
    parser.add_argument("--journal", choices=["WAL", "DELETE"], required=True)
    parser.add_argument("--buffered", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux user and a separate disposable tmpfs")
    os.umask(0o077)
    scratch = check_scratch(args.scratch_tmpfs)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="capacity-")).resolve()
    report_run(args.binary, root, storage=str(scratch), journal=args.journal, buffered=args.buffered)
    c = Cluster(args.binary, root, "fuse", deferred=True, buffered=args.buffered, storage_dir=scratch)
    exercise(c, scratch, args.journal)


if __name__ == "__main__":
    main()
