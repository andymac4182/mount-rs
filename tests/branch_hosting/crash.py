#!/usr/bin/env python3
"""Lose a live Linux FUSE checkout, gateway and coordinator without a drain."""
import argparse
import os
from pathlib import Path
import signal
import sys
import tempfile

from cluster import Cluster, run
from faults import replacement
from run import report, report_run, require
import sqlite


def exercise(c, journal, commit, synchronous):
    with c.serve("catalog", c.coordinator()) as catalog, c.serve("east", c.gateway("east")) as east:
        root, config = c.mount_config("east")
        with c.launch("mount-remote", config, f"mounted {root}") as client:
            require(os.path.ismount(root), "expected a kernel mount")
            path, create = sqlite.database(root / "sqlite", "seed")
            require(create, "expected a new database")
            sqlite.initialize(path, journal, synchronous=synchronous)

            def interrupt():
                # No final close, flush, heartbeat, or orderly client disconnect
                # can intervene between the writer handshake and the fault.
                client.child.send_signal(signal.SIGSTOP)
                east.child.send_signal(signal.SIGSTOP)
                try:
                    catalog.stop(crash=True)
                finally:
                    try:
                        east.stop(crash=True)
                    finally:
                        client.stop(crash=True)

            try:
                size = sqlite.interrupt_writer(path, journal, commit, interrupt, synchronous=synchronous)
                report(crash="all processes", acknowledged=commit, spill_bytes=size)
            finally:
                if client.stopped:
                    # The client has gone away. Only detach this gate's private
                    # mount. stat(2) on a disconnected FUSE mount returns ENOTCONN.
                    run("fusermount3", "-uz", root)
                    require(not os.path.ismount(root), "stale FUSE mount")

    with c.serve("catalog", c.coordinator()):
        with replacement(c, c.gateway("west")) as root:
            path, _ = sqlite.database(root / "sqlite", "verify")
            with sqlite.connect(path, journal, synchronous=synchronous) as db:
                sqlite.verify(db, "source" if commit else "base")
                sqlite.checkpoint(db, journal)
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE recovered (v INTEGER PRIMARY KEY)")
                db.execute("INSERT INTO recovered VALUES (42)")
                db.execute("COMMIT")

    # Read the recovered head with no local or peer cache and a new owner.
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", cached=False)):
        with c.mount("east") as root:
            path, _ = sqlite.database(root / "sqlite", "verify")
            with sqlite.connect(path, journal, synchronous=synchronous) as db:
                sqlite.verify(db, "source" if commit else "base")
                require(db.execute("SELECT * FROM recovered").fetchall() == [(42,)],
                        "commit after takeover was lost")
    report(result="pass", journal=journal, synchronous=synchronous,
           acknowledged=commit, cold_reopen=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--journal", choices=["WAL", "DELETE"], required=True)
    parser.add_argument("--synchronous", choices=["FULL", "EXTRA"], default="FULL")
    parser.add_argument("--when", choices=["precommit", "postcommit"], required=True)
    parser.add_argument("--deferred", action="store_true")
    parser.add_argument("--buffered", action="store_true")
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux FUSE user")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="crash-")).resolve()
    report_run(args.binary, root, journal=args.journal, when=args.when, deferred=args.deferred or args.buffered,
               packed=args.packed, buffered=args.buffered, synchronous=args.synchronous)
    c = Cluster(args.binary, root, "fuse", packed=args.packed, deferred=args.deferred,
                buffered=args.buffered)
    exercise(c, args.journal, args.when == "postcommit", args.synchronous)


if __name__ == "__main__":
    main()
