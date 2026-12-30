#!/usr/bin/env python3
"""Gate ownership, durable SQLite commits and takeover on real branch servers."""
import argparse
from contextlib import ExitStack, closing, contextmanager
import multiprocessing
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import time

from cluster import Cluster, run
from run import report, report_run, require


def transaction(path, expected, append=None, after_commit=None):
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        require(db.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",), "journal mode")
        db.execute("PRAGMA synchronous=EXTRA")
        require(db.execute("PRAGMA synchronous").fetchone() == (3,), "EXTRA not active")
        if not expected:
            db.execute("CREATE TABLE ledger (tx INTEGER PRIMARY KEY)")
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "damaged database")
        require(db.execute("SELECT tx FROM ledger ORDER BY tx").fetchall() ==
                [(i,) for i in expected], "a commit was lost, repeated or rolled back")
        if append is not None:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO ledger VALUES (?)", (append,))
            db.execute("COMMIT")
            if after_commit is not None:
                after_commit()


def published(c, expected):
    # Observe the authoritative, published bytes without a clean shutdown
    # draining the writer. Opening an unpublished local view would hide a
    # missing barrier on deletion of the rollback journal.
    files = {row["name"] for row in c.branch("ls", "main", "/")}
    require("ledger-journal" not in files, "journal removal was not published at COMMIT")
    image = c.path("committed.sqlite")
    image.write_bytes(run(c.binary, "branch", *c.repo_args, "cat", "main", "/ledger").stdout)
    transaction(image, expected)


def handles(root, count):
    original, replaced = root / "original", root / "replaced"
    original.write_bytes(b"old")
    replaced.write_bytes(b"destination")
    with original.open("rb", buffering=0) as source, replaced.open("rb", buffering=0) as target:
        original.replace(replaced)
        require(target.read() == b"destination", "open destination followed its replacement")
        replaced.unlink()
        original.write_bytes(b"new")
        require(source.read() == b"old", "open descriptor followed a reused name")
    original.unlink()
    for i in range(count):
        path = root / f"scratch-{i}"
        with path.open("xb") as output:
            output.write(str(i).encode())
        require(path.read_bytes() == str(i).encode(), "wrong bytes from reused descriptor")
        path.unlink()


@contextmanager
def stopped(server):
    server.child.send_signal(signal.SIGSTOP)
    try:
        yield
    finally:
        server.child.send_signal(signal.SIGCONT)


def rejected(c, config, expected):
    output = c.reject("serve-remote", config)
    require(expected in output, f"unexpected ownership rejection: {output[-300:]}")


@contextmanager
def replacement(c, config, node="west"):
    # An ungraceful disconnect cannot release an in-flight publication.
    # Retry only the explicit busy outcome, never an ambiguous admission.
    start = time.monotonic()
    attempts = 0
    with ExitStack() as stack:
        while True:
            try:
                stack.enter_context(c.serve(node, config))
                break
            except RuntimeError as e:
                if "EBUSY" not in str(e) or time.monotonic() - start > 60:
                    raise
                attempts += 1
                time.sleep(1)
        with c.mount(node) as target:
            report(takeover_seconds=round(time.monotonic() - start, 3), retries=attempts)
            yield target


@contextmanager
def move_writer(c, east, west):
    # Freeze the owner, including its background heartbeat. A successor
    # must wait out the lease, then see exactly the acknowledged head.
    with ExitStack() as standby:
        with stopped(east):
            rejected(c, west, "EBUSY")
            target = standby.enter_context(replacement(c, west))
            transaction(target / "ledger", [1], 2)
            published(c, [1, 2])
        east.fenced = True
        # The successor still owns its lease when the old writer resumes.
        yield target
        transaction(target / "ledger", [1, 2], 3)
        published(c, [1, 2, 3])


def application(pipe, path):
    # Keep all database descriptors in their own process. Otherwise each
    # new gateway subprocess inherits and closes them before exec, which
    # can block its startup on FUSE_FLUSH while the first server is paused.
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("PRAGMA synchronous=EXTRA")
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT INTO ledger VALUES (999)")
        pipe.send("dirty")
        require(pipe.poll(150) and pipe.recv() == "commit", "missing handoff signal")
        try:
            db.execute("COMMIT")
        except sqlite3.OperationalError as e:
            code = getattr(e, "sqlite_errorcode", 0)
            require((code & 255) in (sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CANTOPEN,
                                     sqlite3.SQLITE_READONLY), f"unexpected SQLite error {e}")
            pipe.send(code)
        else:
            raise RuntimeError("old application committed after takeover")


def live_writer(c, east, west, path):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    old = ctx.Process(target=application, args=(child, path), daemon=True)
    old.start()
    child.close()
    try:
        require(parent.poll(60) and parent.recv() == "dirty", "old application did not start")
        with move_writer(c, east, west):
            parent.send("commit")
            require(parent.poll(60), "old COMMIT hung")
            report(stale_commit="denied", code=parent.recv())
            old.join(timeout=60)
            require(old.exitcode == 0, "stale client did not exit cleanly")
    finally:
        parent.close()
        if old.is_alive():
            old.kill()
            old.join(timeout=10)
    published(c, [1, 2, 3])


def exercise(c, churn, live):
    with c.serve("catalog", c.coordinator()) as coordinator:
        require("EACCES" in c.control("list", subject="worker-main", ok=False), "worker used admin")
        bad = c.gateway("west")
        bad["branch_workers"][0]["authority"] = "01" * (len(c.authority) // 2)
        rejected(c, bad, "ESTALE")
        # A rejected authority must not have taken the writer lease.
        with c.serve("east", c.gateway("east")) as east:
            west = c.gateway("west")
            rejected(c, west, "EBUSY")
            with c.mount("east", fenced=live) as a:
                for subject in ("client", "reader"):
                    path, config = c.mount_config("east", subject)
                    denied = c.reject("mount-remote", config)
                    require("authorization failed" in denied and not os.path.ismount(path),
                            "second kernel session admitted")
                handles(a, churn)
                transaction(a / "ledger", [], 1)
                published(c, [1])
                report(acknowledged=True, handle_churn=churn, second_client="denied")
                if live:
                    live_writer(c, east, west, a / "ledger")
            if not live:
                with move_writer(c, east, west):
                    time.sleep(2)  # allow the paused owner's heartbeat to run
            _, config = c.mount_config("east")
            denied = c.reject("mount-remote", config)
            require("authorization failed" in denied, "fenced worker admitted a fresh client")
        coordinator.stop(crash=True)
    with c.serve("catalog", c.coordinator()), c.serve("west", c.gateway("west")):
        with c.mount("west") as b:
            transaction(b / "ledger", [1, 2, 3])
    report(result="pass", recovery="catalog restart", stale_owner="denied")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--transport", choices=["nfs", "fuse"], required=True)
    parser.add_argument("--churn", type=int, default=1100)
    parser.add_argument("--deferred", action="store_true")
    parser.add_argument("--buffered", action="store_true")
    parser.add_argument("--packed", action="store_true")
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or args.churn < 0:
        parser.error("use an unprivileged account and a nonnegative churn count")
    if args.live and args.transport != "fuse":
        parser.error("use Linux FUSE for the live stale-writer check")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="handoff-")).resolve()
    report_run(args.binary, root, transport=args.transport, buffered=args.buffered, packed=args.packed,
               deferred=args.deferred or args.buffered, live=args.live, churn=args.churn)
    c = Cluster(args.binary, root, args.transport, packed=args.packed, deferred=args.deferred,
                buffered=args.buffered)
    exercise(c, args.churn, args.live)


if __name__ == "__main__":
    main()
