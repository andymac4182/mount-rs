#!/usr/bin/env python3
"""Recover two mounted SQLite databases using only a packed checkpoint."""
import argparse
from contextlib import closing, contextmanager
import os
from pathlib import Path
import sqlite3
import tempfile

from cluster import Cluster, run
from faults import rejected, transaction
from run import hosted, report, report_run, require


@contextmanager
def wal_ledger(path, *, create=False):
    uri = path.as_uri() + ("?mode=rwc" if create else "?mode=rw")
    with closing(sqlite3.connect(uri, uri=True, isolation_level=None)) as db:
        require(db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",), "WAL unavailable")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        if create:
            db.execute("CREATE TABLE ledger (tx INTEGER PRIMARY KEY)")

        def commit(expected, append=None):
            require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "damaged database")
            require(db.execute("SELECT tx FROM ledger ORDER BY tx").fetchall() ==
                    [(i,) for i in expected], "unexpected recovered ledger")
            if append is not None:
                db.execute("BEGIN IMMEDIATE")
                db.execute("INSERT INTO ledger VALUES (?)", (append,))
                db.execute("COMMIT")
        yield commit


def exercise(c, *, live=False, wal=False):
    def verify(path, expected, append=None):
        if wal:
            with wal_ledger(path, create=not expected) as commit:
                commit(expected, append)
        else:
            transaction(path, expected, append)
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "east") as source:
            verify(source / "ledger", [], 1)
            attempt = run(c.binary, "branch", *c.repo_args, "sync", "--remote", ok=False)
            require(b"writer or journal pending" in attempt.stderr,
                    f"unexpected active writer rejection: {attempt.stderr[-300:]!r}")
        c.fork("clone")

    def save_checkpoint():
        heads = {name: c.branch("status", name)["head"] for name in c.heads}
        options = ["--live"] if live else []
        checkpoint = run(c.binary, "branch", *c.repo_args, "sync", "--remote", *options)
        receipt = c.path("receipt.json")
        with receipt.open("xb") as out:
            out.write(checkpoint.stdout)
            out.flush()
            os.fsync(out.fileno())
        return heads, receipt

    # In live mode establish the recovery point while both writer leases
    # are held. Then exercise newer commits without restarting either owner.
    with c.serve("catalog", c.coordinator()):
        if live:
            with hosted(c, "east") as source, hosted(c, "west", "clone") as clone:
                if wal:
                    with (wal_ledger(source / "ledger") as main,
                          wal_ledger(clone / "ledger") as other):
                        other([1], 2)
                        captured_wal = run(c.binary, "branch", *c.repo_args, "cat", "clone",
                                           "/ledger-wal").stdout
                        require(len(captured_wal) > 32, "no published WAL frames to recover")
                        heads, receipt = save_checkpoint()
                        main([1], 3)
                        other([1, 2], 4)
                else:
                    transaction(clone / "ledger", [1], 2)
                    heads, receipt = save_checkpoint()
                    transaction(source / "ledger", [1], 3)
                    transaction(clone / "ledger", [1, 2], 4)
        else:
            with hosted(c, "west", "clone") as clone:
                transaction(clone / "ledger", [1], 2)
    if not live:
        heads, receipt = save_checkpoint()
        with c.serve("catalog", c.coordinator()):
            with hosted(c, "east") as source, hosted(c, "west", "clone") as clone:
                transaction(source / "ledger", [1], 3)
                transaction(clone / "ledger", [1, 2], 4)
    old_id = c.repository
    c.repo.rename(c.path("retired"))
    c.repo = c.path("recovered")
    c.repo_args[1] = c.repo
    run(c.binary, "branch", *c.repo_args, "recover-checkpoint", receipt)
    state = c.branch("status", "main")
    require(state["repository_id"] != old_id and state["authority"] == c.authority,
            "recovery must preserve backing and replace repository identity")
    for name, expected in heads.items():
        head = c.branch("status", name)["head"]
        require((head["id"], head["revision"]) == (expected["id"], expected["revision"]),
                f"unexpected restored head for {name}")
    if wal:
        recovered_wal = run(c.binary, "branch", *c.repo_args, "cat", "clone",
                            "/ledger-wal").stdout
        require(recovered_wal == captured_wal, "restored filesystem changed the published WAL")
        report(recovered_sidecar="WAL", wal_bytes=len(recovered_wal))
    c.repository = state["repository_id"]
    with c.serve("catalog", c.coordinator()):
        # Same backing, branch IDs and names. A worker still configured for
        # the old repository must not attach to the restored catalog.
        c.repository = old_id
        stale = c.gateway("east")
        c.repository = state["repository_id"]
        rejected(c, stale, "ESTALE")
        with hosted(c, "east") as source, hosted(c, "west", "clone") as clone:
            verify(source / "ledger", [1], 5)
            verify(clone / "ledger", [1, 2], 6)
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "west", cached=False) as source:
            verify(source / "ledger", [1, 5])
        with hosted(c, "east", "clone", cached=False) as clone:
            verify(clone / "ledger", [1, 2, 6])
    report(result="pass", checkpoint="packed", cold_reopen=True, stale_repository="denied",
           main=[1, 5], clone=[1, 2, 6], excluded=[3, 4])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--transport", choices=["fuse", "nfs"], required=True)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--wal", action="store_true", help="capture a live WAL with uncheckpointed commits")
    args = parser.parse_args()
    if args.wal and (not args.live or args.transport != "fuse"):
        parser.error("--wal requires --live with Linux FUSE")
    if os.geteuid() == 0:
        parser.error("run as an unprivileged user")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="restore-")).resolve()
    report_run(args.binary, home, transport=args.transport, live=args.live, wal=args.wal)
    exercise(Cluster(args.binary, home, args.transport, packed=True, buffered=True),
             live=args.live, wal=args.wal)
