#!/usr/bin/env python3
"""Recover two mounted SQLite databases using only a packed checkpoint."""
import argparse
import os
from pathlib import Path
import tempfile

from cluster import Cluster, run
from faults import rejected, transaction
from run import hosted, report, report_run, require


def exercise(c):
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "east") as source:
            transaction(source / "ledger", [], 1)
            attempt = run(c.binary, "branch", *c.repo_args, "sync", "--remote", ok=False)
            require(b"writer or journal pending" in attempt.stderr,
                    f"unexpected active writer rejection: {attempt.stderr[-300:]!r}")
        c.fork("clone")
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "west", "clone") as clone:
            transaction(clone / "ledger", [1], 2)
    heads = {name: c.branch("status", name)["head"] for name in c.heads}
    receipt = c.path("receipt.json")
    checkpoint = run(c.binary, "branch", *c.repo_args, "sync", "--remote")
    with receipt.open("xb") as out:
        out.write(checkpoint.stdout)
        out.flush()
        os.fsync(out.fileno())

    # Leave newer content in both the backing and the old gateways' caches.
    # Restoring the earlier recovery point must exclude these commits.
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
    c.repository = state["repository_id"]
    with c.serve("catalog", c.coordinator()):
        # Same backing, branch IDs and names. A worker still configured for
        # the old repository must not attach to the restored catalog.
        c.repository = old_id
        stale = c.gateway("east")
        c.repository = state["repository_id"]
        rejected(c, stale, "ESTALE")
        with hosted(c, "east") as source, hosted(c, "west", "clone") as clone:
            transaction(source / "ledger", [1], 5)
            transaction(clone / "ledger", [1, 2], 6)
    with c.serve("catalog", c.coordinator()):
        with hosted(c, "west", cached=False) as source:
            transaction(source / "ledger", [1, 5])
        with hosted(c, "east", "clone", cached=False) as clone:
            transaction(clone / "ledger", [1, 2, 6])
    report(result="pass", checkpoint="packed", cold_reopen=True, stale_repository="denied",
           main=[1, 5], clone=[1, 2, 6], excluded=[3, 4])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--transport", choices=["fuse", "nfs"], required=True)
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("run as an unprivileged user")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="restore-")).resolve()
    report_run(args.binary, home, transport=args.transport)
    exercise(Cluster(args.binary, home, args.transport, packed=True, buffered=True))
