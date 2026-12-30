#!/usr/bin/env python3
"""Recover a crashed repository owner with a private writeback journal."""
import argparse
import errno
import os
from pathlib import Path
import signal
import sys
import tempfile

from cluster import Cluster, run
from faults import published, rejected, replacement, transaction
from run import report, report_run, require


def exercise(c):
    payload = os.urandom(48 * 1024)
    cfg = c.coordinator(local=True, journal=True)
    writer = cfg["branch_repositories"][0]["writers"]["main"]
    writer["writeback"] = dict(publication_interval_ms=300000, coalesce_ms=250)
    with c.serve("catalog", cfg) as owner:
        mount, config = c.mount_config("catalog")
        with c.launch("mount-remote", config, f"mounted {mount}") as client:
            require(os.path.ismount(mount), "expected a kernel mount")
            transaction(mount / "ledger", [], 1)
            published(c, [1])
            # A returned write may still belong to the private journal.
            # Keep the file open so close cannot accidentally drain the test.
            fd = os.open(mount / "queued", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                require(os.write(fd, payload) == len(payload), "short queued write")
                client.child.send_signal(signal.SIGSTOP)
                try:
                    owner.stop(crash=True)
                finally:
                    client.stop(crash=True)
            finally:
                try:
                    os.close(fd)
                except OSError as error:
                    # Linux may send FLUSH on close to the deliberately
                    # killed daemon. Only accept the disconnected endpoint.
                    if not client.stopped or error.errno != errno.ENOTCONN:
                        raise
                finally:
                    if client.stopped:
                        run("fusermount3", "-uz", mount)
                        require(not os.path.ismount(mount), "stale journal mount")

    status = c.branch("status", "main")["writeback"]
    require(status and not status["locked"], "lost or still-held reservation")
    require(status["pending_namespace"], "no pending journal namespace to recover")
    require(run(c.binary, "branch", *c.repo_args, "cat", "main", "/queued").stdout == b"",
            "test expected an unpublished payload")
    report(pending_bytes=status["pending_bytes"], pending_namespace=status["pending_namespace"])

    other = c.coordinator(local=True, journal=True)
    other["branch_repositories"][0]["writers"]["main"]["journal"] = str(c.root / "wrong")
    rejected(c, other, "ESTALE")
    rejected(c, c.coordinator(local=True), "EBUSY")
    # Reattach the original journal. Neither waiting out a lease nor
    # possession of another directory is permission to discard it.
    with replacement(c, cfg, "catalog") as root:
        require((root / "queued").read_bytes() == payload, "journal recovery lost acknowledged bytes")
        transaction(root / "ledger", [1], 2)
        published(c, [1, 2])
    require(c.branch("status", "main")["writeback"] is None, "journal not detached after shutdown")
    with c.serve("catalog", c.coordinator()), c.serve("west", c.gateway("west", cached=False)):
        with c.mount("west") as root:
            require((root / "queued").read_bytes() == payload, "recovered payload missing at successor")
            transaction(root / "ledger", [1, 2])
    report(result="pass", recovered_bytes=len(payload), wrong_journal="denied", cold_reopen=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux FUSE user")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="journal-")).resolve()
    report_run(args.binary, root, packed=args.packed)
    exercise(Cluster(args.binary, root, "fuse", packed=args.packed))


if __name__ == "__main__":
    main()
