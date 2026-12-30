#!/usr/bin/env python3
"""Rotate both links on an idle mounted database, then reject a changed subject."""
import argparse
import errno
import os
from pathlib import Path
import tempfile
import time

from cluster import Cluster
from faults import published, transaction
from run import report, report_run, require


def rotate(c, credential, subject):
    new = c.identity.credentials(subject)
    os.replace(new["file"], credential["file"])


def exercise(c):
    lifetime = 15
    with c.serve("catalog", c.coordinator()):
        server = c.gateway("east")
        source = server["branch_workers"][0]["source"]
        source["credentials"] = worker = c.identity.credentials("worker-main", lifetime=lifetime)
        with c.serve("east", server):
            root, config = c.mount_config("east")
            config["driver"]["credentials"] = client = c.identity.credentials("client", lifetime=lifetime)
            with c.launch("mount-remote", config, f"mounted {root}"):
                require(os.path.ismount(root), "not a kernel mount")
                transaction(root / "ledger", [], 1)
                rotate(c, worker, "worker-main")
                rotate(c, client, "client")
                # No file requests before both original bearer tokens expire.
                time.sleep(lifetime + 2)
                transaction(root / "ledger", [1], 2)
                published(c, [1, 2])
                report(idle_renewal="pass", links=2)
            require(not os.path.ismount(root), "mount still active")

            # A valid issuer signature cannot turn a different subject into
            # the existing exclusive client. Attempt a new namespace change,
            # independent of any kernel read cache.
            root, config = c.mount_config("east")
            config["driver"]["credentials"] = client = c.identity.credentials("client", lifetime=lifetime)
            with c.launch("mount-remote", config, f"mounted {root}") as process:
                require(os.path.ismount(root), "not a kernel mount")
                transaction(root / "ledger", [1, 2])
                rotate(c, client, "reader")
                time.sleep(lifetime + 2)
                process.fenced = True
                # ismount() itself can return false on an EIO from getattr.
                # Issue the mutation in this disposable directory while the
                # client is alive and require an actual denial.
                if process.child.poll() is None:
                    try:
                        (root / "unauthorized").mkdir()
                    except OSError as error:
                        require(error.errno in (errno.EIO, errno.EACCES, errno.ESTALE,
                                               errno.EPERM, errno.ENOTCONN),
                                f"unexpected rejection {error}")
                        report(changed_subject="denied", errno=error.errno)
                    else:
                        raise RuntimeError("changed subject retained write access")
                else:
                    require(not os.path.ismount(root), "stale mount after client exit")
                    report(changed_subject="disconnected")
            require(not os.path.ismount(root), "revoked mount still active")
    with c.serve("catalog", c.coordinator()), c.serve("west", c.gateway("west", cached=False)):
        with c.mount("west") as root:
            require(not (root / "unauthorized").exists(), "rejected write reached successor")
            transaction(root / "ledger", [1, 2], 3)
            published(c, [1, 2, 3])
    report(result="pass")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--transport", required=True, choices=["fuse", "nfs"])
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("requires an unprivileged user")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="rotation-")).resolve()
    report_run(args.binary, root, transport=args.transport)
    exercise(Cluster(args.binary, root, args.transport, buffered=True))


if __name__ == "__main__":
    main()
