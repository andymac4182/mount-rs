"""Qualify database crash recovery and branch handoff on Linux ext4 over NBD."""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import pwd
import tempfile

from block_workspace import prepare_volume
from cluster import Cluster
from run import report, report_run, require, workload


@contextmanager
def hosted(cluster, node, name, device, *, cached, seed=False, expect_peer=False):
    mount = cluster.path("volume")
    mount.mkdir(mode=0o755)
    config = cluster.gateway(node, name, cached=cached)
    config["branch_workers"][0].update(local_mountpoint=mount, local_block_device=device)
    with cluster.serve(node, config) as server:
        require(os.path.ismount(mount), "worker did not mount the database volume")
        if seed:
            competing = cluster.reject("serve-remote", cluster.gateway("west", name, cached=False))
            require("EBUSY" in competing, "coordinator accepted a competing writer")
        yield mount
    require(not os.path.ismount(mount), "database volume was not unmounted")
    require((Path("/sys/class/block") / device.name / "size").read_text().strip() == "0",
            "worker did not release the NBD device")
    workers = server.activity()
    require(len(workers) == 1 and workers[0]["drained"], "worker did not drain")
    head = cluster.branch("status", name)["head"]
    receipt = workers[0]["receipt"]
    require(receipt["repository"] == cluster.repository and receipt["branch_id"] == head["id"]
            and receipt["revision"] == head["revision"]
            and receipt["fence"] > 0, "drain receipt disagreed with coordinator")
    cache = server.stats()
    require(all(row["cache_errors"] == 0 for row in cache), "worker reported cache errors")
    if expect_peer:
        require(any(row["peer_hits"] > 0 for row in cache), "handoff did not read from the peer cache")
    if not cached:
        require(workers[0]["activity"]["blocks_read"] > 0, "cold start did not read backing blocks")
    report(host=node, branch=name, cache=cache, workers=workers, requests=server.operations())


def exercise(cluster, args, owner):
    with cluster.serve("catalog", cluster.coordinator()):
        with hosted(cluster, "east", "main", args.device, cached=True, seed=True) as mount:
            app_root = mount / "database"
            app_root.mkdir(mode=0o700)
            os.chown(app_root, owner.pw_uid, owner.pw_gid)
            workload(args, app_root, "seed", "east", owner=owner)
            workload(args, app_root, "bench", "east", owner=owner)
        cluster.fork("clone")

    with cluster.serve("catalog", cluster.coordinator()):
        with hosted(cluster, "east", "clone", args.device, cached=True) as mount:
            workload(args, mount / "database", "mutate", "east", owner=owner)
        # Keep east's cache available while the single NBD device moves to
        # west. The worker uses a separate branch and needs no kernel mount.
        with cluster.serve("east", cluster.gateway("east", "clone")):
            with hosted(cluster, "west", "main", args.device, cached=True, expect_peer=True) as mount:
                workload(args, mount / "database", "verify", "west", owner=owner)

    with cluster.serve("catalog", cluster.coordinator()):
        for name, node, phase in [("clone", "west", "verify-mutated"), ("main", "east", "verify")]:
            with hosted(cluster, node, name, args.device, cached=False) as mount:
                workload(args, mount / "database", phase, node, owner=owner)
                if args.engine == "sqlite":
                    workload(args, mount / "database", "verify-bench", node, owner=owner)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--device", required=True, type=Path)
    parser.add_argument("--engine", required=True, choices=["sqlite", "pglite", "postgres", "mysql"])
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--database-user", required=True)
    parser.add_argument("--bin-dir", type=Path)
    parser.add_argument("--pglite", type=Path)
    parser.add_argument("--journal", choices=["WAL", "DELETE"], default="WAL")
    parser.add_argument("--synchronous", choices=["FULL", "EXTRA"], default="FULL")
    parser.add_argument("--transactions", type=int, default=32)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--ext4-layout", choices=("default", "distributed"), default="distributed")
    args = parser.parse_args()

    if os.geteuid() != 0:
        parser.error("run in a private Linux mount and network namespace as root")
    size = Path("/sys/class/block", args.device.name, "size")
    if not size.is_file():
        parser.error("load the Linux NBD driver and provide a dedicated device")
    if size.read_text().strip() != "0":
        parser.error("the dedicated NBD device is already in use")
    if ((args.engine in ("postgres", "mysql") and not args.bin_dir)
            or (args.engine == "pglite" and not args.pglite)):
        parser.error("supply --bin-dir for PostgreSQL/MySQL or --pglite for PGlite")
    if not (1 <= args.timeout <= 3600 and 1 <= args.transactions <= 1024):
        parser.error("timeout must be 1..3600 and transactions must be 1..1024")
    try:
        owner = pwd.getpwnam(args.database_user)
    except KeyError:
        parser.error("the database user does not exist")
    if owner.pw_uid == 0:
        parser.error("provide an unprivileged database user")

    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix=f"nbd-{args.engine}-", dir=args.work_dir)).resolve()
    # Permit the database UID to reach the mount. Service files remain
    # private to the supervisor through its umask.
    root.chmod(0o711)
    report_run(args.binary, root, engine=args.engine, transport="nbd", device=str(args.device),
               transactions=args.transactions, journal=args.journal, synchronous=args.synchronous)
    cluster = Cluster(args.binary, root, "fuse", block_bytes=16384, buffered=True, workspace=True)
    prepare_volume(cluster, 256 * 1024 * 1024, ext4_layout=args.ext4_layout)
    exercise(cluster, args, owner)
    report(result="pass", engine=args.engine)


if __name__ == "__main__":
    main()
