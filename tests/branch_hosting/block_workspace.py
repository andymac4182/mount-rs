"""Exercise a real branch coordinator, branch worker, and NBD-backed mount."""
import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
from statistics import median
import subprocess
import tempfile
import time

from cluster import Cluster
from git_performance import git, seed


def checked(*args, **kwargs):
    subprocess.run(args, check=True, **kwargs)


def digest_tree(worktree, expected, files):
    assert git(worktree, "rev-parse", "HEAD") == expected
    assert not git(worktree, "status", "--porcelain")
    git(worktree, "fsck", "--no-dangling")
    paths = sorted(worktree.glob("src-*/*.txt"))
    assert len(paths) == files
    return {path.relative_to(worktree): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}


def checkout(source, workspace):
    git(workspace, "clone", "--no-local", "--no-checkout", str(source), "tree")
    tree = workspace / "tree"
    checked("sync", "-f", tree)
    started = time.monotonic_ns()
    git(tree, "checkout", "-f", "main", checkout_workers=4)
    finished = time.monotonic_ns()
    checked("sync", "-f", tree)
    synced = time.monotonic_ns()
    return dict(checkout_ms=(finished - started) / 1e6, sync_ms=(synced - finished) / 1e6)


def fsync(path, *, directory=False):
    fd = os.open(path, os.O_RDONLY | (os.O_DIRECTORY if directory else 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def block_mount(cluster, branch, device):
    point = cluster.path("nbd-workspace")
    point.mkdir()
    config = cluster.gateway("east", branch)
    worker = config["branch_workers"][0]
    worker["local_mountpoint"] = point
    worker["local_block_device"] = device
    began = time.monotonic_ns()
    with cluster.serve("east", config) as gateway:
        assert os.path.ismount(point)
        ready_ms = (time.monotonic_ns() - began) / 1e6
        yield gateway, point, ready_ms
    assert not os.path.ismount(point)
    assert (Path("/sys/class/block") / device.name / "size").read_text().strip() == "0"
    assert gateway.activity()[0]["drained"] and gateway.activity()[0]["receipt"]


def fork(cluster, source, name):
    cluster.control("fork", control="admin", source=source, name=name)
    cluster.heads[name] = cluster.branch("status", name)["head"]


def prepare_sqlite(workspace, journal, synchronous):
    db = sqlite3.connect(workspace / f"{journal}.db")
    try:
        assert db.execute(f"PRAGMA journal_mode={journal}").fetchone()[0] == journal.lower()
        db.execute(f"PRAGMA synchronous={synchronous}")
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("CREATE TABLE t(v INTEGER)")
        db.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(32)])
        db.commit()
        return db
    except BaseException:
        db.close()
        raise


def check_sqlite(workspace):
    for journal in ("WAL", "DELETE"):
        with closing(sqlite3.connect(workspace / f"{journal}.db")) as db:
            assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert db.execute("SELECT count(*), sum(v) FROM t").fetchone() == (32, 496)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--device", required=True, type=Path)
    parser.add_argument("--trials", type=int, default=12)
    parser.add_argument("--files", type=int, default=2048)
    parser.add_argument("--max-checkout-ratio", type=float,
                        help="fail if the median paired checkout ratio reaches this bound")
    args = parser.parse_args()
    if not Path("/sys/class/block", args.device.name, "size").is_file():
        parser.error("load the Linux NBD driver and provide a dedicated device")
    if args.trials < 1 or args.files < 1:
        parser.error("trials and files must be positive")
    home, binary, device = args.work_dir, args.binary, args.device
    trials, files = args.trials, args.files
    checkout_ratios = []
    with tempfile.TemporaryDirectory(dir=home, prefix="rust-block-workspace-") as name:
        root = Path(name)
        cluster = Cluster(binary, root, "fuse", block_bytes=16384, buffered=True, workspace=True)
        source = root / "source"
        expected = seed(source, files, "files", 120)
        contents = digest_tree(source, expected, files)
        base = root / "base.ext4"
        with base.open("xb") as output:
            output.truncate(96 * 1024 * 1024)
        checked("mkfs.ext4", "-q", "-F", "-b", "4096", "-J", "size=32", "-E",
                "lazy_itable_init=0,lazy_journal_init=0", base)
        with base.open("rb") as image:
            checked(binary, "branch", *cluster.repo_args, "put", "main", "/.mount-rs-volume-base",
                    stdin=image, stdout=subprocess.DEVNULL)
        cluster.branch("mkdir", "main", "/.mount-rs-volume-log")
        base.unlink()
        names = [f"trial-{i}" for i in range(trials)]
        for branch in names:
            cluster.branch("fork", "main", branch)
            cluster.heads[branch] = cluster.branch("status", branch)["head"]

        with cluster.serve("catalog", cluster.coordinator()):
            for index, branch in enumerate(names):
                mode_order = ("branch", "native") if index % 2 else ("native", "branch")
                result = {"trial": index}
                for mode in mode_order:
                    if mode == "native":
                        target = root / "native"
                        target.mkdir()
                        result[mode] = checkout(source, target)
                        assert digest_tree(target / "tree", expected, files) == contents
                        shutil.rmtree(target)
                        continue
                    with block_mount(cluster, branch, device) as (gateway, target, ready_ms):
                        if index == 0:
                            _, exported = cluster.mount_config("east")
                            cluster.reject("mount-remote", exported)
                            competing = cluster.reject("serve-remote", cluster.gateway("west", branch, cached=False))
                            assert "EBUSY" in competing
                        result[mode] = checkout(source, target)
                        result[mode]["mount_startup_ms"] = ready_ms
                        assert digest_tree(target / "tree", expected, files) == contents
                        if index == trials - 1:
                            fork(cluster, branch, "after-sync")
                            with (
                                closing(prepare_sqlite(target, "WAL", "FULL")),
                                closing(prepare_sqlite(target, "DELETE", "EXTRA")),
                            ):
                                assert (target / "WAL.db-wal").stat().st_size > 0
                                fork(cluster, branch, "sqlite-live")
                            folder = target / "marker-dir"
                            folder.mkdir()
                            marker = folder / "marker"
                            marker.touch()
                            checked("sync", "-f", folder)
                            marker.write_bytes(b"file sync marker")
                            fsync(marker)
                            fork(cluster, branch, "after-file-fsync")
                            marker.unlink()
                            fsync(folder, directory=True)
                            fork(cluster, branch, "after-directory-fsync")
                        assert not gateway.operations()
                checkout_ratios.append(result["branch"]["checkout_ms"] / result["native"]["checkout_ms"])
                print(json.dumps(result), flush=True)

        with cluster.serve("catalog", cluster.coordinator()):
            for branch in [names[-1], "after-sync", "sqlite-live", "after-file-fsync", "after-directory-fsync"]:
                with block_mount(cluster, branch, device) as (_, target, _):
                    assert digest_tree(target / "tree", expected, files) == contents
                    marker = target / "marker-dir" / "marker"
                    if branch == "sqlite-live":
                        check_sqlite(target)
                    if branch == "after-file-fsync":
                        assert marker.read_bytes() == b"file sync marker"
                    elif branch == "after-directory-fsync":
                        assert marker.parent.is_dir() and not marker.exists()
                print(json.dumps({"cold_branch": branch, "contents": True, "fsck": True}), flush=True)

    paired_ratio = median(checkout_ratios)
    print(json.dumps({"paired_checkout_ratio": paired_ratio}), flush=True)
    if args.max_checkout_ratio is not None:
        assert paired_ratio < args.max_checkout_ratio, f"checkout ratio was {paired_ratio:.3f}"


if __name__ == "__main__":
    main()
