"""Exercise a real branch coordinator, branch worker, and NBD-backed mount."""
import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import sqlite3
from statistics import median
import subprocess
import tempfile
import time

from cluster import Cluster
from git_performance import git, measure, seed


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


def prepare_volume(cluster, size_bytes, *, ext4_layout="default"):
    image = cluster.root / "base.ext4"
    with image.open("xb") as output:
        output.truncate(size_bytes)
    groups = ("-g", "4096", "-O", "^flex_bg") if ext4_layout == "distributed" else ()
    checked("mkfs.ext4", "-q", "-F", "-b", "4096", *groups, "-J", "size=32", "-E",
            "lazy_itable_init=0,lazy_journal_init=0", image)
    with image.open("rb") as data:
        checked(cluster.binary, "branch", *cluster.repo_args, "put", "main",
                "/.mount-rs-volume-base", stdin=data, stdout=subprocess.DEVNULL)
    cluster.branch("mkdir", "main", "/.mount-rs-volume-log")
    image.unlink()


def fsync(path, *, directory=False):
    fd = os.open(path, os.O_RDONLY | (os.O_DIRECTORY if directory else 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def block_mount(cluster, branch, device, *, cached=True, block_map=False):
    point = cluster.path("nbd-workspace")
    point.mkdir()
    config = cluster.gateway("east", branch, cached=cached)
    worker = config["branch_workers"][0]
    worker["local_mountpoint"] = point
    worker["local_block_device"] = device
    if block_map:
        worker["local_block_map"] = True
    began = time.monotonic_ns()
    with cluster.serve("east", config) as gateway:
        assert os.path.ismount(point)
        ready_ms = (time.monotonic_ns() - began) / 1e6
        yield gateway, point, ready_ms
    assert not os.path.ismount(point)
    assert (Path("/sys/class/block") / device.name / "size").read_text().strip() == "0"
    activity = gateway.activity()[0]
    assert activity["drained"] and activity["receipt"]
    if not cached:
        assert activity["activity"]["blocks_read"] > 0, "cold start did not read backing blocks"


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
    parser.add_argument("--block-map", action="store_true",
                        help="create and qualify a demand-paged copy-on-write block map")
    parser.add_argument("--files", type=int, default=2048)
    parser.add_argument("--ext4-layout", choices=("default", "distributed"), default="distributed")
    parser.add_argument("--max-checkout-ratio", type=float,
                        help="fail if the median paired checkout ratio reaches this bound")
    parser.add_argument("--git-operations", action="store_true",
                        help="also qualify clone, status, add, and commit")
    parser.add_argument("--max-git-ratio", type=float,
                        help="require every median paired Git ratio to be at most this bound")
    args = parser.parse_args()
    if args.max_git_ratio is not None:
        if not args.git_operations:
            parser.error("--max-git-ratio requires --git-operations")
        if not math.isfinite(args.max_git_ratio) or args.max_git_ratio <= 0:
            parser.error("--max-git-ratio must be a positive finite number")
    size = Path("/sys/class/block", args.device.name, "size")
    if not size.is_file():
        parser.error("load the Linux NBD driver and provide a dedicated device")
    if size.read_text().strip() != "0":
        parser.error("the dedicated NBD device is already in use")
    if args.trials < 1 or args.files < 1:
        parser.error("trials and files must be positive")
    home, binary, device = args.work_dir, args.binary, args.device
    trials, files = args.trials, args.files
    volume_bytes = max(96 * 1024 * 1024, files * 8192 + 64 * 1024 * 1024)
    if volume_bytes > 256 * 1024 * 1024:
        parser.error("workload exceeds the block workspace image size limit")
    ratios = {}
    def exercise_git(target):
        if not args.git_operations:
            return checkout(source, target)
        timings, _, head = measure(source, target / "tree", source_head, files,
                                   False, "files", 120, 4)
        assert head == expected
        began = time.monotonic_ns()
        checked("sync", "-f", target / "tree")
        return {**{f"{name}_ms": elapsed for name, elapsed in timings.items()},
                "sync_ms": (time.monotonic_ns() - began) / 1e6}

    with tempfile.TemporaryDirectory(dir=home, prefix="rust-block-workspace-") as name:
        root = Path(name)
        cluster = Cluster(binary, root, "fuse", block_bytes=16384, buffered=True, workspace=True)
        source = root / "source"
        source_head = expected = seed(source, files, "files", 120)
        contents = digest_tree(source, expected, files)
        if args.git_operations:
            # Derive the final Git commit and bytes independently of the
            # test mounts. Keep fixture construction outside measured trials.
            reference = root / "reference"
            reference.mkdir()
            _, _, expected = measure(source, reference / "tree", expected, files,
                                      False, "files", 120, 4)
            contents = digest_tree(reference / "tree", expected, files)
            shutil.rmtree(reference)
        prepare_volume(cluster, volume_bytes, ext4_layout=args.ext4_layout)
        names = [f"trial-{i}" for i in range(trials)]
        extra_branches = ["lazy-map"] if args.block_map else []
        for branch in [*names, *extra_branches]:
            cluster.branch("fork", "main", branch)
            cluster.heads[branch] = cluster.branch("status", branch)["head"]

        sync_snapshots = []
        with cluster.serve("catalog", cluster.coordinator()):
            if args.block_map:
                with block_mount(cluster, "lazy-map", device, cached=False, block_map=True) as (
                    lazy_gateway, target, _
                ):
                    assert (target / "lost+found").is_dir()
                lazy_bytes = lazy_gateway.activity()[0]["activity"]["bytes_read"]
                assert 0 < lazy_bytes < volume_bytes // 4, (lazy_bytes, volume_bytes)
                print(json.dumps({"lazy_mount_backing_bytes": lazy_bytes, "volume_bytes": volume_bytes}),
                      flush=True)
            for index, branch in enumerate(names):
                mode_order = ("branch", "native") if index % 2 else ("native", "branch")
                result = {"trial": index}
                for mode in mode_order:
                    if mode == "native":
                        target = root / "native"
                        target.mkdir()
                        result[mode] = exercise_git(target)
                        assert digest_tree(target / "tree", expected, files) == contents
                        shutil.rmtree(target)
                        continue
                    with block_mount(cluster, branch, device, block_map=args.block_map) as (gateway, target, ready_ms):
                        if index == 0:
                            _, exported = cluster.mount_config("east")
                            cluster.reject("mount-remote", exported)
                            competing = cluster.reject("serve-remote", cluster.gateway("west", branch, cached=False))
                            assert "EBUSY" in competing
                        result[mode] = exercise_git(target)
                        result[mode]["mount_startup_ms"] = ready_ms
                        if args.git_operations or index == trials - 1:
                            snapshot = f"after-sync-{index}" if args.git_operations else "after-sync"
                            fork(cluster, branch, snapshot)
                            sync_snapshots.append(snapshot)
                        assert digest_tree(target / "tree", expected, files) == contents
                        if index == trials - 1:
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
                    activity = gateway.activity()[0]["activity"]
                    result["branch"]["backing_read_bytes"] = activity["bytes_read"]
                    result["branch"]["backing_write_bytes"] = activity["bytes_written"]
                    result["branch"]["publications"] = activity["publications"]
                for metric in result["native"]:
                    ratios.setdefault(metric.removesuffix("_ms"), []).append(
                        result["branch"][metric] / result["native"][metric])
                print(json.dumps(result), flush=True)

        if args.block_map:
            # Simulate a durable segment whose publisher stopped before
            # installing its root. The next flush may replace that segment.
            source_branch = "after-file-fsync"
            journal = "/.mount-rs-volume-log"
            root_bytes = subprocess.check_output([binary, "branch", *cluster.repo_args, "cat",
                                            source_branch, f"{journal}/map.root"])
            assert root_bytes.startswith(b"MBM1")
            generation = int.from_bytes(root_bytes[12:20], "big")
            orphan = f"{journal}/{generation + 1:020}.map"
            checked(binary, "branch", *cluster.repo_args, "put", source_branch, orphan,
                    input=b"staged segment before owner loss", stdout=subprocess.DEVNULL)
            cluster.branch("fork", source_branch, "bad-root")
            cluster.heads["bad-root"] = cluster.branch("status", "bad-root")["head"]
            damaged = root_bytes[:-1] + bytes([root_bytes[-1] ^ 1])
            checked(binary, "branch", *cluster.repo_args, "put", "bad-root", f"{journal}/map.root",
                    input=damaged, stdout=subprocess.DEVNULL)

        with cluster.serve("catalog", cluster.coordinator()):
            if args.block_map:
                bad_mount = cluster.path("bad-map")
                bad_mount.mkdir()
                bad = cluster.gateway("east", "bad-root", cached=False)
                bad["branch_workers"][0].update(local_mountpoint=bad_mount, local_block_device=device)
                failure = cluster.reject("serve-remote", bad)
                assert "invalid block map root" in failure, failure
                assert not os.path.ismount(bad_mount)
            cold_branches = [names[-1], *sync_snapshots, "sqlite-live", "after-file-fsync",
                             "after-directory-fsync"]
            for branch in cold_branches:
                with block_mount(cluster, branch, device, cached=False) as (_, target, _):
                    assert digest_tree(target / "tree", expected, files) == contents
                    marker = target / "marker-dir" / "marker"
                    if branch == "sqlite-live":
                        check_sqlite(target)
                    if branch == "after-file-fsync":
                        assert marker.read_bytes() == b"file sync marker"
                        if args.block_map:
                            marker.write_bytes(b"fork-only marker")
                            fsync(marker)
                    elif branch == "after-directory-fsync":
                        assert marker.parent.is_dir() and not marker.exists()
                print(json.dumps({"cold_branch": branch, "contents": True, "fsck": True}), flush=True)
            if args.block_map:
                with block_mount(cluster, "after-file-fsync", device, cached=False) as (_, target, _):
                    assert (target / "marker-dir" / "marker").read_bytes() == b"fork-only marker"
                print(json.dumps({"block_map": "pass", "fork_isolation": True, "abandoned_segment": True,
                                  "sqlite_wal_and_rollback": True, "corrupt_root_rejected": True}), flush=True)

    median_ratios = {name: median(samples) for name, samples in ratios.items()}
    paired_ratio = median_ratios["checkout"]
    print(json.dumps({"paired_checkout_ratio": paired_ratio}), flush=True)
    if args.git_operations:
        git_ratios = {name: ratio for name, ratio in median_ratios.items() if name != "sync"}
        print(json.dumps({"paired_git_ratios": git_ratios}), flush=True)
        if args.max_git_ratio is not None:
            missed = {name: ratio for name, ratio in git_ratios.items() if ratio > args.max_git_ratio}
            assert not missed, f"Git ratios above {args.max_git_ratio:.3f}: {missed}"
    if args.max_checkout_ratio is not None:
        assert paired_ratio < args.max_checkout_ratio, f"checkout ratio was {paired_ratio:.3f}"


if __name__ == "__main__":
    main()
