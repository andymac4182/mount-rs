#!/usr/bin/env python3
"""Compare real Git commands on a local filesystem and a mounted branch."""

import argparse
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import signal
from statistics import median
import subprocess
import sys
import tempfile
import time

from cluster import Cluster
from run import report, report_run, require


GIT_ENV = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
GIT_ENV.update(
    GIT_CONFIG_GLOBAL=os.devnull,
    GIT_CONFIG_NOSYSTEM="1",
    GIT_AUTHOR_DATE="2026-01-01T00:00:00Z",
    GIT_COMMITTER_DATE="2026-01-01T00:00:00Z",
    LC_ALL="C",
)


def git(directory, *args, timeout=600, checkout_workers=1):
    with subprocess.Popen(
        ("git", "-C", directory, "-c", "user.name=Fixture",
         "-c", "user.email=fixture@example.invalid", "-c", "core.fsmonitor=false",
         "-c", "core.untrackedCache=false", "-c", "gc.auto=0",
         "-c", f"checkout.workers={checkout_workers}", *args),
        env=GIT_ENV, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, start_new_session=True,
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            # Parallel checkout and clone can have child Git processes with
            # open handles on the mount after the parent is killed.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            raise
        require(process.returncode == 0, f"git {args[0]} failed: {stderr}")
        return stdout.rstrip("\n")


def seed(path, files, ref_format, timeout):
    path.mkdir()
    options = ("--ref-format=reftable",) if ref_format == "reftable" else ()
    git(path, "init", "--initial-branch=main", "--object-format=sha1", *options, timeout=timeout)
    for index in range(files):
        item = path / f"src-{index // 32:04}" / f"file-{index:06}.txt"
        item.parent.mkdir(exist_ok=True)
        item.write_text(f"fixture file {index:06}\n" * 16, encoding="ascii")
    git(path, "add", ".", timeout=timeout)
    git(path, "commit", "-m", "seed", timeout=timeout)
    return git(path, "rev-parse", "HEAD", timeout=timeout)


def clean_status(status, allow_appledouble):
    entries = status.splitlines()
    unexpected = [line for line in entries if not (
        allow_appledouble and line.startswith("?? ") and Path(line[3:]).name.startswith("._")
    )]
    require(not unexpected, "unexpected Git status entries:\n" + "\n".join(unexpected)[:2000])
    return len(entries)


def measure(source, target, source_head, files, allow_appledouble, ref_format, timeout,
            checkout_workers, clone_ms=None):
    timings = {}
    sidecars = {}

    def timed(label, directory, *args):
        start = time.monotonic_ns()
        output = git(directory, *args, timeout=timeout, checkout_workers=checkout_workers)
        timings[label] = (time.monotonic_ns() - start) / 1_000_000
        return output

    if clone_ms is None:
        options = ("--ref-format=reftable",) if ref_format == "reftable" else ()
        timed("clone", target.parent, "clone", "--no-local", "--no-checkout", *options,
              str(source), target.name)
    else:
        timings["clone"] = clone_ms
    timed("checkout", target, "checkout", "-f", "main")
    require(git(target, "rev-parse", "HEAD", timeout=timeout) == source_head,
            "checkout resolved the wrong commit")
    for label in ("status_first", "status_repeat"):
        status = timed(label, target, "status", "--porcelain=v1", "--untracked-files=all")
        sidecars[label] = clean_status(status, allow_appledouble)

    for index in range(min(files, 32)):
        with (target / "src-0000" / f"file-{index:06}.txt").open("a", encoding="ascii") as file:
            file.write("edited\n")
    timed("add", target, "add", "--update")
    staged = git(target, "diff", "--cached", "--name-only", timeout=timeout).splitlines()
    require(len(staged) == min(files, 32), "Git staged the wrong number of edits")
    timed("commit", target, "commit", "-m", "edit")
    head = git(target, "rev-parse", "HEAD", timeout=timeout)
    clean_status(git(target, "status", "--porcelain=v1", "--untracked-files=all", timeout=timeout),
                 allow_appledouble)
    return timings, sidecars, head


def worktree_digest(path, files):
    paths = sorted(path.glob("src-*/*.txt"))
    require(len(paths) == files, "the checked-out tree has the wrong number of fixture files")
    digest = hashlib.sha256()
    for entry in paths:
        digest.update(entry.relative_to(path).as_posix().encode("ascii"))
        with entry.open("rb") as data:
            digest.update(hashlib.file_digest(data, "sha256").digest())
    return digest.hexdigest()


def check_workspace_barriers(cluster, gateway, mount, local_worker):
    def published():
        return {row["name"] for row in cluster.branch("ls", "main", "/")}

    def sync_requests():
        requests = gateway.operations()
        return requests["handle_sync"], requests["handle_datasync"], requests["syncfs"]

    # A periodic publication can race this probe. Count client sync calls to
    # identify close-time traffic independently of the publication timer.
    marker = mount / "workspace-barrier-probe"
    file_sync, data_sync, directory_sync = sync_requests()
    with marker.open("xb") as handle:
        handle.write(b"workspace durability probe")
    if not local_worker:
        require(sync_requests() == (file_sync, data_sync, directory_sync),
                "ordinary workspace close sent a sync request")
    with marker.open("rb") as handle:
        os.fsync(handle.fileno())
    if not local_worker:
        require(sync_requests() == (file_sync + 1, data_sync, directory_sync),
                "file fsync did not send exactly one workspace sync")
    require(marker.name in published(), "file fsync did not publish the workspace file")

    marker.unlink()
    directory = os.open(mount, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    if not local_worker:
        require(sync_requests() == (file_sync + 1, data_sync, directory_sync + 1),
                "directory fsync did not send exactly one workspace sync")
    require(marker.name not in published(), "directory fsync did not publish the unlink")
    report(workspace_barriers=True)


def check_workspace_io(mount, gateway, client_writeback):
    root = mount / "workspace-cache-probe"
    root.mkdir()
    data = b"original page" * 640
    source = root / "data"
    def write_requests():
        return sum(row["operation"] == "handle_write" or
                   row.get("workspace_io", {}).get("writes", 0) > 0
                   for row in gateway.events("remote_access") if row["outcome"] == "ok")

    calls = write_requests()
    require(not source.exists(), "new file must start absent")
    descriptor = os.open(source, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        for offset in range(0, len(data), 32):
            chunk = data[offset:offset + 32]
            require(os.pwrite(descriptor, chunk, offset) == len(chunk), "short positional write")
        require(source.read_bytes() == data, "another descriptor lost dirty data")
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    requests = write_requests() - calls
    if client_writeback:
        require(0 < requests < len(data) // 64, "kernel did not batch the short writes")

    alias = root / "alias"
    source.stat()
    require(not alias.exists(), "link target must start absent")
    os.link(source, alias)
    require(source.stat().st_nlink == 2, "cached link count did not change")
    with alias.open("ab", buffering=0) as append:
        append.write(b"tail")
    require(source.read_bytes() == data + b"tail", "append used the wrong offset")
    os.unlink(alias)
    require(source.stat().st_nlink == 1, "unlink left a stale link count")

    # Exercise both smaller and larger replacement metadata at a cached path.
    with source.open("r+b", buffering=0) as handle:
        handle.truncate(17)
        require(source.stat().st_size == 17, "truncate left a stale file size")
    moved = mount / "workspace-cache-moved"
    require(not moved.exists(), "rename target must start absent")
    root.rename(moved)
    require(not source.exists(), "directory rename left a stale descendant")
    target = moved / source.name
    require(target.read_bytes() == data[:17], "rename did not preserve the source")
    target.unlink()
    require(not target.exists(), "unlinked file must be absent")
    target.write_bytes(b"")
    require(target.stat().st_size == 0, "replacement reused stale attributes")
    target.write_bytes(data)
    report(workspace_io=True, write_syscalls=(len(data) + 31) // 32, write_requests=requests)
    return target.relative_to(mount), data


def make_origin(source, origin, timeout):
    origin.parent.mkdir()
    git(origin.parent, "init", "--bare", "--initial-branch=main", str(origin), timeout=timeout)
    # Receive small fixture pushes as packs too. The durable comparison should
    # measure the Git protocol with the same packing settings on both origins.
    git(origin, "config", "receive.unpackLimit", "1", timeout=timeout)
    git(origin, "config", "core.fsync", "committed", timeout=timeout)
    git(source, "push", "--atomic", str(origin), "HEAD:refs/heads/main", timeout=timeout)


def push_trial(target, origin, trial, timeout):
    start = time.monotonic_ns()
    git(target, "push", "--atomic", str(origin), f"HEAD:refs/heads/trial-{trial}", timeout=timeout)
    descriptor = os.open(origin, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return (time.monotonic_ns() - start) / 1_000_000


def stage_native_pair(destinations, origins, root, trial, timeout):
    clones = {}
    for location, _ in destinations:
        target = root / f"{location}-checkout-{trial}"
        start = time.monotonic_ns()
        git(root, "clone", "--no-local", "--no-checkout", str(origins[location]), target.name,
            timeout=timeout)
        clones[location] = (target, (time.monotonic_ns() - start) / 1_000_000)
    return clones


@contextmanager
def mount_worktree(cluster, local_worker):
    config = cluster.gateway("east")
    if local_worker:
        mountpoint = cluster.path("local-workspace")
        mountpoint.mkdir(mode=0o700)
        config["branch_workers"][0]["local_mountpoint"] = mountpoint
        with cluster.serve("east", config) as gateway:
            require(os.path.ismount(mountpoint), "branch worker did not mount the workspace")
            _, exported = cluster.mount_config("east")
            cluster.reject("mount-remote", exported)
            rejected = cluster.reject("serve-remote", cluster.gateway("west", cached=False))
            require("EBUSY" in rejected, "another branch worker acquired the active workspace")
            yield gateway, mountpoint
            require(not gateway.operations(), "local workspace leaked file RPC traffic")
        require(not os.path.ismount(mountpoint), "the local workspace stayed mounted after stop")
    else:
        with cluster.serve("east", config) as gateway, cluster.mount("east") as mountpoint:
            yield gateway, mountpoint


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--transport", choices=("fuse", "nfs"), required=True)
    parser.add_argument("--ref-format", choices=("files", "reftable"), default="files")
    parser.add_argument("--files", type=int, default=256)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--command-timeout", type=int, default=600,
                        help="seconds allowed per Git command (default 600)")
    parser.add_argument("--checkout-workers", type=int, default=1,
                        help="Git checkout workers for both sides (default 1)")
    profile = parser.add_mutually_exclusive_group()
    profile.add_argument("--workspace", action="store_true",
                         help="use the buffered Linux workspace profile")
    profile.add_argument("--native-worktree", action="store_true",
                         help="run Git in native worktrees and store the bare origin on mount-rs")
    parser.add_argument("--local-worker", action="store_true",
                        help="mount directly on the branch worker host")
    parser.add_argument("--no-client-cache", action="store_true",
                        help="disable client caching for the workspace control run")
    parser.add_argument("--client-writeback", action="store_true",
                        help="enable Linux page writeback for the workspace run")
    args = parser.parse_args()
    if os.geteuid() == 0 or not (1 <= args.files <= 100_000 and 1 <= args.trials <= 20):
        parser.error("run unprivileged with 1..100000 files and 1..20 trials")
    if not 1 <= args.command_timeout <= 3600:
        parser.error("--command-timeout requires 1..3600 seconds")
    if not 1 <= args.checkout_workers <= 32:
        parser.error("--checkout-workers requires 1..32")
    if args.workspace and args.transport != "fuse":
        parser.error("--workspace requires --transport fuse")
    if (args.no_client_cache or args.client_writeback) and not args.workspace:
        parser.error("client cache and writeback options require --workspace")
    if args.local_worker and (not args.workspace or args.no_client_cache or args.client_writeback):
        parser.error("--local-worker requires --workspace and uses the local mount's cache settings")
    if args.native_worktree and (args.transport != "fuse" or args.ref_format != "files"):
        parser.error("--native-worktree requires Linux FUSE and the files ref backend")

    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="git-performance-")).resolve()
    source = root / "source"
    source_head = seed(source, args.files, args.ref_format, args.command_timeout)
    client_cache = args.workspace and not args.no_client_cache
    report_run(args.binary, root, transport=args.transport, backing="packed", buffered=True,
               files=args.files, trials=args.trials, git=git(root, "--version", timeout=args.command_timeout),
               source_head=source_head, ref_format=args.ref_format, command_timeout=args.command_timeout,
               checkout_workers=args.checkout_workers, workspace=args.workspace,
               native_worktree=args.native_worktree, local_worker=args.local_worker, client_cache=client_cache,
               client_writeback=args.client_writeback)
    c = Cluster(args.binary, root, args.transport, packed=True, buffered=True,
                workspace=args.workspace, client_cache=client_cache if args.workspace else None,
                client_writeback=args.client_writeback)
    samples = {"local": [], "mount": []}
    verified_heads = []
    mac_nfs = sys.platform == "darwin" and args.transport == "nfs"
    with c.serve("catalog", c.coordinator()):
        with mount_worktree(c, args.local_worker) as (gateway, mount):
            origins = {"local": root / "origin" / ".git", "mount": mount / "origin" / ".git"}
            if args.native_worktree:
                for origin in origins.values():
                    make_origin(source, origin, args.command_timeout)
            for trial in range(args.trials):
                destinations = [("local", root), ("mount", mount)]
                if trial % 2:
                    destinations.reverse()
                clones = (stage_native_pair(destinations, origins, root, trial, args.command_timeout)
                          if args.native_worktree else {})
                pair = []
                for location, parent in destinations:
                    origin = origins[location] if args.native_worktree else source
                    target, clone_ms = clones.get(location, (parent / f"checkout-{trial}", None))
                    timings, sidecars, head = measure(origin, target, source_head, args.files,
                                                      location == "mount" and mac_nfs and not args.native_worktree,
                                                      args.ref_format, args.command_timeout,
                                                      args.checkout_workers, clone_ms)
                    pair.append((location, target, timings, sidecars, head))
                heads = [head for _, _, _, _, head in pair]
                require(heads[0] == heads[1] != source_head, "local and mounted Git commits disagree")
                for location, target, timings, sidecars, head in pair:
                    if args.native_worktree:
                        timings["native_commands"] = sum(timings.values()) - timings["clone"]
                        timings["push"] = push_trial(target, origins[location], trial, args.command_timeout)
                    samples[location].append(timings)
                    report(trial=trial + 1, location=location, milliseconds=timings, head=head,
                           appledouble_entries=sidecars)
                verified_heads.append(heads[0])
            if args.workspace:
                check_workspace_barriers(c, gateway, mount, args.local_worker)
                probe_path, probe_data = check_workspace_io(mount, gateway, args.client_writeback)
        activity = gateway.activity()
        require(len(activity) == 1 and activity[0]["drained"], "mounted Git data did not drain")
        batches = [row["workspace_io"] for row in gateway.events("remote_access")
                   if "workspace_io" in row]
        report(cache=gateway.stats(), workers=activity, requests=gateway.operations(),
               workspace_batches=dict(requests=len(batches),
                                      writes=sum(row["writes"] for row in batches),
                                      closes=sum(row["closes"] for row in batches)))
        with c.serve("west", c.gateway("west", cached=False)), c.mount("west") as mount:
            if args.workspace:
                require((mount / probe_path).read_bytes() == probe_data,
                        "clean unmount lost the last workspace write")
            if args.native_worktree:
                for origin in (origins["local"], mount / "origin" / ".git"):
                    git(origin, "fsck", "--no-dangling", timeout=args.command_timeout)
                    for trial, head in enumerate(verified_heads):
                        require(git(origin, "rev-parse", f"refs/heads/trial-{trial}",
                                    timeout=args.command_timeout) == head,
                                "cold origin lost a pushed Git commit")
            else:
                for trial, head in enumerate(verified_heads):
                    git(root / f"checkout-{trial}", "fsck", "--no-dangling", timeout=args.command_timeout)
                    repo = mount / f"checkout-{trial}"
                    require(git(repo, "rev-parse", "HEAD", timeout=args.command_timeout) == head,
                            "cold reopen lost a Git commit")
                    git(repo, "fsck", "--no-dangling", timeout=args.command_timeout)
    medians = {
        location: {name: median(row[name] for row in rows) for name in rows[0]}
        for location, rows in samples.items()
    }
    paired_ratios = {
        name: median(mounted[name] / local[name]
                     for local, mounted in zip(samples["local"], samples["mount"], strict=True))
        for name in medians["local"]
    }
    report(result="pass", median_milliseconds=medians, cold_reopen=True,
           median_paired_mount_to_local=paired_ratios,
           mount_to_local={name: elapsed / medians["local"][name]
                           for name, elapsed in medians["mount"].items()})


if __name__ == "__main__":
    def stop(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    main()
