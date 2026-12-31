#!/usr/bin/env python3
"""Compare real Git commands on a local filesystem and a mounted branch."""

import argparse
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
            checkout_workers):
    timings = {}
    sidecars = {}

    def timed(label, directory, *args):
        start = time.monotonic_ns()
        output = git(directory, *args, timeout=timeout, checkout_workers=checkout_workers)
        timings[label] = (time.monotonic_ns() - start) / 1_000_000
        return output

    options = ("--ref-format=reftable",) if ref_format == "reftable" else ()
    timed("clone", target.parent, "clone", "--no-local", "--no-checkout", *options,
          str(source), target.name)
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
    args = parser.parse_args()
    if os.geteuid() == 0 or not (1 <= args.files <= 100_000 and 1 <= args.trials <= 20):
        parser.error("run unprivileged with 1..100000 files and 1..20 trials")
    if not 1 <= args.command_timeout <= 3600:
        parser.error("--command-timeout requires 1..3600 seconds")
    if not 1 <= args.checkout_workers <= 32:
        parser.error("--checkout-workers requires 1..32")

    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="git-performance-")).resolve()
    source = root / "source"
    source_head = seed(source, args.files, args.ref_format, args.command_timeout)
    report_run(args.binary, root, transport=args.transport, backing="packed", buffered=True,
               files=args.files, trials=args.trials, git=git(root, "--version", timeout=args.command_timeout),
               source_head=source_head, ref_format=args.ref_format, command_timeout=args.command_timeout,
               checkout_workers=args.checkout_workers)
    c = Cluster(args.binary, root, args.transport, packed=True, buffered=True)
    samples = {"local": [], "mount": []}
    verified_heads = []
    mac_nfs = sys.platform == "darwin" and args.transport == "nfs"
    with c.serve("catalog", c.coordinator()):
        with c.serve("east", c.gateway("east")) as gateway, c.mount("east") as mount:
            for trial in range(args.trials):
                destinations = [("local", root), ("mount", mount)]
                if trial % 2:
                    destinations.reverse()
                heads = []
                for location, parent in destinations:
                    timings, sidecars, head = measure(source, parent / f"checkout-{trial}",
                                                      source_head, args.files,
                                                      location == "mount" and mac_nfs,
                                                      args.ref_format, args.command_timeout,
                                                      args.checkout_workers)
                    samples[location].append(timings)
                    heads.append(head)
                    report(trial=trial + 1, location=location, milliseconds=timings, head=head,
                           appledouble_entries=sidecars)
                require(heads[0] == heads[1] != source_head, "local and mounted Git commits disagree")
                verified_heads.append(heads[0])
        activity = gateway.activity()
        require(len(activity) == 1 and activity[0]["drained"], "mounted Git data did not drain")
        report(cache=gateway.stats(), workers=activity)
        with c.serve("west", c.gateway("west", cached=False)), c.mount("west") as mount:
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
    report(result="pass", median_milliseconds=medians, cold_reopen=True,
           mount_to_local={name: elapsed / medians["local"][name]
                           for name, elapsed in medians["mount"].items()})


if __name__ == "__main__":
    def stop(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    main()
