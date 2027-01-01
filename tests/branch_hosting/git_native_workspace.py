"""Qualify paired Git timings and publication on the managed APFS workspace."""

import argparse
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import sys
import tempfile
import time

from cluster import Cluster
from git_performance import clean_status, git, seed, worktree_digest
from run import report, report_run, require



def measure_pair(source, base, targets, files, workers, trial):
    locations = tuple(targets)
    timings = {location: {} for location in locations}

    def run(location, *args, parent=False):
        directory = targets[location].parent if parent else targets[location]
        return git(directory, *args, timeout=180, checkout_workers=workers)

    def timed(label, *args, clone=False):
        order = locations if (trial + len(timings["native"])) % 2 == 0 else locations[::-1]
        outputs = {}
        for location in order:
            words = (*args, str(source), targets[location].name) if clone else args
            start = time.monotonic_ns()
            outputs[location] = run(location, *words, parent=clone)
            timings[location][label] = (time.monotonic_ns() - start) / 1_000_000
        return outputs

    timed("clone", "clone", "--no-local", "--no-checkout", clone=True)
    timed("checkout", "checkout", "-f", "main")
    for location in locations:
        require(run(location, "rev-parse", "HEAD") == base, "checkout resolved the wrong commit")
    for label in ("status_first", "status_repeat"):
        for status in timed(label, "status", "--porcelain=v1", "--untracked-files=all").values():
            clean_status(status, False)

    edited = min(files, 32)
    for target in targets.values():
        for index in range(edited):
            with (target / "src-0000" / f"file-{index:06}.txt").open("a", encoding="ascii") as file:
                file.write("edited\n")
    timed("add", "add", "--update")
    for location in locations:
        staged = run(location, "diff", "--cached", "--name-only").splitlines()
        require(len(staged) == edited, "Git staged the wrong number of edits")
    timed("commit", "commit", "-m", "edit")
    heads = {}
    for location in locations:
        heads[location] = run(location, "rev-parse", "HEAD")
        clean_status(run(location, "status", "--porcelain=v1", "--untracked-files=all"), False)
    return timings, heads

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--files", type=int, required=True)
    parser.add_argument("--trials", type=int, default=12)
    parser.add_argument("--checkout-workers", type=int, default=4)
    args = parser.parse_args()
    if sys.platform != "darwin" or not 1 <= args.files <= 100_000 or not 1 <= args.trials <= 20:
        parser.error("requires macOS, 1–100000 files, and 1–20 trials")
    root = Path(tempfile.mkdtemp(prefix="git-native-workspace-", dir=args.work_dir)).resolve()
    home = root / "workspace"
    native_tree = root / "reference" / "tree"
    native_tree.mkdir(parents=True)
    source = root / "source"
    c = Cluster(args.binary, root, "nfs", packed=True)
    helper = Path(__file__).resolve().parents[2] / "scripts" / "mount-rs-native-workspace"
    base = seed(source, args.files, "files", 180)
    report_run(args.binary, root, files=args.files, trials=args.trials,
               checkout_workers=args.checkout_workers, source_head=base,
               transport="native-apfs", git=git(root, "--version"))

    def workspace(*words, error=None, binary=None):
        result = subprocess.run(
            [sys.executable, "-B", helper, "--mount-rs", binary or c.binary, *c.repo_args, *words],
            capture_output=True, text=True, timeout=300,
        )
        if error is not None:
            require(result.returncode and error in result.stderr, result.stderr)
            return
        require(result.returncode == 0, result.stderr)
        return json.loads(result.stdout)

    initial = workspace("checkout", "main", home)
    tree = Path(initial["tree"])
    require(native_tree.stat().st_dev == tree.stat().st_dev,
            "native and managed trees are on different volumes")
    stale = root / "stale"
    workspace("checkout", "main", stale)

    scores = []
    for index in range(args.trials):
        targets = {"native": native_tree / f"trial-{index}", "workspace": tree / f"trial-{index}"}
        timings, heads = measure_pair(source, base, targets, args.files, args.checkout_workers, index)
        for label in targets:
            report(trial=index + 1, location=label, milliseconds=timings[label], head=heads[label])
        require(heads["native"] == heads["workspace"] != base, "Git commits disagree")
        native_digest = worktree_digest(targets["native"], args.files)
        require(worktree_digest(targets["workspace"], args.files) == native_digest,
                "Git worktree contents disagree")
        scores.append({name: timings["workspace"][name] / elapsed
                       for name, elapsed in timings["native"].items()})
        shutil.rmtree(targets["native"])
        if index + 1 < args.trials:
            shutil.rmtree(targets["workspace"])
    expected_head = heads["workspace"]
    expected_contents = native_digest

    proof = tree / "checkpoint-proof"
    proof.write_text("local checkpoint contents", encoding="utf-8")
    proof.chmod(0o755)
    (tree / "proof-link").symlink_to(proof.name)

    lose_reply = root / "lose-restore-reply"
    lose_reply.write_text(
        f"#!{sys.executable}\n"
        "import subprocess, sys\n"
        f"result = subprocess.run([{str(c.binary)!r}, *sys.argv[1:]])\n"
        "if result.returncode == 0 and 'restore' in sys.argv[1:]:\n"
        "    print('injected lost restore reply', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "sys.exit(result.returncode)\n",
        encoding="utf-8",
    )
    lose_reply.chmod(0o700)

    with c.serve("catalog", c.coordinator()):
        c.fork("before-publish")
        require(not c.branch("ls", "before-publish", "/"), "unpublished edits reached a remote fork")
        c.fork("guarded")

    guarded = root / "guarded"
    workspace("checkout", "guarded", guarded)
    (guarded / "tree" / "proof").write_text("staged while fenced", encoding="utf-8")
    with c.serve("catalog", c.coordinator()):
        with c.serve("east", c.gateway("east", "guarded", cached=False)):
            workspace("publish", guarded, error="checkout or writeback recovery pending")
        workspace("publish", guarded, error="injected lost restore reply", binary=lose_reply)
        recovered = workspace("publish", guarded)
        require(recovered["revision"] == c.branch("status", "guarded")["head"]["revision"],
                "lost reply retry did not recover the published revision")

        started = time.monotonic()
        receipt = workspace("publish", home)
        publish_ms = (time.monotonic() - started) * 1000
        require(receipt["revision"] == c.branch("status", "main")["head"]["revision"],
                "publish receipt disagrees with coordinator")
        c.fork("cold")

    sentinel = stale / "tree" / "retained.txt"
    sentinel.write_text("unpublished local work", encoding="utf-8")
    workspace("publish", stale, error="branch advanced")
    require(sentinel.read_text() == "unpublished local work", "a stale publish lost local edits")

    reopened = workspace("checkout", "cold", root / "reopened")
    recovered_tree = Path(reopened["tree"])
    require((recovered_tree / "proof-link").readlink() == Path(proof.name),
            "cold fork changed a symbolic link")
    require((recovered_tree / proof.name).stat().st_mode & 0o111, "cold fork lost executable mode")
    target = recovered_tree / f"trial-{args.trials - 1}"
    require(git(target, "rev-parse", "HEAD") == expected_head, "cold fork lost the Git commit")
    git(target, "fsck", "--no-dangling")
    require(worktree_digest(target, args.files) == expected_contents,
            "cold fork changed worktree contents")

    ratios = {name: median(pair[name] for pair in scores) for name in scores[0]}
    exceeded = {name: ratio for name, ratio in ratios.items() if ratio > 1.05}
    report(result="fail" if exceeded else "pass", median_paired_workspace_to_apfs=ratios,
           maximum_ratio=1.05, publish_ms=publish_ms, cold_fork=True,
           active_writer_rejected=True, stale_publish_rejected=True, lost_reply_recovered=True)
    require(not exceeded, f"median paired Git ratios exceed 1.05: {exceeded}")


if __name__ == "__main__":
    main()
