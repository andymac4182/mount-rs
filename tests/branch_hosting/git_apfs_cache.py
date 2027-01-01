"""Verify that native workspace forks clone a cached checkpoint on APFS."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from cluster import Cluster
from git_performance import git, seed, worktree_digest
from run import report, report_run, require


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="git-apfs-cache-", dir=args.work_dir)).resolve()
    cluster = Cluster(args.binary, root, "nfs", packed=True)
    helper = Path(__file__).resolve().parents[2] / "scripts" / "mount-rs-native-workspace"
    cache = root / "cache"
    archive_reads = root / "archive-reads"
    logged_cli = root / "logged-mount-rs"
    logged_cli.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        f"binary = {str(cluster.binary)!r}\n"
        "if sys.argv[1:2] == ['branch'] and 'cat' in sys.argv[2:]:\n"
        f"    with open({str(archive_reads)!r}, 'ab') as log:\n"
        "        log.write(b'cat\\n')\n"
        "os.execv(binary, [binary, *sys.argv[1:]])\n",
        encoding="utf-8",
    )
    logged_cli.chmod(0o700)

    def workspace(*words):
        result = subprocess.run(
            [sys.executable, "-B", helper, "--mount-rs", logged_cli, *cluster.repo_args, *words],
            capture_output=True, text=True, timeout=120,
        )
        require(result.returncode == 0, result.stderr)
        return json.loads(result.stdout)

    def cached(branch_name, directory):
        return workspace("checkout", branch_name, directory, "--cache-dir", cache)

    report_run(args.binary, root, transport="apfs-clonefile")
    source = root / "source"
    tree = Path(workspace("checkout", "main", source)["tree"])
    files = 128
    head = seed(tree / "repo", files, "files", 120)
    digest = worktree_digest(tree / "repo", files)
    (tree / "marker").write_text("published base", encoding="utf-8")
    published = workspace("publish", source)["revision"]
    cluster.branch("fork", "main", "one")
    cluster.branch("fork", "main", "two")

    # Both clients miss at first. One populates the seed while the other
    # waits, and the two checkouts receive independent writable trees.
    with ThreadPoolExecutor(max_workers=2) as executor:
        one = executor.submit(cached, "one", root / "one")
        two = executor.submit(cached, "two", root / "two")
        first, second = one.result(), two.result()
    require({first["cache"], second["cache"]} == {"miss", "hit"},
            "concurrent forks did not share one APFS seed")
    require(first["revision"] == second["revision"] == published, "forks opened different revisions")
    require(archive_reads.read_text().splitlines() == ["cat"], "a warm fork downloaded the archive")
    a, b = Path(first["tree"]), Path(second["tree"])
    require(not os.path.samefile(a / "marker", b / "marker"), "forks share a writable inode")
    (a / "marker").write_text("fork one edit", encoding="utf-8")
    git(a / "repo", "commit", "--allow-empty", "-m", "commit on fork one")
    updated_head = git(a / "repo", "rev-parse", "HEAD")
    require(updated_head != head and git(b / "repo", "rev-parse", "HEAD") == head,
            "fork one changed fork two's Git metadata")
    require((b / "marker").read_text() == "published base", "fork one modified fork two's files")
    newer = workspace("publish", root / "one")["revision"]
    cluster.branch("fork", "one", "reopened")
    fresh = cached("reopened", root / "reopened")
    require(fresh["cache"] == "miss" and fresh["revision"] == newer != published,
            "a newer published revision reused an old seed")
    reopened = Path(fresh["tree"])
    require(git(reopened / "repo", "rev-parse", "HEAD") == updated_head, "publish lost the Git commit")
    require(worktree_digest(reopened / "repo", files) == digest, "publish changed worktree contents")
    git(reopened / "repo", "fsck", "--no-dangling")
    old = cached("main", root / "old")
    require(old["cache"] == "hit" and old["revision"] == published, "base cache entry changed")
    require((Path(old["tree"]) / "marker").read_text() == "published base", "the cached seed was edited")

    os.link(b / "marker", b / "hardlink")
    workspace("publish", root / "two")
    hardlinks = cached("two", root / "hardlinks")
    linked = Path(hardlinks["tree"])
    require(hardlinks["cache"] == "bypass" and os.path.samefile(linked / "marker", linked / "hardlink"),
            "APFS checkout changed hard link semantics")
    report(result="pass", concurrent_forks=True, archive_reads_per_shared_revision=1,
           isolated_edits=True, new_revision_miss=True, publish_reopen=True, hardlinks_preserved=True)


if __name__ == "__main__":
    main()
