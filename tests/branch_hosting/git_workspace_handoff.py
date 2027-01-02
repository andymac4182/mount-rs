#!/usr/bin/env python3
"""Transfer an APFS Git workspace between two authenticated client processes."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile

from cluster import Cluster
from git_performance import GIT_ENV, git, seed, worktree_digest
from run import report, report_run, require


def coordinator(cluster, *, active_writer=False):
    drivers = {"admin": {"kind": "branch_control", "repository": cluster.repository}}
    grants = {"admin": {"admin": "write"}}
    for name in cluster.heads:
        drivers[name] = cluster.definition(name)
        grants["admin"][name] = "write"
    grants["mac-a"] = {"admin": "read", "main": "write", "stage-a": "write"}
    grants["mac-b"] = {"admin": "read", "main": "write", "stage-b": "write"}
    for name in ("handoff", "warm-handoff", "returned"):
        if name in drivers:
            for subject in ("mac-a", "mac-b"):
                grants[subject][name] = "write"
    repository = {"partition": cluster.partition, "repository": cluster.repository,
                  "path": cluster.repo, "backing": cluster.backing,
                  "writers": {"main": {}} if active_writer else {}}
    return cluster.service("catalog", drivers, grants, branch_repositories=[repository])


def client(cluster, role, base, *arguments, fault=None, failure=None, trace=None, legacy=False):
    endpoint = cluster.endpoint(cluster.nodes["catalog"], "admin", role)
    config = cluster.config({"version": 1, "source": endpoint, "json_lines": True})
    binary = cluster.binary
    if fault or trace or legacy:
        binary = cluster.path("observe-workspace")
        trace_path = str(trace) if trace else None
        binary.write_text(
            f"#!{sys.executable}\n"
            "import json, subprocess, sys\n"
            f"with subprocess.Popen([{str(cluster.binary)!r}, *sys.argv[1:]], text=True,"
            " stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:\n"
            "    for line in sys.stdin:\n"
            "        child.stdin.write(line)\n"
            "        child.stdin.flush()\n"
            "        reply = child.stdout.readline()\n"
            "        request = json.loads(line)\n"
            "        action = request['action']\n"
            "        response = json.loads(reply)\n"
            f"        if {trace_path!r} and action == 'workspace_read':\n"
            f"            with open({trace_path!r}, 'a') as trace:\n"
            "                print(request['length'], file=trace)\n"
            f"        if {legacy!r} and action == 'workspace_status' and 'result' in response:\n"
            "            response['result'].pop('incremental', None)\n"
            "            reply = json.dumps(response) + '\\n'\n"
            f"        if action == {fault!r} and 'result' in response:\n"
            "            if action != 'workspace_reuse' or response['result'].get('matched'):\n"
            "                break\n"
            "        print(reply, end='', flush=True)\n"
            "    child.stdin.close()\n",
            encoding="utf-8",
        )
        binary.chmod(0o700)
    helper = Path(__file__).resolve().parents[2] / "scripts" / "mount-rs-native-workspace"
    stage = "stage-a" if role == "mac-a" else "stage-b"
    result = subprocess.run(
        [sys.executable, "-B", helper, "--mount-rs", binary, "--remote-config", config,
         "--stage-drive", stage, *arguments],
        cwd=base, check=False, capture_output=True, text=True, timeout=180,
    )
    if failure:
        require(result.returncode and failure in result.stderr, result.stderr)
        return
    require(result.returncode == 0, result.stderr)
    return json.loads(result.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--files", type=int, default=2048)
    args = parser.parse_args()
    # A large loose-object repository can start background maintenance even
    # with gc.auto=0. Publication requires the worktree to be quiescent.
    GIT_ENV.update(GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="maintenance.auto",
                   GIT_CONFIG_VALUE_0="false")
    root = Path(tempfile.mkdtemp(prefix="git-workspace-handoff-", dir=args.work_dir)).resolve()
    cluster = Cluster(args.binary, root, "nfs", packed=True)
    for name in ("stage-a", "stage-b"):
        cluster.heads[name] = cluster.branch("fork", "main", name)
    mac_a, mac_b = root / "mac-a", root / "mac-b"
    mac_a.mkdir()
    mac_b.mkdir()
    a, b, stale, returned = mac_a / "workspace", mac_b / "workspace", mac_b / "stale", mac_a / "returned"
    report_run(args.binary, root, files=args.files, clients=2, physical_hosts=1)

    with cluster.serve("catalog", coordinator(cluster)):
        denied = cluster.control("fork", subject="mac-a", control="admin",
                                 source="main", name="unauthorized", ok=False)
        require("EACCES" in denied, "workspace client gained branch administration")
        client(cluster, "mac-a", mac_a, "checkout", "main", a)
        client(cluster, "mac-b", mac_b, "checkout", "main", stale)
        tree = a / "tree"
        head = seed(tree / "repo", args.files, "files", 120)
        # Mirror a cloned repository with packed history. Git can refresh the
        # mtimes of loose objects when rebuilding a freshly restored index.
        git(tree / "repo", "gc", "--quiet")
        # Span multiple transfer requests independently of the Git fixture's size.
        payload = random.Random(99).randbytes(3_000_000)
        (tree / "payload").write_bytes(payload)
        digest = worktree_digest(tree / "repo", args.files)
        initial = cluster.branch("status", "main")["head"]["revision"]
        client(cluster, "mac-a", mac_a, "publish", a, fault="workspace_append",
               failure="coordinator reply missing")
        require(cluster.branch("status", "main")["head"]["revision"] == initial,
                "an interrupted upload advanced the target")
        partial = cluster.control("workspace_status", drive="stage-a")
        require(partial["archive_size"] == 256 * 1024,
                "the interruption did not leave exactly one committed staging chunk")
    with cluster.serve("catalog", coordinator(cluster, active_writer=True)):
        partial_after_restart = cluster.control("workspace_status", drive="stage-a")
        require(partial_after_restart["archive_size"] == 256 * 1024,
                "the restarted coordinator lost the staged chunk")
        client(cluster, "mac-a", mac_a, "publish", a, failure="EBUSY")
        require(cluster.branch("status", "main")["head"]["revision"] == initial,
                "remote publication bypassed an active writer")

    with cluster.serve("catalog", coordinator(cluster)):
        client(cluster, "mac-a", mac_a, "publish", a, fault="workspace_publish",
               failure="coordinator reply missing")
        published = cluster.branch("status", "main")["head"]["revision"]
        require(published != initial, "publication fault occurred before commit")
        require(client(cluster, "mac-a", mac_a, "publish", a)["revision"] == published,
                "retry after lost reply advanced the target again")
        (stale / "tree" / "local-edit").write_text("keep this", encoding="utf-8")
        client(cluster, "mac-b", mac_b, "publish", stale, failure="branch advanced")
        require((stale / "tree" / "local-edit").read_text() == "keep this", "stale retry lost local data")
        stage = cluster.branch("status", "stage-a")["head"]
        denied = cluster.control("workspace_reset", subject="mac-b", drive="main", stage="stage-a",
                                 branch_id=cluster.heads["main"]["id"], stage_id=stage["id"],
                                 expected_revision=stage["revision"], ok=False)
        require("EACCES" in denied, "client B had access to client A's staging branch")
        require(cluster.branch("status", "stage-a")["head"] == stage, "denied write modified staging")
        stale_id = cluster.control("workspace_reset", subject="mac-a", drive="main", stage="stage-a",
                                   branch_id=cluster.heads["main"]["id"], stage_id=stage["id"] + 1,
                                   expected_revision=stage["revision"], ok=False)
        require("EAGAIN" in stale_id, "staging reset ignored a stale branch incarnation")
        cluster.fork("handoff")
        cluster.fork("warm-handoff")
        cluster.fork("restricted")

    with cluster.serve("catalog", coordinator(cluster)):
        cache = mac_b / "cache"
        cold_trace = root / "cold-read-bytes"
        cold = client(cluster, "mac-b", mac_b, "checkout", "handoff", b, "--cache-dir", cache, trace=cold_trace)
        warm = client(cluster, "mac-b", mac_b, "checkout", "warm-handoff", mac_b / "warm",
                      "--cache-dir", cache, fault="workspace_read")
        require(cold["cache"] == "miss" and warm["cache"] == "hit" and cold["revision"] == warm["revision"],
                "cold and warm remote forks did not share the published APFS seed")
        client(cluster, "mac-b", mac_b, "checkout", "restricted", mac_b / "denied",
               "--cache-dir", cache, failure="EACCES")
        require(not (mac_b / "denied").exists(), "warm cache checkout bypassed the coordinator grant")
        tree = b / "tree"
        require(git(tree / "repo", "rev-parse", "HEAD") == head, "handoff lost the published Git commit")
        require(worktree_digest(tree / "repo", args.files) == digest, "handoff changed the Git worktree")
        require(hashlib.sha256((tree / "payload").read_bytes()).digest() == hashlib.sha256(payload).digest(),
                "handoff changed the transferred checkpoint bytes")
        git(tree / "repo", "fsck", "--no-dangling")
        # A new member sorts before the large unchanged payload, so byte
        # offsets move even though its chunks remain reusable.
        (tree / "aaa-added-by-b").write_text("client B", encoding="utf-8")
        if args.files:
            (tree / "repo" / "src-0000" / "file-000000.txt").write_text("client B\n", encoding="utf-8")
            git(tree / "repo", "add", "src-0000/file-000000.txt")
        git(tree / "repo", "commit", "--allow-empty", "-m", "handoff from client B")
        updated_digest = worktree_digest(tree / "repo", args.files)
        head = git(tree / "repo", "rev-parse", "HEAD")
        verify_cache = mac_a / "cache"
        client(cluster, "mac-a", mac_a, "checkout", "handoff", mac_a / "initial",
               "--cache-dir", verify_cache)
        first_chunk = hashlib.sha256(payload[:256 * 1024]).hexdigest()
        [damaged] = verify_cache.glob(f"chunks-v1-*/{first_chunk}")
        damaged.write_bytes(b"damaged cache entry")

        original_size = cluster.control("workspace_status", drive="handoff")["archive_size"]
        stage_b = cluster.branch("status", "stage-b")["head"]
        operands = dict(drive="handoff", branch_id=cluster.heads["handoff"]["id"],
                        stage="stage-b", stage_id=stage_b["id"])
        stage_revision = cluster.control("workspace_reset", subject="mac-b",
                                         expected_revision=stage_b["revision"], **operands)["revision"]
        attempt = dict(expected_revision=stage_revision, source_revision=cold["revision"],
                       offset=0, source_offset=0, length=4096,
                       digest=base64.b64encode(bytes(32)).decode("ascii"))
        denied = cluster.control("workspace_reuse", subject="mac-a", ok=False, **operands, **attempt)
        require("EACCES" in denied, "reuse bypassed staging authorization")
        stale = cluster.control("workspace_reuse", subject="mac-b", ok=False, **operands,
                                **dict(attempt, source_revision=cold["revision"] + 1))
        require("EAGAIN" in stale, "reuse accepted a stale source")
        beyond = cluster.control("workspace_reuse", subject="mac-b", ok=False, **operands,
                                 **dict(attempt, source_offset=original_size))
        require("EINVAL" in beyond, "reuse accepted a range beyond the source")
        bad = cluster.control("workspace_reuse", subject="mac-b", **operands, **attempt)
        require(bad == {"matched": False}
                and cluster.branch("status", "stage-b")["head"]["revision"] == stage_revision,
                "digest mismatch advanced staging")
        client(cluster, "mac-b", mac_b, "publish", b, fault="workspace_reuse",
               failure="coordinator reply missing")
        require(cluster.branch("status", "handoff")["head"]["revision"] == cold["revision"],
                "a lost reuse reply published a partial checkpoint")
        transfer = client(cluster, "mac-b", mac_b, "publish", b)
        require(transfer["reused_bytes"] > transfer["uploaded_bytes"] * 4,
                f"small edit did not reuse most of the checkpoint: {transfer}")
        trace = root / "incremental-read-bytes"
        revised = mac_a / "revised"
        client(cluster, "mac-a", mac_a, "checkout", "handoff", revised,
               "--cache-dir", verify_cache, trace=trace)
        downloaded = sum(map(int, trace.read_text().splitlines()))
        cold_downloaded = sum(map(int, cold_trace.read_text().splitlines()))
        require(downloaded < cold_downloaded // 2 and downloaded < original_size // 2,
                f"incremental checkout transferred {downloaded} of {original_size} bytes")
        require(damaged.read_bytes() == payload[:256 * 1024], "corrupt cached chunk was not repaired")
        require((revised / "tree" / "aaa-added-by-b").read_text() == "client B",
                "incremental checkout lost the newly added file")
        require(git(revised / "tree" / "repo", "rev-parse", "HEAD") == head,
                "incremental checkout lost the Git commit")
        require((revised / "tree" / "payload").read_bytes() == payload,
                "incremental checkout changed the unchanged payload")
        require(worktree_digest(revised / "tree" / "repo", args.files) == updated_digest,
                "incremental checkout changed the Git worktree")
        git(revised / "tree" / "repo", "fsck", "--no-dangling")
        fork = cluster.control("fork", control="admin", source="handoff", name="returned")
        cluster.heads["returned"] = fork

    with cluster.serve("catalog", coordinator(cluster)):
        client(cluster, "mac-a", mac_a, "checkout", "returned", returned, legacy=True)
        repo = returned / "tree" / "repo"
        require(git(repo, "rev-parse", "HEAD") == head, "client A missed client B's published commit")
        require(worktree_digest(repo, args.files) == updated_digest, "return handoff changed the worktree")
        git(repo, "fsck", "--no-dangling")
        legacy = client(cluster, "mac-a", mac_a, "publish", returned, legacy=True)
        require(legacy["reused_bytes"] == 0 and legacy["uploaded_bytes"] > 0,
                "a coordinator without incremental support did not get a full archive")
        legacy_tree = mac_b / "legacy-reopen"
        client(cluster, "mac-b", mac_b, "checkout", "returned", legacy_tree,
               "--cache-dir", mac_b / "cache")
        require(git(legacy_tree / "tree" / "repo", "rev-parse", "HEAD") == head,
                "the new reader could not open a legacy publication")
    report(incremental_upload_bytes=transfer["uploaded_bytes"], reused_bytes=transfer["reused_bytes"],
           cold_download_bytes=cold_downloaded, incremental_download_bytes=downloaded,
           recovered_cached_chunk=True, legacy_round_trip=True, reuse_guards=True, result="pass", clients=2, physical_hosts=1, interrupted_upload=True,
           coordinator_restart=True, active_writer_rejected=True, lost_reply=True,
           stale_rejected=True, isolated_staging=True, round_trip=True,
           remote_cache_hit=True, unauthorized_cache_rejected=True)


if __name__ == "__main__":
    main()
