#!/usr/bin/env python3
"""Prime an authenticated standby cache while another process owns the branch."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time

from cluster import Cluster, run
from run import report, report_run, require


BLOCK_BYTES = 16 * 1024


def exercise(cluster):
    payload = hashlib.shake_256(b"standby cache").digest(BLOCK_BYTES * 3)
    run(cluster.binary, "branch", *cluster.repo_args, "put", "main", "/probe", body=payload)
    with cluster.serve("catalog", cluster.coordinator()):
        source = cluster.endpoint(cluster.nodes["catalog"], "worker-main", "worker-main")
        binding = dict(partition=cluster.partition, repository=cluster.repository, name="main",
                       branch_id=cluster.heads["main"]["id"], authority=cluster.authority,
                       source=source)
        cache = cluster.identity.cache("west", cluster.peers)
        bad = cluster.service("west", {}, {}, cache=cache,
                              branch_cache_standbys=[dict(binding, branch_id=binding["branch_id"] + 1)])
        cluster.reject("serve-remote", bad)
        standby = cluster.service("west", {}, {}, cache=cache, branch_cache_standbys=[binding])
        with cluster.serve("west", standby):
            gateway = cluster.gateway("east")
            gateway["cache"]["remote_copies"] = 1
            gateway["cache"]["peers"][0]["prefer_placement"] = True
            gateway["branch_workers"][0]["cache_warmup"] = dict(
                paths=["/probe", "/absent-sidecar"], bytes_per_path=len(payload), timeout_ms=3000)
            with cluster.serve("east", gateway) as east:
                event, = east.events("branch_cache_warmup")
                require(event["error"] is None and event["read_bytes"] == len(payload),
                        "gateway did not prime the selected file")
                # Cache files are admitted asynchronously. Wait for the stable
                # on-disk names before shutting down the sender.
                disk = Path(cache["disk_path"])
                deadline = time.monotonic() + 5
                while (sum(p.is_file() and not p.name.startswith(".") for p in disk.iterdir()) < 3
                       and time.monotonic() < deadline):
                    time.sleep(0.02)
        warm = cluster.branch("prefetch", "main", "/probe", "--cache-dir", cache["disk_path"],
                              "--cache-cluster", cache["cluster"],
                              "--cache-partition", cluster.partition)
        require(warm["local_hits"] == 3 and warm["backing_fetches"] == 0,
                f"standby did not receive all selected blocks: {warm}")
        report(result="pass", gateway_warmup=event, standby=warm)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="cache-standby-")).resolve()
    report_run(args.binary, home)
    exercise(Cluster(args.binary, home, block_bytes=BLOCK_BYTES, packed=True))
