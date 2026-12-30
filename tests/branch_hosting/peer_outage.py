#!/usr/bin/env python3
"""Stop a connected QUIC cache peer and verify bounded fallback and recovery."""
import argparse
import hashlib
import os
from pathlib import Path
import tempfile
import time

from cluster import Cluster, run
from faults import stopped
from run import report, report_run, require


SIZE = 16384
DEADLINE_MS = 500
COUNT = 20


def exercise(c):
    image = hashlib.shake_256(b"connected peer outage").digest((COUNT + 2) * SIZE)
    run(c.binary, "branch", *c.repo_args, "put", "main", "/probe", body=image)
    with c.serve("catalog", c.coordinator()):
        c.fork("clone")
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", "clone")) as east:
        with c.mount("east") as peer:
            require((peer / "probe").read_bytes() == image, "bad primer")
        config = c.gateway("west")
        config["cache"]["deadline_ms"] = DEADLINE_MS
        with c.serve("west", config) as west, c.mount("west") as path:
            with (path / "probe").open("rb", buffering=0) as f:
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_RANDOM)

                def read(n):
                    start = time.monotonic()
                    block = os.pread(f.fileno(), SIZE, n * SIZE)
                    elapsed = time.monotonic() - start
                    require(block == image[n * SIZE:(n + 1) * SIZE], f"wrong block {n}")
                    return elapsed

                read(0)
                with stopped(east):
                    time.sleep(0.05)
                    samples = [read(i) for i in range(1, COUNT + 1)]
                time.sleep(3)
                read(COUNT + 1)
        stats = west.stats()[0]
        slow = sum(t * 1000 >= DEADLINE_MS * 0.9 for t in samples)
        report(cache=stats, deadline_ms=DEADLINE_MS, stopped_reads=COUNT,
               seconds=sum(samples), slow_reads=slow)
        require(stats["peer_hits"] == 2 and stats["backing_fetches"] == COUNT,
                "expected peer hits before and after the outage, fallback during it")
        require(slow <= 3, "a stalled peer consumed the read deadline repeatedly")
    report(result="pass")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("run as an unprivileged Linux FUSE user")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="peer-outage-")).resolve()
    report_run(args.binary, home)
    exercise(Cluster(args.binary, home, "fuse", SIZE, deferred=True))
