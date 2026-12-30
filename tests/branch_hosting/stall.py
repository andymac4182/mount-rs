#!/usr/bin/env python3
"""A short catalog stall should block durability and preserve the same writer."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import tempfile
import time

from cluster import Cluster
from faults import published, rejected, stopped, transaction
from run import report, report_run, require


def exercise(c):
    with c.serve("catalog", c.coordinator()) as catalog:
        config = c.gateway("east")
        config["branch_worker_report_seconds"] = 1
        with c.serve("east", config) as server, c.mount("east") as root, ThreadPoolExecutor(max_workers=1) as pool:
            transaction(root / "ledger", [], 1)
            published(c, [1])
            with stopped(catalog):
                started = time.monotonic()
                # Let a heartbeat start and the two-second local trust expire.
                time.sleep(3)
                pending = pool.submit(transaction, root / "ledger", [1], 2)
                time.sleep(4)
                paused = time.monotonic() - started
                if pending.done():
                    # Surface an early I/O error separately from a false ack.
                    pending.result()
                    raise RuntimeError("commit was acknowledged with the catalog suspended")
                reports = list(server.events("branch_worker_report"))
                require(len(reports) >= 3, "no live reports during catalog stall")
                stalled = reports[-1]
                require(stalled["driver_error"] is None and stalled["writeback"]["error"] is None and
                        stalled["cache"]["cache_errors"] == 0 and stalled["disk_integrity_failures"] == 0,
                        "transient stall reported a permanent error")
                activity = stalled["activity"]
                confirmed = activity["confirmed_renewals"]
                require(confirmed < activity["renewals"] and activity["publications"] > 0,
                        "waiting renewal or first commit missing from metrics")
                require(confirmed == reports[-2]["activity"]["confirmed_renewals"],
                        "renewal advanced with the catalog stopped")
            pending.result(timeout=30)
            published(c, [1, 2])
            rejected(c, c.gateway("west"), "EBUSY")
            deadline = time.monotonic() + 10
            while True:
                current = list(server.events("branch_worker_report"))[-1]
                renewed = current["activity"]["confirmed_renewals"]
                if renewed > confirmed and current["activity"]["publications"] > activity["publications"]:
                    break
                require(time.monotonic() < deadline, "new confirmation was never reported")
                time.sleep(0.1)
            report(resumed=True, paused_seconds=paused, blocked=True,
                   stalled_reports=len(reports), confirmed_before=confirmed, confirmed_after=renewed)
    with c.serve("catalog", c.coordinator()), c.serve("west", c.gateway("west", cached=False)):
        with c.mount("west") as root:
            transaction(root / "ledger", [1, 2], 3)
            published(c, [1, 2, 3])
    report(result="pass", cold_reopen=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("run as an unprivileged Linux FUSE user")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="stall-")).resolve()
    report_run(args.binary, root, packed=args.packed)
    exercise(Cluster(args.binary, root, "fuse", packed=args.packed, buffered=True))
