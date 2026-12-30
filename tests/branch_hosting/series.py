#!/usr/bin/env python3
"""Summarize the matched, repeated Linux control runs in README.md."""
import argparse
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
from statistics import median
import sys

from run import require


HEADERS = {
    "writers": ("journal sync writers trials txn_per_second txn_p50_ms txn_p95_ms txn_p99_ms "
                "begin_p50_ms begin_p95_ms begin_p99_ms commit_p50_ms commit_p95_ms commit_p99_ms "
                "writer_busy_retries reader_busy_retries intermediate_snapshots"),
    "close-and-sync": ("build one_way_delay_ms trials read_ops_per_s read_p50_ms read_p95_ms read_p99_ms "
                       "implicit_syncs fsync_p50_ms fsync_p95_ms fsync_p99_ms worker_requests"),
    "page-cache": ("sqlite_pages trials verified_txn_per_second commit_p50_ms commit_p95_ms commit_p99_ms "
                   "handle_writes upload_bytes upload_blocks worker_requests"),
    "block-policy": ("block_bytes trials txn_per_second commit_p50_ms commit_p95_ms commit_p99_ms "
                     "worker_requests upload_bytes upload_blocks delta_bytes"),
    "placement": ("client_one_way_ms catalog_one_way_ms journal transactions trials txn_per_second "
                  "commit_p50_ms commit_p95_ms commit_p99_ms worker_requests handle_writes data_syncs opens"),
    "comparison": ("build one_way_delay_ms journal mode transactions trials txn_per_second "
                   "commit_p50_ms commit_p95_ms commit_p99_ms worker_requests worker_flushes renewals publications"),
}


def raw(paths):
    """Read the output of serial invocations. A failed or truncated trial poisons the series."""
    for path in paths:
        start = None
        with path.open() as lines:
            for line in lines:
                row = json.loads(line)
                if start is None:
                    require("binary_sha256" in row, "missing settings")
                    start, obs = row, []
                elif "result" in row:
                    require(row["result"] == "pass" and obs, "failed or empty trial")
                    yield dict(build=start["binary_sha256"], settings=start, records=obs, outcome=row)
                    start = None
                else:
                    require("binary_sha256" not in row, "interrupted trial")
                    if "start" not in row:
                        obs.append(row)
        require(start is None, "incomplete trial")


def times(sample):
    values = [sample[key] for key in ("p50", "p95", "p99")]
    require(0 <= values[0] <= values[1] <= values[2], "invalid latency percentiles")
    return values


def series(name, row):
    cfg, obs, end = row["settings"], row["records"], row["outcome"]
    build = row["build"]
    for r in obs:
        require(all(w["drained"] for w in r.get("workers", [])), "failed drain")
        require(all(c["cache_errors"] == 0 for c in r.get("cache", [])), "cache error")
    if name in ("writers", "page-cache"):
        mounts = [r for r in obs if "workers" in r]
        require([m.get("host") for m in mounts] == ["east", "west", "east"]
                and all(len(m["workers"]) == 1 for m in mounts)
                and [len(m["cache"]) for m in mounts] == [1, 0, 0]
                and all(m["workers"][0]["activity"]["blocks_read"] > 0 for m in mounts[1:]),
                "missing cold reopens")
    if name == "writers":
        work = obs[0]
        require(cfg["buffered"] and cfg["writers"] == len(work["writers"])
                and 0 < work["reader"]["intermediate"] <= work["reader"]["snapshots"]
                and cfg["count"] * cfg["writers"] == work["reader"]["total"] == 64,
                "incomplete writer workload")
        require(end["compacted"] and end["cold_reopens"] == 2, "missing cold writer checks")
        return ((cfg["journal"], cfg["synchronous"], cfg["writers"]),
                [work["transactions_per_second"], *times(work["transaction_ms"]),
                 *times(work["begin_ms"]), *times(work["commit_ms"]),
                 sum(w["busy"] for w in work["writers"]), work["reader"]["busy"], work["reader"]["intermediate"]])
    if name == "close-and-sync":
        read, sync, explicit = obs
        require(read["count"] == read["opens"] == 128 and sync["fsyncs"] == 64, "missing barrier trials")
        require(read["implicit_syncs"] == (128 if cfg["expect_read_flush"] else 0),
                "unexpected implicit syncs")
        require(explicit["fsync"] == 65 and explicit["fdatasync"] == explicit["writable_syncs"] == 1,
                "missing explicit sync")
        require(end["cold_reopen"] and sync["worker_requests"] >= 64, "missing authority checks")
        return ((build, cfg["catalog_delay_ms"]),
                [read["operations_per_second"], *times(read["open_read_close_ms"]),
                 read["implicit_syncs"], *times(sync["clean_fsync_ms"]), sync["worker_requests"]])
    if name == "page-cache":
        work, = [r for r in obs if "commits" in r]
        gateway, = [r for r in obs if r.get("cache")]
        activity = gateway["workers"][0]["activity"]
        require(cfg["journal"] == "WAL" and cfg["buffered"] and cfg["transactions"] == work["commits"] == 256
                and work["checkpoints"] == 16 and work["rollbacks"] == 11 and work["committed_savepoints"] == 23,
                "page cache workload changed")
        require(end["final_count"] == 257 and end["cold_reopens"] == 2, "missing page cache recovery")
        return ((cfg["cache_pages"],),
                [work["commits"] / work["seconds"], *times(work["commit_ms"]),
                 gateway["requests"]["handle_write"], activity["bytes_written"],
                 activity["blocks_written"], activity["requests"]])
    trial, = obs
    require(len(trial["workers"]) == len(trial["cache"]) == 1, "missing cached worker")
    activity = trial["workers"][0]["activity"]
    require(trial["verified"] and trial["payload_bytes_per_transaction"] == 4096
            and trial["synchronous"] == "FULL" and trial["writers"] == 1, "SQLite control changed")
    values = [trial["transactions_per_second"], *times(trial["commit_ms"]), activity["requests"]]
    if name == "placement":
        calls = trial["requests"]
        require(trial["mode"] == "buffered" and trial["transactions"] == 32
                and trial["block_bytes"] == 16384 and trial["journal"] in ("WAL", "DELETE"),
                "placement workload changed")
        return ((cfg["client_delay_ms"], cfg["catalog_delay_ms"], trial["journal"], trial["transactions"]),
                values + [calls["handle_write"], calls["handle_datasync"], calls["open"]])
    require(cfg.get("client_delay_ms", 0) == 0, "unexpected client delay")
    if name == "block-policy":
        require(trial["journal"] == "WAL" and trial["mode"] == "buffered"
                and trial["transactions"] == 64 and cfg["catalog_delay_ms"] == 0,
                "block workload changed")
        return ((trial["block_bytes"],),
                values + [activity["bytes_written"], activity["blocks_written"], activity["delta_bytes"]])
    require(name == "comparison" and trial["block_bytes"] == 16384, "unexpected comparison")
    return ((build, cfg["catalog_delay_ms"], trial["journal"], trial["mode"], trial["transactions"]),
            values + [activity["flushes"], activity["renewals"], activity["publications"]])


def table(name, trials):
    groups = defaultdict(list)
    environment = None
    for row in trials:
        cfg = row["settings"]
        version = cfg.get("sqlite") or row["records"][0].get("sqlite")
        current = (cfg.get("kernel", cfg.get("release")), cfg.get("transport"), cfg.get("packed"), version,
                   None if name in ("comparison", "close-and-sync") else cfg["binary_sha256"])
        require(environment is None or environment == current,
                "different kernels, transports, storage, SQLite versions or binaries")
        environment = current
        require(row["outcome"]["result"] == "pass", "failed trial")
        group, values = series(name, row)
        require(all(math.isfinite(v) and v >= 0 for v in values) and values[0] > 0, "invalid measurements")
        groups[group].append(values)
    require(groups, "empty series")
    header = HEADERS[name].split()
    rows = [header]
    for group, samples in sorted(groups.items()):
        require(len(samples) == 3, f"wrong repeat count in {name}")
        values = [round(median(column), 3) for column in zip(*samples, strict=True)]
        row = [str(v) for v in (*group, len(samples), *values)]
        require(len(row) == len(header), "wrong column count")
        rows.append(row)
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=HEADERS)
    parser.add_argument("results", type=Path, nargs="+")
    args = parser.parse_args()
    csv.writer(sys.stdout, lineterminator="\n").writerows(table(args.kind, raw(args.results)))
