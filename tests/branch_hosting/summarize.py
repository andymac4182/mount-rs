#!/usr/bin/env python3
"""Report medians of separate benchmark.py trials with matched workloads."""
import argparse
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
from statistics import median
import sys

from balanced import validate_order


def check(ok, message):
    if not ok:
        raise ValueError(message)


def measurement(rate, timings):
    values = [timings.get(key) for key in ("p50", "p95", "p99")]
    check(all(type(x) in (int, float) and math.isfinite(x) for x in [rate, *values])
          and rate > 0 and 0 <= values[0] <= values[1] <= values[2], "invalid rate or latency")
    return rate, timings


def load(paths):
    trials, settings = defaultdict(dict), None
    reads = defaultdict(dict)
    for path in paths:
        with path.open() as stream:
            records = [json.loads(line) for line in stream if line.strip()]
        check(records and records[-1] == {"result": "pass"}, f"incomplete benchmark: {path}")
        run = records[0]
        check("binary_sha256" in run, "missing binary ID")
        check(settings is None or settings == run,
              "different binaries, transport, kernel, backing or catalog delay")
        settings = run
        if run.get("balanced"):
            check(run["catalog_delay_ms"] == run["client_delay_ms"] == 0, "unexpected delay")
            validate_order(records[1:-1])
            check(len({r["sqlite"] for r in records if r.get("mode")}) == 1,
                  "SQLite version changed between rounds")
        for row in records[1:-1]:
            if "start" in row or row.get("phase") == "prime":
                continue
            test, repeat = row["test"], row["repeat"]
            cache = row.get("cache") or []
            check(all(item["cache_errors"] == 0 for item in cache), "cache error")
            check(all(item["drained"] for item in row.get("workers", [])), "failed drain")
            if test == "sqlite":
                check(row["verified"], "failed verification")
                mode = row["mode"]
                check(mode in ("native", "catalog", "journal", "uncached", "eager", "deferred", "buffered"),
                      "unknown SQLite configuration")
                local = mode in ("native", "catalog", "journal")
                check(len(row.get("workers", [])) == int(not local), "unexpected SQLite workers")
                check(len(cache) == int(mode in ("eager", "deferred", "buffered")),
                      "unexpected SQLite cache configuration")
                key = (test, row["journal"], row.get("block_bytes", 0), row["writers"],
                       row["transactions"], row["payload_bytes_per_transaction"],
                       row["sqlite"], row["synchronous"], row["mode"])
                check(repeat not in trials[key], "duplicate SQLite trial")
                trials[key][repeat] = measurement(row["transactions_per_second"], row["commit_ms"])
            elif test == "read":
                blocks = row["blocks"]
                check(len(row["workers"]) == 1, "missing read worker")
                if row["cached"]:
                    check(len(cache) == 1 and cache[0]["peer_hits"] >= blocks
                          and cache[0]["local_hits"] >= blocks and cache[0]["backing_fetches"] == 0,
                          "read source not proven")
                else:
                    check(not cache and row["workers"][0]["activity"]["blocks_read"] >= 2 * blocks,
                          "missing uncached reads")
                pair = (repeat, blocks, row["block_bytes"], row["readers"])
                reads[pair][row["cached"]] = row["sha256"]
                for phase in ("first", "remount"):
                    mode = ("peer" if phase == "first" else "local") if row["cached"] else "uncached"
                    key = (test, phase, row["block_bytes"], row["readers"], row["blocks"],
                           row["block_bytes"], "", "", mode)
                    check(repeat not in trials[key], "duplicate read trial")
                    trials[key][repeat] = measurement(row[phase]["iops"], row[phase]["read_ms"])
            else:
                raise ValueError(f"unexpected test {test}")
    for pair in reads.values():
        check(set(pair) == {True, False} and pair[True] == pair[False],
              "missing or mismatched cache control")
    check(trials, "no measurements")
    return trials


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path, nargs="+")
    args = parser.parse_args()
    data = load(args.results)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["test", "journal_or_pass", "block_bytes", "concurrency", "operations",
                     "payload_bytes", "sqlite", "sync", "mode", "trials",
                     "ops_per_sec", "p50_ms", "p95_ms", "p99_ms"])
    for key, group in sorted(data.items()):
        check(set(group) == set(range(1, len(group) + 1)), "missing repeat")
        rate = median(value for value, _ in group.values())
        tails = [median(timing[p] for _, timing in group.values()) for p in ("p50", "p95", "p99")]
        writer.writerow([*key, len(group), round(rate, 3), *[round(n, 3) for n in tails]])


if __name__ == "__main__":
    main()
