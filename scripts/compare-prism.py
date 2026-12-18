#!/usr/bin/env python3
"""Compare two complete PRISM native plans from scripts/bench-prism.py."""

import argparse
import csv
import json
import math
from pathlib import Path
from statistics import median_low
import sys


# Workload identity is separate from the measured binary. Preserve the
# workload, tool inputs and sync choices even if a plan label was reused.
IDENTITY = (
    "cell", "scenario", "scenario_version", "params", "target", "fs_type", "world_size",
    "num_nodes", "mount_options", "durability", "io_mode", "tool_version", "source_digest",
    "tools_digest", "bundle_digest", "workload", "effective_cpus", "rank_cpus",
)
METRICS = ("ops_per_s", "latency_p50_ns", "latency_p99_ns", "latency_max_ns")


def read_plan(directory):
    """Require the launcher's checked rows as well as a native report.

    A run can produce a valid PRISM record and then fail a mount-rs
    observation or unmount check. Such a run has no row in phases.csv.
    """
    report = json.loads((directory / "report" / "summary.json").read_text())
    runs = {run["run_id"]: run for run in report["runs"]}
    expected = {(p["run_id"], p["phase"]): p for p in report["phases"]}
    if len(expected) != len(report["phases"]):
        raise ValueError("duplicate run phase in report")
    with (directory / "phases.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            key = (row["run_id"], row["phase"])
            p = expected.pop(key, None)
            if p is None:
                raise ValueError(f"unmatched or duplicate launcher row for {key}")
            run = runs[row["run_id"]]
            if (row["driver"] != run["target"].removeprefix("$MOUNT_RS_PRISM_").lower()
                    or row["source_digest"] != run["source_digest"] or row["fs_type"] != run["fs_type"]
                    or row["scenario"] != p["scenario"] or int(row["ranks"]) != p["world_size"]
                    or int(row["trial"]) != p["repeat"] + 1 or row["quality"] != p["timing_quality"]
                    or int(row["ops"]) != p["ops"] or int(row["wall_ns"]) != p["wall_ns"]
                    or float(row["ops_per_s"]) != p["ops_per_s"]):
                raise ValueError(f"inconsistent launcher row for {key}")
            for metric in ("p50_ns", "p99_ns", "max_ns"):
                if (int(row[metric]) if row[metric] else None) != p["latency_" + metric]:
                    raise ValueError(f"inconsistent {metric} for {key}")
    if expected:
        raise ValueError(f"missing {len(expected)} checked launcher rows")
    return report


def load_plan(report):
    if report["schema"] != "prism.summary/v5" or report["verdict"] != "pass":
        raise ValueError("expected a passing native PRISM v5 summary")
    if report["missing_jobs"] or report["failed_phases"] or report["writeback"]:
        raise ValueError("incomplete plan, failed phase or writeback error")
    jobs = {}
    runs = {}
    for r in report["runs"]:
        job = r["job_id"]
        if not job or not r["run_id"] or job in jobs or r["run_id"] in runs:
            raise ValueError("missing or duplicate PRISM job or run")
        if (r["status"] != "ok" or r["wrong_work"] or r["unsettled"]
                or r["teardown"] != "done" or not r["selected"]):
            raise ValueError(f"invalid run for job {job}")
        jobs[job] = {k: r[k] for k in IDENTITY}
        runs[r["run_id"]] = job
    groups = {}
    for p in report["phases"]:
        job = p["job_id"]
        if (job not in jobs or runs.get(p["run_id"]) != job
                or jobs[job]["cell"] != p["cell"] or p["exhausted_ranks"]
                or type(p["ops"]) is not int or p["ops"] <= 0 or p["pass"] is False):
            raise ValueError(f"incomplete phase for job {job}")
        if p["errno_counts"] and not (p["scenario"] == "coord.claim" and set(p["errno_counts"]) == {"ENOENT"}):
            raise ValueError(f"unexpected errors for job {job}")
        rows = groups.setdefault((p["cell"], p["phase"]), {})
        if job in rows:
            raise ValueError(f"duplicate phase in {job}")
        rows[job] = p
    if not groups or set().union(*(g.keys() for g in groups.values())) != jobs.keys():
        raise ValueError("missing phase data")
    out = {}
    for c in report["cells"]:
        key = (c["cell"], c["phase"])
        rows = groups.pop(key, {})
        members = {job for job, run in jobs.items() if run["cell"] == key[0]}
        if not rows or members != rows.keys() or c["repeats"] != len(rows) or c["defects"] or c["pass"] is False:
            raise ValueError(f"incomplete or defective cell {key}")
        if {p["repeat"] for p in rows.values()} != set(range(len(rows))):
            raise ValueError(f"missing or duplicate repeats in {key}")
        for job, p in rows.items():
            for k in ("scenario", "target", "world_size", "fs_type"):
                if c[k] != jobs[job][k] or p[k] != c[k]:
                    raise ValueError(f"inconsistent {k} in {job}")
            if c["agents"] != p["agents"] or c["rate_kind"] != p["rate_kind"]:
                raise ValueError(f"inconsistent phase labels in {job}")
        flags = set(c["caveats"])
        if len(rows) < 3:
            flags.add("fewer than 3 repeats")
        flags.update(flag for p in rows.values() for flag in p["caveats"])
        flags.update(p["timing_quality"] + " timing" for p in rows.values() if p["timing_quality"] != "good")
        metrics = []
        for k in METRICS:
            values = [p[k] for p in rows.values() if p[k] is not None]
            if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in values):
                raise ValueError(f"invalid {k} in {key}")
            if k == "ops_per_s" and (len(values) != len(rows) or min(values) <= 0):
                raise ValueError(f"missing or zero throughput in {key}")
            value = median_low(values) if values else None
            summary = (c[k] or {}).get("median")
            if value != summary:
                raise ValueError(f"inconsistent {k} in {key}")
            # Avoid comparing a full set of repeats with a percentile
            # available for only part of that set.
            if len(values) < len(rows):
                value = None
            metrics.append(value)
        target = c["target"].removeprefix("$MOUNT_RS_PRISM_").lower()
        label = (target, c["scenario"], c["world_size"], c["agents"], c["phase"],
                 c["rate_kind"], len(rows), c["cell"])
        out[key] = (label, metrics, sorted(flags))
    if groups:
        raise ValueError("unreported phase data")
    return jobs, out


def compare(before, after):
    jobs, old = load_plan(before)
    other, new = load_plan(after)
    if jobs != other or old.keys() != new.keys():
        raise ValueError("expected the same jobs, PRISM source, parameters and measured phases")
    result = []
    for key in sorted(old, key=lambda k: old[k][0]):
        label, a, left = old[key]
        current, b, right = new[key]
        if label != current:
            raise ValueError(f"mismatched workloads in {key}")
        row = dict(zip(("driver", "scenario", "ranks", "agents", "phase",
                        "rate_kind", "repeats", "cell"), label))
        row.update(before_ops_s=round(a[0], 3), after_ops_s=round(b[0], 3),
                   rate_ratio=round(b[0] / a[0], 4) if not (left or right or key[1] == "startup") else None)
        for i, metric in enumerate(("p50", "p99", "max"), 1):
            for build, values in (("before", a), ("after", b)):
                v = values[i]
                row[f"{build}_{metric}_ms"] = None if v is None else round(v / 1e6, 4)
        row.update(before_caveats=", ".join(left), after_caveats=", ".join(right))
        result.append(row)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after"):
        parser.add_argument(name, type=Path, help="output directory of a --native-plan run")
    args = parser.parse_args()
    try:
        rows = compare(read_plan(args.before), read_plan(args.after))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, csv.Error) as error:
        parser.error(str(error))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
