#!/usr/bin/env python3
"""Check the saved evidence and recalculate the tables without mounting anything."""
import csv
import json
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
TESTS = HERE.parents[2] / "tests" / "branch_hosting"
sys.path.insert(0, str(TESTS))
import qualify
import series
from run import require


def records(name):
    with (HERE / f"{name}.jsonl").open() as f:
        return [json.loads(line) for line in f]


def check_summary(name, sources, builds):
    for source in sources:
        cfg, *measurements, outcome = records(source)
        require(cfg["binary_sha256"] == builds["linux"], f"wrong build in {source}")
        require(bool(cfg.get("balanced")) == (name == "balanced"), "wrong comparison order")
        require(sum("mode" in m or "cached" in m for m in measurements) == sources[source],
                f"wrong sample count in {source}")
        require(outcome == {"result": "pass"}, f"missing completion in {source}")
    csv_bytes = subprocess.check_output(
        [sys.executable, "-B", TESTS / "summarize.py", *(HERE / f"{s}.jsonl" for s in sources)])
    require(csv_bytes == (HERE / f"{name}.csv").read_bytes(), f"stale {name}.csv")


def check_trials(name, expected, builds):
    trials = records(name)
    require(len(trials) == expected, f"missing trials in {name}")
    for index, row in enumerate(trials, 1):
        require(row["order"] == index, f"wrong trial order in {name}")
        label = row["build"]
        if name not in ("comparison", "close-and-sync"):
            require(label == "candidate", f"unexpected control in {name}")
        if name == "close-and-sync":
            require(row["settings"]["expect_read_flush"] == (label == "before-read-close"),
                    "wrong read-close expectation")
        key = "linux" if label == "candidate" else label
        require(row["settings"]["binary_sha256"] == builds[key], f"wrong executable in {name}")
    with (HERE / f"{name}.csv").open() as f:
        require(list(csv.reader(f)) == series.table(name, trials), f"stale {name}.csv")


if __name__ == "__main__":
    builds = json.loads((HERE / "builds.json").read_text())["sha256"]
    qualify.check([HERE / "qualification.jsonl"], builds)
    check_summary("summary", {"delete": 33, "wal": 21, "grouped-delete": 6, "grouped-wal": 6}, builds)
    check_summary("delayed-summary", {"delayed": 12}, builds)
    check_summary("balanced", {"balanced": 64}, builds)
    for name, total in {"writers": 12, "close-and-sync": 18, "comparison": 24,
                        "block-policy": 12, "page-cache": 6, "placement": 18}.items():
        check_trials(name, total, builds)
    print("All nine performance tables match the archived trials.")
