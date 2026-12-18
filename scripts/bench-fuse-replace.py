"""Race readers against many writers on one name. This is separate from PRISM."""

import argparse
import collections
import concurrent.futures
import csv
import errno
import hashlib
import json
import os
from pathlib import Path
import runpy
import signal
import statistics
import sys
import threading
import time

MOUNT = runpy.run_path(str(Path(__file__).with_name("bench-prism.py")))


def payload(version):
    return version.to_bytes(4, "little") * 1024


def exercise(target, writers, steps, readers):
    """Write distinct temporaries and require every read of live to return a whole version."""
    initial = set(target.iterdir())
    live = target / "live"
    # Cap the reference set at 32 MiB. Build it before timing.
    versions = {payload(i) for i in range(1 + writers * steps)}
    with live.open("xb", buffering=0) as f:
        if f.write(payload(0)) != 4096:
            raise OSError("short seed write")
    # Timestamp inside the barriers, before the waiting threads wake up.
    marks = []
    stop = threading.Event()

    def mark():
        marks.append(time.monotonic_ns())

    start = threading.Barrier(writers + readers + 1, action=mark, timeout=30)
    ending = threading.Barrier(writers + 1, action=mark, timeout=300)

    def writer(index):
        temp = target / f"writer-{index}"
        times = []
        start.wait()
        try:
            for step in range(steps):
                data = payload(1 + index * steps + step)
                before = time.monotonic_ns()
                with temp.open("xb", buffering=0) as f:
                    if f.write(data) != len(data):
                        raise OSError("short replacement write")
                os.replace(temp, live)
                times.append(time.monotonic_ns() - before)
        finally:
            ending.wait()
        return times

    def reader():
        events = collections.Counter()
        start.wait()
        while not stop.is_set():
            try:
                with live.open("rb", buffering=0) as f:
                    data = f.read(4097)
                events["whole" if data in versions else "bad_content"] += 1
            except OSError as exc:
                events[errno.errorcode.get(exc.errno, str(exc.errno))] += 1
        if not events:
            events["idle_reader"] += 1
        return events

    with concurrent.futures.ThreadPoolExecutor(max_workers=writers + readers) as pool:
        reads = [pool.submit(reader) for _ in range(readers)]
        writes = [pool.submit(writer, index) for index in range(writers)]
        try:
            start.wait()
            ending.wait()
            elapsed = marks[1] - marks[0]
        finally:
            stop.set()
        events = sum((task.result() for task in reads), collections.Counter())
        times = sorted(ns for task in writes for ns in task.result())

    if set(target.iterdir()) != initial | {live}:
        events["bad_listing"] += 1
    # The last writer must have installed its final step. Earlier complete
    # versions, including the seed, are valid only while writers run.
    if live.read_bytes() not in {payload((i + 1) * steps) for i in range(writers)}:
        events["bad_final"] += 1
    if readers and not events["whole"]:
        events["no_whole_reads"] += 1
    return {
        "writes": len(times), "elapsed_ns": elapsed, "writes_s": round(1e9 * len(times) / elapsed, 2),
        "p50_ns": statistics.median(times), "p99_ns": times[(99 * len(times) - 1) // 100],
        "max_ns": times[-1], "whole_reads": events["whole"],
        "missing": events["ENOENT"], "stale": events["ESTALE"],
        "violations": sum(n for k, n in events.items() if k != "whole"),
    }, events


def digest(binary):
    h = hashlib.sha256()
    with binary.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--baseline", type=Path, help="optional previous Linux executable")
    parser.add_argument("--out", type=Path, required=True, help="new private directory for stores and results")
    parser.add_argument("--drivers", nargs="+", choices=MOUNT["DRIVERS"], default=["memory", "journal"])
    parser.add_argument("--writers", type=MOUNT["positive"], default=32)
    parser.add_argument("--steps", type=MOUNT["positive"], default=32)
    parser.add_argument("--readers", type=int, default=4, help="use 0 to isolate writer latency")
    parser.add_argument("--repeat", type=MOUNT["positive"], default=3)
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("use a Linux guest or host")
    if args.writers > 32 or args.steps > 256 or not 0 <= args.readers <= 16:
        parser.error("use at most 32 writers, 256 steps and 0 to 16 readers")
    if len(set(args.drivers)) != len(args.drivers):
        parser.error("specify each driver once")
    builds = [("current", args.binary.resolve(strict=True))]
    if args.baseline:
        builds.insert(0, ("baseline", args.baseline.resolve(strict=True)))
    hashes = {name: digest(path) for name, path in builds}
    out = args.out.resolve()
    out.mkdir(mode=0o700, exist_ok=False, parents=True)
    (out / "manifest.json").write_text(json.dumps({"args": sys.argv[1:], "sha256": hashes}, indent=2))
    failures = 0
    with (out / "writes.csv").open("x", newline="") as stream:
        writer = None
        for trial in range(1, args.repeat + 1):
            offset = (trial - 1) % len(args.drivers)
            for driver in args.drivers[offset:] + args.drivers[:offset]:
                for name, binary in (builds if trial % 2 else builds[::-1]):
                    label = f"{trial}-{driver}-{name}"
                    output = out / label
                    output.mkdir()
                    with MOUNT["mounted"](binary, driver, out, output) as target:
                        metrics, events = exercise(target, args.writers, args.steps, args.readers)
                    (output / "events.json").write_text(json.dumps(events) + "\n")
                    row = dict(trial=trial, driver=driver, build=name, writers=args.writers,
                               readers=args.readers, steps=args.steps, **metrics)
                    if writer is None:
                        writer = csv.DictWriter(stream, fieldnames=list(row), lineterminator="\n")
                        writer.writeheader()
                    writer.writerow(row)
                    stream.flush()
                    print(label, metrics["writes_s"], "writes/s", dict(events), flush=True)
                    failures += int(metrics["violations"] > 0)
    return int(failures > 0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, MOUNT["terminate"])
    sys.exit(main())
