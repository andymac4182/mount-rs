"""Count Rust allocations on Linux FUSE mounts. Use uninstrumented builds for timing."""

import argparse
from contextlib import contextmanager
import csv
import json
import os
from pathlib import Path
import runpy
import signal
import socket
import sys
import tempfile
import time

SCRIPTS = Path(__file__).resolve().parent
WRITERS = runpy.run_path(str(SCRIPTS / "bench-fuse-replace.py"))
MOUNT = WRITERS["MOUNT"]
CHECK = runpy.run_path(str(SCRIPTS / "bench-http-drives.py"))["check_allocation_window"]


@contextmanager
def sample(gate, output, reports, operation, count):
    """Bracket the complete operation group, including delayed release work."""
    time.sleep(0.12)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as control:
        control.settimeout(15)
        control.connect(str(gate))
        control.sendall(b"S")
        if control.recv(1) != b"G":
            raise RuntimeError("allocation counter did not start")
        started = time.monotonic()
        yield
        duration = time.monotonic() - started
        time.sleep(0.1)
        control.sendall(b"F")
        with control.makefile("rb") as stream:
            report = json.load(stream)
    CHECK(report, duration)
    if report["calls"] == 0:
        raise RuntimeError(f"empty counters for {operation}")
    (output / f"{operation}.json").write_text(json.dumps(report, indent=2) + "\n")
    large = report["sizes"][-1]
    reports.append(dict(
        operation=operation, count=count, calls=report["calls"],
        requested_bytes=report["requested_bytes"], released_bytes=report["released_bytes"],
        above_1mib=large["calls"], above_1mib_bytes=large["requested_bytes"],
        initial_live=report["initial_live_bytes"], peak_live=report["peak_live_bytes"],
        final_live=report["final_live_bytes"], samples=report["samples"],
    ))


def sample_pages(target, gate, output, reports, passes):
    """Exercise file data and paged directory replies apart from hot opens."""
    listing = target / "listing"
    listing.mkdir()
    names = {f"entry-{i:03d}-" + "x" * (i % 31) for i in range(256)}
    for name in sorted(names):
        (listing / name).touch(exist_ok=False)
    with sample(gate, output, reports, "list", 128):
        for _ in range(128):
            entries = os.listdir(listing)
            if len(entries) != len(names) or set(entries) != names:
                raise RuntimeError("directory page mismatch")

    # Discard only this test file's clean kernel pages. This is a
    # hint. Lower layers and the driver's own caches may remain warm.
    data = target / "large"
    size = 128 * 1024
    with data.open("xb", buffering=0) as f:
        for i in range(128):
            if f.write(bytes([i]) * size) != size:
                raise RuntimeError("short seed write")
        os.fsync(f.fileno())
    with sample(gate, output, reports, "stream", 128 * passes):
        for n in range(passes):
            with data.open("rb", buffering=0) as f:
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                for i in range(128):
                    if f.read(size) != bytes([i]) * size:
                        raise RuntimeError(f"read mismatch on pass {n + 1} at chunk {i}")
                if f.read(1):
                    raise RuntimeError("unexpected data after the last chunk")


def sample_writes(target, gate, output, reports, steps):
    """Compare allocation cost per 4 KiB write at fixed file sizes."""
    issue = runpy.run_path(str(SCRIPTS / "bench-fuse-writes.py"))["exercise"]
    for writers in (1, 8, 32):
        operation = f"pwrite{writers}"
        root = target / operation
        root.mkdir()
        count = writers * steps
        window = sample(gate, output, reports, operation, count)
        row = issue(root, writers, steps, shared=False, sync_each=False, window=window)
        if row["writes"] != count:
            raise RuntimeError(f"incomplete write count at {writers} writers")


def exercise(target, gate, driver, output, trial, smoke, pages, passes, write_steps=None):
    reports = []
    doc = target / "doc"
    data = bytes(range(256)) * 16
    if doc.write_bytes(data) != len(data) or doc.read_bytes() != data:
        raise RuntimeError("seed mismatch")
    with sample(gate, output, reports, "read", 256):
        for _ in range(256):
            with doc.open("rb", buffering=0) as f:
                if f.read(len(data)) != data:
                    raise RuntimeError("read mismatch")
    with sample(gate, output, reports, "overwrite", 256):
        for _ in range(256):
            with doc.open("r+b", buffering=0) as f:
                if f.write(data) != len(data):
                    raise RuntimeError("short overwrite")
    if doc.read_bytes() != data:
        raise RuntimeError("overwrite mismatch")
    with sample(gate, output, reports, "writers", 256):
        metrics, events = WRITERS["exercise"](target, 32, 8, 0)
        if metrics["writes"] != 256 or metrics["violations"] or events:
            raise RuntimeError(f"invalid replacement results {events}")
    if smoke:
        path = output / "prism"
        path.mkdir()
        scenario, ranks, params = next(MOUNT["jobs"]("smoke", [1], 60, 60000))
        with sample(gate, output, reports, "smoke", 1):
            record = MOUNT["run_prism"](driver, target, path, scenario, ranks, params, 300)
        phases = list(MOUNT["measurements"](record, target, driver, trial, scenario, ranks, params))
        if [p["phase"] for p in phases] != ["startup", "steady"]:
            raise RuntimeError("missing smoke phases")
    if doc.read_bytes() != data:
        raise RuntimeError("unexpected change to the first file")
    if pages:
        sample_pages(target, gate, output, reports, passes)
    if write_steps is not None:
        sample_writes(target, gate, output, reports, write_steps)
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="the http_allocations example")
    parser.add_argument("--baseline", type=Path, help="optional second instrumented build")
    parser.add_argument("--drivers", nargs="+", choices=("memory", "journal"), default=["memory", "journal"])
    parser.add_argument("--repeat", type=MOUNT["positive"], default=4)
    parser.add_argument("--out", type=Path, required=True, help="new private output directory")
    parser.add_argument("--write-steps", type=MOUNT["positive"],
                        help="also count N writes per open file with 1, 8 and 32 writers", metavar="N")
    parser.add_argument("--pages", action="store_true", help="also count directory scans and a 16 MiB read")
    parser.add_argument("--stream-passes", type=MOUNT["positive"],
                        help="read and verify the same 16 MiB file this many times with --pages (default 1)")
    parser.add_argument("--prism", action="store_true", help="also sample the complete PRISM smoke run")
    args = parser.parse_args()
    if args.stream_passes is not None and not args.pages:
        parser.error("--stream-passes requires --pages")
    if sys.platform != "linux":
        parser.error("use a Linux guest or host with FUSE")
    if len(set(args.drivers)) != len(args.drivers):
        parser.error("specify each driver once")
    builds = [("current", args.binary.resolve(strict=True))]
    if args.baseline:
        builds.insert(0, ("baseline", args.baseline.resolve(strict=True)))
    hashes = {name: WRITERS["digest"](p) for name, p in builds}
    out = args.out.resolve()
    out.mkdir(mode=0o700, exist_ok=False, parents=True)
    (out / "manifest.json").write_text(json.dumps({"args": sys.argv[1:], "sha256": hashes}, indent=2))
    with (out / "alloc.csv").open("x", newline="") as stream:
        writer = None
        for trial in range(1, args.repeat + 1):
            for driver in (args.drivers if trial % 2 else args.drivers[::-1]):
                for name, binary in (builds if trial % 2 else builds[::-1]):
                    label = f"{trial}-{driver}-{name}"
                    output = out / label
                    output.mkdir()
                    with tempfile.TemporaryDirectory(prefix="counter-") as tmp:
                        gate = Path(tmp) / "sock"
                        env = dict(os.environ, MOUNT_RS_BENCH_ALLOCATIONS=str(gate))
                        with MOUNT["mounted"](binary, driver, output, output, env=env) as target:
                            if not gate.is_socket():
                                raise RuntimeError("use the http_allocations example on both sides")
                            rows = exercise(target, gate, driver, output, trial, args.prism,
                                            args.pages, args.stream_passes or 1, args.write_steps)
                    for report in rows:
                        row = dict(trial=trial, driver=driver, build=name, **report)
                        if writer is None:
                            writer = csv.DictWriter(stream, fieldnames=list(row))
                            writer.writeheader()
                        writer.writerow(row)
                        print(label, report["operation"], report["requested_bytes"], "requested bytes", flush=True)
                    stream.flush()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, MOUNT["terminate"])
    main()
