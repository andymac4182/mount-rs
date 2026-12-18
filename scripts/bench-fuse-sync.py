"""Single-client FUSE handle probe. Includes the cost of closing on every operation."""

import argparse
import csv
import json
import os
from pathlib import Path
import runpy
import signal
import statistics
import sys
import time

WRITERS = runpy.run_path(str(Path(__file__).with_name("bench-fuse-replace.py")))
BENCH = WRITERS["MOUNT"]
MODES = ("read", "read_sync", "write")


def phase(path, mode, count):
    """Each operation includes open, a 4 KiB transfer and close."""
    blocks = (b"a" * 4096, b"b" * 4096, b"c" * 4096)
    if path.write_bytes(blocks[0]) != 4096 or path.read_bytes() != blocks[0]:
        raise RuntimeError("file did not match seed")
    times = []
    start = time.monotonic_ns()
    for n in range(count):
        begin = time.monotonic_ns()
        if mode == "write":
            with path.open("r+b", buffering=0) as f:
                if f.write(blocks[1 + n % 2]) != 4096:
                    raise RuntimeError("short write")
        else:
            with path.open("rb", buffering=0) as f:
                if f.read(4096) != blocks[0]:
                    raise RuntimeError("incorrect read")
                if mode == "read_sync":
                    os.fsync(f.fileno())
        times.append(time.monotonic_ns() - begin)
    elapsed = time.monotonic_ns() - start
    expected = blocks[1 + ((count - 1) % 2)] if mode == "write" else blocks[0]
    if path.read_bytes() != expected:
        raise RuntimeError("file did not match final value")
    times.sort()
    return dict(operation=mode, calls=len(times), elapsed_ns=elapsed, ops_s=round(len(times) * 1e9 / elapsed, 3),
                p50_ns=statistics.median(times), p99_ns=times[(99 * len(times) - 1) // 100], max_ns=times[-1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--ops", type=BENCH["positive"], default=1024)
    parser.add_argument("--repeat", type=BENCH["positive"], default=6)
    parser.add_argument("--drivers", nargs="+", choices=["local", "memory", "journal"], default=["local", "journal"])
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("run on Linux")
    if len(set(args.drivers)) != len(args.drivers):
        parser.error("use each driver only once")
    builds = [("baseline", args.baseline.resolve(strict=True)), ("current", args.binary.resolve(strict=True))]
    hashes = {name: WRITERS["digest"](path) for name, path in builds}
    out = args.out.resolve()
    out.mkdir(exist_ok=False, mode=0o700, parents=True)
    (out / "manifest.json").write_text(json.dumps({"args": sys.argv[1:], "sha256": hashes}, indent=2))
    with (out / "handles.csv").open("x", newline="") as stream:
        writer = None
        for trial in range(1, args.repeat + 1):
            offset = (trial - 1) % len(MODES)
            drivers = args.drivers if trial % 2 else args.drivers[::-1]
            for driver in drivers:
                for name, binary in (builds if trial % 2 else builds[::-1]):
                    label = f"{trial}-{driver}-{name}"
                    output = out / label
                    output.mkdir()
                    data = []
                    with BENCH["mounted"](binary, driver, out, output) as target:
                        for mode in MODES[offset:] + MODES[:offset]:
                            r = phase(target / "data", mode, args.ops)
                            data.append(dict(trial=trial, driver=driver, build=name, **r))
                    for row in data:
                        if writer is None:
                            writer = csv.DictWriter(stream, fieldnames=list(row), lineterminator="\n")
                            writer.writeheader()
                        writer.writerow(row)
                        print(label, row["operation"], row["ops_s"], flush=True)
                    stream.flush()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, BENCH["terminate"])
    main()
