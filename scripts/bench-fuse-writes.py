"""Time 4 KiB positional writes on open files and verify every page. Separate from PRISM."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
import csv
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import statistics
import sys
import tempfile
import threading
import time


MOUNT = runpy.run_path(str(Path(__file__).with_name("bench-prism.py")))
DIGEST = runpy.run_path(str(Path(__file__).with_name("bench-fuse-replace.py")))["digest"]
PAGE = 4096


def block(writer, step):
    return (writer.to_bytes(4, "little") + step.to_bytes(4, "little")) * (PAGE // 8)


def verify(target, writers, steps, shared):
    """Check offsets, lengths and ownership independently of submission order."""
    count = 1 if shared else writers
    for index in range(count):
        with (target / f"file-{index}").open("rb") as f:
            for step in range(steps):
                for owner in (range(writers) if shared else (index,)):
                    if f.read(PAGE) != block(owner, step + 1):
                        raise ValueError(f"wrong page for writer {owner} step {step + 1}")
            if f.read(1):
                raise ValueError(f"trailing bytes in file {index}")


def exercise(target, writers, steps, shared, sync_each, *, window=None):
    """Each writer owns one descriptor, and each operation has a different offset."""
    start = []
    ready = threading.Barrier(writers, action=lambda: start.append(time.monotonic_ns()), timeout=30)

    def run(index, fd):
        times = []
        ready.wait()
        for step in range(steps):
            data = block(index, step + 1)
            offset = PAGE * (step * writers + index if shared else step)
            before = time.monotonic_ns()
            if os.pwrite(fd, data, offset) != PAGE:
                raise OSError("short positional write")
            if sync_each:
                os.fsync(fd)
            finished = time.monotonic_ns()
            times.append(finished - before)
        return finished, times

    with ExitStack() as opened:
        files = []
        for i in range(writers):
            path = target / f"file-{0 if shared else i}"
            mode = "r+b" if shared and i else "xb"
            files.append(opened.enter_context(path.open(mode, buffering=0)))
        # An optional server allocation window surrounds only the worker
        # phase. It starts after the last open and ends before any close.
        with window if window is not None else nullcontext():
            with ThreadPoolExecutor(max_workers=writers) as pool:
                futures = [pool.submit(run, i, f.fileno()) for i, f in enumerate(files)]
                results = [task.result() for task in futures]
        # Flush and close outside the timed phase. A failed sync, close or
        # readback invalidates the trial, including its throughput.
        for f in files:
            os.fsync(f.fileno())
    closed = time.monotonic_ns()
    verify(target, writers, steps, shared)
    times = sorted(value for _, samples in results for value in samples)
    finishes = [finish - start[0] for finish, _ in results]
    elapsed = max(finishes)
    if len(times) != writers * steps or min(finishes) <= 0:
        raise ValueError("incomplete trial")
    return dict(writes=len(times), elapsed_ns=elapsed,
                writes_s=round(1e9 * len(times) / elapsed, 3),
                p50_ns=statistics.median(times), p99_ns=times[(99 * len(times) - 1) // 100],
                max_ns=times[-1], first_done_ns=min(finishes),
                through_close_ns=closed - start[0])


def measure(binary, driver, output, writers, steps, shared, sync_each):
    # Only a store created here survives the first unmount. Each mount
    # still owns its own disposable mountpoint and its own log.
    persistent = driver in ("journal", "sqlite")
    backing = Path(tempfile.mkdtemp(dir=output)) if persistent else None
    with MOUNT["mounted"](binary, driver, output, output, backing=backing) as target:
        row = exercise(target, writers, steps, shared, sync_each)
    row["reopened_pages"] = 0
    if persistent:
        again = output / "reopen"
        again.mkdir()
        with MOUNT["mounted"](binary, driver, output, again, backing=backing) as target:
            verify(target, writers, steps, shared)
        row["reopened_pages"] = row["writes"]
        shutil.rmtree(backing)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--out", type=Path, required=True, help="new private output directory")
    parser.add_argument("--drivers", choices=["local", "memory", "journal", "sqlite"],
                        nargs="+", default=["local", "journal"])
    parser.add_argument("--writers", nargs="+", type=MOUNT["positive"], default=[1, 8, 32])
    parser.add_argument("--steps", type=MOUNT["positive"], default=128, help="writes per file descriptor")
    parser.add_argument("--repeat", type=MOUNT["positive"], default=4)
    parser.add_argument("--shared", action="store_true", help="interleave disjoint pages in the same file")
    parser.add_argument("--sync-each", action="store_true", help="include an fsync in every timed operation")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("run on Linux")
    if len(set(args.drivers)) != len(args.drivers) or len(set(args.writers)) != len(args.writers):
        parser.error("use each driver and writer count once")
    builds = [("current", args.binary.resolve(strict=True))]
    if args.baseline:
        builds.insert(0, ("baseline", args.baseline.resolve(strict=True)))
    hashes = {name: DIGEST(binary) for name, binary in builds}
    out = args.out.resolve()
    out.mkdir(exist_ok=False, mode=0o700, parents=True)
    (out / "manifest.json").write_text(json.dumps({"args": sys.argv[1:], "sha256": hashes}, indent=2))
    with (out / "writes.csv").open("x", newline="") as stream:
        writer = None
        for trial in range(1, args.repeat + 1):
            order = 1 if trial % 2 else -1
            for driver in args.drivers[::order]:
                for count in args.writers[::order]:
                    for name, binary in builds[::order]:
                        label = f"{trial}-{driver}-{count}-{name}"
                        output = out / label
                        output.mkdir()
                        result = measure(binary, driver, output, count, args.steps, args.shared, args.sync_each)
                        row = dict(trial=trial, driver=driver, writers=count, build=name, steps=args.steps,
                                   shared=int(args.shared), sync_each=int(args.sync_each), **result)
                        if writer is None:
                            writer = csv.DictWriter(stream, fieldnames=list(row), lineterminator="\n")
                            writer.writeheader()
                        writer.writerow(row)
                        stream.flush()
                        print(label, result["writes_s"], flush=True)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, MOUNT["terminate"])
    main()
