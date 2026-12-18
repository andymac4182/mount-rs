"""Kill a disposable Linux journal FUSE server during a burst and verify acknowledged writes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import errno
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import sys
import tempfile
import threading
import time


WRITES = runpy.run_path(str(Path(__file__).with_name("bench-fuse-writes.py")))
MOUNT = WRITES["MOUNT"]
PAGE = WRITES["PAGE"]
block = WRITES["block"]
LEASE_MS = 8000
DISCONNECTED = {errno.EIO, errno.ENOTCONN, errno.ENODEV, errno.ECONNABORTED}


def interrupt(target, child, writers, steps, after):
    """Each descriptor has a complete prefix and exactly one attempt in the last wave."""
    gate = threading.Barrier(writers, timeout=60)
    lock = threading.Lock()
    killed = threading.Event()
    confirmed = set()

    def write(i, fd):
        gate.wait()
        for n in range(steps):
            if os.pwrite(fd, block(i, n + 1), PAGE * n) != PAGE:
                raise OSError("short write before interruption")
        gate.wait()
        try:
            if os.pwrite(fd, block(i, steps + 1), PAGE * steps) != PAGE:
                raise OSError("short final write")
        except OSError as exc:
            with lock:
                if not killed.is_set() or exc.errno not in DISCONNECTED:
                    raise
            return
        with lock:
            # Include successful calls returning even after kill(), as
            # the kernel may already have received their replies.
            confirmed.add(i)
            if len(confirmed) == after:
                if child.poll() is not None:
                    raise RuntimeError("server exited before the interruption")
                child.kill()
                killed.set()

    def close(fd):
        try:
            os.close(fd)
        except OSError as exc:
            if not killed.is_set() or exc.errno not in DISCONNECTED:
                raise

    with ExitStack() as files:
        fds = []
        for i in range(writers):
            fd = os.open(target / f"file-{i}", os.O_EXCL | os.O_CREAT | os.O_WRONLY, 0o600)
            files.callback(close, fd)
            fds.append(fd)
        with ThreadPoolExecutor(max_workers=writers) as pool:
            results = [pool.submit(write, i, fd) for i, fd in enumerate(fds)]
            for future in results:
                future.result()
        if not killed.is_set() or child.wait(timeout=10) != -signal.SIGKILL:
            raise RuntimeError("expected the child to exit on SIGKILL")
    if len(confirmed) == writers:
        raise RuntimeError("all final writes succeeded, interrupt earlier")
    return confirmed


def verify(target, writers, steps, confirmed):
    """After restart, accept either complete outcome only for a lost reply."""
    if set(target.iterdir()) != {target / f"file-{i}" for i in range(writers)}:
        raise ValueError("unexpected directory contents after restart")
    extra = 0
    for i in range(writers):
        with (target / f"file-{i}").open("rb") as f:
            for n in range(steps):
                if f.read(PAGE) != block(i, n + 1):
                    raise ValueError(f"wrong acknowledged page for writer {i} step {n + 1}")
            last = f.read(PAGE + 1)
            if last == block(i, steps + 1):
                extra += i not in confirmed
            elif last or i in confirmed:
                raise ValueError(f"bad final page for writer {i}")
    return dict(acknowledged=writers * steps + len(confirmed), interrupted=writers - len(confirmed),
                recovered_without_reply=extra)


def check(binary, output, writers, steps, after):
    output.mkdir()
    backing = Path(tempfile.mkdtemp(dir=output))
    with MOUNT["mount_session"](binary, "journal", output, output, backing=backing,
                                crash_lease_ms=LEASE_MS) as (target, child):
        confirmed = interrupt(target, child, writers, steps, after)
    # Leave enough time for the crashed owner's lease to expire. Never
    # remove a lease or edit the journal to force the next open.
    time.sleep(LEASE_MS / 1000 + 1)
    again = output / "reopen"
    again.mkdir()
    with MOUNT["mounted"](binary, "journal", output, again, backing=backing) as target:
        result = verify(target, writers, steps, confirmed)
    shutil.rmtree(backing)
    return dict(after=after, confirmed_last=sorted(confirmed), **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="new private test directory")
    parser.add_argument("--writers", type=MOUNT["positive"], default=32)
    parser.add_argument("--steps", type=MOUNT["positive"], default=64, help="4 KiB pages before last wave")
    parser.add_argument("--after", type=MOUNT["positive"], nargs="+", default=[1, 8, 16],
                        help="kill after this many replies in the final wave, one fresh trial per value")
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() == 0:
        parser.error("run as an unprivileged Linux user")
    if args.writers > 64 or any(n >= args.writers for n in args.after):
        parser.error("use at most 64 writers and interrupt before the last reply")
    binary = args.binary.resolve(strict=True)
    out = args.out.resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    manifest = dict(binary_sha256=WRITES["DIGEST"](binary), writers=args.writers, steps=args.steps,
                    after=args.after, lease_ms=LEASE_MS)
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    with (out / "recovery.jsonl").open("x") as stream:
        for trial, after in enumerate(args.after, 1):
            result = check(binary, out / str(trial), args.writers, args.steps, after)
            print(json.dumps(result), file=stream, flush=True)
            print(trial, result, flush=True)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, MOUNT["terminate"])
    main()
