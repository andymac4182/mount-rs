"""Check synchronized Linux FUSE reads. This diagnostic runs separately from PRISM."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import runpy
import sqlite3
import sys
import tempfile
import threading

MOUNT = runpy.run_path(str(Path(__file__).with_name("bench-prism.py")))


def rows(rank):
    return [(rank, i, hashlib.shake_256(f"row-{rank}-{i}".encode()).digest(256))
            for i in range(200)]


def image(path, rank):
    # Create each image on local disk, then close SQLite to checkpoint its WAL.
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA page_size=4096")
        if db.execute("PRAGMA journal_mode=WAL").fetchone() != ("wal",):
            raise RuntimeError("WAL unavailable on scratch storage")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE identity(id INTEGER PRIMARY KEY, path TEXT NOT NULL)")
        db.execute("CREATE TABLE counter(id INTEGER PRIMARY KEY, n INTEGER)")
        db.execute("CREATE TABLE rows(rank INTEGER,i INTEGER,body BLOB,PRIMARY KEY(rank,i))")
        with db:
            db.execute("INSERT INTO identity VALUES(0,?)", (f"seed-{rank}",))
            db.execute("INSERT INTO counter VALUES(0,200)")
            db.executemany("INSERT INTO rows VALUES(?,?,?)", rows(rank))
    return path.read_bytes()


def check_sqlite(path, rank, expected, mode):
    uri = path.as_uri() + "?mode=ro" + ("&immutable=1" if mode == "immutable" else "")
    with closing(sqlite3.connect(uri, uri=True, isolation_level=None)) as db:
        if db.execute("SELECT path FROM identity WHERE id=0").fetchone() != (f"seed-{rank}",):
            raise ValueError("wrong database")
        result = db.execute("PRAGMA integrity_check").fetchall()
        if result != [("ok",)]:
            raise ValueError(f"integrity_check: {str(result)[:256]}")
        if (db.execute("SELECT n FROM counter WHERE id=0").fetchone() != (len(expected),)
                or db.execute("SELECT rank,i,body FROM rows ORDER BY rank,i").fetchall() != expected):
            raise ValueError("wrong rows")


def evict(path):
    with path.open("rb", buffering=0) as fd:
        os.posix_fadvise(fd.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def check_bytes(path, data):
    with path.open("rb", buffering=0) as fd:
        for offset in range(0, len(data), 4096):
            if os.pread(fd.fileno(), 4096, offset) != data[offset:offset + 4096]:
                raise ValueError(f"short or incorrect read at {offset}")
        if os.pread(fd.fileno(), 1, len(data)):
            raise ValueError("unexpected bytes after EOF")


def exercise(target, seeds, readers, cycles, mode):
    gate = threading.Barrier(readers, timeout=30)

    def reader(rank):
        try:
            name = f"r{rank:05d}.sqlite"
            path = target / name
            data = (seeds / name).read_bytes()
            expected = rows(rank)
            errors = Counter()
            first = None
            for cycle in range(cycles):
                evict(path)
                gate.wait()
                try:
                    if mode == "pread":
                        check_bytes(path, data)
                    else:
                        check_sqlite(path, rank, expected, mode)
                except (OSError, ValueError, sqlite3.DatabaseError) as e:
                    kind = getattr(e, "sqlite_errorname", None) or type(e).__name__
                    errors[kind] += 1
                    if first is None:
                        first = dict(rank=rank, cycle=cycle, kind=kind, error=str(e)[:300])
            return errors, first
        except BaseException:
            gate.abort()
            raise

    errors = Counter()
    examples = []
    with ThreadPoolExecutor(max_workers=readers) as pool:
        for counts, example in pool.map(reader, range(readers)):
            errors.update(counts)
            if example:
                examples.append(example)
    return dict(attempts=readers * cycles, failed=sum(errors.values()),
                errors=errors, examples=examples[:10])


def trial(target, out, readers, cycles, mode):
    with tempfile.TemporaryDirectory(dir=out) as scratch:
        seeds = Path(scratch)
        files = [target / f"r{i:05d}.sqlite" for i in range(readers)]
        digest = hashlib.sha256()
        for rank, path in enumerate(files):
            data = image(seeds / path.name, rank)
            digest.update(data)
            with path.open("xb", buffering=0) as fd:
                if fd.write(data) != len(data):
                    raise OSError("short seed write")
                os.fsync(fd.fileno())

        result = exercise(target, seeds, readers, cycles, mode)
        result.update(readers=readers, cycles=cycles, mode=mode, sha256=digest.hexdigest())
        (out / "observed.json").write_text(json.dumps(result, indent=2) + "\n")
        # A successful retry must never turn a failed trial into a pass.
        verified = 0
        for rank, path in enumerate(files):
            evict(path)
            check_bytes(path, (seeds / path.name).read_bytes())
            check_sqlite(path, rank, rows(rank), "immutable")
            verified += 1
        result["verified"] = verified
        (out / "reads.json").write_text(json.dumps(result, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--driver", choices=["journal", "memory", "local"], default="journal")
    parser.add_argument("--readers", type=int, default=32)
    parser.add_argument("--cycles", type=int, default=12)
    parser.add_argument("--mode", choices=["pread", "immutable", "wal"], default="pread")
    args = parser.parse_args()
    if sys.platform != "linux" or not hasattr(os, "posix_fadvise"):
        parser.error("run on Linux with posix_fadvise")
    if not 1 <= args.readers <= 256 or not 1 <= args.cycles <= 100:
        parser.error("use 1 to 256 readers and 1 to 100 cycles")
    if args.driver != "local" and not args.binary:
        parser.error("--binary is required for FUSE drivers")
    binary = args.binary.resolve(strict=True) if args.binary else None
    out = args.out.resolve()
    out.mkdir(mode=0o700)
    details = dict(driver=args.driver, readers=args.readers, cycles=args.cycles,
                   mode=args.mode, sqlite=sqlite3.sqlite_version)
    if args.driver != "local":
        digest = hashlib.sha256()
        with binary.open("rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                digest.update(chunk)
        details["binary_sha256"] = digest.hexdigest()
    (out / "run.json").write_text(json.dumps(details, indent=2) + "\n")
    child = None
    try:
        with MOUNT["mounted"](binary, args.driver, out, out) as target:
            # Keep the mount owner alive if the kernel delivers SIGBUS to
            # a client using SQLite's WAL shared memory. Reap after teardown
            # so a stuck read cannot prevent the server closing /dev/fuse.
            child = multiprocessing.get_context("spawn").Process(
                target=trial, args=(target, out, args.readers, args.cycles, args.mode))
            child.start()
            child.join(timeout=300)
            if child.exitcode is None:
                child.kill()
                raise TimeoutError("reader timed out")
            if child.exitcode:
                raise RuntimeError(f"reader exited {child.exitcode}")
    finally:
        if child is not None and child.pid is not None:
            if child.is_alive():
                child.kill()
            child.join(timeout=15)

    result = json.loads((out / "reads.json").read_text())
    print(json.dumps(result))
    if result["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
