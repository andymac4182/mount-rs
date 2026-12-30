#!/usr/bin/env python3
"""Read a real SQLite image through corrupt peer and local disk cache entries."""
import argparse
import os
from pathlib import Path
import tempfile
import time

from cluster import Cluster, run
from run import hosted, report, report_run, require
import sqlite


BLOCK = 16384
ROWS = 32


def entry(directory, expected):
    # Only select a regular cache file containing this trial's exact block.
    # Leave lock files, the immutable backing and the catalog untouched.
    for item in directory.iterdir():
        if (not item.is_symlink() and item.is_file()
                and item.stat().st_size == len(expected) + 32
                and item.read_bytes().endswith(expected)):
            return item
    return None


def await_fill(directory, block):
    deadline = time.monotonic() + 10
    while not entry(directory, block):
        require(time.monotonic() < deadline, "expected durable cache entry")
        time.sleep(0.02)


def damage(directory, block):
    path = entry(directory, block)
    require(path is not None, "expected a stopped cache with this test block")
    pos = path.stat().st_size - len(block) // 2
    with path.open("r+b") as file:
        file.seek(pos)
        value = file.read(1)[0]
        file.seek(pos)
        file.write(bytes([value ^ 1]))
        file.flush()
        os.fsync(file.fileno())


def verify(root, image):
    file = root / "database"
    require(file.read_bytes() == image, "cache changed committed bytes")
    sqlite.verify_bench(file, "DELETE", ROWS)


def check_source(server, source, damaged):
    workers, counters = server.activity(), server.stats()
    require(len(workers) == 1 and workers[0]["drained"] and len(counters) == 1,
            "missing successful drain or counters")
    cache = counters[0]
    require(cache[f"{source}_hits"] > 0, f"no healthy {source} blocks")
    require(cache["backing_fetches"] > 0 and workers[0]["activity"]["blocks_read"] > 0,
            f"damaged {source} block did not reach authority")
    failures = damaged.disk_integrity_failures()
    require(failures == 1, "detected corruption must be counted on the affected cache")
    report(damaged=source, cache=cache, integrity_failures=failures)


def exercise(c):
    file, create = sqlite.database(c.path("source"), "bench")
    sqlite.bench(file, "DELETE", ROWS, create)
    image = file.read_bytes()
    require(len(image) > 4 * BLOCK, "need multiple complete SQLite blocks")
    first, second = image[BLOCK:2 * BLOCK], image[2 * BLOCK:3 * BLOCK]
    run(c.binary, "branch", *c.repo_args, "put", "main", "/database", body=image)
    with c.serve("catalog", c.coordinator()):
        c.fork("clone")
    with c.serve("catalog", c.coordinator()):
        config = c.gateway("east", "clone")
        east = Path(config["cache"]["disk_path"])
        with c.serve("east", config), c.mount("east") as root:
            verify(root, image)
            await_fill(east, first)
            await_fill(east, second)
        damage(east, first)
        config = c.gateway("west")
        west = Path(config["cache"]["disk_path"])
        with c.serve("east", c.gateway("east", "clone")) as peer, c.serve("west", config) as remote:
            with c.mount("west") as root:
                verify(root, image)
                await_fill(west, first)
                await_fill(west, second)
        check_source(remote, "peer", peer)
        require(remote.disk_integrity_failures() == 0, "peer damage attributed to healthy receiver")
        damage(west, second)
        with c.serve("west", c.gateway("west")) as local:
            with c.mount("west") as root:
                verify(root, image)
                with sqlite.connect(root / "database", "DELETE") as db:
                    db.execute("CREATE TABLE resumed(id INTEGER PRIMARY KEY)")
                    db.execute("INSERT INTO resumed VALUES (1)")
        check_source(local, "local", local)
    with c.serve("catalog", c.coordinator()), hosted(c, "east", cached=False) as root:
        sqlite.verify_bench(root / "database", "DELETE", ROWS)
        with sqlite.connect(root / "database", "DELETE") as db:
            require(db.execute("SELECT * FROM resumed").fetchall() == [(1,)], "commit lost")
    report(result="pass", peer_recovery=True, local_recovery=True, cold_reopen=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--transport", choices=["fuse", "nfs"], required=True)
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("run as an unprivileged user")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="corruption-")).resolve()
    report_run(args.binary, home, transport=args.transport)
    exercise(Cluster(args.binary, home, args.transport, BLOCK, buffered=True))
