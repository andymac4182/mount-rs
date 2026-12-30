#!/usr/bin/env python3
"""Stop and replace a real cache directory during a mounted SQLite workload."""
import argparse
from contextlib import contextmanager, ExitStack
import hashlib
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time

from cluster import Cluster, run
from faults import published, stopped, transaction
from run import report, report_run, require


BLOCK = 16384


def eventually(observe, detail, timeout=15):
    until = time.monotonic() + timeout
    while True:
        result = observe()
        if result:
            return result
        if time.monotonic() >= until:
            raise RuntimeError(detail)
        time.sleep(0.1)


class Directory:
    def __init__(self, home):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.secret = secrets.token_hex(24)
        self.password = home / "cache.password"
        self.password.write_text(self.secret)
        self.config = home / "redis.conf"
        self.config.write_text(
            f"bind 127.0.0.1\nport {self.port}\nprotected-mode yes\n"
            f'requirepass {self.secret}\nsave ""\nappendonly no\n')
        self.home = home

    def query(self, *args):
        p = subprocess.run(["redis-cli", "-h", "127.0.0.1", "-p", str(self.port), "--raw", *args],
                           capture_output=True, text=True, timeout=5,
                           env=dict(os.environ, REDISCLI_AUTH=self.secret))
        return p.stdout.strip() if not p.returncode else ""

    @contextmanager
    def running(self):
        with (self.home / "redis.log").open("ab") as log:
            process = subprocess.Popen(["redis-server", self.config], cwd=self.home,
                                       stdout=log, stderr=log)
            try:
                def ready():
                    require(process.poll() is None, "private cache directory failed to start")
                    return f"process_id:{process.pid}" in self.query("INFO", "server").splitlines()

                eventually(ready, "private directory startup timed out")
                yield
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise
            require(process.returncode == 0, "cache directory did not stop cleanly")

    def advertised(self):
        # Check live records for this gateway, independently of the
        # worker counters. Do not count a heartbeat or the other node's
        # hints as proof that the original 24 blocks were advertised.
        for lease in self.query("--scan", "--pattern", "branch-test:node:*").splitlines():
            if self.query("GET", lease) == "east":
                suffix = lease.rsplit(":", 1)[1]
                hints = self.query("--scan", "--pattern", f"branch-test:blob:*:{suffix}")
                count = len(set(hints.splitlines()))
                if count >= 24:
                    return count
        return False

    def lookups(self):
        line = re.search(r"^cmdstat_mget:calls=(\d+),", self.query("INFO", "commandstats"), re.M)
        return int(line[1]) if line else 0

    def gateway(self, c, node, name):
        config = c.gateway(node, name)
        config["branch_worker_report_seconds"] = 1
        # With two members and both eligible, a read can skip Redis.
        config["cache"].update(discovery="directory", peer_query_limit=1,
                               redis=dict(address=f"127.0.0.1:{self.port}", namespace="branch-test",
                                          ttl_ms=6000, password_file=self.password))
        return config


def advance(server, key, previous, reads):
    def latest():
        rows = list(server.events("branch_worker_report"))
        if rows:
            cache = rows[-1]["cache"]
            if cache[key] > previous and cache["peer_hits"] + cache["backing_fetches"] >= reads:
                return cache

    return eventually(latest, f"no increase in {key}")


def exercise(c, directory):
    data = hashlib.shake_256(b"branch directory").digest(24 * BLOCK)
    run(c.binary, "branch", *c.repo_args, "put", "main", "/probe", body=data)
    with c.serve("catalog", c.coordinator()):
        c.fork("clone")
    with c.serve("catalog", c.coordinator()), ExitStack() as registry:
        registry.enter_context(directory.running())
        with c.serve("east", directory.gateway(c, "east", "clone")) as east:
            with c.mount("east") as primer:
                require((primer / "probe").read_bytes() == data, "wrong warmup bytes")
            original = eventually(directory.advertised, "no cache advertisements")
            west_config = directory.gateway(c, "west", "main")
            with c.serve("west", west_config) as west, c.mount("west") as mount:
                with (mount / "probe").open("rb", buffering=0) as probe:
                    os.posix_fadvise(probe.fileno(), 0, 0, os.POSIX_FADV_RANDOM)

                    def verify(first):
                        for index in range(first, first + 8):
                            offset = index * BLOCK
                            require(os.pread(probe.fileno(), BLOCK, offset) == data[offset:offset + BLOCK],
                                    f"incorrect block {index}")

                    before = directory.lookups()
                    verify(0)
                    first = advance(west, "peer_hits", 0, 8)
                    hits = first["peer_hits"]
                    lookups = directory.lookups() - before
                    require(lookups > 0, "initial reads bypassed the directory")
                    report(initial_peer_hits=hits, initial_lookups=lookups, initial_hints=original)

                    registry.close()
                    # Also pause the cache source during these reads. A
                    # deterministic fallback to that peer can otherwise
                    # conceal a missing path to durable backing storage.
                    with stopped(east):
                        verify(8)
                    retry_after = time.monotonic() + 3
                    down = advance(west, "backing_fetches", first["backing_fetches"] + 7, 16)
                    fetches = down["backing_fetches"] - first["backing_fetches"]
                    transaction(mount / "ledger", [], 1)
                    published(c, [1])
                    report(outage_fetches=fetches, published_during_outage=True)

                    registry.enter_context(directory.running())
                    # The peer transport suppresses failed dials for its
                    # 500 ms deadline plus two seconds. Wait out that
                    # interval before reading the last eight fresh blocks.
                    time.sleep(max(0, retry_after - time.monotonic()))
                    # The new directory starts with no saved hints. Refresh
                    # them from the original gateway's immutable local data.
                    with c.mount("east") as primer:
                        require((primer / "probe").read_bytes() == data, "bad cache during restart")
                    updated = eventually(directory.advertised, "no refreshed hints")
                    before = directory.lookups()
                    verify(16)
                    restored = advance(west, "peer_hits", hits, 24)["peer_hits"]
                    lookups = directory.lookups() - before
                    require(lookups > 0, "recovered reads bypassed the directory")
                    report(recovered_peer_hits=restored - hits, recovered_lookups=lookups, refreshed_hints=updated)
                transaction(mount / "ledger", [1], 2)
                published(c, [1, 2])
            require(west.activity()[0]["drained"], "writer failed to drain")
        require(east.activity()[0]["drained"], "peer failed to drain")
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", cached=False)):
        with c.mount("east") as fresh:
            transaction(fresh / "ledger", [1, 2])
            require((fresh / "probe").read_bytes() == data, "wrong uncached bytes")
    report(result="pass", cold_reopen=True, ledger=[1, 2])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux FUSE user")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="directory-")).resolve()
    version = run("redis-server", "--version").stdout.decode().split("v=")[1].split()[0]
    report_run(args.binary, root, redis=version)
    exercise(Cluster(args.binary, root, "fuse", BLOCK, buffered=True), Directory(root))
