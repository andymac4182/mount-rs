#!/usr/bin/env python3
"""Matched full-stack SQLite transactions and random immutable block reads.

Emit one JSON record per measurement. Each trial gets a private repository
and new kernel mounts. The read comparison primes a sibling on a different
server. Kernel pages from that sibling cannot satisfy reads on the subject.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
import hashlib
import os
from pathlib import Path
import random
import sqlite3
import tempfile
import threading
import time

from cluster import Cluster, run
from partition import link
from run import binary_hash, report, require
import sqlite


def cluster(args, deferred):
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="trial-")).resolve()
    return Cluster(args.binary, home, args.transport, args.block_bytes, args.packed, deferred)


@contextmanager
def subject_gateway(c, args, cached):
    config = c.gateway("west", cached=cached)
    delay = args.catalog_delay_ms
    relay = link(config, delay_ms=delay) if delay else nullcontext()
    with relay, c.serve("west", config) as server:
        yield server


@contextmanager
def subject_mount(c, args, node):
    # A new relay per mount accepts one QUIC client. Gateways and the
    # primer already have their own endpoints before this point.
    if not args.client_delay_ms:
        with c.mount(node) as root:
            yield root
        return
    endpoint = c.nodes[node]
    route = {"driver": {"endpoint": endpoint}}
    with link(route, client=True, delay_ms=args.client_delay_ms):
        c.nodes[node] = route["driver"]["endpoint"]
        try:
            with c.mount(node) as root:
                yield root
        finally:
            c.nodes[node] = endpoint


def measure_file(path, data, order, size, readers):
    # Prepare workers, file descriptors, offsets and expected bytes before
    # timing. Every block is read exactly once, in a deterministic permutation.
    segments = [data[i:i+size] for i in range(0, len(data), size)]
    start = []
    ready = threading.Barrier(readers + 1, lambda: start.append(time.perf_counter_ns()))

    def read(index):
        with path.open("rb", buffering=0) as f:
            if hasattr(os, "posix_fadvise"):
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_RANDOM)
            samples = []
            ready.wait(timeout=30)
            for slot in order[index::readers]:
                before = time.perf_counter_ns()
                result = os.pread(f.fileno(), size, slot * size)
                end = time.perf_counter_ns()
                require(segments[slot] == result, f"wrong block at {slot}")
                samples.append(end - before)
            return samples, end

    with ThreadPoolExecutor(max_workers=readers) as pool:
        tasks = [pool.submit(read, n) for n in range(readers)]
        ready.wait(timeout=30)
        results = [task.result(timeout=300) for task in tasks]
    elapsed = (max(end for _, end in results) - start[0]) / 1e9
    samples = [sample for series, _ in results for sample in series]
    require(len(samples) == len(segments), "incomplete read series")
    return dict(seconds=elapsed, read_ms=sqlite.latencies(samples),
                iops=len(samples) / elapsed, mib_per_s=len(data) / (1024 * 1024) / elapsed)


def read_trial(args, repeat, readers):
    c = cluster(args, True)
    data = hashlib.shake_256(f"branch-probe-{repeat}".encode()).digest(args.blocks * args.block_bytes)
    order = list(range(args.blocks))
    random.Random(314159 + repeat).shuffle(order)
    run(c.binary, "branch", *c.repo_args, "put", "main", "/probe", body=data, timeout=600)
    with c.serve("catalog", c.coordinator()):
        c.fork("clone")
    common = dict(test="read", repeat=repeat, readers=readers, blocks=args.blocks,
                  block_bytes=args.block_bytes, sha256=hashlib.sha256(data).hexdigest())
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", "clone")):
        # The same peer runs for both measurements, even with caching off.
        with c.mount("east") as peer:
            start = time.monotonic()
            require((peer / "probe").read_bytes() == data, "bad primer")
            # West is deliberately offline. Report the cost of falling
            # back to the authority separately from both timed trials.
            report(**common, phase="prime", offline_peer_seconds=time.monotonic() - start)
        for cached in ([False, True] if repeat % 2 else [True, False]):
            with subject_gateway(c, args, cached) as server:
                with subject_mount(c, args, "west") as subject:
                    cold = measure_file(subject / "probe", data, order, args.block_bytes, readers)
                # Remount so the warm measurement has a fresh kernel cache too.
                with subject_mount(c, args, "west") as subject:
                    warm = measure_file(subject / "probe", data, order, args.block_bytes, readers)
            stats = server.stats()
            workers = server.activity()
            require(len(workers) == 1 and workers[0]["drained"], "worker did not drain")
            if cached:
                require(len(stats) == 1 and stats[0]["peer_hits"] >= args.blocks, "cold blocks missed peers")
                require(stats[0]["local_hits"] >= args.blocks and stats[0]["cache_errors"] == 0,
                        "local cache unused or unhealthy")
                require(stats[0]["backing_fetches"] == 0, "peer or local trial needed the backing")
            else:
                require(not stats and workers[0]["activity"]["blocks_read"] >= 2 * args.blocks,
                        "uncached reads did not reach the authority on both mounts")
            report(**common, cached=cached, first=cold, remount=warm,
                   cache=stats, workers=workers, requests=server.operations())


def sql_trial(args, repeat, mode):
    common = dict(test="sqlite", repeat=repeat, mode=mode, journal=args.journal,
                  sqlite=sqlite3.sqlite_version, synchronous="FULL", writers=1)
    if mode == "native":
        path = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="native-")).resolve()
        file, create = sqlite.database(path / "sqlite", "bench")
        result = sqlite.bench(file, args.journal, args.transactions, create, args.rows_per_transaction)
        report(**common, **result, verified=True)
        return
    cached = mode in ("eager", "deferred", "buffered")
    local = mode in ("catalog", "journal")
    c = cluster(args, mode != "eager")
    c.buffered = mode == "buffered"
    if cached:
        with c.serve("catalog", c.coordinator()):
            c.fork("clone")
    with ExitStack() as services:
        server = services.enter_context(
            c.serve("catalog", c.coordinator(local=local, journal=mode == "journal")))
        if cached:
            services.enter_context(c.serve("east", c.gateway("east", "clone")))
        if not local:
            server = services.enter_context(subject_gateway(c, args, cached))
        with subject_mount(c, args, "catalog" if local else "west") as root:
            file, create = sqlite.database(root / "sqlite", "bench")
            result = sqlite.bench(file, args.journal, args.transactions, create, args.rows_per_transaction)
    # A new coordinator, no peer cache and a fresh client must read the
    # bytes from the published authority, including the final committed row.
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", cached=False)):
        with c.mount("east") as fresh:
            file, _ = sqlite.database(fresh / "sqlite", "verify-bench")
            sqlite.verify_bench(file, args.journal, args.transactions * args.rows_per_transaction)
    cache, workers = server.stats(), server.activity()
    require(len(workers) == int(not local) and all(w["drained"] for w in workers),
            "missing worker shutdown acknowledgement")
    require(len(cache) == int(cached) and all(c["cache_errors"] == 0 for c in cache),
            "unexpected cache configuration or error")
    report(**common, **result, block_bytes=args.block_bytes, verified=True,
           cache=cache, workers=workers, requests=server.operations())


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--transport", choices=["nfs", "fuse"], required=True)
    parser.add_argument("--test", choices=["read", "sqlite", "both"], default="both")
    parser.add_argument("--block-bytes", type=int, default=16384)
    parser.add_argument("--blocks", type=int, default=256)
    parser.add_argument("--readers", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--journal", choices=["DELETE", "WAL"], default="DELETE")
    parser.add_argument("--transactions", type=int, default=64)
    parser.add_argument("--rows-per-transaction", type=int, default=1)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--client-delay-ms", type=int, default=0,
                        help="one-way delay on the measured client link only")
    parser.add_argument("--catalog-delay-ms", type=int, default=0,
                        help="one-way delay on the measured worker's catalog link only")
    parser.add_argument("--packed", action="store_true")
    modes = ["native", "catalog", "journal", "uncached", "eager", "deferred", "buffered"]
    parser.add_argument("--modes", choices=modes, nargs="+", default=modes)
    args = parser.parse_args(argv)
    if os.geteuid() == 0:
        parser.error("use an unprivileged test account")
    if not 0 <= args.catalog_delay_ms <= 50 or not 0 <= args.client_delay_ms <= 50:
        parser.error("use client and catalog delays of 0..50 ms per direction")
    if not 1 <= args.repeat <= 20 or not 1 <= args.transactions <= 1024:
        parser.error("use 1..20 passes and 1..1024 transactions")
    if not 1 <= args.transactions * args.rows_per_transaction <= 10000:
        parser.error("use 1..10000 rows per trial")
    if not 4096 <= args.block_bytes <= 1024 * 1024:
        parser.error("use a repository block size between 4 KiB and 1 MiB")
    if args.test in ("read", "both") and not (
            1 <= args.blocks <= 2048 and args.block_bytes * args.blocks <= 32 * 1024 * 1024
            and all(1 <= q <= min(32, args.blocks) for q in args.readers)):
        parser.error("use at most 32 MiB, 2048 blocks, and 32 readers with one or more blocks each")
    return args


def main():
    args = arguments()
    os.umask(0o077)
    report(binary_sha256=binary_hash(args.binary),
           transport=args.transport, packed=args.packed, release=os.uname().release,
           catalog_delay_ms=args.catalog_delay_ms, client_delay_ms=args.client_delay_ms)
    for repeat in range(1, args.repeat + 1):
        if args.test in ("read", "both"):
            for readers in args.readers:
                read_trial(args, repeat, readers)
        if args.test in ("sqlite", "both"):
            for mode in (args.modes if repeat % 2 else reversed(args.modes)):
                report(start=mode, repeat=repeat)
                sql_trial(args, repeat, mode)
    report(result="pass")


if __name__ == "__main__":
    main()
