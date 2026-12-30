#!/usr/bin/env python3
"""Check the FUSE close hint separately from writable and explicit flushes."""
import argparse
from contextlib import nullcontext
import os
from pathlib import Path
import sys
import tempfile
import time

from cluster import Cluster, run
from partition import link
from run import report, report_run, require
from sqlite import latencies


def exercise(c, count, delay, old, syncs):
    initial = b"immutable reader"
    modified = b"still writable"
    with c.serve("catalog", c.coordinator()) as catalog:
        config = c.gateway("east")
        relay = link(config, delay_ms=delay) if delay else nullcontext()
        with relay, c.serve("east", config) as gateway:
            with c.mount("east") as root:
                path = root / "probe"
                path.write_bytes(initial)
                require(path.read_bytes() == initial, "wrong source")
                before = gateway.operations()
                samples = []
                start = time.perf_counter_ns()
                for _ in range(count):
                    t = time.perf_counter_ns()
                    data = path.read_bytes()
                    samples.append(time.perf_counter_ns() - t)
                    require(data == initial, "wrong data on repeated open")
                elapsed = (time.perf_counter_ns() - start) / 1e9
                delta = gateway.operations() - before
                report(count=count, opens=delta["open"], implicit_syncs=delta["handle_sync"],
                       operations_per_second=count / elapsed, open_read_close_ms=latencies(samples))
                require(delta["open"] == count, "expected a real open on every iteration")
                require(delta["handle_sync"] == (count if old else 0), "unexpected implicit sync count")
                # These must always reach the driver even for a clean, read-only
                # handle. Measure before close so it can't mask a lost fsync.
                with path.open("rb", buffering=0) as reader:
                    before = gateway.operations()
                    os.fsync(reader.fileno())
                    os.fdatasync(reader.fileno())
                    explicit = gateway.operations() - before
                    require(explicit["handle_sync"] == 1 and explicit["handle_datasync"] == 1,
                            "missing explicit read-only barrier")
                    if syncs:
                        start_count = catalog.operations()["branch_worker"]
                        samples = []
                        for _ in range(syncs):
                            t = time.perf_counter_ns()
                            os.fsync(reader.fileno())
                            samples.append(time.perf_counter_ns() - t)
                        requests = catalog.operations()["branch_worker"] - start_count
                        explicit = gateway.operations() - before
                        require(explicit["handle_sync"] == 1 + syncs and requests >= syncs,
                                "each clean fsync must reach the authority")
                        report(clean_fsync_ms=latencies(samples), fsyncs=syncs, worker_requests=requests)
                before = gateway.operations()
                with path.open("r+b", buffering=0) as writer:
                    writer.truncate(0)
                    writer.write(modified)
                writes = gateway.operations() - before
                require(writes["handle_sync"] == 1, "writable close did not synchronize")
                # Read directly from the published head while the original
                # mount is still live, before shutdown can supply any barrier.
                require(run(c.binary, "branch", *c.repo_args, "cat", "main", "/probe").stdout
                        == modified, "writable close did not publish changes")
                report(fsync=explicit["handle_sync"], fdatasync=explicit["handle_datasync"],
                       writable_syncs=writes["handle_sync"])
        require(gateway.activity()[0]["drained"], "worker failed to drain")
    with c.serve("catalog", c.coordinator()), c.serve("west", c.gateway("west", cached=False)):
        with c.mount("west") as fresh:
            require((fresh / "probe").read_bytes() == modified, "lost update after remount")
    report(result="pass", cold_reopen=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--count", type=int, default=128)
    parser.add_argument("--syncs", type=int, default=32)
    parser.add_argument("--catalog-delay-ms", type=int, default=0)
    parser.add_argument("--expect-read-flush", action="store_true",
                        help="control for older servers or FUSE before 7.35")
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux" or not 1 <= args.count <= 4096:
        parser.error("use an unprivileged Linux FUSE account and 1..4096 iterations")
    if not 0 <= args.syncs <= 1024:
        parser.error("use 0..1024 extra fsyncs")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="close-")).resolve()
    report_run(args.binary, home, catalog_delay_ms=args.catalog_delay_ms, expect_read_flush=args.expect_read_flush)
    exercise(Cluster(args.binary, home, "fuse", buffered=True), args.count,
             args.catalog_delay_ms, args.expect_read_flush, args.syncs)
