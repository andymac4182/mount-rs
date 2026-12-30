#!/usr/bin/env python3
"""Cut only the original gateway's link to the catalog during a SQLite handoff."""
import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import multiprocessing
import os
from pathlib import Path
import select
import socket
import tempfile
import threading
import time

from cluster import Cluster
from faults import application, published, rejected, replacement, transaction
from run import report, report_run, require


@contextmanager
def link(config, loss=None, *, delay_ms=0, drop_after=None, client=False, start=None):
    # One loopback UDP socket and a single pair of endpoints. Keep encrypted
    # datagrams opaque. For the lost-ack test, gate the client link on an
    # external observation of the gateway's completed operation.
    if drop_after is not None:
        require(loss == "replies", "only replies can be withheld after a barrier")
    source = (config["driver"] if client or drop_after is not None
              else config["branch_workers"][0]["source"])
    require((loss in ("both", "replies") and delay_ms == 0)
            or (loss is None and 0 < delay_ms <= 50), "choose loss or a bounded delay")
    host, port = source["endpoint"].rsplit(":", 1)
    require(host == "127.0.0.1", "test endpoint must be local")
    upstream = (host, int(port))
    failed, finished = threading.Event(), threading.Event()

    def relay(sock):
        peer = None
        waiting = deque()
        counts = dict(forwarded=0, lost_requests=0, lost_replies=0)
        while not finished.is_set():
            # A due time per datagram adds propagation delay without
            # serializing a train of packets for one large block.
            while waiting and waiting[0][0] <= time.monotonic():
                _, data, address = waiting.popleft()
                sock.sendto(data, address)
                counts["forwarded"] += 1
            wait = max(0, waiting[0][0] - time.monotonic()) if waiting else 0.2
            if not select.select([sock], [], [], wait)[0]:
                continue
            packet, sender = sock.recvfrom(65535)
            if sender == upstream:
                require(peer is not None, "no test gateway")
                if drop_after is not None and not failed.is_set() and drop_after():
                    failed.set()
                if failed.is_set():
                    counts["lost_replies"] += 1
                    continue
                target = peer
            else:
                if peer is None:
                    peer = sender
                    if start is not None:
                        start.wait()
                require(sender == peer, "only one worker may use the test link")
                if failed.is_set() and loss == "both":
                    counts["lost_requests"] += 1
                    continue
                target = upstream
            require(len(waiting) < 4096, "test relay queue exhausted")
            waiting.append((time.monotonic() + delay_ms / 1000, packet, target))
        return counts

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.settimeout(0.2)
        source["endpoint"] = f"127.0.0.1:{sock.getsockname()[1]}"
        with ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(relay, sock)
            try:
                yield failed
            finally:
                finished.set()
                counts = task.result(timeout=5)
    require(counts["forwarded"] > 0, "test did not use the relay")
    if loss is None:
        return
    require(counts["lost_requests" if loss == "both" else "lost_replies"] > 0,
            "test did not interrupt traffic")
    report(loss=loss, **counts)


def exercise(c, loss):
    with c.serve("catalog", c.coordinator()):
        config, west = c.gateway("east"), c.gateway("west")
        config["branch_worker_report_seconds"] = 1
        with link(config, loss) as outage, c.serve("east", config) as east:
            with c.mount("east", fenced=True) as root:
                path = root / "ledger"
                transaction(path, [], 1)
                published(c, [1])
                ctx = multiprocessing.get_context("spawn")
                parent, child = ctx.Pipe()
                writer = ctx.Process(target=application, args=(child, path), daemon=True)
                writer.start()
                child.close()
                try:
                    require(parent.poll(60) and parent.recv() == "dirty", "writer not ready")
                    outage.set()
                    east.fenced = True
                    if loss == "both":
                        # A fully isolated owner must never acknowledge
                        # its dirty transaction from local cache alone.
                        parent.send("commit")
                    rejected(c, west, "EBUSY")
                    with replacement(c, west) as target:
                        transaction(target / "ledger", [1], 2)
                        published(c, [1, 2])
                        outage.clear()
                        if loss == "replies":
                            # A request could have reached the authority
                            # without a response. Keep the actual COMMIT
                            # until the old fence is provably obsolete.
                            parent.send("commit")
                        require(parent.poll(60), "old COMMIT hung")
                        failures = [r["driver_error"] for r in east.events("branch_worker_report")
                                    if r["driver_error"]]
                        require(failures, "no live error reported after the lease failed")
                        report(stale_commit="denied", code=parent.recv(), driver_error=failures[-1])
                        writer.join(timeout=60)
                        require(writer.exitcode == 0, "old SQLite client failed to exit")
                        transaction(target / "ledger", [1, 2], 3)
                        published(c, [1, 2, 3])
                finally:
                    outage.clear()
                    parent.close()
                    if writer.is_alive():
                        writer.kill()
                        writer.join(timeout=10)
    with c.serve("catalog", c.coordinator()), c.serve("west", c.gateway("west", cached=False)):
        with c.mount("west") as fresh:
            transaction(fresh / "ledger", [1, 2, 3])
    report(result="pass", loss=loss, cold_reopen=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--loss", choices=["both", "replies"], required=True)
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("run as an unprivileged user")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="partition-")).resolve()
    report_run(args.binary, home, loss=args.loss, packed=args.packed)
    exercise(Cluster(args.binary, home, "fuse", packed=args.packed, buffered=True), args.loss)
