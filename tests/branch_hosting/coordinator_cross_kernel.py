#!/usr/bin/env python3
"""Move a stopped coordinator's packed repository across macOS and Linux.

The test copies a fenced volume image as files. It exercises both
coordinator builds and QUIC routing, without claiming CSI qualification.
"""
import argparse
from contextlib import ExitStack, contextmanager
import math
import os
from pathlib import Path
import selectors
import socket
import sys
import tempfile
from threading import Event, Thread
import time

from cluster import Cluster, run
from coordinator_failover import ownership, supervise
from cross_host import PEER_PORT, linux_container
from faults import published, transaction
from run import binary_hash, report, report_run, require


@contextmanager
def route(first):
    """A stable UDP address with a switchable backend, one flow per peer."""
    stop = Event()
    target = [first]
    errors = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as front:
        front.bind(("127.0.0.1", 0))
        front.setblocking(False)

        def forward():
            flows = {}
            try:
                with ExitStack() as stack:
                    selector = stack.enter_context(selectors.DefaultSelector())
                    selector.register(front, selectors.EVENT_READ)
                    while not stop.is_set():
                        for key, _ in selector.select(timeout=0.05):
                            if key.fileobj is front:
                                data, peer = front.recvfrom(65535)
                                upstream = flows.get(peer)
                                if upstream is None:
                                    require(len(flows) < 128, "too many private test flows")
                                    upstream = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                                    upstream.setblocking(False)
                                    selector.register(upstream, selectors.EVENT_READ, peer)
                                    flows[peer] = upstream
                                upstream.sendto(data, target[0])
                            else:
                                data, source = key.fileobj.recvfrom(65535)
                                if source == target[0]:
                                    front.sendto(data, key.data)
            except Exception as error:
                errors.append(error)

        worker = Thread(target=forward)
        worker.start()
        try:
            yield f"127.0.0.1:{front.getsockname()[1]}", lambda address: target.__setitem__(0, address)
        finally:
            stop.set()
            worker.join(timeout=5)
            require(not worker.is_alive(), "UDP router did not stop")
            if errors:
                raise errors[0]


def endpoint(value):
    host, port = value.rsplit(":", 1)
    return host, int(port)


def prepare_guest(c, container, config):
    config = dict(config, listen=f"0.0.0.0:{PEER_PORT}", catalog="/gate/access.sqlite3")
    repository, = config["branch_repositories"]
    config["branch_repositories"] = [
        dict(repository, path="/gate/repository", backing={"kind": "packed", "path": "/gate/packs"})
    ]
    files = {}
    for key in ("certificate", "private_key"):
        file = Path(config[key])
        name = "coordinator-" + file.name
        files[name] = file
        config[key] = "/gate/" + name
    jwks = {}
    for issuer, path in config["pinned_jwks"].items():
        file = Path(path)
        name = "coordinator-" + file.name
        files[name] = file
        jwks[issuer] = "/gate/" + name
    config["pinned_jwks"] = jwks
    files["coordinator.json"] = c.config(config)
    for name, file in files.items():
        run("docker", "cp", file, f"{container}:/gate/{name}")
    run("docker", "exec", "-w", "/gate", container, "chown",
        f"{os.geteuid()}:{os.getegid()}", *files)


def attach_fenced_files(c, container, config):
    catalog = Path(config["catalog"])
    files = {"repository": c.repo, "packs": Path(c.backing["path"]), "access.sqlite3": catalog}
    for suffix in ("-wal", "-shm"):
        source = Path(str(catalog) + suffix)
        if source.exists():
            files["access.sqlite3" + suffix] = source
    for name, source in files.items():
        run("docker", "cp", source, f"{container}:/gate/{name}")
    run("docker", "exec", "-w", "/gate", container, "chown", "-R",
        f"{os.geteuid()}:{os.getegid()}", *files)


def exercise(c, linux_binary, image, lease_seconds, deadline):
    cfg = c.coordinator()
    cfg["branch_repositories"][0]["exclusive_coordinator"] = True
    with (linux_container(image, linux_binary) as (container, docker, guest_address),
          ExitStack() as teardown,
          route(endpoint(cfg["listen"])) as (stable_address, switch),
          c.serve("catalog", cfg) as original):
        prepare_guest(c, container, cfg)
        c.nodes["catalog"] = stable_address
        gateway = c.gateway("east")
        gateway["exit_on_branch_worker_failure"] = True
        gateway["branch_workers"][0]["lease_seconds"] = lease_seconds
        with supervise(c, "east", gateway) as (next_gateway, gateway_exits):
            next_gateway()
            with c.mount("east") as root:
                transaction(root / "ledger", [], 1)
            published(c, [1])
            branch_id, old_fence, _ = ownership(c)
            start = time.monotonic()
            original.stop(crash=True)
            attach_fenced_files(c, container, cfg)
            run("docker", "exec", "-d", "-w", "/gate", "-u",
                f"{os.geteuid()}:{os.getegid()}", container, "sh", "-ec",
                "echo $$ > coordinator.pid; exec ./mount-rs serve-remote --config coordinator.json "
                "> coordinator.log 2>&1")
            teardown.callback(docker, "sh", "-ec",
                              'test ! -f coordinator.pid || kill -TERM "$(cat coordinator.pid)"')
            while "remote listening at " not in docker(
                    "sh", "-c", "test ! -f coordinator.log || cat coordinator.log", timeout=5):
                require(time.monotonic() - start < 45, "Linux coordinator did not bind")
                time.sleep(0.1)
            switched = time.monotonic() - start
            switch(endpoint(guest_address))
            require(c.control("status", drive="main")["id"] == branch_id, "branch incarnation changed")
            next_gateway()
            require(gateway_exits and "branch worker failed" in gateway_exits[0][1],
                    "old gateway did not exit on loss of its coordinator connection")
            with c.mount("east") as root:
                transaction(root / "ledger", [1], 2)
                elapsed = time.monotonic() - start
            fence = docker("python3", "-c",
                           "import sqlite3; print(sqlite3.connect('repository/revisions.sqlite3')"
                           ".execute(\"SELECT fence FROM heads WHERE name='main'\").fetchone()[0])")
            require(int(fence) > old_fence, "replacement failed to advance writer generation")
        with c.serve("west", c.gateway("west", cached=False)):
            with c.mount("west") as root:
                transaction(root / "ledger", [1, 2])
        require(elapsed < deadline, f"recovered commit took {elapsed:.3f}s, target < {deadline:g}s")
        report(result="pass", model="fenced file transfer", target_seconds=deadline, old_fence=old_fence,
               new_fence=int(fence), coordinator_switch_seconds=switched,
               recovered_commit_seconds=elapsed, cold_reopen=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--linux-binary", type=Path, required=True)
    parser.add_argument("--linux-image", required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--lease-seconds", type=int, default=12)
    parser.add_argument("--max-recovery-seconds", type=float, default=30)
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "darwin":
        parser.error("run as an unprivileged macOS user")
    if not (10 <= args.lease_seconds <= 120 and math.isfinite(args.max_recovery_seconds)
            and args.max_recovery_seconds > 0):
        parser.error("lease_seconds must be 10..120 and deadline must be finite and positive")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="coordinator-cross-kernel-")).resolve()
    report_run(args.binary, home, linux_binary_sha256=binary_hash(args.linux_binary),
               lease_seconds=args.lease_seconds)
    exercise(Cluster(args.binary, home, "nfs", packed=True, buffered=True),
             args.linux_binary.resolve(strict=True), args.linux_image,
             args.lease_seconds, args.max_recovery_seconds)


if __name__ == "__main__":
    main()
