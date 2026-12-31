#!/usr/bin/env python3
"""Restart the real coordinator and gateway against the same durable volume."""
import argparse
import math
from contextlib import closing, contextmanager
import os
from pathlib import Path
from queue import Empty, Queue
import signal
import sqlite3
import tempfile
from threading import Event, Thread
import time

from cluster import Cluster, Process, address
from faults import published, stopped, transaction
from run import report, report_run, require

LISTENING = "remote listening at "


@contextmanager
def supervise(c, name, config):
    """Model restart-on-failure with one fixed address and persistent volume."""
    stop = Event()
    ready = Queue()
    exits = []
    failures = []
    config_file = c.config(config)
    logs = c.path(name)
    logs.mkdir()

    def serve():
        attempt = 0
        try:
            while not stop.is_set():
                attempt += 1
                process = Process(logs / f"{attempt}.log", c.binary, "serve-remote", "--config", config_file)
                try:
                    announced = False
                    while not stop.is_set():
                        status = process.child.poll()
                        if status is not None:
                            exits.append((status, process.output()))
                            break
                        if not announced and LISTENING in process.output():
                            ready.put(process)
                            announced = True
                        stop.wait(0.05)
                finally:
                    if process.child.poll() is None:
                        process.stop()
                stop.wait(0.5)
        except Exception as error:
            failures.append(error)
            ready.put(error)

    thread = Thread(target=serve)
    thread.start()
    c.nodes[name] = config["listen"]

    def next_server(timeout=90):
        try:
            item = ready.get(timeout=timeout)
        except Empty as error:
            raise RuntimeError(f"{name} never became ready, logs in {logs}") from error
        if isinstance(item, Exception):
            raise item
        return item

    try:
        yield next_server, exits
    finally:
        stop.set()
        thread.join(timeout=70)
        del c.nodes[name]
        require(not thread.is_alive(), f"{name} supervisor did not stop")
        if failures:
            raise failures[0]


def ownership(c):
    uri = (c.repo / "revisions.sqlite3").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        return db.execute("SELECT id, fence, owner FROM heads WHERE name='main'").fetchone()


@contextmanager
def coordinators(c, config, pending_standby):
    if pending_standby:
        # Each instance has its own process and configuration file. The
        # standby reaches the volume lock before it attempts to bind.
        with (c.serve("catalog", config) as primary,
              supervise(c, "standby", config) as (next_standby, standby_exits)):
            with stopped(primary):
                deadline = time.monotonic() + 10
                while not standby_exits:
                    require(time.monotonic() < deadline, "standby did not check the lock")
                    time.sleep(0.05)
                status, output = standby_exits[0]
                require(status == 1 and "branch coordinator already running (EBUSY)" in output,
                        "standby did not defer to the paused primary")

            def promote():
                primary.stop(crash=True)
                return next_standby()

            yield primary, promote
        return

    with supervise(c, "catalog", config) as (next_catalog, catalog_exits):
        primary = next_catalog()
        other = dict(config, listen=address())
        with stopped(primary):
            require("branch coordinator already running (EBUSY)" in c.reject("serve-remote", other),
                    "a second listener accessed the volume while its owner was paused")

        def restart():
            primary.child.kill()
            require(primary.child.wait(timeout=10) == -signal.SIGKILL, "catalog did not crash")
            new = next_catalog()
            require(catalog_exits[0][0] == -signal.SIGKILL, "supervisor missed the crash")
            return new

        yield primary, restart


def exercise(c, lease_seconds=None, max_recovery_seconds=None, pending_standby=False):
    config = c.coordinator()
    config["branch_repositories"][0]["exclusive_coordinator"] = True
    with coordinators(c, config, pending_standby) as (first_catalog, promote):
        gateway = c.gateway("east")
        gateway["exit_on_branch_worker_failure"] = True
        if lease_seconds is not None:
            gateway["branch_workers"][0]["lease_seconds"] = lease_seconds
        with supervise(c, "east", gateway) as (next_gateway, gateway_exits):
            first_gateway = next_gateway()
            with c.mount("east") as root:
                transaction(root / "ledger", [], 1)
            published(c, [1])
            branch_id, old_fence, old_owner = ownership(c)
            require(old_fence > 0 and old_owner, "old gateway lacks a writer lease")

            start = time.monotonic()
            new_catalog = promote()
            restarted = time.monotonic() - start
            require(new_catalog.child.pid != first_catalog.child.pid, "catalog was not replaced")
            require(c.control("status", drive="main")["id"] == branch_id,
                    "replacement changed branch identity")

            standby = c.gateway("west", cached=False)
            require("EBUSY" in c.reject("serve-remote", standby),
                    "replacement coordinator granted a lease before the old lease expired")
            second_gateway = next_gateway()
            ready = time.monotonic() - start
            require(second_gateway.child.pid != first_gateway.child.pid, "gateway was not replaced")
            require(gateway_exits[0][0] == 1 and "branch worker failed (" in gateway_exits[0][1],
                    "gateway did not exit on terminal coordinator failure")
            new_id, new_fence, new_owner = ownership(c)
            require(new_id == branch_id and new_fence > old_fence and new_owner != old_owner,
                    "gateway did not receive a new fenced lease")
            with c.mount("east") as root:
                transaction(root / "ledger", [1], 2)
                recovered = time.monotonic() - start
            published(c, [1, 2])
        # New process, fresh kernel mount, no cache. Check the same storage
        # after the automatic replacement has done another durable commit.
        with c.serve("west", c.gateway("west", cached=False)):
            with c.mount("west") as root:
                transaction(root / "ledger", [1, 2])
    if max_recovery_seconds is not None:
        require(recovered < max_recovery_seconds,
                f"acknowledged recovery took {recovered:.3f}s, target < {max_recovery_seconds:g}s")
    report(result="pass", ledger=[1, 2], old_fence=old_fence, new_fence=new_fence,
           coordinator_restart_seconds=restarted, gateway_takeover_seconds=ready,
           recovered_commit_seconds=recovered,
           target_seconds=max_recovery_seconds, pending_standby=pending_standby,
           second_coordinator_denied=True, early_takeover_denied=True, cold_reopen=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--transport", choices=("fuse", "nfs"), required=True)
    parser.add_argument("--packed", action="store_true")
    parser.add_argument("--pending-standby", action="store_true",
                        help="start a separate standby supervisor before crashing the primary")
    parser.add_argument("--lease-seconds", type=int)
    parser.add_argument("--max-recovery-seconds", type=float,
                        help="require a fresh mount and acknowledged SQLite commit before this deadline")
    args = parser.parse_args()
    if args.lease_seconds is not None and not 10 <= args.lease_seconds <= 120:
        parser.error("--lease-seconds requires 10..120")
    if args.max_recovery_seconds is not None and not (
            math.isfinite(args.max_recovery_seconds) and args.max_recovery_seconds > 0):
        parser.error("--max-recovery-seconds must be positive and finite")
    if os.geteuid() == 0:
        parser.error("run as an unprivileged user")
    os.umask(0o077)
    work = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="coordinator-failover-")).resolve()
    report_run(args.binary, work, transport=args.transport, packed=args.packed,
               lease_seconds=args.lease_seconds or 30)
    exercise(Cluster(args.binary, work, args.transport, packed=args.packed, buffered=True),
             args.lease_seconds, args.max_recovery_seconds, args.pending_standby)


if __name__ == "__main__":
    main()
