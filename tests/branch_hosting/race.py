#!/usr/bin/env python3
"""Start two real candidates together at each writer admission boundary."""
import argparse
from contextlib import contextmanager, ExitStack
import os
from pathlib import Path
import sys
import tempfile
import threading
import time

from cluster import Cluster, Process
from faults import published, transaction
from partition import link
from run import report, report_run, require


def retire(process):
    if process.child.poll() is None:
        process.stop()


@contextmanager
def contend(c, configs, paths=None):
    # Hold each contender's first UDP datagram until the other contender
    # reaches its link. Keep the winner running while checking the loser.
    command = "mount-remote" if paths else "serve-remote"
    start = threading.Barrier(2, timeout=15)
    with ExitStack() as stack:
        processes = {}
        for node, config in configs.items():
            stack.enter_context(link(config, client=bool(paths), delay_ms=1, start=start))
            process = Process(c.path(command + ".log"), c.binary, command, "--config", c.config(config))
            stack.callback(retire, process)
            processes[node] = process
        winners = []
        for node, process in processes.items():
            marker = f"mounted {paths[node]}" if paths else "remote listening at "
            try:
                process.ready(marker, timeout=30)
            except RuntimeError:
                expected = "authorization failed" if paths else "EBUSY"
                code = process.child.poll()
                if (code is None or code <= 0 or marker in process.output()
                        or expected not in process.output()):
                    raise
            else:
                winners.append(node)
        require(not start.broken and len(winners) <= 1, f"unexpected winners {winners}")
        if not winners:
            yield None, None
            return
        node, = winners
        winner = processes[node]
        require(winner.child.poll() is None, "winner exited during contention")
        yield node, winner
        if not winner.stopped:
            winner.stop()


def clients(c, node, gateway, ledger):
    attempts = [c.mount_config(node) for _ in range(2)]
    paths = {i: path for i, (path, _) in enumerate(attempts)}
    configs = {i: config for i, (_, config) in enumerate(attempts)}
    with contend(c, configs, paths) as (client, _):
        require(client is not None, "neither client could mount")
        require([i for i, path in paths.items() if os.path.ismount(path)] == [client],
                "unexpected simultaneous mount")
        denied = [e for e in gateway.events("remote_denial") if e["operation"] == "capabilities"]
        require(len(denied) == 1 and denied[0]["outcome"] == "EBUSY", "missing busy rejection")
        entry = len(ledger) + 1
        transaction(paths[client] / "ledger", ledger, entry)
        ledger.append(entry)
        published(c, ledger)
    require(not any(map(os.path.ismount, paths.values())), "left a client mounted")
    require(gateway.operations()["release_session"] == 1, "missing unique client release")


def exercise(c):
    ledger = []
    with c.serve("catalog", c.coordinator()):
        start = None
        for turn in range(1, 5):
            rejected = 0
            nodes = ["east", "west"] if turn % 2 else ["west", "east"]
            while True:
                configs = {node: c.gateway(node) for node in nodes}
                with contend(c, configs) as (node, gateway):
                    if node:
                        if turn == 3:
                            require(rejected > 0, "no protection after the lost gateway")
                            report(busy_pairs=rejected, takeover_seconds=round(time.monotonic() - start, 3))
                        c.nodes[node] = configs[node]["listen"]
                        try:
                            clients(c, node, gateway, ledger)
                        finally:
                            del c.nodes[node]
                        if turn == 2:
                            # Leave the worker lease outstanding after an
                            # acknowledged transaction and client release.
                            gateway.stop(crash=True)
                            start = time.monotonic()
                        break
                    require(turn == 3 and time.monotonic() - start < 60, "both candidates rejected")
                rejected += 1
                time.sleep(1)
            if turn != 2:
                require(gateway.activity()[0]["drained"], "winner failed to drain")
            report(turn=turn, winner=node, busy_gateways=1, busy_clients=1, committed=ledger[-1],
                   crashed=turn == 2)
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east", cached=False)):
        with c.mount("east") as root:
            transaction(root / "ledger", ledger)
            published(c, ledger)
    report(result="pass", cold_reopen=True, ledger=ledger)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux FUSE user")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="race-")).resolve()
    report_run(args.binary, home, packed=args.packed)
    exercise(Cluster(args.binary, home, "fuse", packed=args.packed, buffered=True))
