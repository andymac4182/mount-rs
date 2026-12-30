#!/usr/bin/env python3
"""Rapid clean remounts and a lost FUSE client on one long-lived gateway."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import tempfile
import time

from cluster import Cluster, run
from faults import published, rejected, transaction
from partition import link
from run import report, report_run, require


def delayed_releases(c, gateway):
    # close(2) can return while the FUSE RELEASE is still in flight.
    # Immediately signal the client over a link with a 30 ms round trip.
    before = gateway.operations()
    expected = b"0"
    for i in range(8):
        path, config = c.mount_config("east")
        with link(config, delay_ms=15, client=True), c.launch(
                "mount-remote", config, f"mounted {path}"):
            require(os.path.ismount(path), "missing delayed mount")
            probe = path / "release-probe"
            if i % 2 == 0:
                expected = str(i).encode()
                with probe.open("r+b", buffering=0) as f:
                    require(f.write(expected) == len(expected), "short probe write")
            else:
                require(probe.read_bytes() == expected, "lost probe write")
        require(not os.path.ismount(path), "delayed mount left active")
    counts = gateway.operations() - before
    require(counts["open"] == counts["handle_close"] == counts["release_session"] == 8,
            f"missing delayed handle close or session release: {counts}")
    report(client_delay_ms=15, delayed_reads=4, delayed_writes=4,
           handle_closes=counts["handle_close"], session_releases=counts["release_session"])


def lost_release(c, gateway):
    path, config = c.mount_config("east")
    before = gateway.operations()["release_session"]

    def completed():
        return gateway.operations()["release_session"] > before

    with link(config, "replies", drop_after=completed) as cut:
        with c.launch("mount-remote", config, f"mounted {path}") as client:
            require(os.path.ismount(path), "missing lost-reply mount")
            client.fenced = True
        require(cut.is_set() and not os.path.ismount(path), "did not lose release reply")
    require(client.child.returncode == 1 and "session release unconfirmed" in client.output(),
            "gateway release without its reply must fail closed")
    releases = gateway.operations()["release_session"] - before
    require(releases == 1, "client replayed an ambiguous release")
    report(unconfirmed_release="denied", completed_releases=releases)


def exercise(c, count, contenders):
    ledger = []
    with c.serve("catalog", c.coordinator()), c.serve("east", c.gateway("east")) as gateway:
        for index in range(1, count + 1):
            path, config = c.mount_config("east")
            with c.launch("mount-remote", config, f"mounted {path}") as client:
                require(os.path.ismount(path), "missing mount")
                if index == 1:
                    (path / "release-probe").write_bytes(b"0")
                transaction(path / "ledger", ledger, index)
                ledger.append(index)
                if index % 2 == 0:
                    client.child.send_signal(signal.SIGTERM)
                    require(client.child.wait(timeout=60) == 0, "SIGTERM drain failed")
            require(not os.path.ismount(path), "client left the mount active")
            # The next claim must work on its first attempt. There is no
            # grace sleep, busy retry or server restart between sessions.
        report(immediate_remounts=count, sigterm=count // 2)
        delayed_releases(c, gateway)
        lost_release(c, gateway)
        published(c, ledger)
        # The authority can reject immediately while the losing server has
        # a pending cache handshake with the writer. A cache shutdown must
        # not keep the contender alive for the entire 30-second lease.
        west = c.gateway("west")
        attempts = []
        for _ in range(contenders):
            started = time.monotonic()
            rejected(c, west, "EBUSY")
            attempts.append(time.monotonic() - started)
        report(busy_rejections=len(attempts), maximum_seconds=max(attempts))
        path, config = c.mount_config("east")
        with c.launch("mount-remote", config, f"mounted {path}") as client:
            require(os.path.ismount(path), "missing mount")

            def disconnect():
                client.stop(crash=True)
                run("fusermount3", "-uz", path)

            transaction(path / "ledger", ledger, count + 1, disconnect)
            ledger.append(count + 1)
        require(not os.path.ismount(path), "client crash left the mount active")
        # No QUIC close packet. Allow transport expiry and server-side
        # handle retirement. Never retry after a successful mount.
        start = time.monotonic()
        attempts = 0
        with ExitStack() as stack:
            while True:
                old_size = gateway.log.stat().st_size
                try:
                    active = stack.enter_context(c.mount("east"))
                    break
                except RuntimeError as err:
                    with gateway.log.open("rb") as log:
                        log.seek(old_size)
                        events = [json.loads(line) for line in log if line.startswith(b"{")]
                    if ("authorization failed" not in str(err) or time.monotonic() - start > 75
                            or not any(e.get("operation") == "capabilities" and
                                       e.get("outcome") == "EBUSY" for e in events)):
                        raise
                    attempts += 1
                    time.sleep(1)
            report(retries=attempts, disconnect_seconds=time.monotonic() - start)
            transaction(active / "ledger", ledger, count + 2)
            ledger.append(count + 2)
    require(gateway.activity()[0]["drained"], "gateway failed to drain")
    with c.serve("catalog", c.coordinator()), c.serve("west", c.gateway("west", cached=False)):
        with c.mount("west") as root:
            transaction(root / "ledger", ledger)
            published(c, ledger)
    report(result="pass", committed=len(ledger), cold_reopen=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--contenders", type=int, default=32)
    args = parser.parse_args()
    if os.geteuid() == 0 or not 2 <= args.count <= 100 or not 1 <= args.contenders <= 256:
        parser.error("use an unprivileged Linux FUSE user, 2..100 sessions and 1..256 contenders")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="sessions-")).resolve()
    report_run(args.binary, root)
    exercise(Cluster(args.binary, root, "fuse", buffered=True), args.count, args.contenders)
