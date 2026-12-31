#!/usr/bin/env python3
"""Handoff between macOS NFS and Docker Desktop Linux FUSE via real QUIC.

A private test container gets only the Linux gateway's files, mounted client
token and binaries. Its backing and cache are never shared with the Mac.
"""
import argparse
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time

from cluster import Cluster, Process, address, run
from faults import rejected, replacement, transaction
from run import HERE, binary_hash, report, report_run, require

PEER_PORT = 29941


@contextmanager
def launch(binary, kind, config, marker):
    path = Path(kind + ".json")
    path.write_text(json.dumps(config))
    process = Process(Path(kind + ".log"), binary, kind, "--config", path)
    try:
        process.ready(marker, 90)
        yield process
    finally:
        if process.child.poll() is None:
            process.stop()


def guest():
    require(os.geteuid() != 0, "guest must be unprivileged")
    root = Path.cwd()
    binary = root / "mount-rs"
    bundle = json.loads(Path("bundle.json").read_text())
    host = socket.gethostbyname("host.docker.internal")

    def via_host(endpoint):
        addr, port = endpoint.rsplit(":", 1)
        require(addr == "127.0.0.1", "expected a loopback listener")
        return f"{host}:{port}"

    def config(file, obj):
        Path(file).write_text(json.dumps(obj))
        return str(root / file)

    apply = dict(version=1, expected_revision=0, catalog=str(root / "catalog.sqlite"),
                 document=config("catalog.json", bundle["catalog"]))
    run(binary, "catalog-apply", "--config", config("apply.json", apply))
    gateway = bundle["gateway"]
    gateway["catalog"] = apply["catalog"]
    gateway["listen"] = address()
    source = gateway["branch_workers"][0]["source"]
    source["endpoint"] = via_host(source["endpoint"])
    cache = gateway["cache"]
    cache["disk_path"] = str(root / "cache")
    Path(cache["disk_path"]).mkdir(mode=0o700)
    cache["peer_listen"] = f"0.0.0.0:{PEER_PORT}"
    peer, = cache["peers"]
    peer["address"] = via_host(peer["address"])

    mount = bundle["mount"]
    mount["driver"]["endpoint"] = gateway["listen"]
    mount["transport"] = "fuse"
    path = root / "data"
    path.mkdir(mode=0o700)
    mount["driver"]["mounts"][0]["mountpoint"] = str(path)
    with launch(binary, "serve-remote", gateway, "remote listening at ") as server:
        with launch(binary, "mount-remote", mount, f"mounted {path}") as client:
            require(os.path.ismount(path), "guest mount missing")
            check_payload(path, bundle["sha256"])
            def interrupt():
                # The guest still has an open database handle. Stop the
                # gateway before closing the client can cause a session drain.
                try:
                    server.stop(crash=True)
                finally:
                    client.stop(crash=True)
                    run("fusermount3", "-uz", path)

            transaction(path / "ledger", [1], 3, interrupt if bundle["crash"] else None)
    require(not os.path.ismount(path), "guest still mounted")
    if bundle["crash"]:
        report(host="linux", verified=[1], committed=3, crash="gateway and client")
        return
    stats, = server.stats()
    require(stats["peer_hits"] > 0, "no cross-host cache hits")
    require(stats["cache_errors"] == 0, "peer cache error")
    report(host="linux", verified=[1], committed=3, cache=stats)


def check_payload(root, expected):
    data = (root / "probe").read_bytes()
    require(hashlib.sha256(data).hexdigest() == expected, "probe mismatch")


@contextmanager
def linux_container(image, linux_binary):
    # Docker Desktop forwards only a randomly assigned loopback UDP port.
    # The guest has no host bind mounts or network-facing published services.
    label = "branch-cross-host-" + secrets.token_hex(6)
    uid, gid = os.geteuid(), os.getegid()
    try:
        container = run("docker", "create", "--pull=never", "--name", label,
                        "--label", f"mount-rs-test={label}",
                        "--device=/dev/fuse", "--cap-add=SYS_ADMIN",
                        "--publish", f"127.0.0.1::{PEER_PORT}/udp",
                        "--mount", "type=volume,dst=/gate,volume-nocopy",
                        image, "sleep", "infinity", timeout=180).stdout.decode().strip()
        run("docker", "start", container, timeout=180)

        def docker(*args, **kwargs):
            return run("docker", "exec", "-w", "/gate", "-u", f"{uid}:{gid}",
                       container, *args, **kwargs).stdout.decode()

        run("docker", "exec", container, "chown", f"{uid}:{gid}", "/gate")
        if run_as_user_missing(container, uid):
            run("docker", "exec", container, "useradd", "-M", "-d", "/gate",
                "-u", str(uid), "branch-user")
        peer = run("docker", "port", container, f"{PEER_PORT}/udp").stdout.decode().strip()
        require(peer.startswith("127.0.0.1:"), "guest port should be loopback-only")
        run("docker", "cp", linux_binary, f"{container}:/gate/mount-rs", timeout=180)
        for file in ["cluster.py", "identity.py", "run.py", "faults.py", "cross_host.py"]:
            run("docker", "cp", HERE / file, f"{container}:/gate/{file}")
        yield container, docker, peer
    finally:
        # The daemon can finish creating a container after the CLI times out.
        owned = run("docker", "ps", "-aq", "--no-trunc", "--filter",
                    f"label=mount-rs-test={label}", timeout=180).stdout.decode().splitlines()
        for identifier in owned:
            run("docker", "rm", "-fv", identifier, timeout=180)


def run_as_user_missing(container, uid):
    result = subprocess.run(["docker", "exec", container, "getent", "passwd", str(uid)],
                            capture_output=True, timeout=20)
    require(result.returncode in (0, 2), "cannot check guest account")
    return result.returncode == 2


def send_guest(c, container, docker, digest, crash, lease_seconds=None):
    gateway = c.gateway("west")
    if lease_seconds is not None:
        gateway["branch_workers"][0]["lease_seconds"] = lease_seconds
    catalog = c.identity.catalog({"data": c.definition("main")},
                                 {"client": {"data": "write"}, "reader": {"data": "read"}})
    endpoint = c.endpoint(gateway["listen"], "data", "client")
    mount = dict(version=1, database=True, transport="fuse",
                 driver=dict(kind="remote", mounts=[dict(drive=endpoint.pop("drive"))], **endpoint))
    files = {}
    # Only the leaf keys, pins and workload-specific credentials referenced by
    # the two configurations are needed. Never ship the CA or issuer key.
    def install(value):
        if isinstance(value, dict):
            return {k: install(v) for k, v in value.items()}
        if isinstance(value, list):
            return [install(v) for v in value]
        if isinstance(value, (str, Path)) and str(value).startswith(str(c.identity.root) + "/"):
            file = Path(value)
            if file.is_dir():
                return "/gate/cache"
            require(file.name not in ("issuer.key", "ca.key"), "unexpected signing key")
            files[file.name] = file
            return "/gate/" + file.name
        return value

    bundle = install(dict(gateway=gateway, catalog=catalog, mount=mount, sha256=digest, crash=crash))
    files["bundle.json"] = c.config(bundle)
    for name, file in files.items():
        run("docker", "cp", file, f"{container}:/gate/{name}")
    run("docker", "exec", "-w", "/gate", container, "chown",
        f"{os.geteuid()}:{os.getegid()}", *files)
    print(docker("python3", "-B", "-u", "cross_host.py", "--guest", timeout=600), end="")


def exercise(c, image, linux_binary, crash, lease_seconds=None, max_handoff_seconds=None):
    with linux_container(image, linux_binary) as (container, docker, peer):
        c.peers["west"] = peer
        payload = os.urandom(512 * 1024)
        digest = hashlib.sha256(payload).hexdigest()
        with c.serve("catalog", c.coordinator()):
            with c.serve("east", c.gateway("east")), c.mount("east") as path:
                transaction(path / "ledger", [], 1)
                (path / "probe").write_bytes(payload)
                check_payload(path, digest)
            c.fork("clone")

        with c.serve("catalog", c.coordinator()):
            with c.serve("east", c.gateway("east", "clone")), c.mount("east") as path:
                check_payload(path, digest)
                transaction(path / "ledger", [1], 2)
                handoff_started = time.monotonic()
                send_guest(c, container, docker, digest, crash, lease_seconds)
                transaction(path / "ledger", [1, 2])
            home = c.gateway("east")
            if crash:
                rejected(c, home, "EBUSY")
                with replacement(c, home, node="east") as path:
                    transaction(path / "ledger", [1, 3], 4)
                    handoff_upper_bound = time.monotonic() - handoff_started
            else:
                with c.serve("east", home), c.mount("east") as path:
                    transaction(path / "ledger", [1, 3], 4)
        with c.serve("catalog", c.coordinator()):
            with c.serve("east", c.gateway("east", cached=False)), c.mount("east") as path:
                transaction(path / "ledger", [1, 3, 4])
                check_payload(path, digest)
        if crash:
            if max_handoff_seconds is not None:
                require(handoff_upper_bound < max_handoff_seconds,
                        f"handoff upper bound {handoff_upper_bound:.3f}s exceeded target")
            report(handoff_upper_bound_seconds=handoff_upper_bound)
        report(result="pass", main=[1, 3, 4], clone=[1, 2], cold_reopen=True, crash=crash)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--linux-binary", type=Path, required=True)
    parser.add_argument("--linux-image", required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--crash", action="store_true")
    parser.add_argument("--lease-seconds", type=int)
    parser.add_argument("--max-handoff-seconds", type=float)
    args = parser.parse_args()
    if args.lease_seconds is not None and not 10 <= args.lease_seconds <= 120:
        parser.error("--lease-seconds requires 10..120")
    if args.max_handoff_seconds is not None and not (
            args.crash and math.isfinite(args.max_handoff_seconds) and args.max_handoff_seconds > 0):
        parser.error("--max-handoff-seconds requires --crash and a finite positive deadline")
    if os.geteuid() == 0 or sys.platform != "darwin":
        parser.error("run as an unprivileged macOS user")
    root = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="cross-host-")).resolve()
    report_run(args.binary, root, topology="macOS NFS -> Linux FUSE -> macOS NFS",
               linux_binary_sha256=binary_hash(args.linux_binary), crash=args.crash)
    c = Cluster(args.binary, root, "nfs", deferred=True)
    exercise(c, args.linux_image, args.linux_binary.resolve(strict=True), args.crash,
             args.lease_seconds, args.max_handoff_seconds)


if __name__ == "__main__":
    os.umask(0o077)
    if sys.argv[1:] == ["--guest"]:
        guest()
    else:
        main()
