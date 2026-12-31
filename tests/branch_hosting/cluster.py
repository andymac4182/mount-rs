"""Short-lived, real mount-rs servers for the branch hosting qualification.

Only call this from an unprivileged process. All endpoints are loopback,
credentials and configuration live in a fresh private directory. Never remove
a tree that might still contain a mounted filesystem.
"""
from collections import Counter
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time

from identity import Identity


def address():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{s.getsockname()[1]}"


def run(*args, body=None, ok=True, timeout=60):
    result = subprocess.run(args, input=body, capture_output=True, timeout=timeout)
    if result.returncode != 0 and ok:
        raise RuntimeError(f"{args[1]} failed ({result.returncode}): {result.stderr[-1600:].decode()}")
    if not ok and result.returncode <= 0:
        raise RuntimeError(f"{args[1]} expected rejection, got {result.returncode}")
    return result


class Process:
    def __init__(self, log, *args):
        self.log = log
        self.name = str(args[1])
        self.stopped = False
        self.fenced = False
        with log.open("xb") as output:
            self.child = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=output,
                                          stderr=subprocess.STDOUT, start_new_session=True)

    def output(self):
        return self.log.read_text(errors="replace")

    def ready(self, message, timeout):
        deadline = time.monotonic() + timeout
        while self.child.poll() is None and time.monotonic() < deadline:
            if message in self.output():
                return
            time.sleep(0.05)
        raise RuntimeError(f"{self.name} startup failed, see {self.log}\n{self.output()[-1800:]}")

    def stop(self, crash=False):
        if self.stopped:
            return
        if self.child.poll() is None:
            self.child.send_signal(signal.SIGKILL if crash else signal.SIGINT)
        try:
            status = self.child.wait(timeout=60)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait(timeout=5)
            raise
        self.stopped = True
        if self.fenced and status == 1:
            return
        if status != (-signal.SIGKILL if crash else 0):
            raise RuntimeError(f"{self.name} exited {status}, see {self.log}\n{self.output()[-1800:]}")

    def stats(self):
        return [json.loads(line.split(" ", 1)[1]) for line in self.output().splitlines()
                if line.startswith("blob_cache ")]

    def disk_integrity_failures(self):
        records = [json.loads(line.split(" ", 1)[1]) for line in self.output().splitlines()
                   if line.startswith("blob_cache_disk ")]
        if len(records) != 1:
            raise RuntimeError(f"expected one disk integrity summary, see {self.log}")
        return records[0]["integrity_failures"]

    def activity(self):
        return [json.loads(line.split(" ", 1)[1]) for line in self.output().splitlines()
                if line.startswith("branch_worker ")]

    def events(self, event):
        with self.log.open(errors="replace") as log:
            for line in log:
                if line.startswith("{") and line.endswith("\n"):
                    entry = json.loads(line)
                    if entry.get("event") == event:
                        yield entry

    def operations(self):
        return Counter(e["operation"] for e in self.events("remote_access") if e["outcome"] == "ok")


class Cluster:
    partition = "hosting"

    def __init__(self, binary, root, transport="nfs", block_bytes=16384,
                 packed=False, deferred=False, buffered=False, storage_dir=None, workspace=False,
                 client_cache=None, client_writeback=False):
        self.binary = Path(binary).resolve(strict=True)
        self.root = Path(root).resolve(strict=True)
        self.transport = transport
        self.deferred = deferred
        self.buffered = buffered
        self.workspace = workspace
        self.client_cache = client_cache
        self.client_writeback = client_writeback
        self.repo = (storage_dir or self.root) / "repository"
        self.repo_args = ["--repo", self.repo]
        self.backing = {"kind": "sqlite"}
        if packed:
            store = str(self.root / "packs")
            self.backing = {"kind": "packed", "path": store}
            self.repo_args += ["--packed-dir", store]
        self.identity = Identity(self.root / "identity")
        self.serial = 0
        self.nodes = {}
        self.peers = {node: address() for node in ("east", "west")}
        self.branch("init", "--block-bytes", str(block_bytes))
        state = self.branch("status", "main")
        self.repository = state["repository_id"]
        self.authority = state["authority"]
        self.heads = {"main": state["head"]}

    def branch(self, *args):
        return json.loads(run(self.binary, "branch", *self.repo_args, *args).stdout)

    def path(self, suffix):
        self.serial += 1
        return self.root / f"{self.serial:03d}-{suffix}"

    def config(self, obj):
        file = self.path("config.json")
        file.write_text(json.dumps(obj, default=str))
        return file

    def command(self, cmd, config, **kwargs):
        return run(self.binary, cmd, "--config", self.config(config), **kwargs)

    def reject(self, cmd, config):
        process = Process(self.path(f"reject-{cmd}.log"), self.binary, cmd, "--config", self.config(config))
        try:
            status = process.child.wait(timeout=15)
            if status <= 0 or "remote listening at " in process.output() or "mounted /" in process.output():
                raise RuntimeError(f"expected {cmd} rejection, see {process.log}")
            return process.output()
        finally:
            if process.child.poll() is None:
                # Keep a rejection timeout visible even when an interrupted
                # service has not finished installing its signal handler.
                process.stop(crash=True)

    def endpoint(self, addr, drive, subject):
        return dict(endpoint=addr, server_name="localhost", partition=self.partition,
                    credentials=self.identity.credentials(subject), ca_certificate=self.identity.ca,
                    drive=drive)

    def control(self, action, subject="admin", ok=True, **fields):
        source = self.endpoint(self.nodes["catalog"], "admin", subject)
        result = self.command("branch-remote", dict(version=1, source=source),
                              body=json.dumps(dict(action=action, **fields)).encode(), ok=ok)
        if ok:
            return json.loads(result.stdout)
        return result.stderr.decode()

    def fork(self, name):
        self.control("fork", control="admin", source="main", name=name)
        self.heads[name] = self.branch("status", name)["head"]

    def definition(self, name, kind="branch"):
        return dict(kind=kind, repository=self.repository, name=name, id=self.heads[name]["id"])

    def service(self, node, drivers, grants, **fields):
        catalog = self.path(f"{node}.sqlite3")
        doc = self.identity.catalog(drivers, grants)
        self.command("catalog-apply", dict(version=1, catalog=catalog, document=self.config(doc),
                                            expected_revision=0))
        return dict(version=1, catalog=catalog, listen=address(), **self.identity.server(node),
                    pinned_jwks={self.identity.issuer: self.identity.jwks}, **fields)

    def coordinator(self, local=False, journal=False):
        drivers = {"admin": dict(kind="branch_control", repository=self.repository)}
        grants = {"admin": {"admin": "write"}}
        for name in self.heads:
            drivers[name] = self.definition(name)
            grants["admin"][name] = "write"
            worker = f"worker-{name}"
            drivers[worker] = self.definition(name, "branch_worker")
            grants[worker] = {worker: "write"}
        writers = {}
        if local:
            grants["client"] = {"main": "write"}
            writers["main"] = dict(deferred=self.deferred)
            if journal:
                writers["main"]["journal"] = str(self.root / "journal")
        repository = dict(partition=self.partition, repository=self.repository, path=self.repo,
                          backing=self.backing, writers=writers)
        return self.service("catalog", drivers, grants, branch_repositories=[repository])

    def gateway(self, node, name="main", cached=True):
        source = self.endpoint(self.nodes["catalog"], f"worker-{name}", f"worker-{name}")
        worker = dict(partition=self.partition, drive="data", authority=self.authority,
                      source=source, deferred=self.deferred)
        if self.buffered:
            worker["writeback"] = dict(max_dirty_bytes=16 * 1024 * 1024,
                                       upload_concurrency=2, coalesce_ms=1)
        if self.workspace:
            worker["workspace"] = True
        config = self.service(node, {"data": self.definition(name)},
                              {"client": {"data": "write"}, "reader": {"data": "read"}},
                              branch_workers=[worker])
        if cached:
            config["cache"] = self.identity.cache(node, self.peers)
        return config

    @contextmanager
    def launch(self, cmd, config, marker, timeout=60):
        process = Process(self.path(f"{cmd}.log"), self.binary, cmd, "--config", self.config(config))
        ready = False
        try:
            process.ready(marker, timeout)
            ready = True
            yield process
        finally:
            if ready or process.child.poll() is None:
                process.stop()

    @contextmanager
    def serve(self, node, config):
        with self.launch("serve-remote", config, "remote listening at ") as server:
            self.nodes[node] = config["listen"]
            try:
                yield server
            finally:
                del self.nodes[node]

    def mount_config(self, node, subject="client"):
        endpoint = self.endpoint(self.nodes[node], "main" if node == "catalog" else "data", subject)
        path = self.path("mnt")
        path.mkdir(mode=0o700)
        target = dict(mountpoint=str(path), drive=endpoint.pop("drive"))
        config = dict(version=1, database=not self.workspace, transport=self.transport,
                      driver=dict(kind="remote", **endpoint, mounts=[target]))
        if self.workspace:
            config["workspace"] = True
            if self.client_cache is not None:
                config["client_cache"] = self.client_cache
            if self.client_writeback:
                config["client_writeback"] = True
        return path, config

    @contextmanager
    def mount(self, node, *, fenced=False):
        path, config = self.mount_config(node)
        with self.launch("mount-remote", config, f"mounted {path}") as client:
            client.fenced = fenced
            if not os.path.ismount(path):
                raise RuntimeError(f"client did not mount {path}")
            yield path
            if client.child.poll() is not None:
                raise RuntimeError("client exited while mounted")
        if os.path.ismount(path):
            raise RuntimeError(f"filesystem still mounted at {path}")
        if fenced and "database session release unconfirmed" not in client.output():
            raise RuntimeError("fenced mount reported a successful drain")
