"""Measure verified PUT/GET/DELETE cycles against a temporary local serve-http."""

import argparse
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, closing
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import re
import secrets
import selectors
import shutil
import signal
import socket
import sqlite3
from statistics import median
import subprocess
import sys
import tempfile
import time


CRASH_LEASE_MS = 30000


def config(options):
    drives = []
    for i in range(options.clients):
        storage = {
            "metadata": {"kind": "sqlite", "path": f"./meta-{i}.db"},
            "blocks": {"kind": "sqlite", "path": f"./blocks-{i}.db"},
            "chunk_size_bytes": options.chunk_size,
            "owner": f"load-{i}",
        }
        if getattr(options, "local_journal", False):
            del storage["metadata"], storage["blocks"]
            storage["local_journal"] = {"directory": f"./volume-{i}"}
            if getattr(options, "paired_checkpoints", False):
                storage["local_journal"]["paired_checkpoints"] = True
            if getattr(options, "reuse_after_bytes", None) is not None:
                storage["local_journal"]["reuse_after_bytes"] = options.reuse_after_bytes
            if getattr(options, "journal_max_bytes", None) is not None:
                storage["local_journal"]["block_max_bytes"] = options.journal_max_bytes
        if options.crash:
            storage["lease_ttl_ms"] = CRASH_LEASE_MS
        if options.block_cache:
            storage["block_cache"] = options.block_cache.copy()
        driver = {"kind": "splitstore", "storage": storage}
        if options.snapshot:
            driver = {"kind": "sqlite", "database": f"./snapshot-{i}.db",
                      "uid": os.getuid(), "gid": os.getgid()}
        drives.append({
            "id": f"d{i}",
            "token": {"env": f"LOAD_TOKEN_{i}"},
            "driver": driver,
        })
    http = {
        "host": "127.0.0.1", "port": 0, "drives": drives,
        "max_connections": max(1024, options.clients + options.hot_writers + 24),
        "request_timeout_ms": 30000, "drain_timeout_ms": 30000,
    }
    if options.wal:
        http["sqlite_wal"] = True
        if getattr(options, "hot_block_page_bytes", None) is not None:
            drives[0]["sqlite_block_page_bytes"] = options.hot_block_page_bytes
    if options.require_distinct_tokens:
        http["require_distinct_tokens"] = True
    if getattr(options, "require_distinct_sqlite_files", False):
        http["require_distinct_sqlite_files"] = True
    if options.workers:
        http["sqlite_workers"] = options.workers
    if getattr(options, "sqlite_open_parallelism", None) is not None:
        http["sqlite_open_parallelism"] = options.sqlite_open_parallelism
    if options.read_chunk_bytes:
        http["read_chunk_bytes"] = options.read_chunk_bytes
    if options.crash:
        http.update(max_request_bytes=16384, max_buffered_upload_bytes=32 * 1024 * 1024)
    if getattr(options, "block_cache_idle_seconds", None) is not None:
        http["block_cache_idle_seconds"] = options.block_cache_idle_seconds
    return {"version": 1, "http": http}


def write_config(options, path, client_env):
    spec = config(options)
    if options.token_files:
        for drive in spec["http"]["drives"]:
            token = client_env[drive["token"]["env"]]
            secret = path.with_name(f"{drive['id']}.token")
            fd = os.open(secret, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w") as f:
                print(token, file=f)
            drive["token"] = {"file": secret.name}
    path.write_text(json.dumps(spec))


def server_resources(pid):
    rss = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True)
    if sys.platform == "darwin":
        rows = subprocess.check_output(["ps", "-M", "-p", str(pid)], text=True)
        threads = len(rows.splitlines()) - 1
    else:
        threads = int(subprocess.check_output(["ps", "-o", "nlwp=", "-p", str(pid)]))
    return {"rss_kib": int(rss), "threads": threads}


def count_descriptors(pid):
    if sys.platform == "linux":
        return len(os.listdir(f"/proc/{pid}/fd"))
    # Ignore cwd and memory-mapped libraries. Do not request names.
    fields = subprocess.check_output(["lsof", "-nP", "-p", str(pid), "-Ff"],
                                     text=True, timeout=15)
    return sum(line.startswith("f") and line[1:].isdigit() for line in fields.splitlines())


def drive_workload(options, command, env, pid):
    def invoke():
        output = subprocess.check_output(command, env=env, text=True, timeout=options.timeout)
        return json.loads(output)

    if not options.sample_resources:
        return invoke()
    # Sampling includes setup and verification and can perturb timings.
    # Keep it out of ordinary comparison runs.
    samples = []
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=1) as pool:
        client = pool.submit(invoke)
        while not wait([client], timeout=1).done:
            sample = server_resources(pid)
            sample.update(elapsed_s=time.monotonic() - started, descriptors=count_descriptors(pid))
            samples.append(sample)
        result = client.result()
    result["resource_samples"] = samples
    return result


def storage_sizes(root):
    # Logical lengths while the server still holds the databases open.
    return {kind: sum(p.stat().st_size for p in root.glob(pattern))
            for kind, pattern in [("db_bytes", "*.db"), ("wal_bytes", "*.db-wal")]}


def journal_sizes(root, clients):
    totals = {"block_file_bytes": 0, "metadata_log_bytes": 0, "largest_pack_bytes": 0,
              "paired_drives": 0}
    for i in range(clients):
        volume = root / f"volume-{i}"
        pack = (volume / "blocks.pack").stat().st_size
        totals["block_file_bytes"] += pack
        totals["largest_pack_bytes"] = max(totals["largest_pack_bytes"], pack)
        # An ordinary log can also be 56 KiB. Count the actual format
        # after timing so a fallback on just one drive is visible.
        with (volume / "metadata.log").open("rb") as log:
            totals["metadata_log_bytes"] += os.fstat(log.fileno()).st_size
            magic = log.read(8)
            if magic == b"MRPAIR01":
                totals["paired_drives"] += 1
            elif magic != b"MRMETA01":
                raise RuntimeError(f"unrecognized journal format on drive {i}")
    return totals


def paired_authority(log, identity):
    """Audit both fixed regions without loading file data from the server."""
    data = log.read(56 * 1024 + 1)
    if len(data) != 56 * 1024:
        raise RuntimeError("invalid paired journal length")
    records = []
    for index in range(8):
        start = (index // 4 * 28 + (0, 16, 20, 24)[index % 4]) * 1024
        limit = 16384 if index % 4 == 0 else 4096
        slot = data[start:start + limit]
        sequence = int.from_bytes(slot[24:32], "little")
        size = int.from_bytes(slot[32:36], "little")
        if (slot[:8] != b"MRPAIR01" or slot[8:24] != identity or sequence % 8 != index
                or (size ^ int.from_bytes(slot[36:40], "little")) != 0xffffffff
                or not 0 < size <= limit - 72):
            raise RuntimeError("invalid journal slot header")
        length = ((size + 72 + 4095) // 4096) * 4096
        if hashlib.sha256(slot[:length - 32]).digest() != slot[length - 32:length]:
            raise RuntimeError("invalid journal slot checksum")
        auth, record = json.loads(slot[40:40 + size])
        if sequence >= 2**63:
            if (sequence != 2**63 + index or record != {"Base": None}
                    or auth != {"revision": 0, "fence": 0, "holder": None}):
                raise RuntimeError("invalid unused journal slot")
            continue
        if index % 4 == 0:
            if not isinstance(record, dict) or set(record) != {"Base"}:
                raise RuntimeError("missing journal checkpoint")
        elif record != "Lease" and not (isinstance(record, dict) and set(record) == {"Publish"}):
            raise RuntimeError("invalid journal delta")
        records.append((sequence, auth))
    records.sort(key=lambda item: item[0])
    if len(records) < 2 or len(records) != min(8, records[-1][0] + 1):
        raise RuntimeError("incomplete journal pair")
    for previous, current in zip(records, records[1:]):
        if current[0] != previous[0] + 1 or current[1]["revision"] - previous[1]["revision"] not in (0, 1):
            raise RuntimeError("inconsistent journal checkpoint sequence")
    return records[-1][1]


def journal_authority(volume):
    """Read a quiescent log independently of the server and validate all frames."""
    with (volume / "blocks.pack").open("rb") as pack:
        page = pack.read(4096)
    if (len(page) != 4096 or page[:8] != b"MRPACK01" or any(page[56:])
            or hashlib.sha256(page[:24]).digest() != page[24:56]):
        raise RuntimeError("invalid journal block header")
    identity = page[8:24]
    last = None
    with (volume / "metadata.log").open("rb") as log:
        magic = log.read(8)
        log.seek(0)
        if magic == b"MRPAIR01":
            return identity, paired_authority(log, identity)
        offset = 0
        while header := log.read(40):
            size = int.from_bytes(header[32:36], "little")
            if (len(header) != 40 or header[:8] != b"MRMETA01" or header[8:24] != identity
                    or int.from_bytes(header[24:32], "little") != offset
                    or (size ^ int.from_bytes(header[36:40], "little")) != 0xffffffff
                    or not 0 < size <= 128 * 1024 * 1024 - 72):
                raise RuntimeError("invalid journal metadata header")
            frame = ((size + 72 + 4095) // 4096) * 4096
            data = header + log.read(frame - 40)
            if len(data) != frame or hashlib.sha256(data[:-32]).digest() != data[-32:]:
                raise RuntimeError("invalid journal metadata checksum")
            last, _ = json.loads(data[40:40 + size])
            offset += frame
    if not last:
        raise RuntimeError("missing journal namespace")
    return identity, last


def check_journals(root, clients, expected_fence=2):
    volumes = set()
    revisions = []
    for i in range(clients):
        path = root / f"volume-{i}"
        identity, auth = journal_authority(path)
        if (identity in volumes or auth["holder"] is not None or auth["fence"] != expected_fence
                or auth["revision"] <= 0):
            raise RuntimeError("expected private journal and a released writer lease at the expected fence")
        volumes.add(identity)
        revisions.append(auth["revision"])
    return dict(drives=len(volumes), min_revision=min(revisions), max_revision=max(revisions),
                **journal_sizes(root, clients))


def storage_audit(root, options, result):
    # Post-restart readback has already verified the marker, all surviving
    # generations and the missing slot on every drive. The warm-up includes
    # one extra PUT/GET/DELETE cycle before timing starts.
    provider, table, column = (("snapshot", "mount_rs_state", "snapshot") if options.snapshot
                               else ("blocks", "mount_rs_blocks", "bytes"))
    rows = stored = 0
    for i in range(options.clients):
        uri = (root / f"{provider}-{i}.db").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            count, size = db.execute(
                f"SELECT count(*), coalesce(sum(length({column})),0) FROM {table}"
            ).fetchone()
        rows += count
        stored += size
    per_generation = sum(options.sizes[i % len(options.sizes)] for i in range(options.clients))
    hot_generation = options.hot_writers * result.get("hot_drive", {}).get("size", 0)
    return {
        ("snapshots" if options.snapshot else "blocks"): rows,
        ("snapshot_bytes" if options.snapshot else "block_payload_bytes"): stored,
        "live_file_bytes": options.files * per_generation + hot_generation,
        "written_file_bytes": ((options.files + options.cycles + 1) * per_generation
                               + options.cycles * hot_generation),
        **storage_sizes(root),
    }


def fingerprint_sources(root, journal):
    signatures = {}
    for path in root.glob("volume-*/*" if journal else "*.db*"):
        digest = hashlib.sha256()
        with path.open("rb") as f:
            while chunk := f.read(1024 * 1024):
                digest.update(chunk)
        signatures[str(path.relative_to(root))] = digest.digest()
    return signatures


def verify_journal_copy(args, root, env):
    """Check one stopped import or compaction per drive, then verify by HTTP."""
    converted = root / "converted"
    converted.mkdir(mode=0o700)
    before = fingerprint_sources(root, args.local_journal)

    def copy(i):
        output = converted / f"copy-{i}"
        if args.local_journal:
            directory = root / f"volume-{i}"
            command = ["--compact-journal", directory]
        else:
            command = ["--to-journal", root / f"meta-{i}.db", root / f"blocks-{i}.db"]
        report = json.loads(subprocess.check_output(
            [args.check_journal_copy, *command, output], timeout=args.timeout))
        target = converted / f"volume-{i}"
        (output / "drive").rename(target)
        identity, auth = journal_authority(target)
        if (identity.hex() != report["volume_id"]
                or auth["revision"] != report["revision"] or auth["holder"] is not None
                or auth["fence"] != report["fence"] or auth["fence"] != 2):
            raise RuntimeError("cold copy identity or authority check failed")
        if args.local_journal:
            prior, original = journal_authority(directory)
            if prior == identity or original != auth:
                raise RuntimeError("compaction reused a volume ID or changed authority")
        return report

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=4) as pool:
        reports = list(pool.map(copy, range(args.clients)))
    elapsed = time.monotonic() - started
    sizes = journal_sizes(converted, args.clients)
    copied = argparse.Namespace(**{**vars(args), "local_journal": True, "wal": False,
                                   "existing_wal": False, "sqlite_open_parallelism": None,
                                   "workers": None, "hot_block_page_bytes": None})
    path = converted / "http.json"
    write_config(copied, path, env)
    spec = json.loads(path.read_bytes())
    for drive, report in zip(spec["http"]["drives"], reports, strict=True):
        drive["driver"]["storage"]["local_journal"]["expected_volume_id"] = report["volume_id"]
    path.write_text(json.dumps(spec))
    checked = run(copied, path, env, verify=True)
    audit = check_journals(converted, args.clients, expected_fence=3)
    if (checked["reopened"] != args.clients or checked["writers_verified"] != args.hot_writers
            or sizes["block_file_bytes"] != audit["block_file_bytes"]
            or fingerprint_sources(root, args.local_journal) != before):
        raise RuntimeError("cold copy changed source files, wrote blocks or skipped a drive")
    return dict(seconds=elapsed, reopened=checked["reopened"], verified=checked["writers_verified"],
                denials=checked["cross_drive_denials"], **sizes,
                blocks=sum(r["blocks"] for r in reports),
                payload_bytes=sum(r["payload_bytes"] for r in reports))


def verify_compact_copy(args, config_path, env):
    """Copy only this trial's stopped, disposable stores. Reopen with the original tokens."""
    root = config_path.parent
    spec = json.loads(config_path.read_bytes())

    def copy(drive):
        target = root / f"copy-{drive['id']}"
        storage = drive["driver"]["storage"]
        command = [args.check_compact_copy, root / storage["metadata"]["path"],
                   root / storage["blocks"]["path"], target]
        report = json.loads(subprocess.check_output(command, timeout=args.timeout))
        for key, name in [("metadata", "meta.db"), ("blocks", "blocks.db")]:
            storage[key]["path"] = f"./{target.name}/drive/{name}"
        if report["copy_bytes"] != storage_sizes(target / "drive")["db_bytes"]:
            raise RuntimeError(f"incorrect copied size for {drive['id']}")
        return report

    before = fingerprint_sources(root, False)
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=4) as pool:
        reports = list(pool.map(copy, spec["http"]["drives"]))
    elapsed = time.monotonic() - started
    check_path = root / "copied.json"
    check_path.write_text(json.dumps(spec))
    checked = run(args, check_path, env, verify=True)
    if checked["reopened"] != args.clients or checked["writers_verified"] != args.hot_writers:
        raise RuntimeError("did not verify every copied drive and writer")
    if fingerprint_sources(root, False) != before:
        raise RuntimeError("original databases changed during copy or readback")
    totals = {key: sum(r[key] for r in reports)
              for key in ("blocks", "payload_bytes", "source_bytes", "copy_bytes")}
    return dict(**totals, seconds=elapsed, reopened=checked["reopened"])


def lease_state(root, clients, local_journal=False):
    # Use an independent reader before and after the sampled workload.
    # Only the disposable split-store databases have writer leases.
    leases = []
    for i in range(clients):
        if local_journal:
            _, auth = journal_authority(root / f"volume-{i}")
            owner, expires = auth["holder"]
            fence = auth["fence"]
        else:
            uri = (root / f"meta-{i}.db").as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True)) as database:
                owner, fence, expires = database.execute(
                    "SELECT owner, fence, expires FROM mount_rs_metadata WHERE id=1"
                ).fetchone()
        if owner != f"load-{i}" or expires <= time.time() * 1000:
            raise RuntimeError(f"unexpected or expired lease on drive {i}")
        leases.append((fence, expires))
    return leases


def check_ready(port):
    connection = http.client.HTTPConnection("127.0.0.1", int(port), timeout=30)
    try:
        connection.request("GET", "/readyz")
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"server unhealthy: {response.status} {response.read()[:256]!r}")
        response.read()
    finally:
        connection.close()


def interrupt_upload(proc, port, root, token, local_journal=False):
    # Prove some streamed data reached the block store before stopping
    # the process. The previously acknowledged marker must still reopen.
    with ExitStack() as stack:
        if local_journal:
            def count():
                # A partial upload can overwrite free pages without
                # extending the pack. The drive is otherwise idle.
                with (root / "volume-0" / "blocks.pack").open("rb") as pack:
                    return hashlib.file_digest(pack, "sha256").digest()
        else:
            uri = (root / "blocks-0.db").as_uri() + "?mode=ro"
            db = stack.enter_context(closing(sqlite3.connect(uri, uri=True)))

            def count():
                return db.execute("SELECT COUNT(*) FROM mount_rs_blocks").fetchone()[0]

        before = count()
        with socket.create_connection(("127.0.0.1", int(port)), timeout=10) as sock:
            sock.sendall((
                "PUT /v1/drives/d0/fs/marker HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                f"Authorization: Bearer {token}\r\nContent-Length: 131072\r\n\r\n"
            ).encode() + os.urandom(65536))
            deadline = time.monotonic() + 10
            while count() == before:
                if time.monotonic() >= deadline:
                    raise RuntimeError("incomplete upload did not persist a block")
                time.sleep(0.01)
            proc.kill()
            proc.wait(timeout=30)


class CrashBurst:
    """Track writes with and without a complete acknowledgement across a crash."""

    def __init__(self, clients, env, *, stage_bodies=False):
        self.stage_bodies = stage_bodies
        self.writes = [(f"/v1/drives/d{i}/fs/in-flight", os.urandom(4096),
                        {"Authorization": "Bearer " + env[f"LOAD_TOKEN_{i}"]})
                       for i in range(clients)]
        self.acknowledged = set()

    def interrupt(self, proc, port):
        # Open the sockets before issuing any writes. Collect complete replies
        # even after SIGKILL, since the kernel may already have sent them.
        with ExitStack() as stack, selectors.DefaultSelector() as ready:
            connections = [stack.enter_context(closing(
                http.client.HTTPConnection("127.0.0.1", int(port), timeout=30)
            )) for _ in self.writes]
            with ThreadPoolExecutor(max_workers=32) as pool:
                list(pool.map(lambda conn: conn.connect(), connections))
            for i, (path, body, headers) in enumerate(self.writes):
                if self.stage_bodies:
                    # On fast local journals a client that sends the entire
                    # batch serially may finish the first requests before the
                    # last ones even start. Hold back a byte from every body
                    # so that the writes become eligible together.
                    headers = {**headers, "Content-Length": str(len(body))}
                    connections[i].request("PUT", path, body[:-1], headers)
                else:
                    connections[i].request("PUT", path, body, headers)
                ready.register(connections[i].sock, selectors.EVENT_READ, i)
            if self.stage_bodies:
                for i, (_, body, _) in enumerate(self.writes):
                    connections[i].send(body[-1:])
            killed = False
            while ready.get_map():
                responses = ready.select(timeout=30)
                if not responses:
                    raise RuntimeError("timed out waiting for concurrent PUTs")
                for key, _ in responses:
                    ready.unregister(key.fileobj)
                    i = key.data
                    try:
                        response = connections[i].getresponse()
                        body = response.read()
                    except (ConnectionError, http.client.IncompleteRead):
                        if not killed:
                            raise
                        continue
                    if response.status != 200 or json.loads(body)["bytes"] != len(self.writes[i][1]):
                        raise RuntimeError(f"invalid PUT acknowledgement on drive {i}")
                    self.acknowledged.add(i)
                    if len(self.acknowledged) == max(1, len(self.writes) // 4):
                        proc.kill()
                        killed = True
            proc.wait(timeout=30)
            if len(self.acknowledged) == len(self.writes):
                raise RuntimeError("all replies arrived before the crash, try more clients")

    def verify(self, port):
        def read(i):
            path, expected, headers = self.writes[i]
            with closing(http.client.HTTPConnection("127.0.0.1", int(port), timeout=30)) as conn:
                conn.request("GET", path, headers=headers)
                response = conn.getresponse()
                body = response.read()
                if response.status == 404 and i not in self.acknowledged:
                    return "uncertain_absent"
                if response.status != 200 or body != expected:
                    raise RuntimeError(f"invalid data after crash on drive {i}")
                return "acknowledged_and_verified" if i in self.acknowledged else "uncertain_present"

        with ThreadPoolExecutor(max_workers=24) as pool:
            results = list(pool.map(read, range(len(self.writes))))
        return {k: results.count(k) for k in
                ("acknowledged_and_verified", "uncertain_present", "uncertain_absent")}


def check_databases(root, clients):
    files = list(root.glob("*.db"))
    if len(files) != clients * 2:
        raise RuntimeError(f"expected {clients * 2} database files, found {len(files)}")
    for path in files:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise RuntimeError(f"{path.name} failed SQLite quick_check")
    return len(files)


def listener_events(log):
    # Preserve the event names even if millions of records roll past
    # after an admission failure. An accept error need not indicate a
    # full connection limit.
    tail = ""
    events = set()
    while chunk := log.read(65536):
        messages = tail + chunk
        for name in ("http_connection_limit", "http_accept_failed"):
            if name in messages:
                events.add(name)
        tail = messages[-4000:]
    return sorted(events), tail


def server_environment(options, client_env):
    # With token files the generated client credentials stay out of
    # the server environment. The load generator keeps its own runtime.
    env = None if options.token_files else client_env
    if options.runtime_workers is not None:
        env = dict(os.environ if env is None else env)
        env["TOKIO_WORKER_THREADS"] = str(options.runtime_workers)
    return env


def check_allocation_window(report, duration):
    """Check that size buckets, byte deltas and the sampled peak agree."""
    if not isinstance(report, dict):
        raise RuntimeError("missing allocation report")
    expected = [n for power in range(4, 21) for n in (2**power - 1, 2**power)] + [None]
    sizes = report.get("sizes")
    if (not isinstance(sizes, list) or not all(isinstance(row, dict) and
            (row.get("max_bytes") is None or type(row.get("max_bytes")) is int) for row in sizes)
            or [row.get("max_bytes", -1) for row in sizes] != expected):
        raise RuntimeError("incorrect allocation size buckets")
    keys = ("calls", "zeroed", "reallocations", "requested_bytes", "released_bytes",
            "initial_live_bytes", "final_live_bytes")
    for row in [report, *sizes]:
        if (not all(type(row.get(k)) is int for k in keys)
                or min(row[k] for k in keys[:5]) < 0
                or row["calls"] < row["zeroed"] + row["reallocations"]
                or row["final_live_bytes"] - row["initial_live_bytes"]
                != row["requested_bytes"] - row["released_bytes"]):
            raise RuntimeError("inconsistent allocation counters")
    minimum = 1
    for row in sizes:
        calls, upper = row["calls"], row["max_bytes"]
        amount = row["requested_bytes"]
        if (amount < minimum * calls or (not calls and amount)
                or (upper is not None and amount > upper * calls)):
            raise RuntimeError("byte total outside allocation bucket")
        if upper is not None:
            minimum = upper + 1
    if (not all(report[k] == sum(row[k] for row in sizes) for k in keys)
            or type(report.get("samples")) is not int or report["samples"] < 2
            or type(report.get("peak_elapsed_us")) is not int
            or type(report.get("observed_us")) is not int
            or not 0 <= report["peak_elapsed_us"] <= report["observed_us"]
            or report["observed_us"] < int(duration * 1_000_000)
            or type(report.get("peak_live_bytes")) is not int
            or any(type(row.get("live_at_peak_bytes")) is not int for row in sizes)
            or report["peak_live_bytes"] != sum(row["live_at_peak_bytes"] for row in sizes)
            or report["peak_live_bytes"] < max(report["initial_live_bytes"], report["final_live_bytes"])):
        raise RuntimeError("inconsistent allocation totals")


def check_allocations(result, writes):
    report = result.get("server_allocations")
    # Clients and writers start together. Both must finish before the final sample.
    duration = max(result["seconds"], result.get("hot_drive", {}).get("seconds", 0))
    check_allocation_window(report, duration)
    if not report["calls"]:
        raise RuntimeError("empty server allocation counters")
    # Counters cover the whole server, including extra writers if requested.
    report["operations"] = result["operations"] + writes
    report["calls_per_op"] = report["calls"] / report["operations"]
    report["bytes_per_op"] = report["requested_bytes"] / report["operations"]


def idle_allocations(gate, seconds, pid):
    """A separate sample after the load client exits. No work is added to the timed mix."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as control:
        control.settimeout(15)
        control.connect(str(gate))
        control.sendall(b"S")
        if control.recv(1) != b"G":
            raise RuntimeError("could not start idle allocation measurement")
        time.sleep(seconds)
        control.sendall(b"F")
        with control.makefile("rb") as stream:
            report = json.load(stream)
    check_allocation_window(report, seconds)
    return {"seconds": seconds, **server_resources(pid), **report}


def run(options, path, env, verify=False, burst=None):
    local_journal = getattr(options, "local_journal", False)
    started = time.monotonic()
    expected_exit = 0
    with tempfile.TemporaryFile("w+") as log, ExitStack() as resources:
        server_env = server_environment(options, env)
        gate = None
        if getattr(options, "profile_allocations", False) and not verify:
            # Keep the socket path short even on hosts with a long TMPDIR.
            private = resources.enter_context(tempfile.TemporaryDirectory(prefix="mrs-", dir="/tmp"))
            gate = Path(private) / "counts.sock"
            server_env = dict(os.environ if server_env is None else server_env,
                              MOUNT_RS_BENCH_ALLOCATIONS=str(gate))
        proc = subprocess.Popen([options.binary, "serve-http", "--config", str(path)],
                                stdout=subprocess.PIPE, stderr=log, text=True,
                                env=server_env)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                if not selector.select(timeout=180):
                    raise RuntimeError("server startup timed out")
                line = proc.stdout.readline()
            match = re.search(r"http://127\.0\.0\.1:(\d+)", line)
            if not match:
                raise RuntimeError(f"server failed to start: {line!r}")
            startup = time.monotonic() - started
            print(f"Ready in {startup:.2f}s with {options.clients} drives", file=sys.stderr)
            check_ready(match[1])
            command = [options.client, match[1], str(options.clients), str(options.cycles),
                       ",".join(map(str, options.sizes)), str(options.files)]
            if options.hot_writers:
                command.extend(["--hot-writers", str(options.hot_writers)])
            if options.setup is not None:
                command.extend(["--setup", str(options.setup)])
            if options.range_bytes and not verify:
                command.extend(["--range-bytes", str(options.range_bytes)])
            if options.reads_per_cycle > 1 and not verify:
                command.extend(["--reads-per-cycle", str(options.reads_per_cycle)])
            if options.active_seconds and not verify:
                command.extend(["--active-seconds", str(options.active_seconds)])
            if gate:
                if not gate.is_socket():
                    raise RuntimeError("--profile-allocations needs --binary pointing to http_allocations")
                command.extend(["--allocation-socket", str(gate)])
            if options.all_pairs:
                command.append("--all-pairs")
            if verify:
                command.append("--verify")
            if options.fresh_checks:
                command.append("--fresh-checks")
            observe_leases = options.sample_resources and not (options.snapshot or verify)
            if observe_leases:
                initial = lease_state(path.parent, options.clients, local_journal)
            result = drive_workload(options, command, env, proc.pid)
            if gate:
                check_allocations(result, options.hot_writers * options.cycles)
            check_denials(options.clients, result, options.all_pairs)
            if not options.client_times:
                result.pop("client_elapsed_us", None)
            if verify and burst is not None:
                result.update(burst.verify(match[1]))
            check_ready(match[1])
            if observe_leases:
                final = lease_state(path.parent, options.clients, local_journal)
                renewed = 0
                for i, ((fence, expires), (updated, later)) in enumerate(zip(initial, final)):
                    if fence != updated or later < expires:
                        raise RuntimeError(f"writer changed or lease regressed on drive {i}")
                    renewed += later > expires
                result["renewed_leases"] = renewed
            result.update(startup_s=startup, **server_resources(proc.pid), **storage_sizes(path.parent))
            if gate and options.profile_idle_seconds:
                result["idle_allocations"] = idle_allocations(gate, options.profile_idle_seconds, proc.pid)
            if local_journal:
                result.update(journal_sizes(path.parent, options.clients))
            if options.crash and not verify:
                if burst is None:
                    interrupt_upload(proc, match[1], path.parent, env["LOAD_TOKEN_0"], local_journal)
                else:
                    burst.interrupt(proc, match[1])
                expected_exit = -signal.SIGKILL
        finally:
            stopping = time.monotonic()
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            stopped = time.monotonic()
            # Large runs can emit millions of records. Scan for admission
            # failures without allocating the entire log or counting the
            # time spent reading it as part of server shutdown.
            log.seek(0)
            events, tail = listener_events(log)
            if proc.returncode != expected_exit or events:
                print(tail, file=sys.stderr)
                if events:
                    raise RuntimeError(f"listener reported {', '.join(events)}")
                raise RuntimeError(f"server exited {proc.returncode}")
        if expected_exit == 0:
            result["shutdown_s"] = stopped - stopping
    return result


def expected_counts(args):
    cycles = args.clients * args.cycles
    return {"put": cycles, "get": cycles * args.reads_per_cycle, "delete": cycles}


def verify_window(args, window):
    counts = window["client_ops"]
    total = window["put"] + window["get"] + window["delete"]
    if (window["seconds"] != args.active_seconds or len(counts) != args.clients
            or any(type(n) is not int or n < 0 for n in counts)
            or any(not 0 <= window[verb] <= limit
                   for verb, limit in expected_counts(args).items())
            or total != window["operations"] or sum(counts) != total
            or window["iops"] != total / args.active_seconds):
        raise RuntimeError("inconsistent active window counts")
    if max(counts) >= args.cycles * (2 + args.reads_per_cycle):
        raise RuntimeError("a client finished during the active window, increase --cycles "
                           "or lower --active-seconds")
    window["min_client_ops"] = min(counts)
    window["median_client_ops"] = median(counts)
    window["max_client_ops"] = max(counts)
    window["clients_without_reply"] = counts.count(0)
    if not args.client_times:
        del window["client_ops"]


def check_denials(clients, result, all_pairs):
    others = clients - 1 if all_pairs else min(1, clients - 1)
    count = result.get("cross_drive_denials")
    if type(count) is not int or count != 3 * clients * others:
        raise RuntimeError("incomplete cross-drive isolation checks")


def check_hot_layout(root, expected):
    path = root / "blocks-0.db"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        size = db.execute("PRAGMA page_size").fetchone()[0]
        if size != expected or db.execute("PRAGMA journal_mode").fetchone() != ("wal",):
            raise RuntimeError(f"expected WAL and {expected}-byte pages on drive zero")
    return {"block_page_bytes": size, "block_file_bytes": path.stat().st_size}


def verify_result(args, result, restart):
    """Reject partial work or stale load-generator output before comparing rates."""
    by_verb = expected_counts(args)
    total = sum(by_verb.values())
    if (restart.get("reopened") != args.clients or result["operations"] != total
            or not 0 < result["seconds"] < math.inf
            or not math.isclose(result["iops"], total / result["seconds"])):
        raise RuntimeError("inconsistent throughput or incomplete restart verification")
    for key, count in (("all", total), *by_verb.items(), ("client_completion", args.clients)):
        stats = result[key]
        if (stats["count"] != count or not 0 <= stats["min_us"] <= stats["p50_us"]
                <= stats["p95_us"] <= stats["p99_us"] <= stats["max_us"]):
            raise RuntimeError(f"inconsistent {key} samples")
    last = result["client_completion"]["max_us"]
    if abs(last - result["seconds"] * 1e6) > 1.01:
        raise RuntimeError("timed interval must include the last client")
    if args.client_times:
        times = result["client_elapsed_us"]
        if (len(times) != args.clients or max(times) != last
                or min(times) != result["client_completion"]["min_us"]):
            raise RuntimeError("incomplete per-client times")
    if args.active_seconds:
        verify_window(args, result["active_window"])


def measure(args):
    local_journal = getattr(args, "local_journal", False)
    env = os.environ.copy()
    for i in range(args.clients):
        env[f"LOAD_TOKEN_{i}"] = secrets.token_hex(16)
    with tempfile.TemporaryDirectory(prefix="mount-rs-drives-") as tmp:
        path = Path(tmp) / "http.json"
        write_config(args, path, env)
        if args.existing_wal:
            names = ["snapshot"] if args.snapshot else ["meta", "blocks"]
            for i in range(args.clients):
                for name in names:
                    with closing(sqlite3.connect(path.parent / f"{name}-{i}.db")) as db:
                        if db.execute("PRAGMA journal_mode=WAL").fetchone() != ("wal",):
                            raise RuntimeError("could not prepare WAL database")
        burst = (CrashBurst(args.clients, env, stage_bodies=local_journal)
                 if args.crash_burst else None)
        result = run(args, path, env, burst=burst)
        if (args.wal or args.existing_wal) and not result["wal_bytes"]:
            raise RuntimeError("expected WAL files after writing")
        if args.crash:
            # A killed writer cannot release its leases. Respect fencing.
            time.sleep(CRASH_LEASE_MS / 1000 + 1)
        restart = run(args, path, env, verify=True, burst=burst)
        verify_result(args, result, restart)
        if args.range_bytes and result.get("range_bytes") != args.range_bytes:
            raise RuntimeError("missing ranged GET results")
        if args.hot_writers:
            if (restart["writers_verified"] != args.hot_writers
                    or result["hot_drive"]["put"]["count"] != args.hot_writers * args.cycles):
                raise RuntimeError("missing concurrent writer results")
        # Inspect the cold files before opening any read-only SQLite
        # connections for the audit, which can create WAL sidecars.
        if args.check_compact_copy:
            result["compact_copy"] = verify_compact_copy(args, path, env)
        if getattr(args, "check_journal_copy", None):
            result["journal_copy"] = verify_journal_copy(args, path.parent, env)
        if local_journal:
            audit = check_journals(path.parent, args.clients)
            if audit["paired_drives"]:
                raise RuntimeError("clean shutdown left an active paired checkpoint")
            limit = getattr(args, "journal_max_bytes", None)
            if limit is not None and audit["largest_pack_bytes"] > limit:
                raise RuntimeError("journal block file exceeded its configured limit")
            if (result["db_bytes"] or result["wal_bytes"]
                    or restart["block_file_bytes"] != audit["block_file_bytes"]
                    or (not args.crash and result["block_file_bytes"] != audit["block_file_bytes"])):
                raise RuntimeError("journal storage changed during verification")
            result["journal_audit"] = audit
        elif args.storage_audit:
            result["storage_audit"] = storage_audit(path.parent, args, result)
            if "compact_copy" in result:
                copy, audit = result["compact_copy"], result["storage_audit"]
                # Very short payloads or tail chunks can be all zero and
                # stored as holes. Every surviving byte was checked on GET.
                holes = audit["written_file_bytes"] - audit["block_payload_bytes"]
                if (copy["source_bytes"] != audit["db_bytes"]
                        or copy["blocks"] > audit["blocks"]
                        or not 0 <= audit["live_file_bytes"] - copy["payload_bytes"] <= holes):
                    raise RuntimeError("compact copy sizes disagree with the storage audit")
        if args.crash and not local_journal:
            result["checked_databases"] = check_databases(path.parent, args.clients)
        if getattr(args, "hot_block_page_bytes", None) is not None:
            result["hot_drive"].update(check_hot_layout(path.parent, args.hot_block_page_bytes))
        return {
            "clients": args.clients, "cycles": args.cycles,
            "reads_per_cycle": args.reads_per_cycle,
            "size": args.sizes[0] if len(args.sizes) == 1 else args.sizes,
            "chunk_size": None if args.snapshot else args.chunk_size,
            "setup": args.setup or min(32, args.clients),
            "files": args.files, "wal": args.wal, "workers": args.workers,
            "local_journal": local_journal,
            "paired_checkpoints": getattr(args, "paired_checkpoints", False),
            "reuse_after_bytes": getattr(args, "reuse_after_bytes", None),
            "journal_max_bytes": getattr(args, "journal_max_bytes", None),
            "sqlite_open_parallelism": getattr(args, "sqlite_open_parallelism", None),
            "read_chunk_bytes": args.read_chunk_bytes, "runtime_workers": args.runtime_workers,
            "block_cache": args.block_cache,
            "block_cache_idle_seconds": getattr(args, "block_cache_idle_seconds", None),
            "token_files": args.token_files,
            "require_distinct_tokens": args.require_distinct_tokens,
            "require_distinct_sqlite_files": getattr(args, "require_distinct_sqlite_files", False),
            "snapshot": args.snapshot, "existing_wal": args.existing_wal,
            "crash": args.crash, "restart": restart, **result,
        }


def rate_summary(rows, baseline, target=None):
    rates = [r["iops"] for r in rows]
    result = {"median_iops": median(rates), "min_iops": min(rates), "max_iops": max(rates)}
    if baseline:
        if len(rates) != len(baseline):
            raise RuntimeError("unpaired trials")
        base = [r["iops"] for r in baseline]
        reference = median(base)
        result.update(
            iops_ratio=median(rates) / reference if reference else None,
            minimum_pair_ratio=(min(new / old for new, old in zip(rates, base))
                                if min(base) > 0 else None),
            paired_at_least_5x=sum(old > 0 and new >= old * 5 for new, old in zip(rates, base)),
        )
        if target is not None:
            result["speedup_target"] = target
            result["pairs_meeting_target"] = sum(
                old > 0 and new / old >= target for new, old in zip(rates, base)
            )
    return result


def compare(args, run_log=None):
    profiles = {"after": args}
    if args.baseline:
        # The earlier binary may not know the new worker, journal or token settings.
        # --existing-wal prepares identical on-disk modes for both binaries.
        before = argparse.Namespace(**{
            **vars(args), "binary": args.baseline, "wal": False, "workers": None,
            "local_journal": False, "reuse_after_bytes": None, "journal_max_bytes": None,
            "paired_checkpoints": False,
            "read_chunk_bytes": None, "runtime_workers": None,
            "block_cache": None, "block_cache_idle_seconds": None,
            "require_distinct_tokens": False, "require_distinct_sqlite_files": False,
            "hot_block_page_bytes": None, "sqlite_open_parallelism": None,
        })
        profiles = {"before": before, "after": args}
        if getattr(args, "local_journal", False):
            # Keep every non-storage override identical on the updated builds.
            wal = argparse.Namespace(**{**vars(args), "wal": True, "local_journal": False,
                                        "paired_checkpoints": False,
                                        "reuse_after_bytes": None, "journal_max_bytes": None})
            profiles = {"before": before, "wal": wal, "journal": args}
        elif args.block_cache:
            # Hold the journal setting fixed between the two updated profiles.
            plain = argparse.Namespace(**{**vars(args), "block_cache": None, "block_cache_idle_seconds": None})
            name = "wal" if args.wal or args.existing_wal else "after"
            profiles = {"before": before, name: plain, "cache": args}
        elif args.hot_block_page_bytes is not None:
            # Hold the journal and all other drives fixed for the layout comparison.
            plain = argparse.Namespace(**{**vars(args), "hot_block_page_bytes": None})
            profiles = {"before": before, "wal": plain, "pages": args}
        elif args.wal:
            profiles["after"] = argparse.Namespace(**{**vars(args), "wal": False})
            profiles["wal"] = args

    order = tuple(profiles)
    orders = [order, order[::-1]]
    if len(order) == 3:
        a, b, c = order
        orders = [(a, b, c), (b, c, a), (c, a, b), (c, b, a), (a, c, b), (b, a, c)]

    runs = []
    previous_start = None
    for trial in range(args.trials):
        for profile in orders[trial % len(orders)]:
            print(f"Trial {trial + 1} of {args.trials}, {profile}", file=sys.stderr)
            # Give the host time to recycle ephemeral ports between
            # fleets. Keep this outside setup and the timed workload.
            if previous_start is not None and args.min_run_interval:
                remaining = previous_start + args.min_run_interval - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
            previous_start = time.monotonic()
            run = measure(profiles[profile])
            record = {"trial": trial + 1, "profile": profile, **run}
            runs.append(record)
            if run_log is not None:
                print(json.dumps(record, sort_keys=True), file=run_log, flush=True)
            print(f'{run["iops"]:.1f} ops/s, p99 {run["all"]["p99_us"] / 1000:.2f} ms',
                  file=sys.stderr)

    baseline = [r for r in runs if r["profile"] == "before"]
    summary = {}
    for profile in profiles:
        subset = [r for r in runs if r["profile"] == profile]
        reference = baseline if profile != "before" else []
        summary[profile] = {
            **rate_summary(subset, reference, args.require_speedup),
            "median_p99_us": median(r["all"]["p99_us"] for r in subset),
        }
        if args.active_seconds:
            summary[profile]["active_window"] = rate_summary(
                [r["active_window"] for r in subset], [r["active_window"] for r in reference],
                args.require_speedup,
            )
    return {"summary": summary, "runs": runs}


def payload_sizes(value):
    sizes = [int(item) for item in value.split(",")]
    if min(sizes) < 1:
        raise argparse.ArgumentTypeError("payload sizes must be positive")
    return sizes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--client", required=True, type=Path)
    parser.add_argument("--profile-allocations", action="store_true",
                        help="measure Rust allocations in the timed workload. Requires Unix and the "
                             "http_allocations example as --binary. Counters affect throughput")
    parser.add_argument("--baseline", type=Path,
                        help="compare an earlier server, alternating the order of new and old builds")
    parser.add_argument("--require-speedup", type=float,
                        help="require this IOPS multiple in every baseline pair, also in any "
                             "active window. Check the updated profile with all requested settings.")
    parser.add_argument("--trials", type=int, default=1, help="fresh runs per configuration")
    parser.add_argument("--min-run-interval", type=float, default=0, metavar="SECONDS",
                        help="minimum time between starts of successive profile runs, including "
                             "the previous run's workload and shutdown (default 0)")
    parser.add_argument("--run-log", type=Path,
                        help="write each verified run as a JSON line in a new file, even if a "
                             "later trial fails. The summary still goes to stdout")
    parser.add_argument("--clients", type=int, default=1000)
    parser.add_argument("--token-files", action="store_true",
                        help="load one private token file per drive instead of environment tokens")
    parser.add_argument("--require-distinct-tokens", action="store_true",
                        help="refuse duplicate tokens on the updated server")
    parser.add_argument("--require-distinct-sqlite-files", action="store_true",
                        help="check that all database and sidecar paths are distinct on the updated server")
    parser.add_argument("--all-pairs", action="store_true",
                        help="check denied GET, PUT and DELETE against every other drive before "
                             "measurement and after restart. Request count grows quadratically")
    parser.add_argument("--setup", type=int,
                        help="maximum simultaneous client connections during setup and reopen (default 32)")
    parser.add_argument("--cycles", type=int, default=16)
    parser.add_argument("--reads-per-cycle", type=int, default=1,
                        help="verified GETs per PUT and DELETE, up to files minus two for distinct live files")
    parser.add_argument("--active-seconds", type=int,
                        help="also count verified replies in the first N seconds, "
                             "requiring every mixed client still to have work at the cutoff")
    parser.add_argument("--hot-writers", type=int, default=0,
                        help="additional writers on drive zero, each issuing one 128 KiB PUT per cycle")
    parser.add_argument("--hot-block-page-bytes", type=int, choices=[1 << i for i in range(9, 17)],
                        help="set the SQLite block page size on drive zero only. Requires --wal and "
                             "--hot-writers. With --baseline, pair both WAL layouts unless comparing "
                             "caches, in which case both WAL profiles use the chosen layout")
    parser.add_argument("--size", type=payload_sizes, dest="sizes", default="4096",
                        help="payload bytes or a comma-separated list repeated across drives")
    parser.add_argument("--range-bytes", type=int,
                        help="rotate timed GETs through the start, middle and end of each file, "
                             "checking the requested number of bytes and Content-Range")
    parser.add_argument("--chunk-size", type=int, default=16384,
                        help="split-store chunk bytes (benchmark default 16384, CLI default 65536)")
    parser.add_argument("--files", type=int, default=8,
                        help="1 for PUT/GET/DELETE of a single path, 3+ for independent paths and staggered operations")
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--sample-resources", action="store_true",
                        help="sample server RSS, threads and descriptors including setup, and check split-store leases")
    parser.add_argument("--fresh-checks", action="store_true",
                        help="open fresh sockets after setup and for final readback, never "
                             "during timing or to retry a request")
    parser.add_argument("--client-times", action="store_true",
                        help="include each client's completion time in microseconds by drive index")
    parser.add_argument("--storage-audit", action="store_true",
                        help="count stored SQLite block or snapshot bytes after shutdown and reopen")
    copy = parser.add_mutually_exclusive_group()
    copy.add_argument("--check-journal-copy", type=Path, metavar="BINARY",
                      help="run sqlite_compact_copy to import or compact into fresh local "
                           "journals, then check authority and verify every drive by HTTP")
    copy.add_argument("--check-compact-copy", type=Path, metavar="BINARY",
                        help="run the sqlite_compact_copy example on each stopped split store "
                             "and verify every copied file. Includes --storage-audit")
    parser.add_argument("--paired-checkpoints", action="store_true",
                        help="alternate small local journal checkpoints with up to three deltas each")
    parser.add_argument("--reuse-after-bytes", type=int,
                        help="scan for reusable local journal pages after this many allocated bytes")
    parser.add_argument("--journal-max-bytes", type=int,
                        help="cap each local journal block file and check the limit after restart")
    journal = parser.add_mutually_exclusive_group()
    journal.add_argument("--local-journal", action="store_true",
                         help="use a private local journal per drive. With --baseline compare the "
                              "original defaults, updated SQLite WAL and updated journal, applying "
                              "the same cache and HTTP settings to both updated profiles")
    journal.add_argument("--wal", action="store_true", help="enable WAL on the new server, adding a third profile with --baseline")
    journal.add_argument("--existing-wal", action="store_true",
                         help="prepare WAL files before launching either build for comparison")
    parser.add_argument("--workers", type=int, help="override the server's SQLite worker limit")
    parser.add_argument("--sqlite-open-parallelism", type=int,
                        help="open SQLite drives in batches of 1 to 32 on the updated server")
    parser.add_argument("--runtime-workers", type=int,
                        help="override Tokio thread count only on the updated server")
    parser.add_argument("--read-chunk-bytes", type=int,
                        help="HTTP read size on the updated server, independent of storage chunks")
    parser.add_argument("--block-cache", type=int, nargs=2, metavar=("MAX_BYTES", "MAX_ENTRIES"),
                        help="per-drive immutable block cache. With --baseline compare the original "
                             "to the updated build without and with the cache, using the selected "
                             "journal mode for both updated profiles")
    parser.add_argument("--block-cache-idle-seconds", type=int,
                        help="expire idle RAM block caches on the updated server")
    parser.add_argument("--profile-idle-seconds", type=int,
                        help="also sample allocation changes for this many seconds after the client exits")
    parser.add_argument("--snapshot", action="store_true", help="use snapshot SQLite drives")
    recovery = parser.add_mutually_exclusive_group()
    recovery.add_argument("--crash", action="store_true",
                          help="kill the temporary split-store server mid-PUT and verify recovery")
    recovery.add_argument("--crash-burst", action="store_true",
                          help="kill the temporary server during concurrent PUTs and verify recovery")
    args = parser.parse_args()
    if args.profile_allocations and os.name != "posix":
        parser.error("--profile-allocations requires Unix sockets")
    if args.paired_checkpoints and not args.local_journal:
        parser.error("--paired-checkpoints requires --local-journal")
    for flag, value, minimum in (("--reuse-after-bytes", args.reuse_after_bytes, 4096),
                                 ("--journal-max-bytes", args.journal_max_bytes, 8192)):
        if value is not None and (not args.local_journal or not minimum <= value < 2**64):
            parser.error(f"{flag} requires --local-journal and at least {minimum} bytes as u64")
    if args.local_journal and (os.name != "posix" or args.snapshot or args.workers is not None
                               or args.sqlite_open_parallelism is not None or args.check_compact_copy
                               or args.hot_block_page_bytes or args.chunk_size > 16 * 1024 * 1024):
        parser.error("--local-journal requires Unix split stores, chunks up to 16 MiB "
                     "and no SQLite-specific tuning or copy options")
    if not 0 <= args.min_run_interval < math.inf:
        parser.error("--min-run-interval needs a finite, nonnegative number of seconds")
    if args.runtime_workers is not None and args.runtime_workers <= 0:
        parser.error("--runtime-workers must be positive")
    if args.sqlite_open_parallelism is not None:
        if not 1 <= args.sqlite_open_parallelism <= 32:
            parser.error("--sqlite-open-parallelism must be between 1 and 32")
        if args.workers is not None and args.sqlite_open_parallelism > args.workers:
            parser.error("--sqlite-open-parallelism cannot exceed --workers")
        if args.sqlite_open_parallelism > 1 and not args.require_distinct_sqlite_files:
            parser.error("parallel opens require --require-distinct-sqlite-files")
    if args.read_chunk_bytes is not None and args.read_chunk_bytes <= 0:
        parser.error("--read-chunk-bytes must be positive")
    if args.block_cache:
        if args.snapshot or min(args.block_cache) < 1:
            parser.error("--block-cache requires positive limits and split stores")
        args.block_cache = dict(zip(("max_bytes", "max_entries"), args.block_cache))
    if args.block_cache_idle_seconds is not None and (
            not args.block_cache or not 1 <= args.block_cache_idle_seconds < 2**64):
        parser.error("--block-cache-idle-seconds requires --block-cache and a positive u64")
    if args.profile_idle_seconds is not None and (
            not args.profile_allocations or args.profile_idle_seconds < 1):
        parser.error("--profile-idle-seconds requires --profile-allocations and a positive duration")
    if args.require_speedup is not None:
        if not args.baseline or not 0 < args.require_speedup < math.inf:
            parser.error("--require-speedup needs --baseline and a positive finite multiple")
    if args.crash_burst:
        if args.clients < 2:
            parser.error("--crash-burst needs multiple clients")
        args.crash = True
    if args.setup is not None and not 1 <= args.setup <= args.clients:
        parser.error("--setup must be between 1 and --clients")
    if args.all_pairs and args.clients < 2:
        parser.error("--all-pairs needs multiple clients")
    if args.active_seconds is not None and args.active_seconds <= 0:
        parser.error("--active-seconds must be positive")
    if args.range_bytes is not None and not 1 <= args.range_bytes <= min(args.sizes):
        parser.error("--range-bytes must fit the smallest payload and be positive")
    if args.sample_resources and sys.platform != "linux" and not shutil.which("lsof"):
        parser.error("--sample-resources needs lsof outside Linux")
    if args.crash and (args.snapshot or os.name != "posix"):
        parser.error("crash tests require split stores on a POSIX host")
    if args.check_compact_copy:
        if args.snapshot or os.name != "posix":
            parser.error("--check-compact-copy requires split stores on a POSIX host")
        args.storage_audit = True
    if args.check_journal_copy and (args.snapshot or os.name != "posix" or args.crash
                                    or args.baseline or args.chunk_size > 16 * 1024 * 1024):
        parser.error("--check-journal-copy requires one clean Unix split-store build "
                     "and chunks up to 16 MiB")
    if args.storage_audit and args.crash:
        parser.error("--storage-audit requires a normal shutdown")
    if args.files != 1 and args.files < 3:
        parser.error("--files must be 1 or at least 3")
    if not 1 <= args.reads_per_cycle <= max(1, args.files - 2):
        parser.error("--reads-per-cycle must be positive, with two additional paths for multiple reads")
    if args.hot_writers < 0:
        parser.error("--hot-writers must be nonnegative")
    if args.hot_block_page_bytes and (not args.hot_writers or not args.wal or args.snapshot):
        parser.error("--hot-block-page-bytes requires --hot-writers and --wal on split stores")
    if args.crash and not args.crash_burst and args.chunk_size > 65536:
        parser.error("the incomplete PUT test sends only 65536 bytes before checking for a block")
    if (min(args.clients, args.cycles, args.chunk_size, args.timeout, args.trials) <= 0 or
            (args.workers is not None and args.workers <= 0)):
        parser.error("counts, size and timeout must be positive")
    with ExitStack() as stack:
        run_log = None
        if args.run_log:
            try:
                run_log = stack.enter_context(args.run_log.open("x", encoding="utf-8"))
            except OSError as error:
                parser.error(f"cannot create --run-log: {error}")
        if args.baseline or args.trials > 1:
            report = compare(args, run_log)
        else:
            report = measure(args)
            if run_log is not None:
                print(json.dumps(report, sort_keys=True), file=run_log)
    print(json.dumps(report, sort_keys=True))
    if args.require_speedup is not None:
        profile = "wal" if args.wal else "after"
        if args.hot_block_page_bytes:
            profile = "pages"
        if args.block_cache:
            profile = "cache"
        if args.local_journal:
            profile = "journal"
        summary = report["summary"][profile]
        checks = [("whole run", summary)]
        if args.active_seconds:
            checks.append(("active window", summary["active_window"]))
        for label, rates in checks:
            ratio = rates["minimum_pair_ratio"]
            if ratio is None or ratio < args.require_speedup:
                sys.exit(f"{profile} missed {args.require_speedup:g}x in the {label}, "
                         f"lowest paired ratio was {ratio}")


if __name__ == "__main__":
    main()
