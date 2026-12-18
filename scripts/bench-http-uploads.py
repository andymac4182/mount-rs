"""Measure a server while independent HTTP uploads wait for more data.

Run with the http_allocations example on Unix. This checks memory at fixed
points in a transfer. Use bench-http-drives.py for the throughput comparison.
"""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import runpy
import secrets
import selectors
import socket
import subprocess
import tempfile
import time
from types import SimpleNamespace


BENCH = runpy.run_path(str(Path(__file__).with_name("bench-http-drives.py")))
TAIL = 113


def require(test, message):
    if not test:
        raise RuntimeError(message)


def target(i):
    return f"/v1/drives/d{i}/fs/target"


def payload(i, length):
    seed = hashlib.sha256(f"body-{i}".encode()).digest()
    return (seed * ((length + 31) // 32))[:length]


def original(i):
    return f"before-{i}".encode()


def authorization(tokens, i):
    return "Bearer " + tokens[f"LOAD_TOKEN_{i}"]


def wave(port, n, check):
    """Keep setup and verification connections separate from paused uploads."""
    width = min(n, 24)
    results = [None] * n

    def part(slot):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=45)
        try:
            for i in range(slot, n, width):
                results[i] = check(conn, i)
        finally:
            conn.close()

    with ThreadPoolExecutor(width) as pool:
        list(pool.map(part, range(width)))
    return results


def request(conn, tokens, i, data=None, *, cross=False):
    headers = {"Authorization": authorization(tokens, (i + int(cross)) % len(tokens))}
    conn.request("GET" if data is None else "PUT", target(i), data, headers)
    answer = conn.getresponse()
    body = answer.read()
    require(answer.status == (401 if cross else 200), f"drive {i} got HTTP {answer.status}")
    if not cross:
        tag = answer.getheader("ETag")
        require(tag and re.fullmatch('"[0-9a-f]{32}"', tag), f"invalid ETag on drive {i}")
        return tag, body


@contextmanager
def server(args, root, gate=None):
    env = dict(os.environ, TOKIO_WORKER_THREADS=str(args.runtime_workers))
    env.pop("MOUNT_RS_BENCH_ALLOCATIONS", None)
    if gate:
        env["MOUNT_RS_BENCH_ALLOCATIONS"] = str(gate)
    cmd = [args.binary, "serve-http", "--config", root / "config.json"]
    with subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, text=True) as proc:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                require(selector.select(timeout=120), "server startup timed out")
                line = proc.stdout.readline()
            match = re.search(r"http://127\.0\.0\.1:(\d+)", line)
            require(match, "failed to start the loopback server")
            port = int(match[1])
            BENCH["check_ready"](port)
            require(not gate or gate.is_socket(), "--binary must point to http_allocations")
            yield port, proc.pid
            BENCH["check_ready"](port)
            proc.terminate()
            require(proc.wait(timeout=70) == 0, "server did not close cleanly")
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=70)
                except subprocess.TimeoutExpired:
                    proc.kill()


async def transfer(args, root, port, tokens, old_tags, sample):
    n, size = args.clients, args.chunk_size
    opening = asyncio.Semaphore(32)
    writers = []

    async def open_upload(i):
        async with opening:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writers.append(writer)
            # Keep the client from queueing a full chunk on every socket.
            writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
            writer.transport.set_write_buffer_limits(high=0, low=0)
            writer.write((f"PUT {target(i)} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                          f"Content-Length: {size + TAIL}\r\nExpect: 100-continue\r\n"
                          f"Authorization: {authorization(tokens, i)}\r\nConnection: close\r\n\r\n").encode())
            await writer.drain()
            head = await reader.readuntil(b"\r\n\r\n")
            require(head.startswith(b"HTTP/1.1 100 "), f"drive {i} did not send 100 Continue")
            return reader, writer

    async def finish(i, reader, writer):
        if i % 4 == 0:
            writer.close()
            return old_tags[i]
        writer.write(payload(i, size + TAIL)[size:])
        await writer.drain()
        head = await reader.readuntil(b"\r\n\r\n")
        status, *headers = head.rstrip().split(b"\r\n")
        require(status.startswith(b"HTTP/1.1 200 "), f"drive {i} failed to commit")
        fields = {k.lower(): v.strip() for k, v in (line.split(b":", 1) for line in headers)}
        body = await reader.readexactly(int(fields[b"content-length"]))
        require(json.loads(body)["bytes"] == size + TAIL, f"wrong length on drive {i}")
        tag = fields[b"etag"].decode()
        require(tag != old_tags[i], f"unchanged tag on drive {i}")
        return tag

    def previous(conn, i):
        require(request(conn, tokens, i) == (old_tags[i], original(i)), f"visible prefix on drive {i}")

    try:
        peers = await asyncio.gather(*(open_upload(i) for i in range(n)))
        await asyncio.sleep(0.1)
        sample("waiting")
        for start, end, phase in [(0, 1, "one_byte"), (1, 4096, "4k"), (4096, 8192, "8k")]:
            for offset in range(0, n, 32):
                group = peers[offset:offset + 32]
                for i, (_, writer) in enumerate(group, offset):
                    writer.write(payload(i, end)[start:])
                await asyncio.gather(*(writer.drain() for _, writer in group))
                await asyncio.sleep(0.002)
            await asyncio.sleep(0.35)
            sample(phase)
        # Every upload remains open while the load generator drains batches.
        for start in range(0, n, 8):
            group = peers[start:start + 8]
            for i, (_, writer) in enumerate(group, start):
                writer.write(payload(i, size)[8192:])
            await asyncio.gather(*(writer.drain() for _, writer in group))
            if not args.buffered:
                # The initial page and the seed occupy two 4 KiB pages.
                packs = [root / f"volume-{i}/blocks.pack" for i in range(start, start + len(group))]
                while any(p.stat().st_size < 8192 + size for p in packs):
                    await asyncio.sleep(0.002)
            await asyncio.sleep(0.006)
        await asyncio.sleep(0.35)
        if args.buffered:
            for i in range(n):
                length = (root / f"volume-{i}/blocks.pack").stat().st_size
                require(length == 4096 + len(original(i)), f"early block on drive {i}")
        sample("one_chunk")
        await asyncio.to_thread(wave, port, n, previous)
        return await asyncio.gather(*(finish(i, r, w) for i, (r, w) in enumerate(peers)))
    finally:
        for writer in writers:
            writer.close()
        await asyncio.gather(*(writer.wait_closed() for writer in writers), return_exceptions=True)


def exercise(args, root):
    n, size = args.clients, args.chunk_size
    options = SimpleNamespace(clients=n, hot_writers=64, local_journal=True, paired_checkpoints=True,
                              reuse_after_bytes=65536, journal_max_bytes=2 << 20, chunk_size=size,
                              block_cache=None if args.no_cache else {"max_bytes": 786432, "max_entries": 12},
                              crash=False, snapshot=False, wal=False, workers=None, token_files=True,
                              read_chunk_bytes=131072, require_distinct_tokens=True,
                              require_distinct_sqlite_files=True)
    tokens = {f"LOAD_TOKEN_{i}": secrets.token_hex(32) for i in range(n)}
    path = root / "config.json"
    BENCH["write_config"](options, path, tokens)
    spec = json.loads(path.read_bytes())
    # Budget for all clients, including rounding to whole KiB on admission.
    budget = n * (size + (1024 if args.buffered else 0))
    spec["http"].update(max_request_bytes=size + (TAIL if args.buffered else 0),
                        max_buffered_upload_bytes=budget, max_upload_bytes=1 << 20, request_timeout_ms=90000)
    path.write_text(json.dumps(spec))
    samples = {}
    gate = root / "gate"

    def seed(conn, i):
        tag, reply = request(conn, tokens, i, original(i))
        require(json.loads(reply)["bytes"] == len(original(i)), f"bad seed on drive {i}")
        return tag

    def sample(phase):
        stats = BENCH["idle_allocations"](gate, 0, pid)
        # Keep the signed estimates for each class. A cross-thread free
        # can reach the sample before its corresponding allocation.
        sizes = [{"max_bytes": row["max_bytes"], "live_bytes": row["initial_live_bytes"]}
                 for row in stats["sizes"]]
        samples[phase] = {"live_bytes": stats["initial_live_bytes"],
                          "rss_kib": stats["rss_kib"], "sizes": sizes}

    def verify(conn, i):
        expected = payload(i, size + TAIL) if i % 4 else original(i)
        require(request(conn, tokens, i) == (tags[i], expected), f"wrong file or ETag on drive {i}")
        request(conn, tokens, i, cross=True)

    with server(args, root, gate) as (port, pid):
        old_tags = wave(port, n, seed)
        require(len(set(old_tags)) == n, "seed tags must be distinct")
        time.sleep(0.15)
        sample("seeded")
        group = transfer(args, root, port, tokens, old_tags, sample)
        tags = asyncio.run(asyncio.wait_for(group, timeout=85))
        require(len(set(tags)) == n, "replacement tags must be distinct")
        time.sleep(0.25)
        sample("closed")
        wave(port, n, verify)
        sample("checked")
        active = BENCH["journal_sizes"](root, n)
        require(active["paired_drives"] == n, "missing checkpoint pairs")
        require(active["largest_pack_bytes"] <= options.journal_max_bytes, "pack exceeded limit")
    first = BENCH["check_journals"](root, n, 1)
    with server(args, root) as (port, _):
        wave(port, n, verify)
    second = BENCH["check_journals"](root, n, 2)
    require(first["paired_drives"] == second["paired_drives"] == 0, "journals still active")
    require(first["block_file_bytes"] == second["block_file_bytes"] == active["block_file_bytes"],
            "pack size changed across restart")
    return dict(clients=n, chunk_size=size, buffered=args.buffered, block_cache=options.block_cache,
                runtime_workers=args.runtime_workers, upload_budget_bytes=budget, committed=3 * n // 4,
                interrupted=n // 4, read_checks=3 * n, denials=2 * n, reopened=second["drives"],
                samples=samples)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="path to the http_allocations example")
    parser.add_argument("--clients", type=int, default=32, help="multiple of four from 4 to 1000")
    parser.add_argument("--chunk-size", type=int, choices=[16384, 65536, 131072, 262144], default=65536)
    parser.add_argument("--runtime-workers", type=int, default=10)
    parser.add_argument("--buffered", action="store_true", help="buffer the entire request before storing blocks")
    parser.add_argument("--no-cache", action="store_true", help="disable the application block cache")
    args = parser.parse_args()
    if os.name != "posix":
        parser.error("the local journal and allocation probe require Unix")
    if args.clients % 4 or not 4 <= args.clients <= 1000 or args.runtime_workers < 1:
        parser.error("choose 4 to 1000 clients in groups of four and a positive worker count")
    args.binary = args.binary.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="uploads-") as folder:
        print(json.dumps(exercise(args, Path(folder))))


if __name__ == "__main__":
    main()
