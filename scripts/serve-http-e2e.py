#!/usr/bin/env python3
"""End-to-end probe of `mount-rs serve-http` on a durable split-store drive.

usage: scripts/serve-http-e2e.py [--smoke | --check-journal-tags | --check-journal-pressure | --check-journal-stall | --write-profile [--baseline PATH]] <mount-rs binary> <empty work dir>
Prints one line per check: PASS/FAIL name detail. Exits 1 on any FAIL.

On Unix, --check-journal-tags runs 32 writers and four readers on
one file. It checks concurrent responses and restarts on reusable and
append-only volumes and reconstructs every tag in the append-only packs.
Use --check-journal-pressure to limit the journal to two versions
with 4 to 32 readers. It reports transient HTTP 507s, checks the
last successful write after an oversized PUT and verifies restart.
Use --check-journal-stall to hold an 8 MiB GET open while 32
writers run out of space, then verify recovery after the reader
finishes or disconnects. Run on loopback with less than 8 MiB
of socket buffering so the entire GET cannot queue in the kernel.

`--write-profile` runs only the write diagnostic, with a fresh
SQLite split store for each number of simultaneous writers. Supply a
baseline executable to compare both builds on the same payloads. The
profile defaults to three trials of 256 writes at 1, 8 and 32 writers.
Use `--writers N` to isolate one load. Add `--readers N` to measure
simultaneous GETs of separate files during each trial. Each GET reads
the smaller of the PUT size and 16 KiB unless `--read-bytes` is set.
Use `--same-file` to replace one file concurrently and check that every
GET sees a complete version. Set `--buffer-bytes` below the PUT size
to compare streaming against the default buffered path.
Use `--snapshot` to test a SQLite snapshot drive with the same workload.
Use `--wal` for the updated server or `--existing-wal` for both servers.
Use `--local-journal` for a private Unix journal on the updated server.
Add `--reuse-after-bytes N` to exercise the online page reclaimer.
Add `--block-page-bytes 16384` to `--wal` to test a different SQLite
page size on the updated server's block database. Without a baseline
executable this pairs each run with the same WAL server at its default
page size. With a baseline executable the baseline keeps its defaults.
Every trial reopens the drive and verifies the final contents.

Runs on Linux, macOS and Windows. `--smoke` keeps the version check, the
basic round trip (health, auth, put, get, list), both graceful stops and the
restart, and leaves out the path, limit and concurrency suites; the release
workflow runs it against each packaged binary.

Graceful shutdown is asked for the way an operator on that platform would:
SIGTERM and then SIGINT on Unix; Ctrl-C and then Ctrl-Break on Windows,
delivered as console control events to the server's own console. On Windows
the full run also closes the server's console window, which is what clicking
its close button does: the server must release its drive within the five
seconds Windows allows after a console close, both when idle and when a
request that would hold the drain open for much longer is in flight.
"""
import argparse
import concurrent.futures as cf
import hashlib
import http.client
import json
import os
import re
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import closing

parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
mode = parser.add_mutually_exclusive_group()
mode.add_argument("--smoke", action="store_true")
mode.add_argument("--check-journal-tags", action="store_true")
mode.add_argument("--check-journal-pressure", action="store_true")
mode.add_argument("--check-journal-stall", action="store_true")
mode.add_argument("--write-profile", action="store_true")
parser.add_argument("--baseline", help="reference executable for --write-profile")
parser.add_argument("--trials", type=int, help="trials per writer count (default 3)")
parser.add_argument("--writes", type=int, help="PUTs per trial, divisible by each writer count (default 256)")
parser.add_argument("--writers", type=int, help="measure a single writer count instead of 1, 8 and 32")
parser.add_argument("--readers", type=int, help="background GET clients for --write-profile")
parser.add_argument("--read-bytes", type=int, help="bytes per background GET, up to the PUT size")
parser.add_argument("--same-file", action="store_true", default=None,
                    help="all writers and readers access the same file")
parser.add_argument("--buffer-bytes", type=int, help="HTTP buffering threshold (default 1 MiB)")
parser.add_argument("--snapshot", action="store_true", default=None,
                    help="measure a SQLite snapshot instead of a split store")
journal = parser.add_mutually_exclusive_group()
journal.add_argument("--local-journal", action="store_true", default=None,
                     help="use a private local journal on the current server only")
parser.add_argument("--paired-checkpoints", action="store_true", default=None,
                    help="alternate metadata checkpoints for small local journal namespaces")
parser.add_argument("--reuse-after-bytes", type=int,
                    help="trigger local journal page reuse after this many allocated bytes")
journal.add_argument("--wal", action="store_true", default=None,
                     help="request WAL on the current server only")
journal.add_argument("--existing-wal", action="store_true", default=None,
                     help="initialize both builds' SQLite files in WAL mode before startup")
parser.add_argument("--block-page-bytes", type=int,
                    help="compare a SQLite block page size with the default (--wal split stores)")
parser.add_argument("--put-bytes", type=int, help="PUT size in bytes (default 131072)")
parser.add_argument("--chunk-bytes", type=int, help="split store chunk size in bytes (default 16384)")
parser.add_argument("binary")
parser.add_argument("work")
args = parser.parse_args()
SMOKE, WRITE_PROFILE = args.smoke, args.write_profile
if not WRITE_PROFILE and any(x is not None for x in (
        args.baseline, args.trials, args.writes, args.writers, args.readers,
        args.put_bytes, args.chunk_bytes, args.snapshot, args.read_bytes, args.wal, args.existing_wal,
        args.same_file, args.buffer_bytes, args.block_page_bytes, args.local_journal,
        args.reuse_after_bytes, args.paired_checkpoints)):
    parser.error("write benchmark options require --write-profile")
if args.trials is not None and args.trials < 1:
    parser.error("--trials must be positive")
if args.writers is not None and args.writers < 1:
    parser.error("--writers must be positive")
if args.writes is None:
    args.writes = 256
if args.writes < 1 or args.writes % (args.writers or 32):
    parser.error(f"--writes must be a positive multiple of {args.writers or 32}")
if args.readers is not None and args.readers < 0:
    parser.error("--readers cannot be negative")
WINDOWS = os.name == "nt"
if (args.check_journal_tags or args.check_journal_pressure or args.check_journal_stall) and (WINDOWS or not __debug__):
    parser.error("journal checks require Unix and Python assertions enabled")


def executable(path):
    path = os.path.abspath(path)
    if WINDOWS and not os.path.exists(path) and os.path.exists(path + ".exe"):
        path += ".exe"
    return path


BIN, WORK = executable(args.binary), os.path.abspath(args.work)
TOKEN = "e2e-token-" + "x" * 24
CAP = 1 << 20  # 1 MiB request cap for the test
if args.put_bytes is None:
    args.put_bytes = 128 * 1024
if not 1 <= args.put_bytes <= CAP:
    parser.error(f"--put-bytes must be between 1 and {CAP}")
if args.read_bytes is not None and (not args.readers or not 1 <= args.read_bytes <= args.put_bytes):
    parser.error("--read-bytes requires readers and a size between 1 and --put-bytes")
if args.same_file and args.read_bytes not in (None, args.put_bytes):
    parser.error("--same-file reads the entire PUT payload")
if args.buffer_bytes is not None and not 1 <= args.buffer_bytes <= CAP:
    parser.error(f"--buffer-bytes must be between 1 and {CAP}")
if args.snapshot and args.chunk_bytes is not None:
    parser.error("--chunk-bytes applies only to split stores")
if args.block_page_bytes is not None:
    if args.snapshot or not args.wal:
        parser.error("--block-page-bytes requires --wal and a split store")
    size = args.block_page_bytes
    if not 512 <= size <= 65536 or size & (size - 1):
        parser.error("--block-page-bytes must be a power of two from 512 to 65536")
if args.chunk_bytes is None:
    args.chunk_bytes = 16384
if args.chunk_bytes < 1:
    parser.error("--chunk-bytes must be positive")
if args.local_journal and (args.snapshot or WINDOWS or args.chunk_bytes > 16 << 20):
    parser.error("--local-journal requires Unix split stores and chunks up to 16 MiB")
if args.paired_checkpoints and not args.local_journal:
    parser.error("--paired-checkpoints requires --local-journal")
if args.reuse_after_bytes is not None and (
        not args.local_journal or not 4096 <= args.reuse_after_bytes < 2**64):
    parser.error("--reuse-after-bytes requires --local-journal and at least 4096 bytes as u64")
UPLOAD = 4 << 20  # largest file; bodies above CAP are streamed to storage
ENTRIES = 64
failures = []


def check(name, ok, detail=""):
    print(("PASS" if ok else "FAIL"), name, detail, flush=True)
    if not ok:
        failures.append(name)


def write_config(name="http.json", timeout_ms=5000, upload=UPLOAD, *, work=WORK, chunk=65536,
                 wal=False, block_page_bytes=None, local_journal=False):
    os.makedirs(os.path.join(work, "state"), exist_ok=True)
    cfg = {
        "version": 1,
        "http": {
            "host": "127.0.0.1",
            "port": 0,
            "max_request_bytes": args.buffer_bytes or CAP,
            "max_upload_bytes": upload,
            "max_directory_entries": ENTRIES,
            "request_timeout_ms": timeout_ms,
            "drain_timeout_ms": timeout_ms,
            "drives": [
                {
                    "id": "files",
                    "token": {"env": "E2E_TOKEN"},
                    "driver": {
                        "kind": "splitstore",
                        "storage": {
                            "metadata": {"kind": "sqlite", "path": "./state/meta.db"},
                            "blocks": {"kind": "sqlite", "path": "./state/blocks.db"},
                            "chunk_size_bytes": chunk,
                            "owner": "e2e",
                        },
                    },
                }
            ],
        },
    }
    if local_journal:
        storage = cfg["http"]["drives"][0]["driver"]["storage"]
        del storage["metadata"], storage["blocks"]
        storage["local_journal"] = {"directory": "./state/volume"}
        if args.paired_checkpoints:
            storage["local_journal"]["paired_checkpoints"] = True
        if args.reuse_after_bytes is not None:
            storage["local_journal"]["reuse_after_bytes"] = args.reuse_after_bytes
    if wal:
        cfg["http"]["sqlite_wal"] = True
        if block_page_bytes is not None:
            cfg["http"]["drives"][0]["sqlite_block_page_bytes"] = block_page_bytes
    if args.snapshot:
        cfg["http"]["drives"][0]["driver"] = {
            "kind": "sqlite", "database": "./state/drive.db", "uid": 1000, "gid": 1000,
        }
    path = os.path.join(work, name)
    with open(path, "w") as f:
        json.dump(cfg, f)
    return path


def start(config, binary=None):
    env = dict(os.environ, E2E_TOKEN=TOKEN)
    # On Windows the server gets a console of its own, so a control event can
    # be sent to it without also reaching this script or the CI shell.
    flags = 0
    if WINDOWS:
        import ctypes
        flags = subprocess.CREATE_NEW_CONSOLE
        # A child inherits "ignore Ctrl-C" from its parent, and a CI runner
        # may start this script with it set. A console an operator opens
        # does not have it set, so clear it before starting the server.
        ctypes.WinDLL("kernel32").SetConsoleCtrlHandler(None, False)
    proc = subprocess.Popen(
        [binary or BIN, "serve-http", "--config", config],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        text=True,
        creationflags=flags,
    )
    line = proc.stdout.readline()
    m = re.search(r"http://127\.0\.0\.1:(\d+)", line)
    if not m:
        print(proc.stderr.read(), file=sys.stderr)
        raise SystemExit(f"no readiness line: {line!r}")
    # Kept, so a check can look for what the server said as it stopped.
    proc.out, proc.err = [line], []
    for stream, lines in ((proc.stdout, proc.out), (proc.stderr, proc.err)):
        threading.Thread(target=lines.extend, args=(stream,), daemon=True).start()
    return proc, int(m.group(1))


# Windows has no signals to send to another process. What an operator has is
# the console: Ctrl-C, Ctrl-Break, or closing the window. This helper joins
# the server's console and raises the event there, which is what the console
# does when the key is pressed. It ignores the event itself.
CONSOLE_EVENT_HELPER = """
import ctypes, sys, time
pid, event = int(sys.argv[1]), int(sys.argv[2])
kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
kernel32.FreeConsole()
if not kernel32.AttachConsole(pid):
    sys.exit("AttachConsole failed: %d" % ctypes.get_last_error())
# The event reaches every process on the console, this one included, so
# ignore it here. This has to follow AttachConsole to take effect.
ignore = ctypes.WINFUNCTYPE(ctypes.c_int, ctypes.c_uint)(lambda _event: 1)
kernel32.SetConsoleCtrlHandler(None, 1)
if not kernel32.SetConsoleCtrlHandler(ignore, 1):
    sys.exit("SetConsoleCtrlHandler failed: %d" % ctypes.get_last_error())
if not kernel32.GenerateConsoleCtrlEvent(event, 0):
    sys.exit("GenerateConsoleCtrlEvent failed: %d" % ctypes.get_last_error())
time.sleep(0.5)
print("sent")
"""


def request_stop(proc, second=False):
    """Ask the server to stop gracefully; returns the name of what was sent."""
    if WINDOWS:
        event = signal.CTRL_BREAK_EVENT if second else signal.CTRL_C_EVENT
        sent = subprocess.run(
            [sys.executable, "-I", "-c", CONSOLE_EVENT_HELPER, str(proc.pid), str(int(event))],
            capture_output=True, text=True, timeout=30,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        # 0xC000013A is the helper ended by the event it raised: the event
        # was delivered to the console, which is all that is needed of it.
        if sent.returncode not in (0, 0xC000013A):
            raise SystemExit("could not send a console event: exit "
                             f"{sent.returncode:#x} {sent.stdout.strip()} {sent.stderr.strip()}")
        return "Ctrl-Break" if second else "Ctrl-C"
    proc.send_signal(signal.SIGINT if second else signal.SIGTERM)
    return "SIGINT" if second else "SIGTERM"


# Closing a console window posts WM_CLOSE to it; the console then sends
# CTRL_CLOSE_EVENT to every process attached to it and ends them about five
# seconds later. GenerateConsoleCtrlEvent cannot raise that event, so this
# helper does what the close button does: it finds the server's console
# window by attaching to the console, leaves it again, and posts WM_CLOSE.
# It must be a classic console window: a console handed to a terminal (a
# PseudoConsoleWindow) ignores WM_CLOSE. No window, or the wrong kind, is a
# failure, not a skip.
CONSOLE_CLOSE_HELPER = """
import ctypes, sys
from ctypes import wintypes
pid = int(sys.argv[1])
kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
user32 = ctypes.WinDLL("user32", use_last_error=True)
kernel32.GetConsoleWindow.restype = wintypes.HWND
user32.PostMessageW.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
user32.GetClassNameW.argtypes = [wintypes.HWND, wintypes.LPWSTR, ctypes.c_int]
kernel32.FreeConsole()
if not kernel32.AttachConsole(pid):
    sys.exit("AttachConsole failed: %d" % ctypes.get_last_error())
window = kernel32.GetConsoleWindow()
kernel32.FreeConsole()
if not window:
    sys.exit("the server's console has no window to close")
kind = ctypes.create_unicode_buffer(256)
user32.GetClassNameW(window, kind, 256)
if kind.value != "ConsoleWindowClass":
    sys.exit("the server's console window is a %s, which ignores WM_CLOSE; "
             "a classic console host (conhost) is needed" % kind.value)
WM_CLOSE = 0x0010
if not user32.PostMessageW(window, WM_CLOSE, 0, 0):
    sys.exit("PostMessageW failed: %d" % ctypes.get_last_error())
print("posted WM_CLOSE to console window %#x" % window)
"""
# What Windows ends a console process with once the time it allows after a
# console close has run out.
STATUS_CONTROL_C_EXIT = 0xC000013A


def close_console(proc):
    """Close the server's console window; returns the exit code and seconds."""
    closed = subprocess.run(
        [sys.executable, "-I", "-c", CONSOLE_CLOSE_HELPER, str(proc.pid)],
        capture_output=True, text=True, timeout=30,
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    t0 = time.time()
    if closed.returncode != 0:
        proc.kill()
        proc.wait(30)
        raise SystemExit("could not close the server's console window: exit "
                         f"{closed.returncode:#x} {closed.stdout.strip()} {closed.stderr.strip()}")
    print("INFO", closed.stdout.strip(), flush=True)
    try:
        code = proc.wait(30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(30)
        return "no exit within 30 s", time.time() - t0
    return code, time.time() - t0


def shown(code):
    return code if isinstance(code, str) else f"{code:#x}"


def restart_after_close(config, what):
    """Start again at once: only a released writer lease lets it start."""
    global PORT
    try:
        proc, PORT = start(config)
    except SystemExit as error:
        check(f"lease released by {what}: immediate restart starts", False, error)
        raise
    check(f"lease released by {what}: immediate restart starts", True)
    return proc


# The console host a new console gets, for this user. GitHub's Windows
# runners hand new consoles to a pseudo-console terminal, whose window
# ignores WM_CLOSE; this GUID selects the classic console host instead.
CONHOST = "{B23D10C0-E52E-411E-9D5B-C09FDF709C7D}"
CONSOLE_STARTUP = r"Console\%%Startup"


def classic_console_host():
    """On a CI runner only: give new consoles the classic console host.

    Returns a function that puts the previous setting back. Elsewhere the
    user's own setting is left alone, and the helper fails if the console
    window it finds is not a classic one.
    """
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return lambda: None
    import winreg
    names = ("DelegationConsole", "DelegationTerminal")
    with winreg.CreateKey(winreg.HKEY_CURRENT_USER, CONSOLE_STARTUP) as key:
        before = {}
        for name in names:
            try:
                before[name] = winreg.QueryValueEx(key, name)[0]
            except FileNotFoundError:
                before[name] = None
            winreg.SetValueEx(key, name, 0, winreg.REG_SZ, CONHOST)

    def restore():
        with winreg.CreateKey(winreg.HKEY_CURRENT_USER, CONSOLE_STARTUP) as key:
            for name, value in before.items():
                if value is None:
                    winreg.DeleteValue(key, name)
                else:
                    winreg.SetValueEx(key, name, 0, winreg.REG_SZ, value)
    return restore


def console_close(config):
    """Windows: close the server's console, idle and then mid-request."""
    restore = classic_console_host()
    try:
        console_close_checks(config)
    finally:
        restore()


def console_close_checks(config):
    global PORT
    proc, PORT = start(config)
    marker = os.urandom(50_000)
    s, _, _ = req("PUT", FS + "/console-close", marker)
    check("put before console close", s == 200, s)
    code, took = close_console(proc)
    check("console close: exits 0 within 5 s", code == 0 and took < 5,
          (shown(code), f"{took:.2f}s"))
    check("console close: reports a clean stop",
          any("http stopped" in line for line in proc.out), proc.out[-3:])
    proc = restart_after_close(config, "console close")
    s, _, d = req("GET", FS + "/console-close")
    check("data survives console close", s == 200 and d == marker, s)
    stop(proc)

    # A client that has stopped reading a download holds the drain open
    # for as long as the drain and request limits allow: 60 s here, far
    # beyond the 5 s Windows waits after a console close. (An upload still
    # being received does not: it is answered 503 at once.) The server must
    # cut the drain short and release the drive before Windows ends it.
    big = 64 << 20
    long_config = write_config("http-long-drain.json", 60_000, upload=big)
    proc, PORT = start(long_config)
    s, _, _ = req("PUT", FS + "/large", os.urandom(big))
    check("put a 64 MiB file", s == 200, s)
    stalled = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    stalled.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    stalled.connect(("127.0.0.1", PORT))
    stalled.sendall((f"GET {FS}/large HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                     f"Authorization: Bearer {TOKEN}\r\n\r\n").encode())
    head = stalled.recv(1024)
    check("stalled download started", head.startswith(b"HTTP/1.1 200"), head[:40])
    time.sleep(1)
    code, took = close_console(proc)
    stalled.close()
    killed = code == STATUS_CONTROL_C_EXIT or isinstance(code, str)
    check("console close mid-download: exits 1 by itself within 5 s",
          code == 1 and not killed and took < 5, (shown(code), f"{took:.2f}s"))
    check("console close mid-download: says the drain was cut short",
          any("drain cut short" in line for line in proc.err), proc.err[-3:])
    proc = restart_after_close(config, "console close mid-download")
    s, _, d = req("GET", FS + "/console-close")
    check("data survives console close mid-download", s == 200 and d == marker, s)
    stop(proc)


def stop(proc, second=False):
    """Ask for a graceful stop and check the server exits 0 within 30 s."""
    name = request_stop(proc, second)
    try:
        code = proc.wait(30)
    except subprocess.TimeoutExpired:
        proc.kill()
        code = "no exit within 30 s"
    check(f"{name} exits 0", code == 0, code)


PORT = None


def req(method, path, body=None, token=TOKEN, headers=None, *, connection=None):
    conn = connection or http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)
    h = dict(headers or {})
    if token is not None:
        h["Authorization"] = f"Bearer {token}"
    if isinstance(body, (dict, list)):
        body = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    try:
        conn.request(method, path, body=body, headers=h)
        r = conn.getresponse()
        return r.status, dict(r.getheaders()), r.read()
    finally:
        if connection is None:
            conn.close()


FS = "/v1/drives/files/fs"


def basics():
    s, h, _ = req("GET", "/healthz", token=None)
    check("healthz", s == 200, s)
    lower = {k.lower(): v for k, v in h.items()}
    check("a response carries a generated request id",
          len(lower.get("x-request-id", "")) == 32, lower.get("x-request-id"))
    s, h, _ = req("GET", "/healthz", token=None, headers={"X-Request-Id": "e2e-probe.1"})
    lower = {k.lower(): v for k, v in h.items()}
    check("a client request id is echoed", lower.get("x-request-id") == "e2e-probe.1",
          lower.get("x-request-id"))
    s, _, d = req("GET", "/readyz", token=None)
    check("readyz", s == 200 and b"ready" in d, (s, d[:60]))
    s, _, _ = req("GET", "/v1/drives", token=None)
    check("no token is refused", s == 401, s)
    s, _, _ = req("GET", "/v1/drives", token="wrong")
    check("wrong token is refused", s in (401, 403), s)
    s, _, _ = req("GET", "/v1/drives/other/fs/x")
    check("unknown drive is not found or refused", s in (401, 403, 404), s)

    s, _, _ = req("POST", "/v1/drives/files/ops/mkdir", {"path": "/a/b", "recursive": True})
    check("mkdir recursive", s == 200, s)
    payload = os.urandom(300_000)
    s, _, d = req("PUT", FS + "/a/b/f.bin", payload)
    check("put", s == 200 and json.loads(d)["bytes"] == len(payload), (s, d[:80]))
    s, _, d = req("GET", FS + "/a/b/f.bin")
    check("get matches", s == 200 and d == payload, (s, len(d)))
    s, h, d = req("GET", FS + "/a/b/f.bin", headers={"Range": "bytes=1000-1999"})
    check("range read", s == 206 and d == payload[1000:2000], (s, len(d)))
    s, h, d = req("GET", FS + "/a/b/f.bin", headers={"Range": "bytes=999999999-"})
    check("unsatisfiable range is 416", s == 416, s)
    s, h, d = req("HEAD", FS + "/a/b/f.bin")
    check("head has length, no body", s == 200 and d == b"" and h.get("content-length") == str(len(payload)), (s, h.get("content-length")))
    s, _, _ = req("PUT", FS + "/a/b/f.bin", b"short")
    s2, _, d = req("GET", FS + "/a/b/f.bin")
    check("overwrite replaces whole file", s == 200 and d == b"short", (s, s2, d[:10]))
    s, _, _ = req("POST", "/v1/drives/files/ops/truncate", {"path": "/a/b/f.bin", "length": 2})
    _, _, d = req("GET", FS + "/a/b/f.bin")
    check("truncate", s == 200 and d == b"sh", (s, d))
    s, _, _ = req("POST", "/v1/drives/files/ops/rename", {"from": "/a/b/f.bin", "to": "/a/g.bin"})
    s2, _, _ = req("GET", FS + "/a/b/f.bin")
    s3, _, d = req("GET", FS + "/a/g.bin")
    check("rename", s == 200 and s2 == 404 and d == b"sh", (s, s2, s3))
    s, _, d = req("DELETE", FS + "/a")
    check("delete non-empty dir refused", s in (400, 409), (s, d[:80]))
    s, _, _ = req("DELETE", FS + "/a/g.bin")
    s2, _, _ = req("DELETE", FS + "/a/g.bin")
    check("delete then 404", s == 204 and s2 == 404, (s, s2))
    s, _, d = req("GET", "/v1/drives/files/stat/a/b")
    check("stat dir", s == 200 and "mode" in json.loads(d), s)
    req("PUT", FS + "/a/b/listed.txt", b"listed")
    s, _, d = req("GET", "/v1/drives/files/entries/a/b")
    check("list shows the file", s == 200 and "listed.txt" in d.decode(), (s, d[:120]))
    s, _, d = req("POST", "/v1/drives/files/ops/sync")
    check("sync", s == 204, s)


def paths():
    for p in ["/../etc/passwd", "/a/../../x", "/%2e%2e/x", "/a%2F..%2F..%2Fx", "/a/%00b", "//x"]:
        s, _, d = req("GET", FS + p)
        check(f"path {p!r} refused", s in (400, 404), (s, d[:60]))
    s, _, _ = req("PUT", FS + "/caf%C3%A9.txt", b"unicode")
    s2, _, d = req("GET", FS + "/caf%C3%A9.txt")
    check("utf-8 name round-trips", s == 200 and d == b"unicode", (s, s2))


def limits():
    s, _, _ = req("PUT", FS + "/cap-exact", os.urandom(CAP))
    check("upload at the cap", s == 200, s)
    streamed = os.urandom(3 * CAP + 7)
    s, _, d = req("PUT", FS + "/streamed", streamed)
    s2, _, d2 = req("GET", FS + "/streamed")
    check("upload above the request cap is streamed and stored whole",
          s == 200 and json.loads(d)["bytes"] == len(streamed) and d2 == streamed, (s, s2, len(d2)))
    s, _, _ = req("PUT", FS + "/upload-exact", os.urandom(UPLOAD))
    check("upload at the upload limit", s == 200, s)
    s, _, d = req("PUT", FS + "/cap-over", os.urandom(UPLOAD + 1))
    check("upload over the upload limit is 413", s == 413, (s, d[:80]))
    s2, _, _ = req("GET", FS + "/cap-over")
    check("rejected upload left nothing", s2 == 404, s2)
    req("POST", "/v1/drives/files/ops/mkdir", {"path": "/many"})
    for i in range(ENTRIES):
        req("PUT", FS + f"/many/{i:04}", b"x")
    s, _, d = req("GET", "/v1/drives/files/entries/many")
    check("listing at the entry cap", s == 200 and len(json.loads(d)) == ENTRIES, (s, len(d)))
    paged, cursor, pages = [], None, 0
    while True:
        query = "?limit=7" + (f"&cursor={cursor}" if cursor else "")
        s, _, d = req("GET", "/v1/drives/files/entries/many" + query)
        if s != 200:
            break
        page = json.loads(d)
        paged += [entry["name"] for entry in page["entries"]]
        cursor = page.get("next_cursor")
        pages += 1
        if not cursor or pages > ENTRIES:
            break
    check("paginated listing returns every entry once, in name order",
          s == 200 and paged == [f"{i:04}" for i in range(ENTRIES)], (s, pages, len(paged)))
    s, _, d = req("GET", "/v1/drives/files/entries/many?limit=0")
    check("bad limit is 400 EINVAL", s == 400 and json.loads(d)["error"]["code"] == "EINVAL", (s, d[:80]))
    req("PUT", FS + "/many/extra", b"x")
    s, _, d = req("GET", "/v1/drives/files/entries/many")
    check("listing over the entry cap refused, not truncated", s >= 400, (s, d[:100]))


def latency_percentiles(samples):
    """Nearest-rank percentiles of successful requests, in milliseconds."""
    if not samples:
        return ()
    ordered = sorted(samples)
    return tuple(ordered[(len(ordered) * p + 99) // 100 - 1] for p in (50, 95, 99))


def format_latency(values):
    return "".join(f" p{p}={ms:.2f}ms" for p, ms in zip((50, 95, 99), values))


def measure_batch(name, count, operation):
    """Use one connection per client and time responses through validation.

    The first request includes connecting. Fresh-socket concurrency is
    checked separately. Opening thousands of sockets here can exhaust
    the Windows client's network buffers before it finishes the probe.
    """
    clients = 32

    def run(client):
        results = []
        with closing(http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)) as conn:
            for index in range(client * count // clients, (client + 1) * count // clients):
                start = time.perf_counter()
                ok = operation(index, conn)
                results.append((ok, (time.perf_counter() - start) * 1000))
        return results

    start = time.perf_counter()
    with cf.ThreadPoolExecutor(clients) as pool:
        results = [result for batch in pool.map(run, range(clients)) for result in batch]
    elapsed = time.perf_counter() - start
    samples = [ms for ok, ms in results if ok]
    good = len(samples)
    detail = f"{good}/{count} ok in {elapsed:.2f}s ({good / elapsed:.0f}/s)"
    check(name, good == count, detail + format_latency(latency_percentiles(samples)))


def profile_writes(port, workers, payloads, label, readers):
    # Start after all warmups. Keep readback out of even the slowest PUTs.
    times = []
    done = threading.Event()
    warmup = os.urandom(args.put_bytes) if args.same_file else b"warmup"
    versions = set(payloads) | {warmup} if args.same_file and readers else None
    observed = [None] * workers

    def finish():
        times.append(time.perf_counter())
        done.set()

    clients = workers + readers
    ready = threading.Barrier(clients, action=lambda: times.append(time.perf_counter()), timeout=30)
    finished = threading.Barrier(workers, action=finish, timeout=30)

    def run(worker):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        samples = []
        try:
            if worker >= workers:
                path = FS + ("/client-0" if args.same_file else f"/reader-{worker}")
                content = warmup if args.same_file else payloads[0][:args.read_bytes or 16384]
                status, _, _ = req("PUT", path, content, connection=conn)
                ready.wait()
                while status == 200 and not done.is_set():
                    start = time.perf_counter()
                    status, _, data = req("GET", path, connection=conn)
                    valid = data in versions if versions is not None else data == content
                    if status != 200 or not valid:
                        print(f"Rejected GET {label} status={status} bytes={len(data)} "
                              f"complete_version={valid}", flush=True)
                        return samples, False
                    # Check the last GET even if it ran past the final PUT,
                    # but count only requests inside the timed interval.
                    if not done.is_set():
                        samples.append((time.perf_counter() - start) * 1000)
                return samples, status == 200
            path = FS + f"/client-{0 if args.same_file else worker}"
            writes = payloads[worker::workers]
            status, _, _ = req("PUT", path, warmup, connection=conn)
            ready.wait()
            if status == 200:
                for payload in writes:
                    start = time.perf_counter()
                    status, _, data = req("PUT", path, payload, connection=conn)
                    if status != 200 or json.loads(data).get("bytes") != len(payload):
                        break
                    samples.append((time.perf_counter() - start) * 1000)
            finished.wait()
            if len(samples) != len(writes):
                return samples, False
            status, _, data = req("GET", path, connection=conn)
            if args.same_file:
                # Each writer awaited the preceding reply. Only a writer's
                # last payload can be the final version after the barrier.
                observed[worker] = data
                return samples, status == 200 and data in payloads[-workers:]
            return samples, status == 200 and data == writes[-1]
        except Exception:
            done.set()
            ready.abort()
            finished.abort()
            raise
        finally:
            conn.close()

    with cf.ThreadPoolExecutor(clients) as pool:
        results = list(pool.map(run, range(clients)))
    elapsed = times[1] - times[0]
    samples = [ms for batch, _ in results[:workers] for ms in batch]
    verified = sum(ok for _, ok in results[:workers])
    final_files = payloads[-workers:]
    if args.same_file:
        # Everyone must see the same winner. Reopen must see that exact
        # winner too, even though the order of responses can vary.
        verified = int(verified == workers and len(set(observed)) == 1)
        final_files = observed[:1]
    rate = len(samples) / elapsed
    percentiles = latency_percentiles(samples)
    check(f"writers={workers} {label}", len(samples) == len(payloads) and verified == len(final_files),
          f"{len(samples)} PUTs, {verified} verified files, {rate:.1f}/s" + format_latency(percentiles))
    metrics = {"PUT": (rate, *percentiles)}
    if readers:
        reads = [ms for batch, _ in results[workers:] for ms in batch]
        rate = len(reads) / elapsed
        percentiles = latency_percentiles(reads)
        check(f"writers={workers} readers={readers} {label}", bool(reads) and all(ok for _, ok in results[workers:]),
              f"{len(reads)} verified GETs, {rate:.1f}/s" + format_latency(percentiles))
        metrics["GET"] = (rate, *percentiles)
    return metrics, final_files


def profile_wal(work, initialize, block_page_bytes=None):
    import sqlite3
    files = ["drive.db"] if args.snapshot else ["meta.db", "blocks.db"]
    for name in files:
        with closing(sqlite3.connect(os.path.join(work, "state", name))) as db:
            pragma = "PRAGMA journal_mode=WAL" if initialize else "PRAGMA journal_mode"
            if db.execute(pragma).fetchone()[0].lower() != "wal":
                raise RuntimeError(f"expected WAL on {name}")
            if name == "blocks.db" and args.block_page_bytes is not None:
                actual = db.execute("PRAGMA page_size").fetchone()[0]
                if block_page_bytes is not None and actual != block_page_bytes:
                    raise RuntimeError(f"expected {block_page_bytes}-byte pages on {name}, got {actual}")
                length = os.path.getsize(os.path.join(work, "state", name))
                print(f"WAL block_page_bytes={actual} block_file_bytes={length}", flush=True)


def write_profile():
    os.makedirs(WORK, exist_ok=True)
    builds = [("current", BIN)]
    if args.baseline:
        builds.insert(0, ("baseline", executable(args.baseline)))
    elif args.block_page_bytes is not None:
        builds.insert(0, ("baseline", BIN))
    # Rotate the loads and alternate which build runs first. Each pair
    # overwrites the same paths with the same pre-generated random bytes.
    loads = [args.writers] if args.writers else [1, 8, 32]
    results = {}
    for trial in range(args.trials or 3):
        for workers in loads:
            payloads = [os.urandom(args.put_bytes) for _ in range(args.writes)]
            for name, binary in builds:
                with tempfile.TemporaryDirectory(dir=WORK) as work:
                    wal = args.wal and (name == "current" or not args.baseline)
                    pages = args.block_page_bytes if name == "current" else None
                    local = args.local_journal and name == "current"
                    config = write_config(work=work, chunk=args.chunk_bytes, wal=wal,
                                          block_page_bytes=pages, local_journal=local)
                    if args.existing_wal:
                        profile_wal(work, initialize=True)
                    proc, port = start(config, binary)
                    try:
                        metrics, final_files = profile_writes(
                            port, workers, payloads, f"{name} trial={trial + 1}", args.readers or 0)
                        for operation, row in metrics.items():
                            results.setdefault((workers, name, operation), []).append(row)
                    finally:
                        stop(proc)
                    if os.environ.get("MOUNT_RS_TRACE_REQUESTS") == "1":
                        sys.stderr.writelines(line for line in proc.err
                                             if line.startswith("MOUNT_RS_REQUEST_TRACE "))
                    if wal or args.existing_wal:
                        profile_wal(work, initialize=False, block_page_bytes=pages)
                    if local:
                        for file in ("blocks.pack", "metadata.log"):
                            if os.path.getsize(os.path.join(work, "state", "volume", file)) < 4096:
                                raise RuntimeError(f"short local journal file {file}")
                        length = os.path.getsize(os.path.join(work, "state", "volume", "blocks.pack"))
                        print(f"JOURNAL block_file_bytes={length}", flush=True)
                    # Verify publication from a new process without any of
                    # the original process's cached data or live handles.
                    proc, port = start(config, binary)
                    try:
                        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=30)) as conn:
                            verified = 0
                            for i, expected in enumerate(final_files):
                                status, _, data = req("GET", FS + f"/client-{i}", connection=conn)
                                verified += status == 200 and data == expected
                            check(f"reopened {name} trial={trial + 1}", verified == len(final_files),
                                  f"{verified} verified files")
                    finally:
                        stop(proc)
            del payloads
        loads = loads[1:] + loads[:1]
        builds.reverse()
    if not failures:
        for (workers, name, operation), rows in sorted(results.items()):
            rate, *percentiles = map(statistics.median, zip(*rows))
            print(f"MEDIAN writers={workers} {name} {operation} trials={len(rows)} {rate:.1f}/s"
                  + format_latency(percentiles))


def audit_append_tags(path, chunk, size, receipts):
    """Reconstruct every returned tag, including versions no GET saw."""
    import struct

    with open(path, "rb") as pack:
        page = pack.read(4096)
        assert len(page) == 4096
        volume = page[8:24].hex()
        blocks = {}
        while True:
            offset = pack.tell()
            data = pack.read(chunk)
            if not data:
                break
            assert len(data) == chunk
            digest = hashlib.sha256(data).hexdigest()
            # Each write has independent random bytes. Every complete
            # block in this append-only pack must identify just one PUT.
            assert digest not in blocks
            blocks[digest] = f"j{volume}{offset:016x}{chunk:08x}{digest}".encode("ascii")

    for tag, pieces in receipts:
        layout = hashlib.sha256(b"mount-rs layout tag 1\x00" + struct.pack("<Q", size))
        for index, digest in enumerate(pieces):
            block = blocks.pop(digest)
            layout.update(struct.pack("<QQQQ", index * chunk, 0, chunk, len(block)))
            layout.update(block)
        expected = '"' + layout.hexdigest()[:32] + '"'
        assert tag == expected, (tag, expected)
    assert not blocks, "found blocks outside acknowledged replacements"


def check_journal_tags():
    """Keep the integrity checks separate from the write timing profile."""
    os.makedirs(WORK, exist_ok=True)
    for chunk in (16384, 65536):
        if args.check_journal_pressure:
            for readers, cached in ((4, True), (8, True), (32, True), (4, False), (32, False)):
                check_replacements(chunk, readers, cached, reuse=True, pressure=True)
        else:
            for reuse in (False, True):
                check_replacements(chunk, 4, True, reuse=reuse, pressure=False)


def check_replacements(chunk, readers, cached, *, reuse, pressure):
    size, writers = 128 * 1024, 32
    per_writer = 32 if pressure else 8
    pack_limit = 4096 + 2 * size
    path = FS + "/target"

    def connect():
        return http.client.HTTPConnection("127.0.0.1", port, timeout=30)

    def version(headers, data):
        tag = {k.lower(): v for k, v in headers.items()}["etag"]
        assert re.fullmatch(r'"[0-9a-f]{32}"', tag), tag
        assert len(data) == size
        return tag, hashlib.sha256(data).digest()

    def read(conn):
        status, headers, data = req("GET", path, connection=conn)
        assert status == 200, status
        return version(headers, data)

    def replace(conn, conditions=None):
        data = os.urandom(size)
        status, headers, body = req("PUT", path, data, headers=conditions, connection=conn)
        if (conditions and status == 412) or (pressure and status == 507):
            return None
        assert status == 200 and json.loads(body)["bytes"] == size, status
        result = version(headers, data)
        if not reuse:
            pieces = [hashlib.sha256(data[i:i + chunk]).hexdigest() for i in range(0, size, chunk)]
            with receipt_lock:
                receipts.append((result[0], pieces))
        return result

    def run(worker):
        try:
            with closing(connect()) as conn:
                assert read(conn) == initial
                ready.wait()
                if worker >= writers:
                    seen = []
                    while not done.is_set() or not seen:
                        seen.append(read(conn))
                    return seen
                replies = [replace(conn) for _ in range(per_writer)]
                finish.wait()
                return replies
        except BaseException:
            done.set()
            ready.abort()
            finish.abort()
            raise

    def conditional_races(conn, final):
        def contend(_):
            with closing(connect()) as other:
                together.wait()
                return replace(other, condition)

        # A PUT with a missing tail must not interfere with a
        # replacement or become visible after the socket closes.
        with closing(connect()) as incomplete:
            incomplete.putrequest("PUT", path)
            incomplete.putheader("Authorization", "Bearer " + TOKEN)
            incomplete.putheader("Content-Length", str(size))
            incomplete.endheaders()
            incomplete.send(os.urandom(size // 2))
            for create in [False, True] * 4:
                condition = {"If-Match": final[0]}
                if create:
                    assert req("DELETE", path, headers=condition, connection=conn)[0] == 204
                    condition = {"If-None-Match": "*"}
                together = threading.Barrier(writers, timeout=30)
                with cf.ThreadPoolExecutor(writers) as pool:
                    replies = list(pool.map(contend, range(writers)))
                [final] = [value for value in replies if value is not None]
                assert read(conn) == final
        assert read(conn) == final
        return final

    with tempfile.TemporaryDirectory(dir=WORK) as work:
        config = write_config(work=work, chunk=chunk, local_journal=True, timeout_ms=15000)
        with open(config) as f:
            cfg = json.load(f)
        storage = cfg["http"]["drives"][0]["driver"]["storage"]
        journal = storage["local_journal"]
        journal["paired_checkpoints"] = True
        if reuse:
            journal["reuse_after_bytes"] = 65536
        if pressure:
            journal["block_max_bytes"] = pack_limit
        if cached:
            storage["block_cache"] = {"max_entries": 12, "max_bytes": 786432}
        with open(config, "w") as f:
            json.dump(cfg, f)

        receipts, receipt_lock = [], threading.Lock()
        ready = threading.Barrier(writers + readers, timeout=30)
        done = threading.Event()
        finish = threading.Barrier(writers, action=done.set, timeout=30)
        proc, port = start(config)
        try:
            with closing(connect()) as conn:
                initial = replace(conn)
                assert initial is not None
            with cf.ThreadPoolExecutor(writers + readers) as pool:
                groups = list(pool.map(run, range(writers + readers)))
            successes = [[v for v in group if v is not None] for group in groups[:writers]]
            accepted = sum(map(len, successes))
            refused = writers * per_writer - accepted
            known = dict([initial] + [v for group in successes for v in group])
            assert accepted and len(known) == accepted + 1
            for group in groups[writers:]:
                for tag, digest in group:
                    assert known[tag] == digest
            with closing(connect()) as conn:
                final = read(conn)
                assert final in [w[-1] for w in successes if w]
                if pressure:
                    # An oversized write cannot fit even after every reader closes.
                    status = req("PUT", path, os.urandom(3 * size), connection=conn)[0]
                    assert status == 507 and read(conn) == final
                else:
                    assert refused == 0
                    final = conditional_races(conn, final)
        finally:
            stop(proc)

        pack = os.path.join(work, "state", "volume", "blocks.pack")
        if pressure:
            assert 4096 < os.path.getsize(pack) <= pack_limit
        if not reuse:
            assert len(receipts) == accepted + 9
            audit_append_tags(pack, chunk, size, receipts)
        proc, port = start(config)
        try:
            with closing(connect()) as conn:
                assert read(conn) == final
                assert req("DELETE", path, headers={"If-Match": final[0]}, connection=conn)[0] == 204
                assert req("GET", path, connection=conn)[0] == 404
        finally:
            stop(proc)
        check(f"journal tags chunk={chunk} reuse={reuse} readers={readers} cache={cached}", not failures,
              f"{accepted} concurrent PUTs accepted, {refused} full, {sum(map(len, groups[writers:]))} GETs")


def check_blocked_download(chunk, *, disconnect=False):
    """Pause an older GET on a two-version drive through a burst of 32 PUTs."""
    path = FS + "/blocked"
    large = 8 << 20
    size = 128 << 10
    limit = 4096 + large + size
    writers = 32
    first = os.urandom(large)
    current = os.urandom(size)
    final = os.urandom(size)

    def connect():
        return http.client.HTTPConnection("127.0.0.1", port, timeout=30)

    def version(conn, method, data, expected=None):
        status, headers, body = req(method, path, data if method == "PUT" else None, connection=conn)
        assert status == 200, (status, body[:120])
        if method == "GET":
            assert body == data
        else:
            assert json.loads(body)["bytes"] == len(data)
        tag = {k.lower(): v for k, v in headers.items()}["etag"]
        assert re.fullmatch(r'"[0-9a-f]{32}"', tag), tag
        assert expected is None or expected == tag
        return tag

    def race(data):
        try:
            with closing(connect()) as conn:
                version(conn, "GET", current, active)
                ready.wait()
                start_ns = time.monotonic_ns()
                status, _, _ = req("PUT", path, data, connection=conn)
                end_ns = time.monotonic_ns()
                assert status == 507, (status, "expected a pinned GET, check socket buffering")
                return start_ns, end_ns
        except BaseException:
            ready.abort()
            raise

    with tempfile.TemporaryDirectory(dir=WORK) as work:
        config = write_config(work=work, chunk=chunk, local_journal=True, timeout_ms=30000, upload=large)
        with open(config) as f:
            cfg = json.load(f)
        storage = cfg["http"]["drives"][0]["driver"]["storage"]
        storage["local_journal"].update(paired_checkpoints=True, reuse_after_bytes=65536, block_max_bytes=limit)
        storage["block_cache"] = {"max_entries": 12, "max_bytes": 786432}
        with open(config, "w") as f:
            json.dump(cfg, f)
        ready = threading.Barrier(writers, timeout=30)
        proc, port = start(config)
        try:
            with closing(connect()) as conn:
                old = version(conn, "PUT", first)
                with closing(connect()) as slow:
                    # Constrain the advertised window before the handshake.
                    slow.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    slow.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
                    slow.sock.settimeout(30)
                    slow.sock.connect(("127.0.0.1", port))
                    slow.request("GET", path, headers={"Authorization": "Bearer " + TOKEN})
                    with slow.getresponse() as response:
                        assert response.status == 200
                        assert response.getheader("ETag") == old
                        assert response.read(1) == first[:1]
                        active = version(conn, "PUT", current)
                        data = [os.urandom(size) for _ in range(writers)]
                        with cf.ThreadPoolExecutor(writers) as pool:
                            intervals = list(pool.map(race, data))
                        version(conn, "GET", current, active)
                        if not disconnect:
                            assert response.read() == first[1:]
                # An aborted connection can take time to release the server's handle.
                start_ns = time.monotonic_ns()
                retried = 0
                while True:
                    status, headers, body = req("PUT", path, final, connection=conn)
                    if status == 200:
                        assert json.loads(body)["bytes"] == size
                        tag = {k.lower(): v for k, v in headers.items()}["etag"]
                        break
                    assert status == 507 and time.monotonic_ns() - start_ns < 5_000_000_000, (status, retried)
                    retried += 1
                    version(conn, "GET", current, active)
                    time.sleep(0.005)
                recovery = time.monotonic_ns() - start_ns
                version(conn, "GET", final, tag)
        finally:
            stop(proc)
        pack = os.path.join(work, "state", "volume", "blocks.pack")
        assert os.path.getsize(pack) == limit
        proc, port = start(config)
        try:
            with closing(connect()) as conn:
                version(conn, "GET", final, tag)
                assert req("DELETE", path, headers={"If-Match": tag}, connection=conn)[0] == 204
                assert req("GET", path, connection=conn)[0] == 404
        finally:
            stop(proc)
        span = max(b for a, b in intervals) - min(a for a, b in intervals)
        durations = [b - a for a, b in intervals]
        check(f"blocked GET chunk={chunk} disconnect={disconnect}", not failures,
              f"{writers} full, burst {span} ns, median {int(statistics.median(durations))} ns, "
              f"max {max(durations)} ns, recovery {recovery} ns, retries {retried}")


def concurrency():
    req("POST", "/v1/drives/files/ops/mkdir", {"path": "/conc"})
    blobs = {i: os.urandom(50_000 + i) for i in range(64)}

    def put(i):
        return req("PUT", FS + f"/conc/{i}", blobs[i])[0]

    with cf.ThreadPoolExecutor(32) as pool:
        statuses = list(pool.map(put, blobs))
    check("64 parallel distinct puts", all(s == 200 for s in statuses), sorted(set(statuses)))

    def get(i, connection=None):
        s, _, d = req("GET", FS + f"/conc/{i}", connection=connection)
        return s == 200 and d == blobs[i]

    with cf.ThreadPoolExecutor(32) as pool:
        ok = list(pool.map(get, list(blobs) * 4))
    check("256 parallel reads match", all(ok), ok.count(False))

    versions = [bytes([v]) * 200_000 for v in range(16)]

    def put_same(v):
        return req("PUT", FS + "/conc/same", versions[v])[0]

    with cf.ThreadPoolExecutor(16) as pool:
        statuses = list(pool.map(put_same, range(16)))
    s, _, d = req("GET", FS + "/conc/same")
    check("racing puts to one file leave one whole version",
          all(x == 200 for x in statuses) and d in versions, (sorted(set(statuses)), len(d), len(set(d))))

    measure_batch("2000 reads of ~50 KB over 32 persistent clients", 2000,
                  lambda i, conn: get(i % len(blobs), conn))

    payload = b"y" * 4096

    def put_small(i, conn):
        status, _, data = req("PUT", FS + f"/conc/w{i % 128}", payload, connection=conn)
        return status == 200 and json.loads(data).get("bytes") == len(payload)

    measure_batch("1000 4 KiB writes over 32 persistent clients", 1000, put_small)


def shutdown_and_restart(proc, config):
    global PORT
    marker = os.urandom(100_000)
    s, _, _ = req("PUT", FS + "/durable", marker)
    check("put before shutdown", s == 200, s)
    big = os.urandom(CAP)
    result = {}

    def slow_put():
        try:
            result["status"] = req("PUT", FS + "/inflight", big)[0]
        except Exception as error:  # connection closed counts as not acknowledged
            result["status"] = repr(error)

    t = threading.Thread(target=slow_put)
    t.start()
    time.sleep(0.01)
    stop(proc)
    t.join(30)
    proc2, PORT = start(config)
    s, _, d = req("GET", FS + "/durable")
    check("data survives restart", s == 200 and d == marker, s)
    s, _, d = req("GET", FS + "/inflight")
    acked = result.get("status") == 200
    check("in-flight upload: acknowledged means stored, else absent or whole",
          (acked and s == 200 and d == big) or (not acked and (s == 404 or d == big)),
          (result.get("status"), s, len(d)))
    if not SMOKE:
        s, _, d = req("GET", FS + "/conc/7")
        check("earlier files survive restart", s == 200 and len(d) == 50_007, s)
    return proc2


def main():
    global PORT
    version = subprocess.run([BIN, "--version"], capture_output=True, text=True, timeout=30)
    check("--version", version.returncode == 0 and version.stdout.startswith("mount-rs "),
          (version.returncode, version.stdout.strip()))
    config = write_config()
    proc, PORT = start(config)
    stopped = False
    try:
        basics()
        if not SMOKE:
            paths()
            limits()
            concurrency()
        proc = shutdown_and_restart(proc, config)
        # A second instance on the same storage must refuse to start.
        env = dict(os.environ, E2E_TOKEN=TOKEN)
        second = subprocess.run([BIN, "serve-http", "--config", config], env=env,
                                capture_output=True, text=True, timeout=30)
        check("second instance on the same drive refuses", second.returncode != 0,
              (second.returncode, second.stderr.strip()[-120:]))
        # The other stop an operator has: SIGINT on Unix, Ctrl-Break on Windows.
        stopped = True
        stop(proc, second=True)
        if WINDOWS and not SMOKE:
            console_close(config)
    finally:
        if not stopped and proc.poll() is None:
            proc.kill()
            proc.wait(30)
    print("FAILURES:", failures if failures else "none")
    sys.exit(1 if failures else 0)


if args.check_journal_stall:
    os.makedirs(WORK, exist_ok=True)
    for chunk in (16384, 65536):
        for disconnect in (False, True):
            check_blocked_download(chunk, disconnect=disconnect)
    sys.exit(1 if failures else 0)
if args.check_journal_tags or args.check_journal_pressure:
    check_journal_tags()
    sys.exit(1 if failures else 0)
if WRITE_PROFILE:
    write_profile()
    sys.exit(1 if failures else 0)
main()
