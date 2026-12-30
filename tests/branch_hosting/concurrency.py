#!/usr/bin/env python3
"""Several SQLite processes on one kernel mount, followed by a cold handoff."""
import argparse
import hashlib
import multiprocessing
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import time

from cluster import Cluster
from run import hosted, report, report_run, require
import sqlite


def payload(index):
    # A 1 x 64 and 4 x 16 run use the same bytes and checkpoint cadence.
    return hashlib.shake_256(f"entry-{index}".encode()).digest(4096 + index % 16)


def check_snapshot(db, *, busy_seconds=0):
    deadline = time.monotonic() + busy_seconds
    retries = 0
    while True:
        db.execute("BEGIN")
        try:
            total, = db.execute("SELECT total FROM balance").fetchone()
            actual, = db.execute("SELECT count(*) FROM events").fetchone()
        except sqlite3.OperationalError as error:
            # A DELETE writer can hold an exclusive lock past busy_timeout.
            # Discard the complete read transaction before trying again.
            if db.in_transaction:
                db.execute("ROLLBACK")
            code = getattr(error, "sqlite_errorcode", 0)
            if (code & 255) != sqlite3.SQLITE_BUSY or time.monotonic() >= deadline:
                raise
            retries += 1
            time.sleep(0.01)
            continue
        db.execute("COMMIT")
        require(total == actual, "reader observed a partially committed transaction")
        return total, retries


def participant(pipe, gate, start_event, done, path, journal, client, count, writers):
    with sqlite.connect(path, journal) as db:
        db.execute("PRAGMA busy_timeout=1500")
        if journal == "DELETE":
            db.execute("PRAGMA synchronous=EXTRA")
            require(sqlite.scalar(db, "PRAGMA synchronous") == 3, "EXTRA not active")
        gate.wait(timeout=60)
        require(start_event.wait(timeout=60), "missing start signal")
        if client == 0:
            previous, snapshots, intermediate, busy = 0, 0, 0, 0
            while True:
                total, retries = check_snapshot(db, busy_seconds=30)
                require(previous <= total <= count * writers, "committed ledger regressed or overflowed")
                previous = total
                snapshots += 1
                intermediate += int(0 < total < count * writers)
                busy += retries
                if done.wait(0.01):
                    break
            final, _ = check_snapshot(db)
            pipe.send(dict(snapshots=snapshots, intermediate=intermediate, busy=busy, total=final))
        else:
            samples, busy = [], 0
            begins, commits, checkpoints = [], [], []
            deadline = time.monotonic() + 180
            for seq in range(count):
                index = (client - 1) * count + seq
                data = payload(index)
                start = time.perf_counter_ns()
                while True:
                    try:
                        db.execute("BEGIN IMMEDIATE")
                    except sqlite3.OperationalError as error:
                        # No retry after a write, COMMIT or an I/O error.
                        code = getattr(error, "sqlite_errorcode", 0)
                        if (code & 255) != sqlite3.SQLITE_BUSY or time.monotonic() > deadline:
                            raise
                        busy += 1
                        continue
                    break
                begins.append(time.perf_counter_ns() - start)
                db.execute("INSERT INTO events VALUES (?, ?, ?)", (client, seq, data))
                db.execute("UPDATE balance SET total=total+1")
                committing = time.perf_counter_ns()
                db.execute("COMMIT")
                finished = time.perf_counter_ns()
                commits.append(finished - committing)
                samples.append(finished - start)
                if journal == "WAL" and index % 4 == 3:
                    db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                    checkpoints.append(time.perf_counter_ns() - finished)
            pipe.send(dict(samples=samples, begins=begins, commits=commits, checkpoints=checkpoints,
                           transaction_ms=sqlite.latencies(samples), busy=busy))
        # Leave descriptors, the WAL and its shared-memory index open. A
        # successful final close must not be what preserves the last commit.
        pipe.recv()


def receive(pipe, role, timeout):
    require(pipe.poll(timeout), f"{role} stalled")
    try:
        return pipe.recv()
    except EOFError as error:
        raise RuntimeError(f"{role} exited without reporting a result") from error


def drive(root, journal, writers, count):
    path, _ = sqlite.database(root / "concurrent", "seed")
    with sqlite.connect(path, journal, create=True) as db:
        db.executescript("""
            CREATE TABLE balance(total INTEGER NOT NULL);
            INSERT INTO balance VALUES (0);
            CREATE TABLE events(client INTEGER, seq INTEGER, payload BLOB NOT NULL,
                                PRIMARY KEY(client, seq));
        """)
    ctx = multiprocessing.get_context("spawn")
    gate = ctx.Barrier(writers + 2)
    start_event = ctx.Event()
    done = ctx.Event()
    running = []
    try:
        for number in range(writers + 1):
            parent, child = ctx.Pipe()
            process = ctx.Process(target=participant, daemon=True,
                                  args=(child, gate, start_event, done, path, journal, number, count, writers))
            process.start()
            child.close()
            running.append((process, parent))
        gate.wait(timeout=60)
        started = time.monotonic()
        start_event.set()
        metrics = [receive(pipe, f"writer {n}", 240) for n, (_, pipe) in enumerate(running[1:], 1)]
        elapsed = time.monotonic() - started
        done.set()
        _, reader = running[0]
        audit = receive(reader, "auditing reader", 60)
        require(audit["total"] == writers * count and audit["snapshots"] > 0,
                "reader did not see all acknowledged transactions")
        timings = {}
        for key, label in (("samples", "transaction"), ("begins", "begin"),
                           ("commits", "commit"), ("checkpoints", "checkpoint")):
            samples = [ns for m in metrics for ns in m.pop(key)]
            expected = writers * count
            if key == "checkpoints":
                expected = expected // 4 if journal == "WAL" else 0
            require(len(samples) == expected, f"incomplete {label} series")
            if samples:
                timings[label + "_ms"] = sqlite.latencies(samples)
        report(reader=audit, transactions_per_second=writers * count / elapsed,
               writers=metrics, **timings)
    finally:
        for process, _ in running:
            if process.is_alive():
                process.kill()
        for process, pipe in running:
            process.join(timeout=15)
            pipe.close()
    require(all(p.exitcode == -signal.SIGKILL for p, _ in running), "a database process exited early")
    verify(root, journal, writers, count)


def verify(root, journal, writers, count, compact=False):
    path, _ = sqlite.database(root / "concurrent", "verify")
    with sqlite.connect(path, journal) as db:
        if compact:
            db.execute("VACUUM")
        sqlite.integrity(db)
        total, _ = check_snapshot(db)
        require(total == writers * count, "missing committed rows")
        rows = iter(db.execute("SELECT * FROM events ORDER BY client, seq"))
        for client in range(1, writers + 1):
            for seq in range(count):
                index = (client - 1) * count + seq
                require(next(rows) == (client, seq, payload(index)), "lost or changed row")
        require(next(rows, None) is None, "unexpected row")
        sqlite.checkpoint(db, journal)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--journal", choices=["WAL", "DELETE"], required=True)
    parser.add_argument("--transport", choices=["fuse", "nfs"], required=True)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--transactions", type=int, default=16)
    parser.add_argument("--buffered", action="store_true")
    parser.add_argument("--packed", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0 or not 1 <= args.writers <= 16 or not 1 <= args.transactions <= 256:
        parser.error("run unprivileged with 1..16 writers and 1..256 transactions each")
    os.umask(0o077)
    home = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="concurrent-")).resolve()
    report_run(args.binary, home, transport=args.transport, journal=args.journal, buffered=args.buffered,
               writers=args.writers, count=args.transactions, packed=args.packed,
               synchronous="EXTRA" if args.journal == "DELETE" else "FULL",
               sqlite=sqlite3.sqlite_version)
    c = Cluster(args.binary, home, args.transport, packed=args.packed,
                deferred=True, buffered=args.buffered)
    settings = args.journal, args.writers, args.transactions
    with c.serve("catalog", c.coordinator()), hosted(c, "east") as root:
        drive(root, *settings)
    with c.serve("catalog", c.coordinator()), hosted(c, "west", cached=False) as root:
        verify(root, *settings, compact=True)
    with c.serve("catalog", c.coordinator()), hosted(c, "east", cached=False) as root:
        verify(root, *settings)
    report(result="pass", compacted=True, cold_reopens=2)


if __name__ == "__main__":
    main()
