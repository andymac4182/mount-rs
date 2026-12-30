"""Exercise a real SQLite file on a single writable branch mount.

Use a fresh directory for seed and a separate one per journal mode. Run bench
once on a seeded source or in a fresh directory for an isolated measurement.
After a remount use verify-bench with the same --transactions count.
After seed, unmount, fork the closed database, mutate the clone, then verify the
source and verify-mutated on the clone. A mode downgrade is a failed run.
SIGKILL here tests a database process crash. Host and server loss need their
own external fault injection.
"""

import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import math
import multiprocessing
import os
from pathlib import Path
import signal
import sqlite3
import stat
import time


PAGE = 4096
WORKLOAD_ID = 0x4D525331
SPILL_ROWS = 16
TIMEOUT = 90


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def database(root, phase):
    if phase in ("seed", "bench"):
        root.mkdir(mode=0o700, exist_ok=True)
    require(root.is_dir() and not root.is_symlink(), "expected a private test directory")
    path = root.resolve() / "workload.sqlite"
    create = phase == "seed" or (phase == "bench" and not path.exists())
    for suffix in ("", "-journal", "-wal", "-shm"):
        entry = Path(str(path) + suffix)
        try:
            info = entry.lstat()
        except FileNotFoundError:
            continue
        require(not create, f"refusing to overwrite {entry}")
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, f"unsafe file {entry}")
    if create:
        path.touch(mode=0o600, exist_ok=False)
    return path, create


def scalar(db, sql):
    return db.execute(sql).fetchone()[0]


@contextmanager
def connect(path, journal, create=False, *, synchronous="FULL"):
    # mode=rw makes a lost or misrouted database an error even during recovery.
    uri = path.as_uri() + "?mode=rw"
    with closing(sqlite3.connect(uri, uri=True, isolation_level=None, timeout=0.25)) as db:
        if create:
            db.execute(f"PRAGMA page_size={PAGE}")
        mode = scalar(db, "PRAGMA journal_mode" + ("=" + journal if create else "")).upper()
        require(mode == journal, f"requested journal {journal}, SQLite selected {mode}")
        level = {"FULL": 2, "EXTRA": 3}[synchronous]
        db.execute(f"PRAGMA synchronous={level}")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA wal_autocheckpoint=0")
        require(scalar(db, "PRAGMA synchronous") == level, f"{synchronous} not enabled")
        require(scalar(db, "PRAGMA foreign_keys") == 1, "foreign keys not enabled")
        require(scalar(db, "PRAGMA page_size") == PAGE, "unexpected SQLite page size")
        if create:
            db.execute(f"PRAGMA application_id={WORKLOAD_ID}")
        require(scalar(db, "PRAGMA application_id") == WORKLOAD_ID, "wrong database")
        yield db


def integrity(db):
    require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "integrity check failed")
    require(db.execute("PRAGMA foreign_key_check").fetchone() is None, "dangling foreign key")


def checkpoint(db, journal):
    if journal == "WAL":
        result = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        require(result == (0, 0, 0), f"WAL checkpoint did not drain: {result}")


def payload(row, size):
    return hashlib.shake_256(str(row).encode()).digest(size)


def sparse(stage):
    # Long zero runs, with small changes crossing page and 64 KiB chunk edges.
    data = bytearray(65536 + 121)
    for edge in (PAGE, 65536):
        data[edge - 4:edge + 4] = stage.encode().ljust(8, b".")
    data[-1] = 255
    return bytes(data)


def records(stage):
    yield 1, sparse(stage)
    if stage != "base":
        for row in range(2, 2 + SPILL_ROWS):
            if stage != "clone" or row % 2:
                yield row, payload(row, 2 * PAGE + row)
    if stage == "clone":
        yield 100, payload(100, PAGE + 1)


def verify(db, stage):
    integrity(db)
    require(db.execute("SELECT * FROM state").fetchall() == [(1, stage)],
            f"expected {stage} state")
    actual = db.execute("SELECT id, parent, body FROM items ORDER BY id").fetchall()
    expected = [(row, 1, body) for row, body in records(stage)]
    require(actual == expected, f"{stage} data differs, found {len(actual)} rows")
    return len(actual)


def receive(pipe):
    if not pipe.poll(TIMEOUT):
        raise TimeoutError("SQLite writer handshake timed out")
    event = pipe.recv()
    if isinstance(event, dict) and "error" in event:
        raise RuntimeError(f"SQLite writer failed: {event['error']}")
    return event


def writer(pipe, path, journal, commit, synchronous):
    try:
        with connect(path, journal, synchronous=synchronous) as db:
            db.execute("PRAGMA cache_size=8")
            db.execute("PRAGMA cache_spill=ON")
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE state SET stage='source'")
            pipe.send("reserved")
            require(receive(pipe) == "spill", "writer missing spill request")
            # Force dirty pages out before termination, even for the aborted write.
            rows = records("source")
            db.execute("UPDATE items SET body=? WHERE id=1", (next(rows)[1],))
            db.executemany("INSERT INTO items VALUES (?, 1, ?)", rows)
            sidecar = Path(str(path) + ("-wal" if journal == "WAL" else "-journal"))
            length = sidecar.stat().st_size
            require(length > PAGE, f"no spill to {sidecar.name}")
            if commit:
                db.execute("COMMIT")
            pipe.send(("committed" if commit else "uncommitted", length))
            # Keep the only database handle open until the parent kills us.
            receive(pipe)
    except Exception as error:
        pipe.send({"error": str(error)})


def expect_busy(db, sql):
    try:
        db.execute(sql).fetchone()
    except sqlite3.OperationalError as exc:
        # sqlite_errorcode is available from Python 3.11 onward.
        code = getattr(exc, "sqlite_errorcode", None)
        if (code is not None and (code & 255) == sqlite3.SQLITE_BUSY) or (
            code is None and str(exc) == "database is locked"
        ):
            return
        raise
    if db.in_transaction:
        db.execute("ROLLBACK")
    raise RuntimeError(f"SQLite lock was bypassed by {sql}")


def interrupt_writer(path, journal, commit, interrupt=None, *, synchronous="FULL"):
    # Spawn instead of forking a process with an open SQLite connection.
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(target=writer, args=(child, path, journal, commit, synchronous), daemon=True)
    process.start()
    child.close()
    try:
        require(receive(parent) == "reserved", "writer failed to reserve the database")
        if commit:
            parent.send("spill")
            status, length = receive(parent)
            require(status == "committed", "no commit acknowledgement")
        else:
            with connect(path, journal, synchronous=synchronous) as contender:
                require(scalar(contender, "SELECT stage FROM state") == "base", "dirty read")
                expect_busy(contender, "BEGIN IMMEDIATE")
                parent.send("spill")
                status, length = receive(parent)
                require(status == "uncommitted", "expected a pending transaction")
                # A spilled rollback writer holds EXCLUSIVE. WAL readers should
                # still see the previous commit, never the pending pages.
                if journal == "DELETE":
                    expect_busy(contender, "SELECT stage FROM state")
                else:
                    verify(contender, "base")
        if interrupt is not None:
            interrupt()
    finally:
        if process.is_alive():
            process.kill()
        process.join(timeout=10)
        parent.close()
    require(process.exitcode not in (None, 0), "SQLite writer was not killed")
    if os.name == "posix":
        require(process.exitcode == -signal.SIGKILL, f"writer exit {process.exitcode}")
    return length


def crash(path, journal, commit, synchronous):
    length = interrupt_writer(path, journal, commit, synchronous=synchronous)
    with connect(path, journal, synchronous=synchronous) as db:
        verify(db, "source" if commit else "base")
        checkpoint(db, journal)
    return length


def initialize(path, journal, *, synchronous="FULL"):
    with connect(path, journal, create=True, synchronous=synchronous) as db:
        db.executescript("""
            BEGIN IMMEDIATE;
            CREATE TABLE state(id INTEGER PRIMARY KEY, stage TEXT NOT NULL);
            CREATE TABLE items(id INTEGER PRIMARY KEY,
              parent INTEGER NOT NULL REFERENCES state(id), body BLOB NOT NULL);
            INSERT INTO state VALUES (1, 'base');
        """)
        db.execute("INSERT INTO items VALUES (1, 1, ?)", (sparse("base"),))
        db.execute("COMMIT")
        db.execute("BEGIN IMMEDIATE")
        db.execute("DELETE FROM items")
        try:
            db.execute("INSERT INTO items VALUES (2, 99, X'FF')")
        except sqlite3.IntegrityError:
            db.execute("ROLLBACK")
        else:
            raise RuntimeError("SQLite allowed an invalid foreign key")
        verify(db, "base")
        checkpoint(db, journal)


def seed(path, journal, synchronous):
    initialize(path, journal, synchronous=synchronous)
    return {
        "uncommitted_spill_bytes": crash(path, journal, False, synchronous),
        "committed_spill_bytes": crash(path, journal, True, synchronous),
        "process_lock_and_recovery": "pass",
    }


def mutate(path, journal, synchronous):
    with connect(path, journal, synchronous=synchronous) as db:
        db.execute("BEGIN IMMEDIATE")
        verify(db, "source")
        pages = scalar(db, "PRAGMA page_count")
        db.execute("UPDATE state SET stage='clone'")
        db.execute("UPDATE items SET body=? WHERE id=1", (sparse("clone"),))
        db.execute("DELETE FROM items WHERE id % 2 = 0")
        db.execute("INSERT INTO items VALUES (100, 1, ?)", (payload(100, PAGE + 1),))
        db.execute("COMMIT")
        db.execute("VACUUM")
        require(scalar(db, "PRAGMA page_count") < pages, "VACUUM did not shrink the clone")
        checkpoint(db, journal)


def latencies(samples):
    ordered = sorted(samples)
    return {f"p{p}": ordered[math.ceil(len(ordered) * p / 100) - 1] / 1_000_000
            for p in (50, 95, 99)}


def verify_bench(path, journal, count, *, synchronous="FULL"):
    with connect(path, journal, synchronous=synchronous) as db:
        integrity(db)
        records_read = db.execute("SELECT * FROM samples ORDER BY id")
        for i in range(count):
            require(records_read.fetchone() == (i, payload(i, PAGE)),
                    f"benchmark row {i} did not survive reopen")
        require(records_read.fetchone() is None, "unexpected benchmark rows")


def bench(path, journal, count, create, rows_per_transaction=1, *, synchronous="FULL"):
    total = count * rows_per_transaction
    require(count > 0 and rows_per_transaction > 0 and total <= 10000, "expected 1 to 10000 rows")
    rows = [(i, payload(i, PAGE)) for i in range(total)]
    commits, transactions = [], []
    with connect(path, journal, create=create, synchronous=synchronous) as db:
        if not create:
            verify(db, "source")
        db.execute("CREATE TABLE samples(id INTEGER PRIMARY KEY, body BLOB NOT NULL)")
        start = time.perf_counter_ns()
        for offset in range(0, total, rows_per_transaction):
            before = time.perf_counter_ns()
            db.execute("BEGIN IMMEDIATE")
            for i in range(offset, offset + rows_per_transaction):
                db.execute("INSERT INTO samples VALUES (?, ?)", rows[i])
            committing = time.perf_counter_ns()
            db.execute("COMMIT")
            end = time.perf_counter_ns()
            commits.append(end - committing)
            transactions.append(end - before)
        elapsed = time.perf_counter_ns() - start
        checkpoint(db, journal)
    verify_bench(path, journal, total, synchronous=synchronous)
    if not create:
        with connect(path, journal, synchronous=synchronous) as db:
            verify(db, "source")
    return {
        "seeded": not create,
        "transactions": count,
        "rows_per_transaction": rows_per_transaction,
        "rows_per_second": total * 1_000_000_000 / elapsed,
        "payload_bytes_per_transaction": rows_per_transaction * PAGE,
        "transactions_per_second": count * 1_000_000_000 / elapsed,
        "commit_ms": latencies(commits),
        "transaction_ms": latencies(transactions),
    }


def interrupted(signum, _frame):
    # Do not strand a child holding a database lock on a harness timeout.
    signal.signal(signum, signal.SIG_DFL)
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--phase", required=True, choices=[
        "seed", "verify", "mutate", "verify-mutated", "bench", "verify-bench",
    ])
    parser.add_argument("--journal", choices=["DELETE", "WAL"], default="DELETE")
    parser.add_argument("--synchronous", choices=["FULL", "EXTRA"], default="FULL")
    parser.add_argument("--transactions", type=int, default=24)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupted)
    report = {"engine": "sqlite", "version": sqlite3.sqlite_version, "phase": args.phase,
              "journal": args.journal, "synchronous": args.synchronous, "root": str(args.root)}
    try:
        require(1 <= args.transactions <= 10000, "expected 1 to 10000 transactions")
        path, create = database(args.root, args.phase)
        if args.phase == "bench":
            report.update(bench(path, args.journal, args.transactions, create, synchronous=args.synchronous))
        elif args.phase == "verify-bench":
            verify_bench(path, args.journal, args.transactions, synchronous=args.synchronous)
            report["transactions"] = args.transactions
        else:
            if args.phase == "seed":
                report.update(seed(path, args.journal, args.synchronous))
            elif args.phase == "mutate":
                mutate(path, args.journal, args.synchronous)
            stage = "clone" if args.phase in ("mutate", "verify-mutated") else "source"
            with connect(path, args.journal, synchronous=args.synchronous) as db:
                report["rows"] = verify(db, stage)
        report.update(result="pass", bytes=path.stat().st_size)
    except Exception as error:
        report.update(result="fail", error=f"{type(error).__name__}: {error}")
    print(json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
