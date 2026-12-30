"""Exercise a real PostgreSQL cluster on a writable mounted branch.

Run as an unprivileged user. Pass --bin-dir with initdb, postgres, psql,
pg_controldata, pg_amcheck and pg_checksums from one installation with the
amcheck extension. Seed an empty private
--root, fork the *stopped* cluster, mutate the fork, then run verify on the
source and verify-mutated on the fork. Each invocation owns one postmaster.
The socket and log live outside the mount. Never supply an existing user DB.
"""

import argparse
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time


MARKER = "mount-rs PostgreSQL branch hosting fixture v1\n"
SEED = {i: f"seed-{i}" for i in range(1, 33)}
COMMITTED = {**SEED, 1: "committed", 33: "inserted"}
MUTATED = {**COMMITTED, 1: "fork", 34: "fork-insert"}
del MUTATED[2]


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def interrupted(signum, _frame):
    # A harness timeout must still close the private postmaster.
    signal.signal(signum, signal.SIG_DFL)
    raise SystemExit(128 + signum)


@contextmanager
def exclusive_fixture(root, seed):
    if seed:
        root.mkdir(mode=0o700, exist_ok=True)
        require(not any(root.iterdir()), "seed requires a new or empty private root")
    else:
        marker = root / ".mount-rs-postgres"
        require(not marker.is_symlink() and marker.is_file() and marker.read_text() == MARKER,
                "not a PostgreSQL branch hosting fixture")
    # postmaster.pid alone leaves gaps during checksum checks and restarts.
    # A killed harness leaves this directory for operator inspection.
    guard = root / ".postgres-running"
    guard.mkdir(mode=0o700)
    try:
        yield
    finally:
        guard.rmdir()


class Cluster:
    def __init__(self, args, tmp):
        self.bin = args.bin_dir.resolve(strict=True)
        for tool in ("initdb", "postgres", "psql", "pg_controldata", "pg_checksums", "pg_amcheck"):
            require(os.access(self.bin / tool, os.X_OK), f"missing executable {self.bin / tool}")
        self.data = args.root.resolve() / "pgdata"
        self.log = tmp / "postgres.log"
        self.socket = str(tmp)
        require(len(os.fsencode(self.socket)) < 85, "choose a shorter temporary directory")
        require("," not in self.socket, "temporary directory cannot contain commas")
        require(not tmp.is_relative_to(self.data.parent), "use a temporary directory off the mount")
        self.deadline = time.monotonic() + args.timeout
        self.server = None
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        self.env.update(LC_ALL="C", PGCONNECT_TIMEOUT="3", PGPASSFILE=os.devnull)
        self.client = [
            self.bin / "psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1",
            "-U", "fixture", "-h", self.socket, "-p", "5432", "-d", "postgres",
        ]
        self.stats = {"engine": "postgres", "phase": args.phase}

    def remaining(self):
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise TimeoutError("PostgreSQL phase exceeded --timeout")
        return seconds

    def run(self, cmd, sql=None, check=True):
        """Bound helpers including initdb's bootstrap children."""
        with subprocess.Popen(
            cmd, env=self.env, text=True, start_new_session=True,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as proc:
            try:
                out, err = proc.communicate(sql, timeout=self.remaining())
            except BaseException:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait(timeout=10)
                raise
            if proc.returncode != 0:
                if not check:
                    return None
                raise RuntimeError(f"{cmd[0]} exited {proc.returncode}\n{out[-1500:]}\n{err[-3000:]}")
            return out.strip()

    def sql(self, sql):
        return self.run(self.client, sql)

    def init(self):
        self.run([
            self.bin / "initdb", "-D", self.data, "--username=fixture",
            "--no-locale", "--encoding=UTF8", "--data-checksums", "--wal-segsize=1",
            "--auth-local=trust", "--auth-host=reject",
        ])

    def start(self, recovering=False):
        require(self.server is None, "test postmaster is already running")
        with self.log.open("ab") as log:
            position = log.tell()
            self.server = subprocess.Popen([
                self.bin / "postgres", "-D", self.data, "-p", "5432",
                "-c", f"data_directory={self.data}",
                "-c", "listen_addresses=", "-c", f"unix_socket_directories={self.socket}",
                "-c", "unix_socket_permissions=0700", "-c", "fsync=on",
                "-c", "full_page_writes=on", "-c", "synchronous_commit=on",
                "-c", "shared_buffers=8MB", "-c", "max_connections=12",
                "-c", "autovacuum=off", "-c", "log_min_messages=log",
            ], env=self.env, start_new_session=True, stdin=subprocess.DEVNULL,
                stdout=log, stderr=subprocess.STDOUT)
        while True:
            require(self.server.poll() is None, "postmaster exited during startup")
            if self.run(self.client, "SELECT 1;", check=False) == "1":
                break
            time.sleep(min(0.1, self.remaining()))
        settings = self.sql("""
            SELECT current_setting('fsync'), current_setting('synchronous_commit'),
                   current_setting('full_page_writes'), current_setting('data_checksums'),
                   current_setting('listen_addresses'), pg_is_in_recovery();
        """)
        require(settings == "on|on|on|on||f", f"unexpected durability or listener settings {settings}")
        require(self.sql("SHOW data_directory;") == str(self.data), "unexpected data directory")
        if recovering:
            with self.log.open("rb") as log:
                log.seek(position)
                recovery = log.read()
            require(b"automatic recovery in progress" in recovery and b"redo starts at" in recovery,
                    "expected automatic WAL recovery after immediate shutdown")
            self.stats["recoveries"] = self.stats.get("recoveries", 0) + 1

    def stop(self, crash=False):
        require(self.server.poll() is None, "postmaster terminated unexpectedly")
        # Immediate shutdown aborts the children and skips the shutdown
        # checkpoint. Never send signals to a PID found on the mount.
        self.server.send_signal(signal.SIGQUIT if crash else signal.SIGINT)
        code = self.server.wait(timeout=self.remaining())
        self.server = None
        require(code == 0, f"postmaster exited {code}")
        state = self.run([self.bin / "pg_controldata", "-D", self.data])
        expected = "in production" if crash else "shut down"
        require(re.search(rf"^Database cluster state:\s+{expected}$", state, re.M),
                f"expected database cluster state {expected}")

    def cleanup(self):
        # A failed assertion (e.g. the wrong fork) should not itself leave
        # an unclean database. Escalate only if fast shutdown gets stuck.
        for sig, grace in ((signal.SIGINT, 15), (signal.SIGQUIT, 10)):
            if self.server is None or self.server.poll() is not None:
                return
            self.server.send_signal(sig)
            try:
                self.server.wait(timeout=grace)
                return
            except subprocess.TimeoutExpired:
                pass
        self.server.kill()
        self.server.wait(timeout=10)

    def check_pages(self):
        report = self.run([self.bin / "pg_checksums", "--check", "-D", self.data])
        scanned = re.search(r"^Blocks scanned:\s+(\d+)$", report, re.M)
        require(scanned and int(scanned[1]) and re.search(r"^Bad checksums:\s+0$", report, re.M),
                f"checksum verification failed\n{report}")
        self.stats["blocks_checked"] = int(scanned[1])

    def check_rows(self, expected):
        wanted = "\n".join(
            f"{i}|{hashlib.sha256((word * 1024).encode()).hexdigest()}"
            for i, word in sorted(expected.items())
        )
        query = """
            SELECT id, encode(sha256(convert_to(payload, 'UTF8')), 'hex')
            FROM items ORDER BY id;
        """
        scan = self.sql("SET enable_indexscan=off; SET enable_indexonlyscan=off; "
                        "SET enable_bitmapscan=off;" + query)
        require(scan == wanted, "heap scan found lost, damaged or uncommitted rows")
        plan = self.sql("SET enable_seqscan=off; EXPLAIN (COSTS OFF) " + query)
        require("items_pkey" in plan, f"index scan was not selected\n{plan}")
        require(self.sql("SET enable_seqscan=off;" + query) == wanted,
                "primary index disagrees with expected rows")
        self.stats["rows"] = len(expected)
        self.stats["digest"] = hashlib.sha256(wanted.encode()).hexdigest()

    def seed(self):
        self.sql("""
            CREATE EXTENSION amcheck;
            CREATE TABLE items(id integer PRIMARY KEY, payload text NOT NULL);
            ALTER TABLE items ALTER COLUMN payload SET STORAGE EXTERNAL;
            INSERT INTO items SELECT i, repeat('seed-' || i, 1024) FROM generate_series(1,32) i;
            BEGIN;
            DELETE FROM items;
            ROLLBACK;
            CHECKPOINT;
        """)
        # Hold both a row lock and uncommitted TOAST pages while another
        # session forces a checkpoint. Wait for the backend, never a fixed delay.
        with subprocess.Popen(self.client + ["-c", """
            BEGIN;
            UPDATE items SET payload=repeat('dirty', 1024) WHERE id=1;
            DELETE FROM items WHERE id=2;
            INSERT INTO items VALUES (99, repeat('dirty', 1024));
            SELECT pg_sleep(3600);
        """], env=dict(self.env, PGAPPNAME="fixture-writer"), stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as writer:
            try:
                while self.sql("""
                    SELECT count(*) FROM pg_stat_activity WHERE application_name='fixture-writer'
                    AND wait_event='PgSleep' AND xact_start IS NOT NULL;
                """) != "1":
                    require(writer.poll() is None, "writer exited before acquiring row lock")
                    time.sleep(min(0.1, self.remaining()))
                self.sql("""
                    DO $$ BEGIN
                        PERFORM id FROM items WHERE id=1 FOR UPDATE NOWAIT;
                        RAISE EXCEPTION 'concurrent writer obtained a conflicting lock';
                    EXCEPTION WHEN lock_not_available THEN NULL;
                    END $$;
                    CHECKPOINT;
                """)
                self.check_rows(SEED)
                require(writer.poll() is None, "writer exited before the crash")
                self.stop(crash=True)
                require(writer.wait(timeout=self.remaining()) != 0, "writer survived the crash")
            finally:
                if writer.poll() is None:
                    writer.kill()
                    writer.wait(timeout=10)
        self.start(recovering=True)
        self.check_rows(SEED)
        self.sql("""
            BEGIN;
            UPDATE items SET payload=repeat('committed', 1024) WHERE id=1;
            INSERT INTO items VALUES (33, repeat('inserted', 1024));
            COMMIT;
        """)
        self.stop(crash=True)
        self.start(recovering=True)
        self.check_rows(COMMITTED)

    def bench(self, transactions):
        self.sql("""
            CREATE TABLE bench(id integer PRIMARY KEY, payload bytea NOT NULL);
            ALTER TABLE bench ALTER COLUMN payload SET STORAGE EXTERNAL;
        """)
        # psql measures each autocommit from submit to acknowledgement over
        # one Unix socket connection. No process startup is in the timings.
        commands = ["\\timing on\n"]
        expected = []
        for i in range(transactions):
            blob = hashlib.shake_256(f"pg-{i}".encode()).digest(4096)
            commands.append(f"INSERT INTO bench VALUES ({i}, decode('{blob.hex()}', 'hex'));\n")
            expected.append(f"{i}|{hashlib.sha256(blob).hexdigest()}")
        response = self.sql("".join(commands))
        elapsed = sorted(float(t) for t in re.findall(r"^Time: ([\d.]+) ms", response, re.M))
        require(len(elapsed) == transactions and sum(elapsed) > 0, "missing psql timings")
        self.stop(crash=True)
        self.start(recovering=True)
        rows = self.sql("SELECT id, encode(sha256(payload), 'hex') FROM bench ORDER BY id;")
        require(rows.splitlines() == expected, "lost or damaged acknowledged transactions")
        self.sql("DROP TABLE bench;")
        self.stats.update(
            transactions=transactions, payload_bytes=4096, concurrency=1,
            transactions_per_second=round(transactions * 1000 / sum(elapsed), 2),
            timing="psql submit to reply",
            **{f"p{p}_ms": elapsed[math.ceil(transactions * p / 100) - 1] for p in (50, 95, 99)},
        )

    def exercise(self, args):
        self.stats["version"] = self.run([self.bin / "postgres", "--version"])
        if args.phase == "seed":
            self.data.mkdir(mode=0o700)
            self.init()
        else:
            require(self.data.is_dir() and not self.data.is_symlink(),
                    "not a PostgreSQL branch hosting fixture")
            require(not (self.data / "pg_wal").is_symlink()
                    and not any((self.data / "pg_tblspc").iterdir()),
                    "fixture WAL and tables must reside on the branch")
            require(not (self.data / "postmaster.pid").exists(), "cluster is not idle")
            self.check_pages()
        self.start()
        if args.phase == "seed":
            self.seed()
        elif args.phase == "verify-mutated":
            self.check_rows(MUTATED)
        else:
            self.check_rows(COMMITTED)
            if args.phase == "mutate":
                self.sql("""
                    BEGIN;
                    UPDATE items SET payload=repeat('fork', 1024) WHERE id=1;
                    DELETE FROM items WHERE id=2;
                    INSERT INTO items VALUES (34, repeat('fork-insert', 1024));
                    COMMIT;
                """)
                self.check_rows(MUTATED)
            elif args.phase == "bench":
                self.bench(args.transactions)
                self.check_rows(COMMITTED)
        # Strict table selection errors on an empty match. Include dependent
        # indexes and TOAST, and check both directions of the index/heap link.
        self.run([self.bin / "pg_amcheck", "-w", "-U", "fixture", "-h", self.socket,
                  "-p", "5432", "-t", "public.items", "--heapallindexed",
                  "--parent-check", "--rootdescend", "postgres"])
        self.stats["amcheck"] = "public.items"
        self.stop()
        self.check_pages()
        if args.phase == "seed":
            marker = self.data.parent / ".mount-rs-postgres"
            with marker.open("x") as output:
                output.write(MARKER)
                output.flush()
                os.fsync(output.fileno())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--phase", required=True,
                        choices=["seed", "verify", "mutate", "verify-mutated", "bench"])
    parser.add_argument("--timeout", type=int, default=600, help="whole phase timeout in seconds")
    parser.add_argument("--transactions", type=int, default=32, help="autocommit inserts for bench")
    args = parser.parse_args()
    require(os.geteuid() != 0, "run PostgreSQL as an unprivileged user")
    require(not args.root.is_symlink(), "refusing a symlink fixture root")
    require(0 < args.transactions <= 1024 and args.timeout > 0, "invalid count or timeout")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupted)
    start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="mrpg-") as tmp:
        cluster = Cluster(args, Path(tmp).resolve())
        with exclusive_fixture(args.root, args.phase == "seed"):
            try:
                cluster.exercise(args)
            except BaseException:
                if cluster.log.exists():
                    with cluster.log.open("rb") as log:
                        log.seek(max(0, cluster.log.stat().st_size - 3000))
                        print(log.read().decode(errors="replace"), file=sys.stderr)
                raise
            finally:
                cluster.cleanup()
        print(json.dumps(dict(cluster.stats, elapsed_s=round(time.monotonic() - start, 3))), flush=True)


if __name__ == "__main__":
    main()
