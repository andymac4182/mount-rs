"""Exercise Oracle MySQL 8.4+ on a private, writable mounted branch.

Pass --bin-dir /path/to/mysql/bin --root /mount/fixture --phase seed as a
non-root user. After a clean seed, fork the branch, mutate the fork and run
verify-mutated there and verify on the original. Use bench on a seeded root.
Each invocation owns its server. Keep the mount exclusive to this workload.
The temporary client socket is private and startup disables both TCP listeners.
Use --check-pages to run innochecksum on the stopped server's tablespaces.
These disposable copies share the source's server UUID and must stay isolated.
"""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager


TAG = "mount-rs-mysql-hosting-v1\n"
ROWS = 24
BYTES = 32769


def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def interrupted(signum, _frame):
    signal.signal(signum, signal.SIG_DFL)
    raise SystemExit(128 + signum)


@contextmanager
def exclusive_root(root, seed):
    require(not root.is_symlink(), "refusing a symlink as the fixture root")
    if seed:
        root.mkdir(mode=0o700, exist_ok=True)
        require(not any(root.iterdir()), "seed requires an empty fixture root")
    marker = root / ".mysql-fixture"
    data = root / "data"
    if not seed:
        require(marker.is_file() and not marker.is_symlink() and marker.read_text() == TAG,
                "unrecognized fixture")
        require(not data.is_symlink() and (data / "mysql.ibd").is_file(), "missing MySQL data")
        for item in data.iterdir():
            require(not item.is_symlink(), f"unexpected symlink {item}")
        for item in (data / "hosting").iterdir():
            require(not item.is_symlink(), f"unexpected symlink {item}")
    # Use an atomic directory creation, independent of filesystem flock support.
    # A killed harness leaves this guard in place for operator inspection.
    guard = root / ".mysql-running"
    guard.mkdir(mode=0o700)
    try:
        if seed:
            data.mkdir(mode=0o700)
        yield data.resolve()
        if seed:
            with marker.open("x") as output:
                output.write(TAG)
                output.flush()
                os.fsync(output.fileno())
    finally:
        guard.rmdir()


class Server:
    def __init__(self, binaries, data, runtime, deadline):
        self.data = data
        self.deadline = deadline
        self.checker = binaries / "innochecksum"
        self.socket = runtime / "mysql.sock"
        self.env = {"HOME": str(runtime), "PATH": os.defpath, "LC_ALL": "C"}
        self.runtime = runtime
        self.log = runtime / "server.log"
        self.client = [
            binaries / "mysql", "--no-defaults", "--no-login-paths",
            "--protocol=SOCKET", f"--socket={self.socket}", "--user=root",
            "--skip-password", "--connect-timeout=3", "--skip-reconnect",
            "--batch", "--skip-column-names", "--raw", "--unbuffered",
        ]
        self.daemon = [
            binaries / "mysqld", "--no-defaults", f"--basedir={binaries.parent}",
            f"--datadir={data}", f"--tmpdir={runtime}", f"--socket={self.socket}",
            f"--pid-file={runtime / 'mysql.pid'}", "--skip-networking", "--mysqlx=OFF",
            "--secure-file-priv=NULL", "--persisted-globals-load=OFF", "--skip-replica-start",
            "--lower-case-table-names=1", "--max-connections=12", "--log-bin=binlog",
            "--sync-binlog=1", "--innodb-flush-log-at-trx-commit=1", "--innodb-doublewrite=ON",
            "--innodb-flush-method=fsync", "--innodb-use-native-aio=OFF",
            "--innodb-buffer-pool-size=32M", "--innodb-log-buffer-size=8M",
            "--innodb-redo-log-capacity=16M",
        ]

    def remaining(self):
        remaining = self.deadline - time.monotonic()
        require(remaining > 0, "MySQL phase timed out")
        return remaining

    def check_pages(self):
        # Run only after the server has released all file handles.
        files = [self.data / path for path in (
            "ibdata1", "mysql.ibd", "hosting/entries.ibd", "hosting/receipts.ibd"
        )]
        with self.log.open("ab") as log:
            subprocess.run([self.checker, *files], env=self.env, cwd=self.runtime,
                           check=True, timeout=self.remaining(), stdout=log, stderr=log)

    def initialize(self):
        # Only the local user can access the socket directory. No listener is
        # exposed over the network or through the default client socket.
        with self.log.open("ab") as log:
            subprocess.run(self.daemon + ["--initialize-insecure"], cwd=self.runtime,
                           env=self.env, stdout=log, stderr=log, check=True, timeout=self.remaining())

    def query(self, sql, timeout=120, error=None):
        result = subprocess.run(self.client + ["--execute", sql], env=self.env,
                                cwd=self.runtime, text=True, capture_output=True,
                                timeout=min(timeout, self.remaining()))
        if error:
            require(result.returncode and f"ERROR {error} " in result.stderr,
                    f"expected MySQL error {error}, got {result.stderr or result.stdout!r}")
        else:
            require(result.returncode == 0, result.stderr)
        return result.stdout.splitlines()

    def ready(self):
        while True:
            require(self.process.poll() is None, "mysqld exited during startup")
            if self.socket.is_socket():
                try:
                    if self.query("SELECT 1", timeout=8) == ["1"]:
                        break
                except RuntimeError as error:
                    if "ERROR 2002 " not in str(error):
                        raise
            time.sleep(min(self.remaining(), 0.1))
        settings = self.query(
            "SELECT @@skip_networking, @@log_bin, @@sync_binlog, @@innodb_doublewrite,"
            " @@innodb_flush_method, @@innodb_flush_log_at_trx_commit, @@innodb_force_recovery"
        )
        require(settings == ["1\t1\t1\tON\tfsync\t1\t0"], f"unexpected MySQL settings {settings}")
        require(self.query("SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_enabled'") ==
                ["Innodb_redo_log_enabled\tON"], "InnoDB redo log is disabled")
        require(Path(self.query("SELECT @@datadir")[0]).resolve() == self.data, "wrong data directory")
        require(Path(self.query("SELECT @@log_bin_basename")[0]).parent.resolve() == self.data,
                "binary log must be on the mounted branch")
        self.version = self.query("SELECT VERSION()")[0]

    def crash(self):
        self.process.kill()
        require(self.process.wait(timeout=15) == -signal.SIGKILL, "server did not crash")
        self.crashed = True

    @contextmanager
    def running(self):
        self.crashed = False
        successful = False
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(self.daemon, env=self.env, cwd=self.runtime,
                                            stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                            start_new_session=True)
        try:
            self.ready()
            yield
            require(self.crashed or self.process.poll() is None, "unexpected MySQL shutdown")
            successful = True
        finally:
            if self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=min(180, max(5, self.deadline - time.monotonic())))
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=15)
                    raise
                # A timeout or SIGTERM can precede installation of mysqld's own
                # signal handlers. Preserve the original error in that case.
                if successful:
                    require(self.process.returncode == 0, "mysqld did not shut down cleanly")

    @contextmanager
    def session(self):
        """One persistent SQL client. Each command must return exactly one line."""
        with self.log.open("ab") as log:
            client = subprocess.Popen(self.client, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=log, env=self.env, cwd=self.runtime)

        def execute(sql, expected):
            client.stdin.write((sql + ";\n").encode())
            client.stdin.flush()
            reply = bytearray()
            while b"\n" not in reply:
                ready, _, _ = select.select([client.stdout], [], [], min(120, self.remaining()))
                require(ready, "MySQL session timed out")
                chunk = os.read(client.stdout.fileno(), 1024)
                require(chunk, "MySQL session closed before acknowledgement")
                reply.extend(chunk)
            require(reply == (expected + "\n").encode(), f"unexpected SQL result {reply!r}")

        try:
            yield execute
        finally:
            try:
                client.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                client.kill()
                client.communicate(timeout=10)
                raise


def row(i, generation):
    byte = i + generation * 32
    return f"({i},{generation * 1000 + i},REPEAT(UNHEX('{byte:02x}'),{BYTES}))"


def seed(server):
    values = ",".join(row(i, 0) for i in range(1, ROWS + 1))
    server.query(f"""
        CREATE DATABASE hosting;
        USE hosting;
        CREATE TABLE entries(id INT PRIMARY KEY, token INT UNIQUE, payload MEDIUMBLOB NOT NULL)
            ENGINE=InnoDB;
        CREATE TABLE receipts(id INT PRIMARY KEY, payload MEDIUMBLOB NOT NULL) ENGINE=InnoDB;
        START TRANSACTION;
        INSERT INTO entries VALUES {values};
        COMMIT;
        START TRANSACTION;
        DELETE FROM entries;
        ROLLBACK;
    """)
    with server.session() as writer:
        writer(f"START TRANSACTION; DELETE FROM hosting.entries WHERE id = 1;"
               f" UPDATE hosting.entries SET payload = REPEAT('x', {BYTES});"
               f" INSERT INTO hosting.entries VALUES {row(99, 1)}; SELECT COUNT(*) FROM hosting.entries",
               str(ROWS))
        require(server.query("SELECT token FROM hosting.entries WHERE id=1") == ["1"],
                "reader observed an uncommitted deletion")
        server.query("SET SESSION innodb_lock_wait_timeout=1; "
                     "UPDATE hosting.entries SET token=9999 WHERE id=1", error=1205)
        # Committing via a separate connection forces the preceding redo to disk.
        # Kill the server before closing either session or rolling back the writer.
        with server.session() as committed:
            committed(f"START TRANSACTION; INSERT INTO hosting.receipts VALUES (1, REPEAT('c',{BYTES}));"
                      " COMMIT; SELECT 'committed'", "committed")
            server.crash()


def verify(server, mutated):
    check = server.query("CHECK TABLE hosting.entries, hosting.receipts EXTENDED")
    require(check == [f"hosting.{table}\tcheck\tstatus\tOK" for table in ("entries", "receipts")],
            f"CHECK TABLE failed {check}")
    rows = []
    index = []
    for i in range(1, ROWS + 1):
        generation = int(mutated and i % 2 == 0)
        digest = hashlib.sha256(bytes([i + generation * 32]) * BYTES).hexdigest()
        token = generation * 1000 + i
        rows.append(f"{i}\t{token}\t{digest}")
        index.append((token, i))
    require(server.query("SELECT id,token,SHA2(payload,256) FROM hosting.entries ORDER BY id") == rows,
            "row or payload mismatch")
    require(server.query("SELECT token,id FROM hosting.entries FORCE INDEX (token) ORDER BY token") ==
            [f"{token}\t{i}" for token, i in sorted(index)], "secondary index mismatch")
    digest = hashlib.sha256(b"c" * BYTES).hexdigest()
    require(server.query("SELECT id,SHA2(payload,256) FROM hosting.receipts") == [f"1\t{digest}"],
            "acknowledged transaction lost or changed")


def benchmark(server, count):
    server.query("CREATE TABLE hosting.bench (id INT PRIMARY KEY, data BLOB NOT NULL) ENGINE=InnoDB")
    samples = []
    with server.session() as client:
        client("SELECT @@autocommit", "1")
        start = time.perf_counter()
        for i in range(count):
            before = time.perf_counter()
            # Include the acknowledgement query in the elapsed time. The
            # batch client emits no line for the INSERT itself.
            client(f"INSERT INTO hosting.bench VALUES ({i},REPEAT('b',4096)); SELECT ROW_COUNT()", "1")
            samples.append((time.perf_counter() - before) * 1000)
        elapsed = time.perf_counter() - start
        server.crash()
    samples.sort()
    return {"transactions": count, "payload_bytes": 4096, "concurrency": 1,
            "transactions_per_second": count / elapsed,
            **{f"p{p}_ms": samples[math.ceil(p * count / 100) - 1] for p in (50, 95, 99)}}


def run(args, server):
    result = {}
    if args.check_pages and args.phase != "seed":
        server.check_pages()
    if args.phase == "seed":
        server.initialize()
        with server.running():
            seed(server)
        result["crash_recovery"] = True
    with server.running():
        verify(server, args.phase == "verify-mutated")
        if args.phase == "mutate":
            values = ",".join(row(i, 1) for i in range(2, ROWS + 1, 2))
            server.query("START TRANSACTION; DELETE FROM hosting.entries WHERE MOD(id,2)=0;"
                         f" INSERT INTO hosting.entries VALUES {values}; COMMIT")
            verify(server, True)
        elif args.phase == "bench":
            result.update(benchmark(server, args.transactions))
    if args.phase == "bench":
        with server.running():
            verify(server, False)
            records = server.query("SELECT id FROM hosting.bench WHERE data=REPEAT('b',4096) ORDER BY id")
            require(records == [str(i) for i in range(args.transactions)], "benchmark rows lost")
            server.query("DROP TABLE hosting.bench")
            result["crash_recovery"] = True
    if args.check_pages:
        server.check_pages()
    return {"engine": "mysql", "version": server.version, "phase": args.phase,
            "page_checksums": args.check_pages, "flush_method": "fsync",
            "innodb_flush_log_at_trx_commit": 1, "sync_binlog": 1,
            "result": "pass", **result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--phase", choices=["seed", "verify", "mutate", "verify-mutated", "bench"],
                        required=True)
    parser.add_argument("--transactions", type=int, default=32)
    parser.add_argument("--timeout", type=int, default=900, help="whole phase timeout in seconds")
    parser.add_argument("--check-pages", action="store_true", help="require offline innochecksum checks")
    args = parser.parse_args()
    require(args.timeout > 0 and 1 <= args.transactions <= 10000, "invalid timeout or count")
    require(os.geteuid() != 0, "run MySQL as a non-root user")
    binaries = args.bin_dir.resolve(strict=True)
    for tool in ["mysqld", "mysql"] + (["innochecksum"] if args.check_pages else []):
        require(os.access(binaries / tool, os.X_OK), f"missing executable {binaries / tool}")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupted)
    start = time.monotonic()
    with exclusive_root(args.root, args.phase == "seed") as data:
        with tempfile.TemporaryDirectory(prefix="mrs-mysql-", dir="/tmp") as tmp:
            server = Server(binaries, data, Path(tmp).resolve(), start + args.timeout)
            try:
                result = run(args, server)
            except BaseException:
                if server.log.exists():
                    with server.log.open("rb") as log:
                        log.seek(max(0, server.log.stat().st_size - 4096))
                        print(log.read().decode(errors="replace"), file=sys.stderr)
                raise
    print(json.dumps(dict(result, elapsed_s=round(time.monotonic() - start, 3))), flush=True)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(json.dumps({"engine": "mysql", "result": "fail",
                          "error": f"{type(error).__name__}: {error}"}), flush=True)
        raise SystemExit(1)
