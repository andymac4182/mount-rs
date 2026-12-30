"""Host controls for the SQLite mount workload, isolated from any live mount."""

from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import busy
import concurrency
import snapshot
import soak
import sqlite


WORKLOAD = Path(__file__).resolve().with_name("sqlite.py")


class SQLiteControl(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="branch sqlite #")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def phase(self, path, phase, journal="DELETE", failure=None, synchronous="FULL"):
        # A workload check cannot depend on Python assertions being enabled.
        command = [sys.executable, "-BO", str(WORKLOAD), "--root", str(path),
                   "--phase", phase, "--journal", journal, "--transactions", "4",
                   "--synchronous", synchronous]
        result = subprocess.run(command, timeout=60, capture_output=True, text=True)
        self.assertEqual(result.returncode, int(failure is not None), result.stdout + result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["phase"], phase)
        self.assertEqual(report["journal"], journal)
        if failure:
            self.assertEqual(report["result"], "fail")
            self.assertIn(failure, report["error"])
        else:
            self.assertEqual(report["result"], "pass")
        return report

    def test_crash_recovery_and_isolation(self):
        for journal in ("WAL", "DELETE"):
            with self.subTest(journal=journal):
                source = self.root / journal
                clone = self.root / (journal + "-clone")
                result = self.phase(source, "seed", journal)
                self.assertEqual(result["process_lock_and_recovery"], "pass")
                self.assertGreater(result["uncommitted_spill_bytes"], 4096)
                self.assertGreater(result["committed_spill_bytes"], 4096)
                # Copy only after close. The mount qualification uses a real fork.
                shutil.copytree(source, clone)
                self.phase(clone, "mutate", journal)
                self.phase(clone, "verify-mutated", journal)
                self.phase(clone, "verify", journal, failure="expected source")
                self.phase(source, "verify", journal)
                stats = self.phase(source, "bench", journal)
                self.assertTrue(stats["seeded"])
                self.assertEqual(stats["transactions"], 4)
                self.assertGreater(stats["transactions_per_second"], 0)
                self.assertLessEqual(stats["commit_ms"]["p50"], stats["commit_ms"]["p99"])
                self.phase(source, "verify-bench", journal)
                self.phase(source, "verify", journal)

    def test_missing_stale_misrouted_or_mutated_database(self):
        source = self.root / "source"
        source.mkdir()
        self.phase(source, "verify", failure="unable to open")
        self.assertEqual(list(source.iterdir()), [])
        self.phase(source, "seed")
        self.phase(source, "seed", failure="refusing to overwrite")
        self.phase(source, "verify", "WAL", failure="selected DELETE")
        self.phase(source, "verify-mutated", failure="expected clone")
        with closing(sqlite3.connect(source / "workload.sqlite")) as db:
            db.execute("UPDATE items SET body=X'FE' WHERE id=2")
            db.commit()
        self.phase(source, "verify", failure="source data differs")
        self.phase(source, "mutate", failure="source data differs")
        self.phase(source, "bench", failure="source data differs")

    def test_standalone_benchmark_and_orphan_sidecar(self):
        self.assertFalse(self.phase(self.root, "bench")["seeded"])
        self.phase(self.root, "verify-bench")
        with closing(sqlite3.connect(self.root / "workload.sqlite")) as db:
            db.execute("DELETE FROM samples WHERE id=3")
            db.commit()
        self.phase(self.root, "verify-bench", failure="row 3 did not survive")
        abandoned = self.root / "abandoned"
        abandoned.mkdir()
        sidecar = abandoned / "workload.sqlite-wal"
        sidecar.write_bytes(b"retain for recovery")
        self.phase(abandoned, "seed", failure="refusing to overwrite")
        self.phase(abandoned, "bench", failure="refusing to overwrite")
        self.assertEqual(sidecar.read_bytes(), b"retain for recovery")
        self.assertEqual(list(abandoned.iterdir()), [sidecar])

    def test_extra_sync_rollback_and_recovery(self):
        for action in ("seed", "bench", "verify-bench", "mutate", "verify-mutated", "verify-bench"):
            result = self.phase(self.root, action, synchronous="EXTRA")
            self.assertEqual(result["synchronous"], "EXTRA")

    def test_online_backup_keeps_the_pinned_reader(self):
        source, _ = sqlite.database(self.root / "live", "seed")
        backup, _ = sqlite.database(self.root / "backup", "seed")
        self.assertGreater(snapshot.capture(source, backup), 0)
        with sqlite.connect(backup, "WAL") as copy:
            snapshot.verify(copy, [1])
        with sqlite.connect(source, "WAL") as db:
            snapshot.verify(db, [1, 2, 3])

    def test_no_spill_reuses_pages_and_keeps_rolled_back_changes_out(self):
        with soak.database(self.root, "WAL", seed=True, spill=False) as db:
            self.assertEqual(sqlite.scalar(db, "PRAGMA cache_spill"), 0)
            for n in range(1, 32):
                soak.change(db, -n)
                db.execute("ROLLBACK")
                soak.change(db, n)
                db.execute("COMMIT")
        with soak.database(self.root, "WAL") as db:
            self.assertGreater(sqlite.scalar(db, "PRAGMA cache_spill"), 0)
            soak.verify(db, 31)

    def test_commit_groups_partition_overlapping_rollback_schedules(self):
        samples = [n * 1_000_000 for n in range(1, 254)]
        groups = soak.commit_groups(samples)
        self.assertEqual({k: v["count"] for k, v in groups.items()},
                         dict(ordinary=220, savepoint=23, after_rollback=10))
        self.assertEqual(sum(group["total_ms"] for group in groups.values()), sum(range(1, 254)))
        self.assertEqual(groups["savepoint"]["commit_ms"]["p99"], 253)
        self.assertEqual(groups["after_rollback"]["commit_ms"]["p99"], 230)

    def test_reused_pages_verify_history_and_current_bytes_independently(self):
        with soak.database(self.root, "WAL", seed=True) as db:
            for n in range(1, 101):
                soak.change(db, -n)
                db.execute("ROLLBACK")
                soak.change(db, n)
                db.execute("COMMIT")
        with soak.database(self.root, "WAL") as db:
            soak.verify(db, 100)
            db.execute("BEGIN")
            db.execute("UPDATE ledger SET digest=zeroblob(32) WHERE n=1")
            with self.assertRaisesRegex(RuntimeError, "bad commit 1"):
                soak.verify(db, 100)
            db.execute("ROLLBACK")
            db.execute("UPDATE items SET data=zeroblob(length(data)) WHERE n=100")
            with self.assertRaisesRegex(RuntimeError, "missing payload"):
                soak.verify(db, 100)

    def test_reader_waits_for_rollback_and_commit_in_a_separate_process(self):
        path, _ = sqlite.database(self.root / "busy", "seed")
        reads = busy.exercise(path)
        self.assertEqual([r["total"] for r in reads], [0, 1])
        self.assertTrue(all(r["retries"] > 0 for r in reads))
        busy.verify(path)

    def test_busy_audit_restarts_a_complete_read_and_fails_on_exhaustion(self):
        path = self.root / "busy.sqlite"
        with (closing(sqlite3.connect(path, isolation_level=None)) as writer,
              closing(sqlite3.connect(path, timeout=0, isolation_level=None)) as reader):
            writer.executescript("""
                PRAGMA journal_mode=DELETE;
                CREATE TABLE balance(total INTEGER);
                CREATE TABLE events(id INTEGER);
                INSERT INTO balance VALUES(0);
                BEGIN EXCLUSIVE;
                UPDATE balance SET total=1;
                INSERT INTO events VALUES(1);
            """)
            with self.assertRaises(sqlite3.OperationalError) as locked:
                concurrency.check_snapshot(reader)
            self.assertEqual(locked.exception.sqlite_errorcode, sqlite3.SQLITE_BUSY)
            self.assertFalse(reader.in_transaction)

            def release(_delay):
                self.assertFalse(reader.in_transaction)
                writer.execute("COMMIT")

            with patch("concurrency.time.sleep", side_effect=release):
                self.assertEqual(concurrency.check_snapshot(reader, busy_seconds=5), (1, 1))
            self.assertFalse(reader.in_transaction)
            writer.execute("DROP TABLE events")
            with patch("concurrency.time.sleep") as wait, self.assertRaisesRegex(sqlite3.OperationalError,
                                                                                "no such table"):
                concurrency.check_snapshot(reader, busy_seconds=5)
            wait.assert_not_called()
            self.assertFalse(reader.in_transaction)

    def test_grouped_commits_verify_every_row(self):
        path, create = sqlite.database(self.root, "bench")
        result = sqlite.bench(path, "DELETE", 3, create, rows_per_transaction=4)
        self.assertEqual(result["transactions"], 3)
        self.assertEqual(result["payload_bytes_per_transaction"], 4 * sqlite.PAGE)
        self.assertAlmostEqual(result["rows_per_second"], 4 * result["transactions_per_second"])
        sqlite.verify_bench(path, "DELETE", 12)


if __name__ == "__main__":
    unittest.main()
