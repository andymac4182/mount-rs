"""Offline checks for the qualification report."""
from contextlib import redirect_stderr
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from balanced import schedule
from benchmark import arguments
from summarize import load


class ReportTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.row = dict(test="sqlite", journal="DELETE", mode="deferred", repeat=1,
                        workers=[{"drained": True}], cache=[{"cache_errors": 0}], writers=1, transactions=64,
                        payload_bytes_per_transaction=4096, sqlite="3.40.1", synchronous="FULL",
                        verified=True, transactions_per_second=10, commit_ms={"p50": 5, "p95": 7, "p99": 8})

    def fixture(self, name, rows, binary="abc", passed=True, delay=0):
        path = self.directory / name
        records = [{"binary_sha256": binary, "transport": "fuse", "catalog_delay_ms": delay}, *rows]
        if passed:
            records.append({"result": "pass"})
        path.write_text("".join(json.dumps(row) + "\n" for row in records))
        return path

    def test_read_limits_do_not_restrict_sqlite_only_runs(self):
        base = ["--binary", "unused", "--work-dir", str(self.directory), "--transport", "fuse",
                "--block-bytes", "1048576", "--test"]
        with patch("benchmark.os.geteuid", return_value=1000), redirect_stderr(io.StringIO()):
            self.assertEqual(arguments([*base, "sqlite"]).block_bytes, 1048576)
            self.assertEqual(arguments([*base, "both", "--blocks", "32"]).blocks, 32)
            for args in (["read"], ["both"], ["sqlite", "--block-bytes", "1048577"]):
                with self.subTest(args=args), self.assertRaises(SystemExit):
                    arguments([*base, *args])

    def test_refuse_incomplete_unverified_or_mixed_runs(self):
        good = self.fixture("good", [self.row])
        for bad in [self.fixture("partial", [self.row], passed=False),
                    self.fixture("duplicate", [self.row]),
                    self.fixture("mixed", [dict(self.row, repeat=2)], binary="xyz"),
                    self.fixture("network", [dict(self.row, repeat=2)], delay=2),
                    self.fixture("verify", [dict(self.row, repeat=2, verified=False)]),
                    self.fixture("drain", [dict(self.row, repeat=2, workers=[{"drained": False}])]),
                    self.fixture("empty", [dict(self.row, repeat=2, workers=[])]),
                    self.fixture("nocache", [dict(self.row, repeat=2, cache=[])]),
                    self.fixture("cache", [dict(self.row, repeat=2, cache=[{"cache_errors": 1}])])]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                load([good, bad])

    def read_pair(self, readers):
        read = dict(test="read", repeat=1, readers=readers, blocks=256, block_bytes=16384,
                    sha256="payload", workers=[dict(drained=True, activity={"blocks_read": 513})],
                    first={"iops": 20, "read_ms": self.row["commit_ms"]},
                    remount={"iops": 30, "read_ms": self.row["commit_ms"]})
        cache = [dict(cache_errors=0, local_hits=256, peer_hits=256, backing_fetches=0)]
        return dict(read, cached=True, cache=cache), dict(read, cached=False, cache=[])

    def test_reject_missing_or_invalid_timings(self):
        for changes in (dict(transactions_per_second=0), dict(transactions_per_second=float("nan")),
                        dict(commit_ms={}), dict(commit_ms=dict(p50=2, p95=1, p99=5)),
                        dict(commit_ms=dict(p50=-1, p95=0, p99=1)),
                        dict(commit_ms=dict(p50=2, p95=3, p99=float("inf")))):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "rate or latency"):
                load([self.fixture("bad", [dict(self.row, **changes)])])
        cached, control = self.read_pair(4)
        with self.assertRaisesRegex(ValueError, "rate or latency"):
            load([self.fixture("bad", [dict(cached, first=dict(iops=4, read_ms={})), control])])

    def test_read_control_must_match_and_prove_source(self):
        cached, control = self.read_pair(1)
        for rows in ([cached], [control], [cached, dict(control, sha256="other")],
                     [dict(cached, cache=[]), control], [cached, dict(control, workers=[])],
                     [dict(cached, cache=[dict(cached["cache"][0], backing_fetches=1)]), control],
                     [dict(cached, cache=[dict(cached["cache"][0], peer_hits=255)]), control]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                load([self.fixture("bad", rows)])

    def test_balanced_rounds_cover_all_positions_and_predecessors_once(self):
        choices = list(schedule())
        self.assertEqual(len(choices), 64)
        rounds = [[(j, m) for n, j, m in choices if n == number] for number in range(1, 9)]
        expected = set(rounds[0])
        self.assertEqual(len(expected), 8)
        for row in [*rounds, *zip(*rounds, strict=True)]:
            self.assertEqual(set(row), expected)
        pairs = [(a, b) for row in rounds for a, b in zip(row, row[1:])]
        self.assertEqual(len(set(pairs)), 56)
        self.assertTrue(all(a != b for a, b in pairs))

        observations = [dict(self.row, journal=j, repeat=n, mode=m,
                             workers=[] if m in ("native", "catalog") else self.row["workers"],
                             cache=[] if m in ("native", "catalog") else self.row["cache"],
                             block_bytes=0 if m == "native" else 16384) for n, j, m in choices]
        for index, rows in enumerate((observations, observations[:-1], list(reversed(observations)))):
            f = self.fixture("balanced", rows)
            lines = f.read_text().splitlines()
            lines[0] = json.dumps(dict(json.loads(lines[0]), balanced=True, client_delay_ms=0))
            f.write_text("\n".join(lines) + "\n")
            if index:
                with self.assertRaisesRegex(ValueError, "incomplete or reordered"):
                    load([f])
            else:
                self.assertEqual(len(load([f])), 8)
                lines[1] = json.dumps(dict(json.loads(lines[1]), sqlite="different"))
                f.write_text("\n".join(lines) + "\n")
                with self.assertRaisesRegex(ValueError, "SQLite version"):
                    load([f])

    def test_separate_journal_modes_concurrency_and_read_sources(self):
        rows = [self.row, dict(self.row, journal="WAL"), dict(self.row, repeat=2),
                *self.read_pair(1), *self.read_pair(4)]
        grouped = load([self.fixture("mixed", rows)])
        self.assertEqual(len(grouped), 10)
        self.assertEqual(sum(len(rows) for rows in grouped.values()), 11)
        self.assertEqual({k[-1] for k in grouped}, {"deferred", "peer", "local", "uncached"})
