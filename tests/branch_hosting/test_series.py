"""Validate repeat grouping and the provenance of benchmark controls offline."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from series import raw, table


class SeriesTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "results.jsonl"
        self.cfg = dict(binary_sha256="candidate", release="example", catalog_delay_ms=0,
                        packed=False, transport="fuse")
        activity = dict(requests=110, bytes_written=15000, blocks_written=25, delta_bytes=128,
                        flushes=88, renewals=2, publications=65)
        self.work = dict(journal="WAL", mode="buffered", block_bytes=16384, sqlite="3.40.1",
                         verified=True, payload_bytes_per_transaction=4096, synchronous="FULL",
                         writers=1, transactions=64, transactions_per_second=25,
                         commit_ms=dict(p50=10, p95=12, p99=15),
                         workers=[dict(drained=True, activity=activity)], cache=[dict(cache_errors=0)])
        self.rows = [self.cfg, dict(start="buffered", repeat=1), self.work, dict(result="pass")]

    def run_table(self, rows, name="block-policy"):
        self.path.write_text("".join(json.dumps(r) + "\n" for r in rows))
        return table(name, raw([self.path]))

    def test_recompute_medians_and_allow_named_comparisons(self):
        rows = [*self.rows, *copy.deepcopy(self.rows), *copy.deepcopy(self.rows)]
        rows[-2]["transactions_per_second"] = 23
        rows[-6]["transactions_per_second"] = 12
        header, result = self.run_table(rows)
        self.assertEqual(result[header.index("txn_per_second")], "23")
        different = copy.deepcopy(rows)
        for cfg in different[::4]:
            cfg["binary_sha256"] = "previous"
        with self.assertRaisesRegex(RuntimeError, "binaries"):
            self.run_table(rows + different)
        header, *results = self.run_table(rows + different, "comparison")
        self.assertEqual([r[header.index("build")] for r in results], ["candidate", "previous"])

    def test_reject_partial_or_unmatched_samples(self):
        for invalid in [self.rows[:-1], self.rows * 2, self.rows * 4, self.rows[:-1] + self.rows * 3]:
            with self.subTest(count=len(invalid)), self.assertRaises(RuntimeError):
                self.run_table(invalid)
        for changes in [dict(verified=False), dict(workers=[]), dict(cache=[]),
                        dict(commit_ms=dict(p50=11, p95=8, p99=19)), dict(transactions_per_second=float("nan"))]:
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                self.run_table([*self.rows[:2], self.work | changes, self.rows[-1]] * 3)
        for changes in [dict(release="changed"), dict(transport="other"), dict(packed=True),
                        dict(catalog_delay_ms=1)]:
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                self.run_table([self.cfg | changes, *self.rows[1:], *self.rows, *self.rows])

    def test_placement_separates_the_two_links(self):
        work = dict(self.work, transactions=32, requests={"handle_write": 128, "handle_datasync": 36, "open": 3})
        rows = []
        for client, catalog in [(0, 0), (2, 0), (0, 2)]:
            cfg = dict(self.cfg, client_delay_ms=client, catalog_delay_ms=catalog)
            rows.extend([cfg, work, dict(result="pass")] * 3)
        header, *results = self.run_table(rows, "placement")
        self.assertEqual([r[:2] for r in results], [["0", "0"], ["0", "2"], ["2", "0"]])
        self.assertEqual(results[-1][header.index("data_syncs")], "36")
        with self.assertRaisesRegex(RuntimeError, "unexpected client delay"):
            self.run_table(rows, "comparison")

    def test_reject_missing_cold_owner_after_writers(self):
        with self.assertRaisesRegex(RuntimeError, "cold reopens"):
            self.run_table(self.rows * 3, "writers")
