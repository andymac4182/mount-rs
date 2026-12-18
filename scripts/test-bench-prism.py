"""Offline checks for the PRISM launcher. No PRISM install or mount required."""

from contextlib import redirect_stderr, redirect_stdout
import csv
import io
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
import unittest
from unittest.mock import patch


BENCH = runpy.run_path(str(Path(__file__).with_name("bench-prism.py")))
COMPARE = runpy.run_path(str(Path(__file__).with_name("compare-prism.py")))
WRITERS = runpy.run_path(str(Path(__file__).with_name("bench-fuse-replace.py")))
SYNC = runpy.run_path(str(Path(__file__).with_name("bench-fuse-sync.py")))
READS = runpy.run_path(str(Path(__file__).with_name("bench-fuse-reads.py")))
WRITES = runpy.run_path(str(Path(__file__).with_name("bench-fuse-writes.py")))


@unittest.skipUnless(hasattr(os, "pwrite"), "requires positional writes")
class PositionalWriteTests(unittest.TestCase):
    def test_private_and_interleaved_pages_survive_close(self):
        for shared in (False, True):
            with self.subTest(shared=shared), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                r = WRITES["exercise"](root, 4, 5, shared, False)
                self.assertEqual(r["writes"], 20)
                self.assertTrue(0 < r["first_done_ns"] <= r["elapsed_ns"] <= r["through_close_ns"])
                self.assertTrue(0 <= r["p50_ns"] <= r["p99_ns"] <= r["max_ns"])
                self.assertEqual(len(list(root.iterdir())), 1 if shared else 4)
                with (root / "file-0").open("r+b") as f:
                    f.seek(4096)
                    f.write(b"wrong page")
                with self.assertRaisesRegex(ValueError, "wrong page"):
                    WRITES["verify"](root, 4, 5, shared)

    def test_reject_short_write_sync_error_and_existing_files(self):
        for name, options in [
            ("pwrite", dict(return_value=4095)),
            ("fsync", dict(side_effect=OSError("failed barrier"))),
        ]:
            with tempfile.TemporaryDirectory() as tmp, patch.object(os, name, **options):
                with self.assertRaises(OSError):
                    WRITES["exercise"](Path(tmp), 2, 3, False, True)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "file-0"
            path.write_bytes(b"keep")
            with self.assertRaises(FileExistsError):
                WRITES["exercise"](Path(tmp), 2, 3, True, False)
            self.assertEqual(path.read_bytes(), b"keep")

    def test_recovery_requires_all_acknowledgements_and_no_torn_pages(self):
        verify = runpy.run_path(str(Path(__file__).with_name("check-fuse-recovery.py")))["verify"]
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            WRITES["exercise"](target, 3, 4, False, False)
            a, b, c = (target / f"file-{i}" for i in range(3))
            c.write_bytes(c.read_bytes()[:-4096])
            self.assertEqual(verify(target, 3, 3, {0}),
                             dict(acknowledged=10, interrupted=2, recovered_without_reply=1))
            with self.assertRaisesRegex(ValueError, "bad final page"):
                verify(target, 3, 3, {0, 2})
            original = b.read_bytes()
            for broken in (original[:-1], original + b"!", original[:-4096] + a.read_bytes()[-4096:]):
                b.write_bytes(broken)
                with self.assertRaisesRegex(ValueError, "bad final page"):
                    verify(target, 3, 3, {0})
            b.write_bytes(original)
            c.write_bytes(b"")
            with self.assertRaisesRegex(ValueError, "wrong acknowledged page"):
                verify(target, 3, 3, {0})
            (target / "extra").touch()
            with self.assertRaisesRegex(ValueError, "unexpected directory"):
                verify(target, 3, 3, {0})

    def test_failed_mount_cleanup_matches_only_the_exact_fuse_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp).resolve()
            target = parent / "gone dev\\n\t\n"
            name = os.fsencode(parent).replace(b" ", b"\\040") + b"/gone\\040dev\\134n\\011\\012"
            line = b"41 31 0:1 / " + name + b" rw - fuse.mount-rs mount-rs rw\n"
            self.assertTrue(BENCH["attached_fuse"](target, [line]))
            self.assertFalse(BENCH["attached_fuse"](parent / "gone", [line]))
            self.assertFalse(BENCH["attached_fuse"](target, [line.replace(b"fuse.mount-rs", b"ext4")]))
            with self.assertRaisesRegex(ValueError, "requires retained journal"):
                with BENCH["mount_session"](None, "local", parent, parent, crash_lease_ms=1000):
                    self.fail("unexpected mount")

    def test_every_write_can_have_a_barrier(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(os, "fsync") as sync:
            WRITES["exercise"](Path(tmp), 3, 4, False, True)
            self.assertEqual(sync.call_count, 3 * 4 + 3)

    def test_allocation_windows_exclude_open_close_and_verification(self):
        from contextlib import contextmanager

        script = Path(__file__).with_name("bench-fuse-allocations.py")
        sample_writes = runpy.run_path(str(script))["sample_writes"]
        original = os.pwrite
        windows = []

        @contextmanager
        def count_writes(gate, output, reports, operation, count):
            active = root / operation
            files = list(active.iterdir())
            self.assertTrue(files)
            self.assertTrue(all(f.stat().st_size == 0 for f in files))
            writes = []

            def record(fd, data, offset):
                writes.append((fd, offset))
                return original(fd, data, offset)

            with patch.object(os, "pwrite", record), patch.object(os, "fsync") as sync, \
                    patch.object(Path, "open", side_effect=AssertionError("unexpected open")):
                yield
                self.assertEqual(len(set(writes)), count)
                sync.assert_not_called()
            self.assertTrue(all(f.stat().st_size == 2 * WRITES["PAGE"] for f in files))
            windows.append((operation, count))

        with tempfile.TemporaryDirectory() as tmp, patch.dict(sample_writes.__globals__, sample=count_writes):
            root = Path(tmp)
            sample_writes(root, None, None, [], 2)
        self.assertEqual(windows, [("pwrite1", 2), ("pwrite8", 16), ("pwrite32", 64)])

    def test_reopen_verification_uses_fresh_mount_and_owned_backing(self):
        from contextlib import contextmanager

        for damage in (False, True):
            calls = []

            @contextmanager
            def fake_mount(binary, driver, scratch, output, *, backing):
                self.assertEqual(driver, "journal")
                self.assertNotEqual(backing, output)
                self.assertTrue(backing.is_dir())
                if calls and damage:
                    with (backing / "file-1").open("ab") as f:
                        f.write(b"!")
                calls.append((output, backing))
                yield backing

            with tempfile.TemporaryDirectory() as tmp, patch.dict(WRITES["MOUNT"], mounted=fake_mount):
                root = Path(tmp)
                if damage:
                    with self.assertRaisesRegex(ValueError, "trailing bytes"):
                        WRITES["measure"](None, "journal", root, 2, 4, False, False)
                else:
                    result = WRITES["measure"](None, "journal", root, 2, 4, False, False)
                    self.assertEqual(result["reopened_pages"], 8)
                self.assertEqual([output for output, _ in calls], [root, root / "reopen"])
                self.assertEqual(calls[0][1], calls[1][1])
                self.assertEqual(calls[0][1].exists(), damage)



@unittest.skipUnless(hasattr(os, "pread"), "requires positional reads")
class ReadBurstTests(unittest.TestCase):
    def test_all_modes_reopen_separate_databases(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for mode in ("pread", "immutable", "wal"):
                out = root / mode
                target = out / "target"
                target.mkdir(parents=True)
                with patch.dict(READS["exercise"].__globals__, evict=lambda _path: None):
                    READS["trial"](target, out, 3, 2, mode)
                report = json.loads((out / "reads.json").read_text())
                self.assertEqual((report["verified"], report["attempts"], report["failed"]),
                                 (3, 6, 0))
                with self.assertRaisesRegex(ValueError, "wrong database"):
                    READS["check_sqlite"](target / "r00000.sqlite", 1, READS["rows"](1), mode)

    def test_successful_recheck_cannot_hide_a_failed_read(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            target = root / "target"
            target.mkdir()
            read_bytes = READS["check_bytes"]
            calls = []

            def fail_once(path, data):
                calls.append(path)
                if len(calls) == 1:
                    raise BlockingIOError(11, "queue full")
                read_bytes(path, data)

            with patch.dict(READS["trial"].__globals__, check_bytes=fail_once, evict=lambda _path: None):
                READS["trial"](target, root, 1, 3, "pread")
            report = json.loads((root / "reads.json").read_text())
            self.assertEqual((report["attempts"], report["failed"], report["verified"]), (3, 1, 1))
            self.assertEqual(report["errors"], {"BlockingIOError": 1})
            self.assertEqual(len(calls), 4)

    def test_byte_check_requires_matching_contents_and_length(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "file"
            path.write_bytes(b"x" * 4097)
            for data in (b"x" * 4096, b"x" * 4098, b"x" * 4096 + b"y"):
                with self.assertRaises(ValueError):
                    READS["check_bytes"](path, data)


class ComparisonTests(unittest.TestCase):
    def report(self, rates=(8, 10, 20, 30)):
        result = dict(schema="prism.summary/v5", verdict="pass", missing_jobs=[], failed_phases=[],
                      writeback=[], runs=[], phases=[], cells=[])
        labels = dict(cell="c", target="$MOUNT_RS_PRISM_JOURNAL", scenario="agent.session",
                      world_size=1, fs_type="fuse")
        phase = dict(labels, agents=4, phase="steady", rate_kind="steps")
        phase["pass"] = None
        for i, rate in enumerate(rates):
            run = dict.fromkeys(COMPARE["IDENTITY"])
            run.update(labels)
            run.update(job_id=f"j{i}", run_id=f"r{i}", status="ok", wrong_work=False, unsettled=False,
                       teardown="done", selected=True, source_digest="abc",
                       params={"agents_per_rank": 4, "duration_s": 60})
            result["runs"].append(run)
            result["phases"].append(dict(
                phase, job_id=f"j{i}", run_id=f"r{i}", repeat=i, ops=1000,
                ops_per_s=rate, latency_p50_ns=1000, latency_p99_ns=None, latency_max_ns=3_000_000,
                exhausted_ranks=0, errno_counts={}, timing_quality="good", caveats=[],
            ))
        result["cells"].append(dict(
            phase, repeats=len(rates), defects=[], caveats=[],
            ops_per_s={"median": sorted(rates)[(len(rates)-1)//2]}, latency_p50_ns={"median": 1000},
            latency_p99_ns=None, latency_max_ns={"median": 3_000_000},
        ))
        return result

    def test_lower_median_and_missing_percentile(self):
        row, = COMPARE["compare"](self.report(), self.report((15, 90, 1, 70)))
        self.assertEqual(row["rate_ratio"], 1.5)
        self.assertEqual(row["before_p50_ms"], 0.001)
        self.assertEqual(row["after_max_ms"], 3.0)
        self.assertIsNone(row["after_p99_ms"])

    def test_checked_csv_must_match_the_native_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "report").mkdir()
            report = self.report((10,))
            report["phases"][0]["wall_ns"] = 100_000_000_000
            (root / "report" / "summary.json").write_text(json.dumps(report))
            row = dict(run_id="r0", phase="steady", driver="journal", source_digest="abc",
                       fs_type="fuse", scenario="agent.session", ranks=1, trial=1, quality="good",
                       ops=1000, wall_ns=100_000_000_000, ops_per_s=10,
                       p50_ns=1000, p99_ns=None, max_ns=3_000_000)

            def read(*rows):
                with (root / "phases.csv").open("w", newline="") as stream:
                    writer = csv.DictWriter(stream, list(row))
                    writer.writeheader()
                    writer.writerows(rows)
                return COMPARE["read_plan"](root)

            self.assertEqual(read(row), report)
            for rows in ([], [row, row], [dict(row, ops=1)], [dict(row, p99_ns=10)],
                         [dict(row, driver="memory")], [dict(row, source_digest="other")]):
                with self.subTest(rows=rows), self.assertRaises(ValueError):
                    read(*rows)

    def test_short_trials_have_measurements_but_no_ratio(self):
        row, = COMPARE["compare"](self.report((1, 2)), self.report((2, 4)))
        self.assertEqual(row["before_ops_s"], 1)
        self.assertEqual(row["after_ops_s"], 2)
        self.assertIsNone(row["rate_ratio"])
        self.assertEqual(row["before_caveats"], "fewer than 3 repeats")

    def test_caveats_and_degraded_timing_suppress_ratios(self):
        old, new = self.report(), self.report()
        old["cells"][0]["caveats"] = ["imbalanced"]
        new["phases"][0]["timing_quality"] = "degraded"
        row, = COMPARE["compare"](old, new)
        self.assertIsNone(row["rate_ratio"])
        self.assertEqual(row["before_caveats"], "imbalanced")
        self.assertEqual(row["after_caveats"], "degraded timing")
        new = self.report()
        new["phases"][1]["caveats"] = ["imbalanced"]
        row, = COMPARE["compare"](self.report(), new)
        self.assertIsNone(row["rate_ratio"])
        self.assertEqual(row["after_caveats"], "imbalanced")

    def test_partial_percentiles_and_startup(self):
        old, new = self.report(), self.report()
        for report in (old, new):
            for row in report["cells"] + report["phases"]:
                row["phase"] = "startup"
        new["phases"][0]["latency_p99_ns"] = 2000
        new["cells"][0]["latency_p99_ns"] = {"median": 2000}
        row, = COMPARE["compare"](old, new)
        self.assertIsNone(row["after_p99_ms"])
        self.assertIsNone(row["rate_ratio"])
        self.assertEqual(row["after_max_ms"], 3)

    def test_unmatched_jobs_or_workloads_are_rejected(self):
        for key, change in (("params", {"agents_per_rank": 8, "duration_s": 60}),
                            ("source_digest", "different"), ("mount_options", {"ro": ""})):
            new = self.report()
            new["runs"][1][key] = change
            with self.subTest(key=key), self.assertRaises(ValueError):
                COMPARE["compare"](self.report(), new)
        with self.assertRaises(ValueError):
            COMPARE["compare"](self.report(), self.report((10,)))

    def test_incomplete_or_inconsistent_evidence_is_rejected(self):
        for group, key, value in (
            ("runs", "run_id", ""), ("runs", "job_id", "j0"), ("runs", "status", "error"), ("runs", "wrong_work", True),
            ("phases", "ops_per_s", 0), ("phases", "ops", True), ("phases", "pass", False),
            ("phases", "fs_type", "ext4"), ("phases", "rate_kind", "different"),
            ("phases", "repeat", 0), ("phases", "exhausted_ranks", 1),
            ("phases", "errno_counts", {"EIO": 1}), ("phases", "ops_per_s", float("nan")),
            ("cells", "pass", False), ("cells", "ops_per_s", {"median": 20}), ("cells", "defects", ["incomplete"]),
        ):
            new = self.report()
            new[group][-1][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                COMPARE["compare"](self.report(), new)
        for group in ("runs", "phases", "cells"):
            new = self.report()
            new[group].pop()
            with self.subTest(group=group), self.assertRaises(ValueError):
                COMPARE["compare"](self.report(), new)


class PrismTests(unittest.TestCase):
    def setUp(self):
        self.target = Path("/mnt/example")
        self.record = {
            "run_id": "example", "scenario": "agent.session", "ranks": {"world_size": 1},
            "target": {"path": str(self.target), "fs_type": "fuse"},
            "params": {"agents_per_rank": 8}, "findings_complete": True,
            "status": "ok", "writeback_errors": [], "teardown": "done",
            "semantics": [], "verify_ns": 777, "tool": {"source_digest": "abc"},
            "phases": [{
                "kind": "measured", "name": "steady", "ops": 8, "wall_ns": 400000000,
                "ops_per_s": 20, "exhausted_ranks": 0, "timing_quality": "good",
                "latency": {"p50_ns": 10000000, "p99_ns": None, "max_ns": 30000000},
                "errno_counts": {},
            }],
        }

    def rows(self):
        return list(BENCH["measurements"](
            self.record, self.target, "journal", 1, self.record["scenario"], 1,
            {"agents_per_rank": 8},
        ))

    def test_selfcheck_needs_both_directions_and_no_writeback_errors(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(
            BENCH["selfcheck"].__globals__, run_command=lambda *a: 0
        ):
            root = Path(tmp)
            log = root / "stdout.log"
            checks = [
                dict(name=name, verdict="pass", rel_diff_fio=0.01, rel_diff_dd=0.03,
                     file_size=4096, interval=[0.98, 1.05], writeback_errors=[],
                     samples={tool: [42] * 12 for tool in ("prism", "fio", "dd")})
                for name in ("read", "write")
            ]
            report = dict(target=str(root), rounds=12, file_size=4096, verdict="pass", checks=checks)
            log.write_text(json.dumps(report))
            rows = BENCH["selfcheck"]("local", root, root, 60, 1)
            self.assertEqual([row["operation"] for row in rows], ["read", "write"])
            with self.assertRaises(ValueError):
                BENCH["selfcheck"]("journal", root, root, 60, 1)
            for bad in [
                dict(verdict="inconclusive"), dict(target="/other"), dict(rounds=1),
                dict(checks=checks[:1]), dict(checks=[checks[0], checks[0]]),
                dict(checks=[checks[0], {**checks[1], "writeback_errors": ["EIO"]}]),
                dict(checks=[checks[0], {**checks[1], "file_size": 8192}]),
                dict(checks=[checks[0], {**checks[1], "samples": {**checks[1]["samples"], "fio": []}}]),
            ]:
                with self.subTest(bad=bad):
                    log.write_text(json.dumps({**report, **bad}))
                    with self.assertRaises(ValueError):
                        BENCH["selfcheck"]("local", root, root, 60, 1)

    def test_selfcheck_keeps_partial_success_but_still_exits_nonzero(self):
        for verdict in ("inconclusive", "out_of_band"):
            def run(command, output, timeout):
                checks = [
                    dict(name=name, verdict=status, rel_diff_fio=diff, rel_diff_dd=0.25,
                         file_size=4096, interval=interval, writeback_errors=[],
                         samples={tool: [42] * 12 for tool in ("prism", "fio", "dd")})
                    for name, status, diff, interval in [
                        ("read", "pass", 0.04, [0.9, 1.07]),
                        ("write", verdict, 0.17, [0.70, 1.2 if verdict == "inconclusive" else 0.84]),
                    ]
                ]
                payload = {"error": {"kind": "selfcheck_" + verdict, "details": checks}}
                (output / "stdout.log").write_text(json.dumps(payload))
                return 5

            with self.subTest(verdict=verdict), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "results"
                argv = ["bench", "--profile", "selfcheck", "--drivers", "local", "--out", str(out)]
                with (
                    patch("sys.platform", "linux"), patch("sys.argv", argv),
                    patch.dict(BENCH["main"].__globals__, run_command=run),
                    redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as errors,
                ):
                    self.assertEqual(BENCH["main"](), 1)
                self.assertIn("PRISM selfcheck exit 5", errors.getvalue())
                with (out / "selfcheck.csv").open() as stream:
                    read, write = csv.DictReader(stream)
                self.assertEqual([read["verdict"], write["verdict"]], ["pass", verdict])
                self.assertEqual([read["selfcheck_exit"], write["selfcheck_exit"]], ["5", "5"])
                self.assertEqual(float(write["ratio_low"]), 0.7)

    def test_upstream_phase_and_null_percentile(self):
        row, = self.rows()
        self.assertEqual((row["ops_per_s"], row["verify_ns"]), (20, 777))
        self.assertIsNone(row["p99_ns"])

    def test_mount_fallback_or_changed_workload(self):
        for key, value in [
            ("target", {"path": str(self.target), "fs_type": "ext4"}),
            ("target", {"path": "/other", "fs_type": "fuse"}),
            ("params", {"agents_per_rank": 1}), ("ranks", {"world_size": 2}),
            ("status", "error"), ("findings_complete", False),
            ("writeback_errors", ["EIO"]), ("teardown", "failed"), ("phases", []),
        ]:
            with self.subTest(key=key):
                saved = self.record[key]
                self.record[key] = value
                with self.assertRaises(ValueError):
                    self.rows()
                self.record[key] = saved

    def test_only_expected_claim_losses_are_allowed(self):
        phase = self.record["phases"][0]
        phase["errno_counts"] = {"ENOENT": 10}
        with self.assertRaises(ValueError):
            self.rows()
        self.record["scenario"] = "coord.claim"
        with self.assertRaises(ValueError):
            self.rows()
        check = {"checked": 8, "violations": 0}
        self.record["semantics"] = [check]
        self.assertEqual(self.rows()[0]["lost_claims"], 10)
        check["violations"] = 1
        with self.assertRaises(ValueError):
            self.rows()
        check["violations"] = 0
        phase["errno_counts"]["EIO"] = 1
        with self.assertRaises(ValueError):
            self.rows()

    def test_replacement_violation_fails_even_when_not_promised(self):
        self.record["scenario"] = "coord.replace"
        self.record["semantics"] = [{
            "property": "atomic_replace", "promised": False, "checked": 250, "violations": 17,
        }]
        with self.assertRaisesRegex(ValueError, "semantics"):
            self.rows()
        self.record["semantics"][0]["violations"] = 0
        self.assertEqual(self.rows()[0]["checked"], 250)

    def test_timed_runs_reject_work_exhaustion(self):
        params = self.record["params"]
        params["duration_s"] = 60
        self.record["phases"][0]["exhausted_ranks"] = 1
        with self.assertRaisesRegex(ValueError, "exhausted"):
            list(BENCH["measurements"](
                self.record, self.target, "journal", 1, self.record["scenario"], 1, params
            ))

    def test_template_distinguishes_drivers_and_expands_to_a_fresh_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cases = [("memory", "MOUNT_RS_PRISM_MEMORY"), ("journal", "MOUNT_RS_PRISM_JOURNAL")]
            for trial, (driver, key) in enumerate([*cases, cases[0]]):
                output = root / str(trial)
                output.mkdir()
                target = output / "new_mount"
                (output / "agent.session-example.json").write_text("{}")
                with patch("subprocess.Popen") as popen:
                    popen.return_value.wait.return_value = 0
                    BENCH["run_prism"](driver, target, output, "agent.session", 1, {"iterations": 9}, 60)
                    call = popen.call_args
                    command = call.args[0]
                    self.assertEqual(command[command.index("--target") + 1], f"${key}")
                    self.assertEqual(call.kwargs["env"][key], str(target))

    def test_native_sweep_preserves_each_driver_and_agent_count(self):
        groups = list(BENCH["jobs"]("session", [1, 8], 60, 60000))
        drivers = ["local", "journal"]
        plan = BENCH["native_plan"](groups, drivers, 3, "session")
        self.assertEqual(plan["defaults"]["repeat"], 3)
        self.assertEqual(plan["targets"], {
            "journal": "$MOUNT_RS_PRISM_JOURNAL", "local": "$MOUNT_RS_PRISM_LOCAL",
        })
        self.assertEqual([job["target"] for job in plan["jobs"]], drivers)
        for job in plan["jobs"]:
            self.assertEqual(job["matrix"], {"agents_per_rank": [1, 8]})
            for agents, group in zip(job["matrix"]["agents_per_rank"], groups):
                self.assertEqual(dict(job["params"], agents_per_rank=agents), group[2])
        cases = list(BENCH["jobs"]("checks", [1], 60, 60000))
        plan = BENCH["native_plan"](cases, drivers, 3, "checks")
        self.assertEqual(len(plan["jobs"]), 2 * len(cases))
        self.assertTrue(all(job["ranks"] == 2 for job in plan["jobs"]))

    def test_sqlite_rank_matrix_and_durability(self):
        for mode in BENCH["SQLITE_MODES"]:
            groups = list(BENCH["jobs"](
                "sqlite", [1], 60, 30000, ranks=[1, 8, 32], sqlite_mode=mode, transactions=30000
            ))
            self.assertEqual([n for _, n, _ in groups], [1, 8, 32])
            for scenario, _, params in groups:
                self.assertEqual(scenario, "swarm.sqlite")
                self.assertEqual((params["share"], params["journal"]), tuple(mode.split("-")))
                self.assertEqual((params["duration_s"], params["txns_per_rank"]), (60, 30000))
                self.assertEqual((params["synchronous"], params["row_size"]), ("full", 256))
                self.assertEqual(params.get("readers_per_rank", 0), int(mode == "host-wal"))
            plan = BENCH["native_plan"](groups, ["local", "journal"], 3, "sqlite")
            self.assertEqual(len(plan["jobs"]), 2)
            for task in plan["jobs"]:
                self.assertEqual(task["matrix"], {"ranks": [1, 8, 32]})
                self.assertNotIn("ranks", task)
                self.assertEqual(task["params"], groups[0][2])

    def test_directory_and_cold_read_profiles_require_all_the_work(self):
        groups = list(BENCH["jobs"]("pages", [1], 60, 30000))
        self.assertEqual([job[0] for job in groups], ["metadata.list", "data.read"])
        plan = BENCH["native_plan"](groups, ["local", "journal"], 3, "pages")
        self.assertEqual(len({task["name"] for task in plan["jobs"]}), 4)
        for (scenario, ranks, params), (name, ops, size) in zip(
            groups, [("list", 256, 0), ("read-1048576", 128, 128 * 1024 * 1024)]
        ):
            self.assertIsNone(params["duration_s"])
            self.record.update(scenario=scenario, params=params)
            phase = self.record["phases"][0]
            phase.update(name=name, ops=ops, bytes=size)
            row, = BENCH["measurements"](self.record, self.target, "journal", 1, scenario, ranks, params)
            self.assertEqual(row["ops"], ops)
            for change in [dict(ops=ops - 1), dict(name="unexpected")] + ([dict(bytes=size - 1)] if size else []):
                self.record["phases"] = [dict(phase, **change)]
                with self.subTest(change=change), self.assertRaisesRegex(ValueError, "incomplete"):
                    list(BENCH["measurements"](self.record, self.target, "journal", 1,
                                               scenario, ranks, params))
            self.record["phases"] = [phase]

    def test_sqlite_fixed_work_and_host_readers(self):
        scenario, ranks, params = next(BENCH["jobs"](
            "sqlite", [1], None, 30000, ranks=[2], sqlite_mode="host-wal", transactions=4
        ))
        self.record.update(scenario=scenario, params=params, ranks={"world_size": ranks})
        phase = self.record["phases"][0]
        expected = dict(writers=2, readers=2, reads=4, busy_retries=0)
        locks = dict(contenders=2, acquisitions=8, wait_max_ns=1000, hold_max_ns=87,
                     waits_over_1s=0, waits_over_10s=0, wait_share=0.875, jain_fairness=0.8, starved=1)
        writers = [dict(rank=i, ops=4) for i in range(2)]
        first = dict(n=2, p50_ns=23, max_ns=1027)
        phase.update(name="txn", hazards=dict(sqlite=expected, lock_wait=locks),
                     per_rank=writers, onset_latency=first)

        def rows():
            return list(BENCH["measurements"](self.record, self.target, "journal", 1, scenario, ranks, params))

        row, = rows()
        self.assertEqual((row["ops"], row["sqlite_mode"]), (8, "host-wal"))
        self.assertEqual((row["sqlite_reads"], row["sqlite_busy_retries"]), (4, 0))
        self.assertEqual((row["sqlite_min_commits"], row["sqlite_max_commits"]), (4, 4))
        self.assertEqual((row["sqlite_first_p50_ns"], row["sqlite_first_max_ns"]), (23, 1027))
        self.assertEqual((row["sqlite_wait_max_ns"], row["sqlite_hold_max_ns"]), (1000, 87))
        self.assertEqual(row["sqlite_waits_over_1s"], 0)
        self.assertEqual(row["sqlite_wait_share"], 0.875)
        self.assertEqual(row["sqlite_jain_fairness"], 0.8)
        self.assertEqual(row["sqlite_starved"], 1)
        for change in [
            dict(ops=7), dict(ops=9), dict(name="different"), dict(hazards=None),
            dict(per_rank=None), dict(per_rank=writers[:1]), dict(per_rank=writers[:1] * 2),
            dict(per_rank=[dict(rank=0, ops=3), dict(rank=1, ops=5)]),
            dict(onset_latency=None), dict(onset_latency=dict(first, n=1)),
            dict(hazards={"sqlite": expected}),
            dict(hazards=dict(sqlite=expected, lock_wait=dict(locks, acquisitions=7))),
            dict(hazards=dict(sqlite=expected, lock_wait=dict(locks, contenders=1))),
            dict(hazards=dict(sqlite=expected, lock_wait=dict(locks, starved=3))),
            dict(hazards=dict(sqlite=expected, lock_wait=dict(locks, jain_fairness=None))),
            dict(hazards=dict(sqlite=expected, lock_wait=dict(locks, wait_share=float("nan")))),
            dict(hazards=dict(lock_wait=locks, sqlite=dict(expected, reads=0))),
            dict(hazards=dict(lock_wait=locks, sqlite=dict(expected, readers=1))),
            dict(hazards=dict(lock_wait=locks, sqlite=dict(expected, writers=1))),
        ]:
            self.record["phases"] = [dict(phase, **change)]
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "SQLite"):
                rows()
        self.record["phases"] = [dict(phase, ops=6, hazards=None,
                                      per_rank=[dict(rank=0, ops=2), dict(rank=1, ops=4)])]
        params.update(share="private", readers_per_rank=0, read_interval_ms=0, duration_s=60)
        row, = rows()
        self.assertEqual((row["ops"], row["sqlite_mode"]), (6, "private-wal"))
        self.assertEqual((row["sqlite_min_commits"], row["sqlite_max_commits"]), (2, 4))
        self.assertIsNone(row["sqlite_wait_max_ns"])
        self.assertIsNone(row["sqlite_hold_max_ns"])
        self.assertIsNone(row["sqlite_starved"])
        self.assertIsNone(row["sqlite_wait_share"])
        self.assertIsNone(row["sqlite_jain_fairness"])
        self.assertIsNone(row["sqlite_busy_retries"])
        self.assertIsNone(row["sqlite_reads"])
        self.record["phases"][0]["exhausted_ranks"] = 1
        with self.assertRaisesRegex(ValueError, "exhausted"):
            rows()

    def test_profiles_reject_unused_load_controls(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "unused"
            for profile in BENCH["PROFILES"]:
                for option, value, supports in [
                    ("--agents", "32", ("session", "tools")),
                    ("--seconds", "60", ("session", "tools", "sqlite")),
                    ("--iterations", "30000", ("session",)),
                ]:
                    if profile in supports:
                        continue
                    args = ["bench", "--drivers", "local", "--out", str(out), "--profile", profile, option, value]
                    with (
                        self.subTest(profile=profile, option=option), patch("sys.platform", "linux"),
                        patch("sys.argv", args), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc,
                    ):
                        BENCH["main"]()
                    self.assertEqual(exc.exception.code, 2)
                    self.assertFalse(out.exists())

    def test_sqlite_cli_rejects_ignored_parameters(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "data"
            base = ["bench", "--out", str(out), "--drivers", "local"]
            for args in [
                ["--ranks", "4"], ["--transactions", "10"], ["--sqlite-mode", "host-wal"],
                ["--profile", "sqlite", "--agents", "2"], ["--profile", "sqlite", "--ranks", "1", "1"],
            ]:
                with (
                    self.subTest(args=args), patch("sys.platform", "linux"), patch("sys.argv", base + args),
                    redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc,
                ):
                    BENCH["main"]()
                self.assertEqual(exc.exception.code, 2)
                self.assertFalse(out.exists())

    def test_plan_expansion_rejects_missing_duplicate_or_changed_jobs(self):
        groups = list(BENCH["jobs"]("session", [1], 60, 60000))
        scenario, ranks, params = groups[0]
        for variant in ("ok", "missing", "duplicate", "params", "target", "id"):
            with self.subTest(variant=variant), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp)
                entries = []
                for i in [1, 0]:
                    job_id = f"abc{i}"
                    job = out / "jobs" / job_id / "job.json"
                    job.parent.mkdir(parents=True)
                    # PRISM canonicalizes duration parameters as floating point.
                    spec = dict(scenario=scenario, ranks=ranks, repeat_index=i,
                                params=dict(params, duration_s=60.0, think_ms=0.0),
                                job_id=job_id, target="$MOUNT_RS_PRISM_MEMORY")
                    if variant == "params":
                        spec["params"] = dict(params, iterations=3)
                    elif variant == "target":
                        spec["target"] = "$MOUNT_RS_PRISM_LOCAL"
                    elif variant == "id":
                        spec["job_id"] = "mismatch"
                    job.write_text(json.dumps(spec))
                    entries.append(dict(path=str(job), job_id=job_id))
                if variant == "missing":
                    entries.pop()
                if variant == "duplicate":
                    entries.append(entries[0])

                def fake_expand(command, logs, timeout):
                    self.assertEqual(command[3:5], ["plan", "expand"])
                    (logs / "stdout.log").write_text(json.dumps({"jobs": entries}))
                    return 0

                with patch.dict(BENCH["planned_trials"].__globals__, run_command=fake_expand):
                    args = (groups, ["memory"], 2, "session", out, 10)
                    if variant == "ok":
                        results = BENCH["planned_trials"](*args)
                        self.assertEqual([t[3] for t in results], [2, 1])
                    else:
                        with self.assertRaises(ValueError):
                            BENCH["planned_trials"](*args)

    def test_job_invocation_and_record_must_agree(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            job = out / "jobs" / "uid" / "job.json"
            for returned in ["uid", "different", None]:
                run = out / str(returned)
                run.mkdir()
                record = run / "agent.session-example.json"
                record.write_text(json.dumps({"job_id": returned}))
                with patch("subprocess.Popen") as popen:
                    popen.return_value.wait.return_value = 0
                    args = ("memory", self.target, run, "agent.session", 1, {}, 30, job)
                    if returned == "uid":
                        BENCH["run_prism"](*args)
                        cmd = popen.call_args.args[0]
                        self.assertEqual(cmd[-2:], ["--job", str(job)])
                        self.assertNotIn("--set", cmd)
                        self.assertNotIn("--target", cmd)
                    else:
                        with self.assertRaises(ValueError):
                            BENCH["run_prism"](*args)

    def test_report_requires_one_success_per_job_and_its_disclosure(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            summary = directory / "summary.json"
            jobs = [directory / name / "job.json" for name in ["one", "two"]]
            runs = [dict(job_id=job.parent.name, status="ok", wrong_work=None) for job in jobs]
            report = dict(verdict="pass", missing_jobs=[], failed_phases=[], writeback=[], runs=runs)
            summary.write_text(json.dumps(report))
            (directory / "index.html").touch()
            self.assertFalse(BENCH["complete_report"](directory, jobs))
            (directory / "disclosure.json").touch()
            self.assertTrue(BENCH["complete_report"](directory, jobs))
            for bad in [
                dict(verdict="inconclusive"), dict(missing_jobs=["one"]), dict(writeback=["EIO"]),
                dict(failed_phases=["steady"]), dict(runs=[runs[0], runs[0]]),
                dict(runs=[runs[0], dict(runs[1], wrong_work="rank count")]),
                dict(runs=[runs[0], dict(runs[1], status="failed")]),
            ]:
                with self.subTest(bad=bad):
                    summary.write_text(json.dumps({**report, **bad}))
                    self.assertFalse(BENCH["complete_report"](directory, jobs))

    def test_tools_only_change_pauses_when_requested(self):
        _, _, faster = next(BENCH["jobs"]("tools", [1], 60, 30000, 0.0))
        _, _, standard = next(BENCH["jobs"]("tools", [1], 60, 30000))
        self.assertEqual(standard["think_scale"], 0.1)
        self.assertEqual(faster, {**standard, "think_scale": 0.0})

    def test_git_plan_has_a_cold_local_seed_and_one_rank(self):
        scenario, ranks, params = next(BENCH["jobs"]("git", [1], 60, 30000))
        self.assertEqual((scenario, ranks), ("workflow.git_clone", 1))
        self.assertEqual(params, {"num_files": 10000, "cache": "cold"})

    def test_git_modes_share_a_rank_matrix_per_driver(self):
        for mode in ("clone", "worktree", "status"):
            git = dict(mode=mode, num_files=80, total_bytes=1048576, cache="warm", events=2)
            if mode == "status":
                git["index"] = "stale"
            groups = list(BENCH["jobs"]("git", [1], 60, 30000, ranks=[1, 8], git=git))
            self.assertEqual(groups, [("workflow.git_clone", n, git) for n in (1, 8)])
            plan = BENCH["native_plan"](groups, ["local", "journal"], 3, "git")
            self.assertEqual(len(plan["jobs"]), 2)
            for job in plan["jobs"]:
                self.assertEqual(job["params"], git)
                self.assertEqual(job["matrix"], {"ranks": [1, 8]})
                self.assertNotIn("ranks", job)

    def test_git_cli_rejects_ignored_parameters(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "results"
            base = ["bench", "--out", str(out), "--drivers", "local"]
            for args in [
                ["--git-events", "8"], ["--profile", "sqlite", "--git-files", "1"],
                ["--profile", "git", "--git-index", "stale"],
                ["--profile", "git", "--git-mode", "worktree", "--git-index", "fresh"],
                ["--profile", "git", "--agents", "8"], ["--profile", "git", "--git-bytes", "0"],
                ["--profile", "git", "--ranks", "1", "1"], ["--profile", "git", "--transactions", "2"],
            ]:
                with (
                    self.subTest(args=args), patch("sys.platform", "linux"), patch("sys.argv", base + args),
                    redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc,
                ):
                    BENCH["main"]()
                self.assertEqual(exc.exception.code, 2)
                self.assertFalse(out.exists())

    def test_git_checks_commands_bytes_and_child_exit(self):
        scenario = "workflow.git_clone"
        for mode in ("clone", "worktree", "status"):
            params = dict(cache="cold", mode=mode, events=4, num_files=100, total_bytes=4096)
            if mode == "status":
                params["index"] = "stale"
            self.record.update(scenario=scenario, params=params, ranks={"world_size": 2})
            phase = self.record["phases"][0]
            phase.update(name=mode, ops=8, bytes=0 if mode == "status" else 32768,
                         child=dict(children=8, groups_live=0))

            def rows():
                return list(BENCH["measurements"](self.record, self.target, "memory", 1, scenario, 2, params))

            row, = rows()
            self.assertEqual(row["git_tree_bytes"], 4096)
            self.assertEqual(row["git_index"], params.get("index", ""))
            for update in [dict(name="other"), dict(ops=7), dict(bytes=4096), dict(child=None),
                           dict(child=dict(children=7, groups_live=0)), dict(child=dict(children=8, groups_live=1))]:
                with self.subTest(mode=mode, update=update), patch.dict(phase, update):
                    with self.assertRaisesRegex(ValueError, "Git"):
                        rows()

    def test_session_plan_has_one_rank_and_private_workspaces(self):
        jobs = list(BENCH["jobs"]("session", [1, 8, 32], 60, 30000))
        self.assertEqual([p["agents_per_rank"] for _, _, p in jobs], [1, 8, 32])
        for scenario, ranks, params in jobs:
            self.assertEqual((scenario, ranks), ("agent.session", 1))
            self.assertEqual((params["num_files"], params["total_bytes"]), (1000, 16777216))
            self.assertEqual((params["share"], params["peer_reads"]), ("private", 0))

    def test_local_cleanup_after_failure_keeps_existing_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            existing = root / "existing"
            existing.touch()
            with self.assertRaisesRegex(RuntimeError, "failed run"):
                with BENCH["mounted"](None, "local", root, root) as target:
                    self.assertNotEqual(root, target)
                    (target / "transient").touch()
                    raise RuntimeError("failed run")
            self.assertEqual(list(root.iterdir()), [existing])


class ParallelReplaceTests(unittest.TestCase):
    def test_competing_replacements_keep_existing_entries(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            existing = target / "unrelated"
            existing.write_bytes(b"keep")
            metrics, events = WRITERS["exercise"](target, 4, 32, 1)
            self.assertEqual(metrics["writes"], 128)
            self.assertEqual(metrics["violations"], 0, events)
            self.assertGreater(metrics["whole_reads"], 0)
            self.assertEqual(existing.read_bytes(), b"keep")
            self.assertGreaterEqual(metrics["max_ns"], metrics["p99_ns"])
            self.assertGreaterEqual(metrics["p99_ns"], metrics["p50_ns"])

    def test_writers_only_still_verify_the_final_version_and_listing(self):
        with tempfile.TemporaryDirectory() as tmp:
            metrics, events = WRITERS["exercise"](Path(tmp), 2, 8, 0)
            self.assertEqual(metrics["writes"], 16)
            self.assertEqual(metrics["whole_reads"], 0)
            self.assertEqual(metrics["violations"], 0, events)
            self.assertIn((Path(tmp) / "live").read_bytes(), [WRITERS["payload"](i) for i in (8, 16)])

    def test_breakdown_reconstructs_the_same_writer_latencies(self):
        with tempfile.TemporaryDirectory() as tmp:
            spans = []
            metrics, events = WRITERS["exercise"](Path(tmp), 3, 40, 0, spans=spans)
        self.assertEqual(metrics["violations"], 0, events)
        self.assertEqual(len(spans), 120)
        self.assertEqual(len(spans), metrics["writes"])
        last = [0, 0, 0]
        totals = []
        for i, (writer, step, start, opened, written, closed, renamed, total) in enumerate(spans):
            self.assertEqual((writer, step), divmod(i, 40))
            self.assertGreaterEqual(start, last[writer])
            self.assertGreaterEqual(min(opened, written, closed, renamed), 0)
            self.assertEqual(opened + written + closed + renamed, total)
            last[writer] = start + total
            self.assertLessEqual(last[writer], metrics["elapsed_ns"])
            totals.append(total)
        totals.sort()
        self.assertEqual(metrics["p50_ns"], (totals[59] + totals[60]) / 2)
        self.assertEqual(metrics["p99_ns"], totals[118])
        self.assertEqual(metrics["max_ns"], totals[-1])

    def test_each_separate_destination_has_its_own_final_payload(self):
        for layout in ("files", "directories"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp)
                existing = target / "live"
                existing.write_bytes(b"keep")
                metrics, events = WRITERS["exercise"](target, 4, 8, 0, layout=layout)
                self.assertEqual(metrics["violations"], 0, events)
                self.assertEqual(metrics["writes"], 32)
                self.assertEqual(existing.read_bytes(), b"keep")
                for i in range(4):
                    dest = target / f"live-{i}" if layout == "files" else target / f"dir-{i}" / "live"
                    self.assertEqual(dest.read_bytes(), WRITERS["payload"]((i + 1) * 8))

    def test_separate_destinations_reject_unrelated_readers(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, "shared layout"):
                WRITERS["exercise"](Path(tmp), 3, 8, 1, layout="directories")
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_writer_csv_layout_and_opt_in_breakdown(self):
        for layout in ("shared", "files", "directories"):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "test"
                args = ["bench-fuse-replace.py", "--binary", __file__, "--drivers", "local",
                        "--writers", "2", "--readers", "0", "--steps", "4",
                        "--repeat", "1", "--out", str(out)]
                if layout != "shared":
                    args.extend(["--layout", layout, "--breakdown"])
                with patch.object(sys, "argv", args), patch.object(sys, "platform", "linux"):
                    with redirect_stdout(io.StringIO()):
                        self.assertEqual(WRITERS["main"](), 0)
                with (out / "writes.csv").open(newline="") as f:
                    row, = csv.DictReader(f)
                self.assertEqual(row["layout"], layout)
                self.assertEqual(row["violations"], "0")
                path = out / "1-local-current" / "stages.csv"
                if layout == "shared":
                    self.assertFalse(path.exists())
                else:
                    with path.open(newline="") as f:
                        spans = list(csv.DictReader(f))
                    self.assertEqual(len(spans), 8)
                    self.assertEqual(tuple(spans[0]), WRITERS["STAGES"])
                    self.assertEqual(max(int(s["total_ns"]) for s in spans), int(row["max_ns"]))

    def test_sync_probe_checks_contents_and_includes_explicit_fsync_only_when_requested(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "live"
            for mode in SYNC["MODES"]:
                with self.subTest(mode=mode), patch("os.fsync") as fsync:
                    stats = SYNC["phase"](path, mode, 6)
                    self.assertEqual(fsync.call_count, 6 if mode == "read_sync" else 0)
                    self.assertEqual(stats["calls"], 6)
                    self.assertLessEqual(stats["p50_ns"], stats["p99_ns"])
                    self.assertLessEqual(stats["p99_ns"], stats["max_ns"])
                    self.assertLessEqual(stats["max_ns"], stats["elapsed_ns"])
                    self.assertEqual(stats["ops_s"], round(6e9 / stats["elapsed_ns"], 3))
                    self.assertEqual(path.read_bytes(), (b"c" if mode == "write" else b"a") * 4096)

    def test_sync_csv_alternates_builds_and_rotates_phases(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "output"
            args = ["bench-fuse-sync.py", "--binary", __file__, "--baseline", __file__,
                    "--drivers", "local", "--ops", "3", "--repeat", "3", "--out", str(out)]
            with patch.object(sys, "argv", args), patch.object(sys, "platform", "linux"):
                with redirect_stdout(io.StringIO()):
                    SYNC["main"]()
                    with self.assertRaises(FileExistsError):
                        SYNC["main"]()
            with (out / "handles.csv").open(newline="") as f:
                data = list(csv.DictReader(f))
            self.assertEqual(len(data), 18)
            self.assertEqual([r["build"] for r in data[::3]],
                             ["baseline", "current", "current", "baseline", "baseline", "current"])
            self.assertEqual([r["operation"] for r in data[::6]], ["read", "read_sync", "write"])
            self.assertTrue(all(r["calls"] == "3" and r["driver"] == "local" for r in data))

    def test_seed_does_not_overwrite_a_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            live = Path(tmp) / "live"
            live.write_bytes(b"keep")
            with self.assertRaises(FileExistsError):
                WRITERS["exercise"](Path(tmp), 2, 32, 1)
            self.assertEqual(live.read_bytes(), b"keep")


if __name__ == "__main__":
    unittest.main()
