"""Offline checks for the PRISM launcher. No PRISM install or mount required."""

import json
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch


BENCH = runpy.run_path(str(Path(__file__).with_name("bench-prism.py")))
WRITERS = runpy.run_path(str(Path(__file__).with_name("bench-fuse-replace.py")))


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
                     writeback_errors=[]) for name in ("read", "write")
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
            ]:
                with self.subTest(bad=bad):
                    log.write_text(json.dumps({**report, **bad}))
                    with self.assertRaises(ValueError):
                        BENCH["selfcheck"]("local", root, root, 60, 1)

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

    def test_tools_only_change_pauses_when_requested(self):
        _, _, faster = next(BENCH["jobs"]("tools", [1], 60, 30000, 0.0))
        _, _, standard = next(BENCH["jobs"]("tools", [1], 60, 30000))
        self.assertEqual(standard["think_scale"], 0.1)
        self.assertEqual(faster, {**standard, "think_scale": 0.0})

    def test_git_plan_has_a_cold_local_seed_and_one_rank(self):
        scenario, ranks, params = next(BENCH["jobs"]("git", [1], 60, 30000))
        self.assertEqual((scenario, ranks), ("workflow.git_clone", 1))
        self.assertEqual(params, {"num_files": 10000, "cache": "cold"})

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

    def test_seed_does_not_overwrite_a_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            live = Path(tmp) / "live"
            live.write_bytes(b"keep")
            with self.assertRaises(FileExistsError):
                WRITERS["exercise"](Path(tmp), 2, 32, 1)
            self.assertEqual(live.read_bytes(), b"keep")


if __name__ == "__main__":
    unittest.main()
