"""Offline checks for the mixed-drive benchmark's counts and pass criteria."""

import copy
import hashlib
import io
import itertools
import json
import os
from pathlib import Path
import runpy
import sqlite3
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch


BENCH = runpy.run_path(str(Path(__file__).with_name("bench-http-drives.py")))


class DriveBenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.options = SimpleNamespace(clients=2, cycles=5, reads_per_cycle=1,
                                       client_times=True, active_seconds=1)
        self.run_data = {
            "operations": 30, "iops": 15.0, "seconds": 2.0,
            "client_elapsed_us": [1_500_000, 2_000_000],
            "active_window": {"seconds": 1, "operations": 9, "iops": 9.0,
                              "put": 3, "get": 3, "delete": 3, "client_ops": [4, 5]},
        }
        for name, count in (("put", 10), ("get", 10), ("delete", 10), ("all", 30),
                            ("client_completion", 2)):
            self.run_data[name] = dict(count=count, min_us=1_500_000, p50_us=1_500_000,
                                      p95_us=2_000_000, p99_us=2_000_000, max_us=2_000_000)

    def test_allocation_counts_include_only_one_report_and_all_the_writers(self):
        bucket = dict(calls=0, zeroed=0, reallocations=0, requested_bytes=0, released_bytes=0,
                      initial_live_bytes=0, final_live_bytes=0, live_at_peak_bytes=0)
        sizes = [dict(bucket, max_bytes=n) for power in range(4, 21)
                 for n in (2**power - 1, 2**power)] + [dict(bucket, max_bytes=None)]
        sizes[1].update(calls=40, zeroed=20, reallocations=10, requested_bytes=640,
                        initial_live_bytes=32, released_bytes=80, final_live_bytes=592, live_at_peak_bytes=640)
        report = dict(sizes[1], sizes=sizes, samples=3, peak_live_bytes=640,
                      peak_elapsed_us=50_000, observed_us=2_000_005)
        report.pop("live_at_peak_bytes")
        report.pop("max_bytes")
        result = dict(self.run_data, server_allocations=report)
        BENCH["check_allocations"](result, 10)
        self.assertEqual(report["operations"], 40)
        self.assertEqual(report["calls_per_op"], 1.0)
        self.assertEqual(report["bytes_per_op"], 16.0)
        for key, value in [("calls", 15), ("sizes", sizes[1:]), ("reallocations", -1),
                           ("requested_bytes", 642), ("peak_live_bytes", 24), ("peak_live_bytes", 700), ("samples", 1),
                           ("observed_us", 400_000), ("peak_elapsed_us", -1),
                           ("peak_elapsed_us", 2_000_006)]:
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                BENCH["check_allocations"](dict(result, server_allocations={**report, key: value}), 0)
        with self.assertRaises(RuntimeError):
            BENCH["check_allocations"](self.run_data, 0)
        with self.assertRaises(RuntimeError):
            BENCH["check_allocations"](dict(result, hot_drive={"seconds": 2.1}), 10)
        for amount in [639, 641]:
            invalid = copy.deepcopy(result)
            bad = invalid["server_allocations"]
            # The bins still add up and the net change is correct. The
            # exact 16-byte class cannot have this many requested bytes.
            for row in [bad, bad["sizes"][1]]:
                row.update(requested_bytes=amount, final_live_bytes=amount - 48)
            with self.assertRaisesRegex(RuntimeError, "outside allocation bucket"):
                BENCH["check_allocations"](invalid, 0)
        sizes[0]["live_at_peak_bytes"] = False
        with self.assertRaises(RuntimeError):
            BENCH["check_allocations"](result, 0)
        sizes[0]["live_at_peak_bytes"] = 0
        sizes[0]["zeroed"] = 1
        with self.assertRaises(RuntimeError):
            BENCH["check_allocations"](result, 0)

    def test_idle_allocation_window_can_have_no_calls(self):
        empty = dict(calls=0, zeroed=0, reallocations=0, requested_bytes=0, released_bytes=0,
                     initial_live_bytes=0, final_live_bytes=0, live_at_peak_bytes=0)
        sizes = [dict(empty, max_bytes=n) for power in range(4, 21)
                 for n in (2**power - 1, 2**power)] + [dict(empty, max_bytes=None)]
        idle = dict(empty, sizes=sizes, observed_us=1_000_000, samples=2,
                    peak_elapsed_us=0, peak_live_bytes=0)
        BENCH["check_allocation_window"](idle, 1)
        with self.assertRaises(RuntimeError):
            BENCH["check_allocation_window"](idle, 2)
        with self.assertRaises(RuntimeError):
            BENCH["check_allocations"]({"server_allocations": idle, "seconds": 1, "operations": 1}, 0)

    def test_idle_cache_timeout_follows_the_cache_in_comparisons(self):
        argv = ["benchmark", "--client", "client", "--binary", "new", "--baseline", "old",
                "--clients", "2", "--cycles", "5", "--block-cache", "786432", "12",
                "--block-cache-idle-seconds", "2"]
        configs = {}
        def run(args):
            http = BENCH["config"](args)["http"]
            configs[(str(args.binary), bool(args.block_cache))] = http.get("block_cache_idle_seconds")
            return self.run_data
        with patch.object(sys, "argv", argv), patch.object(sys, "stdout", io.StringIO()), \
                patch.dict(BENCH["compare"].__globals__, measure=run):
            BENCH["main"]()
        self.assertEqual(configs, {("old", False): None, ("new", False): None, ("new", True): 2})

    def test_idle_arguments_require_a_cache_or_the_profiler(self):
        argv = ["benchmark", "--client", "client", "--binary", "new", "--clients", "2"]
        for extra in (["--block-cache-idle-seconds", "1"],
                      ["--block-cache", "12", "1", "--block-cache-idle-seconds", "0"],
                      ["--profile-idle-seconds", "1"], ["--profile-allocations", "--profile-idle-seconds", "0"]):
            with self.subTest(extra=extra), patch.object(sys, "argv", argv + extra), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit):
                BENCH["main"]()

    def test_each_drive_has_a_private_token_file(self):
        options = SimpleNamespace(clients=2, chunk_size=65536, read_chunk_bytes=None, token_files=True,
                                  require_distinct_tokens=True,
                                  crash=False, hot_writers=0, snapshot=False, wal=True, workers=2,
                                  block_cache=None)
        env = {"LOAD_TOKEN_0": "first-secret", "LOAD_TOKEN_1": "second-secret"}
        with TemporaryDirectory() as root:
            path = Path(root) / "config.json"
            BENCH["write_config"](options, path, env)
            spec = path.read_text()
            http = json.loads(spec)["http"]
            self.assertTrue(http["require_distinct_tokens"])
            drives = http["drives"]
            self.assertEqual(len(drives), len(env))
            for i, drive in enumerate(drives):
                secret = env[f"LOAD_TOKEN_{i}"]
                self.assertNotIn(secret, spec)
                self.assertEqual(drive["token"], {"file": f"d{i}.token"})
                token_file = path.parent / drive["token"]["file"]
                self.assertEqual(token_file.read_text().strip(), secret)
                if os.name == "posix":
                    self.assertFalse(token_file.stat().st_mode & 0o077)

    def test_all_pairs_requires_every_direction_and_method(self):
        verify = BENCH["check_denials"]
        verify(1000, {"cross_drive_denials": 2_997_000}, True)
        for subset in ({}, {"cross_drive_denials": 3000},
                       {"cross_drive_denials": 2_996_999}):
            with self.subTest(subset=subset), self.assertRaisesRegex(RuntimeError, "isolation"):
                verify(1000, subset, True)
        args = ["benchmark", "--client", "client", "--binary", "new",
                "--clients", "1", "--all-pairs"]
        with patch.object(sys, "argv", args), patch.object(sys, "stderr", io.StringIO()), \
                self.assertRaises(SystemExit) as exc:
            BENCH["main"]()
        self.assertEqual(exc.exception.code, 2)

    def test_regular_runs_require_all_neighbour_checks_too(self):
        verify = BENCH["check_denials"]
        verify(1, {"cross_drive_denials": 0}, False)
        verify(1000, {"cross_drive_denials": 3000}, False)
        for subset in ({}, {"cross_drive_denials": 2999}, {"cross_drive_denials": 3000.0}):
            with self.subTest(subset=subset), self.assertRaisesRegex(RuntimeError, "isolation"):
                verify(1000, subset, False)

    def test_listener_errors_survive_chunk_boundaries_and_long_logs(self):
        scan = BENCH["listener_events"]
        accept = " " * 65516 + '{"event":"http_accept_failed"}'
        limit = '{"event":"http_connection_limit"}'
        ending = "." * 70000
        for events in ([], ["http_accept_failed"], ["http_connection_limit"],
                       ["http_accept_failed", "http_connection_limit"]):
            record = (accept if "http_accept_failed" in events else "")
            record += limit if "http_connection_limit" in events else ""
            log = io.StringIO(record + ending + record + ending)
            self.assertEqual(scan(log), (events, ending[-4000:]))

    def test_incomplete_work_is_rejected(self):
        verify = BENCH["verify_result"]
        verify(self.options, self.run_data, {"reopened": 2})
        self.assertEqual(self.run_data["active_window"]["median_client_ops"], 4.5)
        with self.assertRaises(RuntimeError):
            verify(self.options, self.run_data, {"reopened": 1})
        for key, value in (
            ("operations", 29), ("iops", 19), ("client_elapsed_us", [2_000_000]),
            ("delete", {"count": 9}),
            ("get", {**self.run_data["get"], "p99_us": 2_100_000}),
            ("client_completion", {**self.run_data["client_completion"], "max_us": 2_100_000}),
            ("active_window", {**self.run_data["active_window"], "client_ops": [4, 4]}),
            ("active_window", {"seconds": 1, "operations": 15, "iops": 15,
                               "put": 5, "get": 5, "delete": 5, "client_ops": [15, 0]}),
        ):
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                verify(self.options, {**copy.deepcopy(self.run_data), key: value}, {"reopened": 2})

    def test_read_heavy_counts_and_cutoff(self):
        verify = BENCH["verify_result"]
        self.options.reads_per_cycle = 6
        with self.assertRaises(RuntimeError):
            verify(self.options, self.run_data, {"reopened": 2})
        self.run_data.update(operations=80, iops=40)
        self.run_data["all"]["count"] = 80
        self.run_data["get"]["count"] = 60
        window = self.run_data["active_window"]
        window.update(operations=40, iops=40, put=5, get=30, delete=5, client_ops=[16, 24])
        verify(self.options, self.run_data, {"reopened": 2})
        window.update(put=11, get=24)
        with self.assertRaisesRegex(RuntimeError, "window"):
            verify(self.options, self.run_data, {"reopened": 2})

    def test_extra_reads_require_distinct_files(self):
        for reads, files in ((0, 8), (2, 1), (3, 4), (7, 8)):
            args = ["benchmark", "--client", "client", "--binary", "new",
                    "--reads-per-cycle", str(reads), "--files", str(files)]
            with self.subTest(reads=reads, files=files), patch.object(sys, "argv", args), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_speedup_checks_each_pair_and_the_selected_profile(self):
        main = BENCH["main"]
        args = ["benchmark", "--client", "client", "--binary", "new", "--baseline", "old",
                "--active-seconds", "1", "--trials", "3", "--require-speedup", "5"]

        def measure(options):
            rate = 1 if options.binary.name == "old" else 6
            # One miss still lets the median pass.
            window_rate = 4 if options.binary.name == "new" and not options.wal and trial.pop() else rate
            return {"iops": rate, "active_window": {"iops": window_rate}, "all": {"p99_us": 1}}

        for wal in (False, True):
            trial = [False, True, False]
            output = io.StringIO()
            with patch.dict(main.__globals__, measure=measure), patch.object(sys, "stdout", output), \
                    patch.object(sys, "stderr", io.StringIO()), \
                    patch.object(sys, "argv", args + (["--wal"] if wal else [])):
                if wal:
                    main()
                else:
                    with self.assertRaisesRegex(SystemExit, "active window"):
                        main()
            summary = json.loads(output.getvalue())["summary"]
            self.assertEqual(summary["after"]["active_window"]["iops_ratio"], 6)
            self.assertEqual(summary["after"]["active_window"]["minimum_pair_ratio"], 4)
            self.assertEqual(summary["after"]["active_window"]["pairs_meeting_target"], 2)
            self.assertEqual(summary["after"]["pairs_meeting_target"], 3)
            if wal:
                self.assertEqual(summary["wal"]["minimum_pair_ratio"], 6)

    def test_zero_baseline_is_not_a_speedup(self):
        rates = BENCH["rate_summary"]([{"iops": 1}], [{"iops": 0}], 15)
        self.assertIsNone(rates["minimum_pair_ratio"])
        self.assertEqual(rates["paired_at_least_5x"], 0)
        self.assertEqual(rates["pairs_meeting_target"], 0)

    def test_run_interval_only_waits_for_the_unused_time_between_profiles(self):
        main = BENCH["main"]
        args = ["benchmark", "--client", "client", "--binary", "new", "--baseline", "old",
                "--trials", "2", "--min-run-interval", "21"]
        starts = []
        durations = iter([10, 27, 18, 12])
        now = 0

        def advance(seconds):
            nonlocal now
            now += seconds

        def measure(options):
            starts.append((options.binary.name, now))
            advance(next(durations))
            return {"iops": 100, "all": {"p99_us": 5}}

        clock = SimpleNamespace(monotonic=lambda: now, sleep=advance)
        with patch.dict(main.__globals__, measure=measure, time=clock), \
                patch.object(sys, "argv", args), patch.object(sys, "stdout", io.StringIO()), \
                patch.object(sys, "stderr", io.StringIO()):
            main()
        self.assertEqual(starts, [("old", 0), ("new", 21), ("new", 48), ("old", 69)])
        self.assertEqual(now, 81)

    def test_run_interval_rejects_negative_and_nonfinite_seconds(self):
        for seconds in ("-1", "inf", "nan"):
            args = ["benchmark", "--client", "client", "--binary", "new",
                    "--min-run-interval", seconds]
            with self.subTest(seconds=seconds), patch.object(sys, "argv", args), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_speedup_target_counts_pairs_separately_from_the_ratio_of_medians(self):
        rates = BENCH["rate_summary"](
            [{"iops": n} for n in (50, 30, 10)],
            [{"iops": n} for n in (4, 2, 1)], 15,
        )
        self.assertEqual(rates["speedup_target"], 15)
        self.assertEqual(rates["iops_ratio"], 15)
        self.assertEqual(rates["minimum_pair_ratio"], 10)
        self.assertEqual(rates["paired_at_least_5x"], 3)
        self.assertEqual(rates["pairs_meeting_target"], 1)

    def test_run_log_preserves_completed_profiles_if_a_later_run_fails(self):
        main = BENCH["main"]
        with TemporaryDirectory() as folder:
            log = Path(folder) / "trials.jsonl"
            args = ["benchmark", "--client", "client", "--binary", "new", "--baseline", "old",
                    "--trials", "2", "--run-log", str(log)]
            first = {"iops": 12, "all": {"p99_us": 30}}
            expected = {"trial": 1, "profile": "before", **first}

            def measure(options):
                if options.binary.name == "old":
                    return first
                self.assertEqual(json.loads(log.read_text()), expected)
                raise RuntimeError("later trial failed")

            with patch.dict(main.__globals__, measure=measure), patch.object(sys, "argv", args), \
                    patch.object(sys, "stderr", io.StringIO()), patch.object(sys, "stdout", io.StringIO()) as output:
                with self.assertRaisesRegex(RuntimeError, "later trial failed"):
                    main()
                self.assertEqual(output.getvalue(), "")
                with self.assertRaises(SystemExit) as exc:
                    main()
                self.assertEqual(exc.exception.code, 2)
            self.assertEqual([json.loads(line) for line in log.read_text().splitlines()], [expected])

    def test_single_run_log_matches_stdout(self):
        main = BENCH["main"]
        with TemporaryDirectory() as folder:
            log = Path(folder) / "trial.jsonl"
            args = ["benchmark", "--client", "client", "--binary", "new", "--run-log", str(log)]
            with patch.dict(main.__globals__, measure=lambda _: {"verified": True}), \
                    patch.object(sys, "argv", args), patch.object(sys, "stdout", io.StringIO()) as output:
                main()
            self.assertEqual(json.loads(log.read_text()), {"verified": True})
            self.assertEqual(log.read_text(), output.getvalue())

    def test_cache_comparison_keeps_both_updated_journal_modes_the_same(self):
        main = BENCH["main"]
        args = ["benchmark", "--client", "client", "--binary", "new", "--baseline", "old",
                "--trials", "6", "--clients", "2", "--block-cache", "1048576", "16",
                "--require-speedup", "5", "--require-distinct-tokens", "--require-distinct-sqlite-files",
                "--sqlite-open-parallelism", "2"]
        limits = {"max_bytes": 1048576, "max_entries": 16}

        def measure(options):
            spec = BENCH["config"](options)["http"]
            self.assertEqual("require_distinct_tokens" in spec, options.binary.name == "new")
            self.assertEqual("require_distinct_sqlite_files" in spec, options.binary.name == "new")
            self.assertEqual(spec.get("sqlite_open_parallelism"), 2 if options.binary.name == "new" else None)
            for drive in spec["drives"]:
                self.assertEqual(drive["driver"]["storage"].get("block_cache"), options.block_cache)
            return dict(iops=6 if options.block_cache else 1, all={"p99_us": 5},
                        binary=options.binary.name, cache=options.block_cache,
                        existing=options.existing_wal, wal=spec.get("sqlite_wal", False))

        for flags in ([], ["--wal"], ["--existing-wal"]):
            output = io.StringIO()
            with self.subTest(flags=flags), patch.dict(main.__globals__, measure=measure), \
                    patch.object(sys, "stdout", output), patch.object(sys, "stderr", io.StringIO()), \
                    patch.object(sys, "argv", args + flags):
                main()
            runs = json.loads(output.getvalue())["runs"]
            self.assertEqual(len(runs), 18)
            orders = [tuple(r["profile"] for r in runs if r["trial"] == i) for i in range(1, 7)]
            names = ("before", "wal" if flags else "after", "cache")
            self.assertEqual(set(orders), set(itertools.permutations(names)))
            for r in runs:
                updated = r["profile"] != "before"
                self.assertEqual(r["binary"], "new" if updated else "old")
                self.assertEqual(r["cache"], limits if r["profile"] == "cache" else None)
                self.assertEqual(r["wal"], updated and "--wal" in flags)
                self.assertEqual(r["existing"], "--existing-wal" in flags)

    @unittest.skipUnless(os.name == "posix", "local journals require Unix")
    def test_independent_pair_reader_handles_rollover_and_rejects_damage(self):
        identity = bytes(range(16))

        def frame(seq):
            index = seq % 8
            unused = seq >= 2**63
            auth = {"revision": 0 if unused else seq, "fence": 0 if unused else 1,
                    "holder": None if unused else ["writer", 99999]}
            record = {"Base": None} if unused or index % 4 == 0 else {"Publish": [{}, []]}
            body = json.dumps([auth, record]).encode()
            header = (b"MRPAIR01" + identity + seq.to_bytes(8, "little")
                      + len(body).to_bytes(4, "little") + (len(body) ^ 0xffffffff).to_bytes(4, "little"))
            payload = (header + body).ljust(4096 - 32, b"\0")
            return (payload + hashlib.sha256(payload).digest()).ljust(16384 if index % 4 == 0 else 4096, b"\0")

        def read(data):
            return BENCH["paired_authority"](io.BytesIO(data), identity)

        frames = [frame(2**63 + i) for i in range(8)]
        for seq in range(20):
            frames[seq % 8] = frame(seq)
            if seq:
                self.assertEqual(read(b"".join(frames))["revision"], seq)
        pair = b"".join(frames)
        for bad in (pair[1:], pair + b"\0", frame(0) + pair[16384:],
                    pair[28672:] + pair[:28672], pair[:64] + b"!" + pair[65:],
                    pair[:24640] + b"!" + pair[24641:]):
            with self.assertRaises(RuntimeError):
                read(bad)

    def test_journal_size_counts_actual_format_after_partial_fallback(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for i, magic in enumerate((b"MRMETA01", b"MRPAIR01", b"MRMETA01")):
                volume = root / f"volume-{i}"
                volume.mkdir()
                (volume / "blocks.pack").write_bytes(bytes(4096 * (i + 1)))
                (volume / "metadata.log").write_bytes(magic.ljust(57344, b"\0"))
            self.assertEqual(BENCH["journal_sizes"](root, 3), {
                "paired_drives": 1, "metadata_log_bytes": 57344 * 3,
                "block_file_bytes": 4096 * 6, "largest_pack_bytes": 4096 * 3,
            })
            (root / "volume-1" / "metadata.log").write_bytes(b"bad")
            with self.assertRaises(RuntimeError):
                BENCH["journal_sizes"](root, 3)

    def test_local_journal_pairs_use_the_original_defaults_and_the_same_mix(self):
        main = BENCH["main"]
        args = ["benchmark", "--client", "client", "--binary", "new", "--baseline", "old",
                "--local-journal", "--trials", "6", "--clients", "2", "--block-cache", "8192", "2",
                "--reuse-after-bytes", "262144", "--journal-max-bytes", "2097152", "--paired-checkpoints",
                "--read-chunk-bytes", "131072", "--size", "4096,131072", "--files", "8",
                "--require-distinct-tokens", "--active-seconds", "1", "--require-speedup", "25"]
        journal_rates = iter([26, 27, 24, 25, 26, 25])

        def measure(options):
            spec = BENCH["config"](options)["http"]
            self.assertEqual(options.sizes, [4096, 131072])
            self.assertEqual(options.files, 8)
            updated = options.binary.name == "new"
            self.assertEqual("require_distinct_tokens" in spec, updated)
            self.assertEqual("read_chunk_bytes" in spec, updated)
            self.assertEqual("sqlite_wal" in spec, updated and not options.local_journal)
            for i, drive in enumerate(spec["drives"]):
                storage = drive["driver"]["storage"]
                self.assertEqual("block_cache" in storage, updated)
                if options.local_journal:
                    self.assertTrue(updated)
                    self.assertFalse({"metadata", "blocks"} & storage.keys())
                    self.assertEqual(storage["local_journal"], {"directory": f"./volume-{i}",
                                                               "paired_checkpoints": True,
                                                               "reuse_after_bytes": 262144,
                                                               "block_max_bytes": 2097152})
                else:
                    self.assertIsNone(options.reuse_after_bytes)
                    self.assertFalse(options.paired_checkpoints)
                    self.assertIsNone(options.journal_max_bytes)
                    self.assertNotIn("local_journal", storage)
                    self.assertEqual(storage["metadata"]["kind"], "sqlite")
                    self.assertEqual(storage["blocks"]["kind"], "sqlite")
            rate = 26 if options.local_journal else 1
            active = next(journal_rates) if options.local_journal else 1
            return dict(iops=rate, active_window={"iops": active}, all={"p99_us": 1})

        output = io.StringIO()
        with patch.dict(main.__globals__, measure=measure), patch.object(sys, "argv", args), \
                patch.object(sys, "stdout", output), patch.object(sys, "stderr", io.StringIO()), \
                self.assertRaisesRegex(SystemExit, "journal missed 25x in the active window"):
            main()
        report = json.loads(output.getvalue())
        orders = [tuple(r["profile"] for r in report["runs"] if r["trial"] == i) for i in range(1, 7)]
        self.assertEqual(set(orders), set(itertools.permutations(("before", "wal", "journal"))))
        rates = report["summary"]["journal"]
        self.assertEqual(rates["pairs_meeting_target"], 6)
        self.assertEqual(rates["active_window"]["pairs_meeting_target"], 5)

    def test_journal_rejects_incompatible_options(self):
        args = ["benchmark", "--client", "client", "--binary", "new", "--local-journal"]
        for tail in [["--wal"], ["--snapshot"], ["--existing-wal"], ["--workers", "2"],
                     ["--sqlite-open-parallelism", "1"], ["--check-compact-copy", "tool"],
                     ["--chunk-size", "16777217"], ["--reuse-after-bytes", "4095"],
                     ["--journal-max-bytes", "8191"], ["--journal-max-bytes", str(2**64)]]:
            with self.subTest(tail=tail), patch.object(sys, "argv", args + tail), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_journal_limits_require_journal_storage(self):
        args = ["benchmark", "--client", "client", "--binary", "new", "--wal"]
        with patch.object(sys, "argv", args + ["--paired-checkpoints"]), \
                patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
            BENCH["main"]()
        self.assertEqual(exc.exception.code, 2)
        for option in ("--reuse-after-bytes", "--journal-max-bytes"):
            with self.subTest(option=option), patch.object(sys, "argv", args + [option, "131072"]), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_journal_copy_requires_one_clean_split_store(self):
        args = ["benchmark", "--client", "client", "--binary", "new", "--check-journal-copy", "tool"]
        for tail in [["--snapshot"], ["--baseline", "old"], ["--crash"], ["--crash-burst"],
                     ["--check-compact-copy", "other"], ["--chunk-size", "16777217"]]:
            with self.subTest(tail=tail), patch.object(sys, "argv", args + tail), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_journal_audit_checks_private_identity_checksum_and_fence(self):
        audit = BENCH["check_journals"]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            def write(i, volume, fence=2):
                path = root / f"volume-{i}"
                path.mkdir(exist_ok=True)
                header = b"MRPACK01" + bytes([volume]) * 16
                (path / "blocks.pack").write_bytes(header + hashlib.sha256(header).digest() + bytes(4040))
                data = json.dumps([dict(revision=10, fence=fence, holder=None), "Lease"]).encode()
                page = b"MRMETA01" + header[8:] + bytes(8) + len(data).to_bytes(4, "little")
                page += (0xffffffff ^ len(data)).to_bytes(4, "little") + data
                page += bytes(4096 - 32 - len(page))
                (path / "metadata.log").write_bytes(page + hashlib.sha256(page).digest())

            write(0, 1)
            write(1, 2)
            self.assertEqual(audit(root, 2)["drives"], 2)
            original = BENCH["fingerprint_sources"](root, True)
            write(0, 1, 3)
            write(1, 2, 3)
            self.assertEqual(audit(root, 2, expected_fence=3)["drives"], 2)
            self.assertNotEqual(original, BENCH["fingerprint_sources"](root, True))
            with self.assertRaises(RuntimeError):
                audit(root, 2)
            write(0, 1)
            for identity, fence in [(1, 2), (2, 1)]:
                write(1, identity, fence)
                with self.assertRaises(RuntimeError):
                    audit(root, 2)
            write(1, 2)
            path = root / "volume-1" / "metadata.log"
            data = bytearray(path.read_bytes())
            data[42] ^= 1
            path.write_bytes(data)
            with self.assertRaisesRegex(RuntimeError, "checksum"):
                audit(root, 2)

    def test_parallel_sqlite_opens_require_bounded_independent_stores(self):
        args = ["benchmark", "--client", "client", "--binary", "new", "--sqlite-open-parallelism"]
        for tail in [["0"], ["33", "--require-distinct-sqlite-files"], ["2"],
                     ["3", "--require-distinct-sqlite-files", "--workers", "2"]]:
            with self.subTest(tail=tail), patch.object(sys, "argv", args + tail), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_runtime_and_read_size_overrides_only_affect_the_updated_server(self):
        main = BENCH["main"]
        args = ["benchmark", "--client", "client", "--binary", "new",
                "--baseline", "old", "--wal", "--token-files", "--clients", "1",
                "--runtime-workers", "4", "--read-chunk-bytes", "131072", "--chunk-size", "65536"]

        def measure(options):
            http = BENCH["config"](options)["http"]
            self.assertEqual(http["drives"][0]["driver"]["storage"]["chunk_size_bytes"], 65536)
            client = {"LOAD_TOKEN_0": "secret", "TOKIO_WORKER_THREADS": "9"}
            env = BENCH["server_environment"](options, client)
            if options.binary.name == "new":
                self.assertEqual(http["read_chunk_bytes"], 131072)
                self.assertEqual(env["TOKIO_WORKER_THREADS"], "4")
                self.assertNotIn("LOAD_TOKEN_0", env)
                options.token_files = False
                env = BENCH["server_environment"](options, client)
                self.assertEqual(env["TOKIO_WORKER_THREADS"], "4")
                self.assertEqual(env["LOAD_TOKEN_0"], "secret")
            else:
                self.assertNotIn("read_chunk_bytes", http)
                self.assertIsNone(env)
            self.assertEqual(client["TOKIO_WORKER_THREADS"], "9")
            return dict(iops=5, all={"p99_us": 1})

        with patch.dict(main.__globals__, measure=measure), patch.dict(os.environ, {}, clear=True), \
                patch.object(sys, "argv", args), patch.object(sys, "stdout", io.StringIO()), \
                patch.object(sys, "stderr", io.StringIO()):
            main()

    def test_hot_page_size_applies_only_to_the_busy_drive_in_the_selected_profiles(self):
        main = BENCH["main"]
        args = ["benchmark", "--binary", "new", "--client", "client", "--baseline", "old",
                "--clients", "3", "--hot-writers", "2", "--wal", "--hot-block-page-bytes",
                "16384", "--require-speedup", "15"]

        def measure(options):
            http = BENCH["config"](options)["http"]
            drives = http["drives"]
            for drive in drives[1:]:
                self.assertNotIn("sqlite_block_page_bytes", drive)
            page = drives[0].get("sqlite_block_page_bytes")
            self.assertEqual(page, options.hot_block_page_bytes)
            if page:
                self.assertTrue(http["sqlite_wal"])
                self.assertEqual(options.binary.name, "new")
            return dict(iops=16 if page else 2 if options.wal else 1, page=page, all={"p99_us": 5})

        for flags, profiles in (([], ["before", "wal", "pages"]),
                                (["--block-cache", "1048576", "16"], ["before", "wal", "cache"])):
            with patch.dict(main.__globals__, measure=measure), patch.object(sys, "argv", args + flags), \
                    patch.object(sys, "stdout", io.StringIO()) as output, patch.object(sys, "stderr", io.StringIO()):
                main()
            rows = json.loads(output.getvalue())["runs"]
            self.assertEqual([r["profile"] for r in rows], profiles)
            self.assertEqual([r["page"] for r in rows], [None, 16384 if flags else None, 16384])

    def test_hot_page_size_requires_a_busy_wal_split_store(self):
        args = ["benchmark", "--binary", "new", "--client", "client", "--hot-block-page-bytes"]
        for flags in (["4096", "--wal"], ["4096", "--hot-writers", "1"],
                      ["16384", "--wal", "--hot-writers", "1", "--snapshot"],
                      ["8193", "--wal", "--hot-writers", "1"]):
            with self.subTest(flags=flags), patch.object(sys, "argv", args + flags), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_hot_page_size_is_verified_on_disk(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            db = sqlite3.connect(root / "blocks-0.db")
            try:
                db.executescript("PRAGMA page_size=16384; CREATE TABLE blocks(id INTEGER)")
                with self.assertRaises(RuntimeError):
                    BENCH["check_hot_layout"](root, 16384)
                db.execute("PRAGMA journal_mode=WAL").fetchone()
            finally:
                db.close()
            with self.assertRaises(RuntimeError):
                BENCH["check_hot_layout"](root, 8192)
            result = BENCH["check_hot_layout"](root, 16384)
            self.assertEqual(result["block_page_bytes"], 16384)
            self.assertEqual(result["block_file_bytes"], (root / "blocks-0.db").stat().st_size)

    def test_server_overrides_must_be_positive(self):
        for flag in ("--runtime-workers", "--read-chunk-bytes"):
            args = ["benchmark", "--client", "client", "--binary", "new", flag, "0"]
            with self.subTest(flag=flag), patch.object(sys, "argv", args), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_cache_requires_positive_limits_and_a_split_store(self):
        args = ["benchmark", "--client", "client", "--binary", "new", "--block-cache"]
        for flags in (["0", "1"], ["10", "-1"], ["10", "1", "--snapshot"]):
            with self.subTest(flags=flags), patch.object(sys, "argv", args + flags), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_copy_check_requires_cold_split_stores(self):
        args = ["benchmark", "--client", "client", "--binary", "new",
                "--check-compact-copy", "copy"]
        for flag in ("--crash", "--crash-burst", "--snapshot"):
            with self.subTest(flag=flag), patch.object(sys, "argv", args + [flag]), \
                    patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit) as exc:
                BENCH["main"]()
            self.assertEqual(exc.exception.code, 2)

    def test_copy_check_rejects_a_modified_source(self):
        check = BENCH["verify_compact_copy"]
        args = SimpleNamespace(clients=1, check_compact_copy="copy", hot_writers=0, timeout=1)
        with TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "http.json"
            spec = {"metadata": {"path": "meta.db"}, "blocks": {"path": "blocks.db"}}
            drive = {"id": "d0", "driver": {"storage": spec}}
            path.write_text(json.dumps({"http": {"drives": [drive]}}))
            source = root / "blocks.db"
            source.write_bytes(b"old")

            def copy(command, timeout):
                target = command[-1] / "drive"
                target.mkdir(parents=True)
                (target / "blocks.db").write_bytes(b"old")
                return b'{"blocks":1,"payload_bytes":3,"source_bytes":3,"copy_bytes":3}'

            def reopen(options, config, env, verify):
                storage = json.loads(config.read_bytes())["http"]["drives"][0]["driver"]["storage"]
                for key, name in [("blocks", "blocks.db"), ("metadata", "meta.db")]:
                    self.assertEqual(storage[key]["path"], f"./copy-d0/drive/{name}")
                self.assertTrue(verify)
                source.write_bytes(b"new")
                return dict(reopened=1, writers_verified=0)

            with patch.dict(check.__globals__, run=reopen), \
                    patch.object(check.__globals__["subprocess"], "check_output", copy), \
                    self.assertRaisesRegex(RuntimeError, "original databases changed"):
                check(args, path, {})


if __name__ == "__main__":
    unittest.main()
