"""Exercise evidence filtering and failure checks without a mount."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from qualify import CASES, check, record, validate


class QualificationTest(unittest.TestCase):
    builds = {"mac": "client", "linux": "guest"}

    def setUp(self):
        self.row = record("mac-linux-crash", [
            dict(run="/private/test", gate="cross_host", binary_sha256="client",
                 linux_binary_sha256="guest", crash=True),
            dict(host="linux", verified=[1], committed=3, crash="gateway and client",
                 guest=dict(root="/private/mount"), storage="/private/tmpfs"),
            dict(takeover_seconds=30),
            dict(result="pass", main=[1, 3, 4], clone=[1, 2], cold_reopen=True, crash=True),
        ])

    def test_reject_mixed_hosts_or_wrong_gate(self):
        validate(self.row, self.builds)
        self.assertNotIn("/private/", json.dumps(self.row))
        for change in (dict(binary_sha256="other"), dict(linux_binary_sha256="other"),
                       dict(gate="faults"), dict(crash=False)):
            row = copy.deepcopy(self.row)
            row["settings"].update(change)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                validate(row, self.builds)

    def test_reject_incomplete_duplicates_and_missing_receipts(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "results.jsonl"
            log.write_text(json.dumps(self.row) + "\n")
            with self.assertRaisesRegex(RuntimeError, "missing cases"):
                check([log], self.builds)
            with self.assertRaisesRegex(RuntimeError, "duplicate case"):
                check([log, log], self.builds)
        with self.assertRaisesRegex(RuntimeError, "incomplete or failed"):
            record("mac-linux-crash", [dict(run="x")])
        row = record("linux-delayed-read-close", [
            dict(run="x", gate="read_close", binary_sha256="guest", catalog_delay_ms=2),
            dict(fsyncs=64, worker_requests=65),
            dict(count=128, opens=128, implicit_syncs=0),
            dict(fsync=65, fdatasync=1, writable_syncs=1),
            dict(result="pass", cold_reopen=True),
        ])
        validate(row, self.builds)
        for count in (63, 192):
            row["records"][0]["worker_requests"] = count
            with self.assertRaisesRegex(RuntimeError, "worker traffic"):
                validate(row, self.builds)

    def test_reject_unproven_directory_failover(self):
        row = record("directory-restart", [
            dict(run="x", gate="directory", binary_sha256="guest", redis="7.0.15"),
            dict(initial_hints=24, initial_lookups=8, initial_peer_hits=8),
            dict(outage_fetches=8, published_during_outage=True),
            dict(refreshed_hints=24, recovered_lookups=8, recovered_peer_hits=8),
            dict(result="pass", cold_reopen=True, ledger=[1, 2]),
        ])
        validate(row, self.builds)
        for index, obs in enumerate(row["records"]):
            for key in obs:
                bad = copy.deepcopy(row)
                bad["records"][index][key] = 0
                with self.subTest(key=key), self.assertRaises(RuntimeError):
                    validate(bad, self.builds)

    def test_reject_unproven_admission_races(self):
        row = record("race-packed", [
            dict(run="x", gate="race", binary_sha256="guest", packed=True),
            *(dict(turn=i, winner="west", busy_clients=1, busy_gateways=1,
                   committed=i, crashed=i == 2) for i in range(1, 5)),
            dict(busy_pairs=22, takeover_seconds=30),
            dict(result="pass", cold_reopen=True, ledger=[1, 2, 3, 4]),
        ])
        validate(row, self.builds)
        for field in ("busy_clients", "busy_gateways", "busy_pairs"):
            invalid = copy.deepcopy(row)
            invalid["records"][-1 if field == "busy_pairs" else 0][field] = 0
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                validate(invalid, self.builds)

    def test_reject_missing_release_acknowledgements(self):
        row = record("sessions", [
            dict(run="x", gate="sessions", binary_sha256="guest"),
            dict(immediate_remounts=100, sigterm=50),
            dict(client_delay_ms=15, delayed_reads=4, delayed_writes=4,
                 handle_closes=8, session_releases=8),
            dict(loss="replies", lost_replies=3),
            dict(unconfirmed_release="denied", completed_releases=1),
            dict(busy_rejections=40), dict(disconnect_seconds=10),
            dict(result="pass", cold_reopen=True, committed=102),
        ])
        validate(row, self.builds)
        for key in ("handle_closes", "session_releases"):
            invalid = copy.deepcopy(row)
            invalid["records"][1][key] = 7
            with self.subTest(key=key), self.assertRaisesRegex(RuntimeError, "delayed release"):
                validate(invalid, self.builds)

        row["records"][3]["completed_releases"] = 2
        with self.assertRaisesRegex(RuntimeError, "ambiguous release"):
            validate(row, self.builds)

    def test_a_pass_line_cannot_replace_recovery_or_fault_observations(self):
        for records in ([], self.row["records"][:1], self.row["records"] * 2):
            with self.subTest(records=records), self.assertRaises(RuntimeError):
                validate({**self.row, "records": records}, self.builds)
        for change in (dict(cold_reopen=False), dict(main=[1, 4])):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                validate({**self.row, "outcome": self.row["outcome"] | change}, self.builds)
        row = record("partition-replies", [
            dict(run="x", gate="partition", binary_sha256="guest", loss="replies", packed=True),
            dict(takeover_seconds=30), dict(stale_commit="denied", driver_error="ESTALE"),
            dict(loss="replies", forwarded=100, lost_replies=20),
            dict(result="pass", cold_reopen=True, loss="replies"),
        ])
        validate(row, self.builds)
        row["records"][1]["driver_error"] = None
        with self.assertRaisesRegex(RuntimeError, "missing live error"):
            validate(row, self.builds)
        row["records"][2]["lost_replies"] = 0
        with self.assertRaisesRegex(RuntimeError, "interrupted traffic"):
            validate(row, self.builds)

    def test_reject_clean_images_or_incomplete_recovery_after_interruption(self):
        for wal in (True, False):
            case = "partial-checkpoint-wal" if wal else "hot-journal-delete"
            row = record(case, [
                dict(run="x", binary_sha256="guest", gate="interrupted", packed=wal,
                     journal="WAL" if wal else "DELETE", synchronous="FULL" if wal else "EXTRA",
                     publication="eager" if wal else "buffered"),
                dict(completed="handle_write" if wal else "handle_datasync",
                     occurrence=4 if wal else 3, acknowledged=False),
                dict(loss="replies", forwarded=120, lost_replies=19),
                dict(takeover_seconds=30),
                dict(original=44 if wal else 0, updated=4 if wal else 48,
                     sidecar_rows=48, sidecar_bytes=201608),
                dict(result="pass", cold_reopens=2, recovered_rows=48, marker=True,
                     version="committed" if wal else "original"),
            ])
            validate(row, self.builds)
            for changes in [dict(original=48, updated=0), dict(sidecar_rows=47),
                            dict(original=0, updated=48) if wal else dict(original=4, updated=44)]:
                bad = copy.deepcopy(row)
                bad["records"][-1].update(changes)
                with self.subTest(case=case, changes=changes), self.assertRaisesRegex(RuntimeError, "pre-recovery"):
                    validate(bad, self.builds)
            for index, key, value in [(0, "occurrence", 1), (0, "acknowledged", True), (1, "lost_replies", 0)]:
                bad = copy.deepcopy(row)
                bad["records"][index][key] = value
                with self.subTest(case=case, key=key), self.assertRaises(RuntimeError):
                    validate(bad, self.builds)
            row["outcome"]["version"] = "original" if wal else "committed"
            with self.assertRaisesRegex(RuntimeError, "wrong recovery"):
                validate(row, self.builds)

    def test_long_wal_cases_require_both_cache_budgets_and_all_recovery_checks(self):
        for case, pages in (("soak-wal", 24), ("soak-wal-512-pages", 512)):
            row = record(case, [
                dict(run="x", gate="soak", binary_sha256="guest", transactions=2048,
                     journal="WAL", synchronous="FULL", buffered=True, cache_pages=pages),
                *(dict(verified_through=n) for n in range(256, 2049, 256)),
                dict(commits=2048, rollbacks=89, committed_savepoints=186, checkpoints=128, unlinked=True),
                *(dict(host=host, branch="main", cache=[{}] if i == 0 else [],
                       workers=[dict(drained=True, activity=dict(blocks_read=10))])
                  for i, host in enumerate(("east", "west", "east"))),
                dict(result="pass", cold_reopens=2, final_count=2049),
            ])
            if pages == 512:
                row["settings"]["profile_commits"] = True
                trial = row["records"][8]
                trial["seconds"] = 10
                trial["commit_groups"] = {
                    key: dict(count=n, total_ms=n * 2, commit_ms=dict(p50=1, p95=2, p99=3))
                    for key, n in [("ordinary", 1781), ("savepoint", 186), ("after_rollback", 81)]}
                bad = copy.deepcopy(row)
                bad["records"][8]["commit_groups"]["after_rollback"]["count"] = 89
                with self.assertRaisesRegex(RuntimeError, "commit groups"):
                    validate(bad, self.builds)
            validate(row, self.builds)
            for wrong in (24 if pages == 512 else 512, 0):
                bad = copy.deepcopy(row)
                bad["settings"]["cache_pages"] = wrong
                with self.subTest(case=case, wrong=wrong), self.assertRaisesRegex(RuntimeError, "page cache"):
                    validate(bad, self.builds)
            for index in (0, 7, -1):
                bad = copy.deepcopy(row)
                del bad["records"][index]
                with self.subTest(case=case, index=index), self.assertRaises(RuntimeError):
                    validate(bad, self.builds)

    def test_audits_must_observe_contention_and_intermediate_results(self):
        mounts = [dict(host=host, branch="main", cache=[{}] if i == 0 else [],
                       workers=[dict(drained=True, activity=dict(blocks_read=10))])
                  for i, host in enumerate(("east", "west", "east"))]
        row = record("busy-reader", [
            dict(run="x", gate="busy", binary_sha256="guest", transport="fuse",
                 journal="DELETE", synchronous="EXTRA", buffered=True),
            dict(action="ROLLBACK", total=0, expired="SQLITE_BUSY", retries=3),
            dict(action="COMMIT", total=1, expired="SQLITE_BUSY", retries=2),
            *mounts, dict(result="pass", cold_reopens=2, events=["COMMIT"]),
        ])
        validate(row, self.builds)
        for index in (0, 1):
            for changes in (dict(retries=0), dict(expired="IOERR"), dict(total=1 - index)):
                bad = copy.deepcopy(row)
                bad["records"][index].update(changes)
                with self.subTest(index=index, changes=changes), self.assertRaisesRegex(RuntimeError, "blocked"):
                    validate(bad, self.builds)

        row = record("writers-wal", [
            dict(run="x", gate="concurrency", binary_sha256="guest", transport="fuse",
                 journal="WAL", synchronous="FULL", buffered=True, writers=4, count=16),
            dict(writers=[{}] * 4, reader=dict(total=64, busy=1, snapshots=5, intermediate=2)),
            *mounts, dict(result="pass", compacted=True, cold_reopens=2),
        ])
        validate(row, self.builds)
        for changes in (dict(intermediate=0), dict(intermediate=6), dict(total=63), dict(busy=-1)):
            bad = copy.deepcopy(row)
            bad["records"][0]["reader"].update(changes)
            with self.subTest(changes=changes), self.assertRaisesRegex(RuntimeError, "workload"):
                validate(bad, self.builds)

    def test_all_scripts_are_present(self):
        for spec in CASES.values():
            path = Path(__file__).with_name(spec.split()[0] + ".py")
            self.assertTrue(path.is_file(), path)
