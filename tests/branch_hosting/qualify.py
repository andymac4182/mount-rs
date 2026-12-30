#!/usr/bin/env python3
"""Run one or more mounted hosting gates or check a complete evidence set."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from run import HERE, binary_hash, require

# Use only these fixed entry points. A result file never supplies a command.
SQLITE = {
    "linux-sqlite-wal": "run --transport fuse --engine sqlite --buffered --bench --journal WAL --transactions 48 --packed",
    "linux-sqlite-delete-extra": "run --transport fuse --engine sqlite --deferred --bench --journal DELETE --synchronous EXTRA --transactions 48",
    "linux-sqlite-delete-eager-no-cache": "run --transport fuse --engine sqlite --bench --journal DELETE --transactions 16 --uncached",
    "linux-stale-writer": "faults --transport fuse --buffered --live --churn 1100",
    "partition-both": "partition --loss both",
    "partition-replies": "partition --loss replies --packed",
    "sessions": "sessions --count 100 --contenders 40",
    "race-packed": "race --packed",
    "race-sqlite": "race",
    "rotation": "credentials --transport fuse",
    "peer-outage": "peer_outage",
    "directory-restart": "directory",
    "disk-integrity": "cache_recovery --transport fuse",
    "restore": "restore --transport fuse",
    "coordinator-stall": "stall --packed",
    "journal-packed": "journal --packed",
    "journal-sqlite": "journal",
    "busy-reader": "busy --buffered",
    "writers-wal": "concurrency --transport fuse --journal WAL --buffered",
    "writers-delete": "concurrency --transport fuse --journal DELETE --packed",
    "soak-wal": "soak --journal WAL --transactions 2048 --buffered",
    "soak-wal-512-pages": "soak --journal WAL --transactions 2048 --buffered --cache-pages 512 --profile-commits",
    "soak-delete": "soak --journal DELETE --transactions 512 --buffered --packed",
    "snapshot-packed": "snapshot --packed",
    "snapshot-sqlite": "snapshot",
    "crash-wal-postcommit": "crash --journal WAL --when postcommit --buffered",
    "crash-wal-precommit": "crash --journal WAL --when precommit --deferred --packed",
    "crash-delete-precommit": "crash --journal DELETE --when precommit --buffered",
    "crash-delete-postcommit": "crash --journal DELETE --when postcommit --deferred",
    "crash-delete-extra-precommit": "crash --journal DELETE --when precommit --buffered --packed --synchronous EXTRA",
    "crash-delete-extra-postcommit": "crash --journal DELETE --when postcommit --buffered --packed --synchronous EXTRA",
    "lost-reply-wal": "lost_ack --journal WAL",
    "lost-reply-delete-extra": "lost_ack --journal DELETE --packed",
    "hot-journal-delete": "interrupted --journal DELETE",
    "partial-checkpoint-wal": "interrupted --journal WAL --packed",
    "linux-clean-read-close": "read_close --syncs 64",
    "linux-delayed-read-close": "read_close --syncs 64 --catalog-delay-ms 2",
}

ENGINES = {
    "linux-postgres": "run --transport fuse --engine postgres --buffered --bench --timeout 3600",
    "linux-mysql": "run --transport fuse --engine mysql --buffered --bench --timeout 3600",
    "linux-pglite": "run --transport fuse --engine pglite --buffered --bench --packed --timeout 3600",
}
MAC = {
    "mac-sqlite-delete": "run --transport nfs --engine sqlite --deferred --bench --journal DELETE --synchronous EXTRA --transactions 12",
    "mac-handoff": "faults --transport nfs --deferred --churn 1100",
    "mac-linux-handoff": "cross_host",
    "mac-linux-crash": "cross_host --crash",
}
CAPACITY = {
    "capacity-wal": "capacity --journal WAL --buffered",
    "capacity-delete": "capacity --journal DELETE --buffered",
}
SUITES = {"sqlite": SQLITE, "engines": ENGINES, "mac": MAC}
CASES = SQLITE | ENGINES | MAC | CAPACITY


def clean(obj):
    if isinstance(obj, dict):
        return {key: clean(value) for key, value in obj.items() if key not in ("run", "root", "storage")}
    if isinstance(obj, list):
        return [clean(value) for value in obj]
    return obj


def record(case, rows):
    require(len(rows) >= 2 and "run" in rows[0] and rows[-1].get("result") == "pass",
            f"{case} incomplete or failed")
    return clean(dict(case=case, settings=rows[0], records=[r for r in rows[1:-1] if "start" not in r],
                      outcome=rows[-1]))


def validate_evidence(row, script):
    """Reject a pass line without the observations that make the gate useful."""
    case, cfg, out = row["case"], row["settings"], row["outcome"]
    records = row["records"]

    def observation(key):
        found = [r for r in records if key in r]
        require(len(found) == 1, f"{case} expected one {key} record")
        return found[0]

    def outcome(**expected):
        require(all(out.get(k) == v for k, v in expected.items()), f"{case} wrong recovery outcome")

    require(records, f"{case} missing observations")
    if script in ("soak", "concurrency", "busy"):
        mounts = [r for r in records if "workers" in r]
        require([(r["host"], r["branch"]) for r in mounts] ==
                [("east", "main"), ("west", "main"), ("east", "main")],
                f"{case} incomplete handoff")
        require(all(len(m["workers"]) == 1 and m["workers"][0]["drained"] for m in mounts),
                f"{case} failed worker drain")
        require(all(not m["cache"] and m["workers"][0]["activity"]["blocks_read"] > 0
                    for m in mounts[1:]), f"{case} missing cold checks")
    if script in ("faults", "partition", "journal", "crash", "capacity", "lost_ack", "interrupted") or cfg.get("crash"):
        require(observation("takeover_seconds")["takeover_seconds"] >= 0, f"{case} missing takeover")
    if script in ("partition", "lost_ack", "interrupted"):
        link = observation("loss")
        loss = cfg.get("loss", "replies")
        require(link["loss"] == loss and link["forwarded"] > 0 and
                link["lost_requests" if loss == "both" else "lost_replies"] > 0,
                f"{case} missing interrupted traffic")
    if script == "partition" or cfg.get("live"):
        require(observation("stale_commit")["stale_commit"] == "denied", f"{case} stale writer")

    if script == "run":
        outcome(engine=cfg["engine"])
        mounts = [r for r in records if "workers" in r]
        require([(m["host"], m["branch"]) for m in mounts] ==
                [("east", "main"), ("west", "main"), ("east", "clone"),
                 ("west", "clone"), ("east", "main")], f"{case} incomplete handoff")
        for i, m in enumerate(mounts):
            require(len(m["workers"]) == 1 and m["workers"][0]["drained"], f"{case} did not drain")
            cached = cfg["cached"] and i < 3
            require(len(m["cache"]) == int(cached) and all(c["cache_errors"] == 0 for c in m["cache"]),
                    f"{case} failed cache checks")
            if cached and i == 1:
                require(m["cache"][0]["peer_hits"] > 0, f"{case} missing peer hits")
            if not cached and i > 0:
                require(m["workers"][0]["activity"]["blocks_read"] > 0, f"{case} missing cold reads")
    elif script == "read_close":
        read, explicit = observation("opens"), observation("fsync")
        require(read["opens"] == read["count"] == 128 and read["implicit_syncs"] == 0,
                f"{case} unexpected read close")
        require(explicit["fsync"] == 65 and explicit["fdatasync"] == explicit["writable_syncs"] == 1,
                f"{case} missing explicit barriers")
        outcome(cold_reopen=True)
    elif script == "faults":
        client = observation("second_client")
        require(client["second_client"] == "denied" and client["acknowledged"]
                and client["handle_churn"] == 1100, f"{case} missing exclusive session")
        outcome(stale_owner="denied", recovery="catalog restart")
    elif script == "partition":
        require(observation("stale_commit").get("driver_error"), f"{case} missing live error")
        outcome(cold_reopen=True, loss=cfg["loss"])
    elif script == "lost_ack":
        ack = observation("completed")
        barrier = "handle_datasync" if cfg["journal"] == "WAL" else "unlink"
        require(ack["completed"] == barrier and ack["occurrence"] == 1 and ack["acknowledged"] is False,
                f"{case} missing lost acknowledgment")
        outcome(cold_reopens=2, ledger=[[1, 5], [2, 2], [3, 11]])
    elif script == "interrupted":
        ack, image = observation("completed"), observation("sidecar_rows")
        wal = cfg["journal"] == "WAL"
        expected = ("handle_write", 4, "eager") if wal else ("handle_datasync", 3, "buffered")
        require((ack["completed"], ack["occurrence"], cfg["publication"]) == expected
                and ack["acknowledged"] is False, f"{case} missed interruption")
        require(image["sidecar_rows"] == image["original"] + image["updated"] == 48
                and image["sidecar_bytes"] >= 48 * 4096 and
                (0 < image["updated"] < 48 if wal else image["updated"] == 48),
                f"{case} missing pre-recovery evidence")
        outcome(cold_reopens=2, recovered_rows=48, marker=True, version="committed" if wal else "original")
    elif script == "crash":
        crash = observation("spill_bytes")
        committed = cfg["when"] == "postcommit"
        require(crash["crash"] == "all processes" and crash["spill_bytes"] > 0
                and crash["acknowledged"] is committed, f"{case} wrong crash boundary")
        outcome(cold_reopen=True, acknowledged=committed, journal=cfg["journal"],
                synchronous=cfg["synchronous"])
    elif script == "capacity":
        require(observation("commit")["commit"] == "denied", f"{case} expected full volume")
        outcome(native_integrity=True, rollback=True, resumed=True)
    elif script == "cross_host":
        guest = observation("committed")
        require(guest["host"] == "linux" and guest["verified"] == [1] and guest["committed"] == 3,
                f"{case} missing guest commit")
        if cfg["crash"]:
            require(guest["crash"] == "gateway and client", f"{case} guest was not killed")
        else:
            require(guest["cache"]["peer_hits"] > 0 and guest["cache"]["cache_errors"] == 0,
                    f"{case} missing guest peer hits")
        outcome(cold_reopen=True, main=[1, 3, 4], clone=[1, 2], crash=cfg["crash"])
    elif script == "soak":
        n = cfg["transactions"]
        options = CASES[case].split()
        budget = int(options[options.index("--cache-pages") + 1]) if "--cache-pages" in options else 24
        require(cfg["cache_pages"] == budget, f"{case} wrong page cache")
        trial = observation("commits")
        require(trial["commits"] == n and trial["unlinked"] and trial["rollbacks"] == n // 23
                and trial["committed_savepoints"] == n // 11, f"{case} missing page reuse")
        profile = "--profile-commits" in options
        require(cfg.get("profile_commits", False) == profile, f"{case} wrong commit profiling")
        if profile:
            groups = trial["commit_groups"]
            counts = dict(savepoint=n // 11, after_rollback=n // 23 - n // (11 * 23))
            counts["ordinary"] = n - sum(counts.values())
            require({name: values["count"] for name, values in groups.items()} == counts
                    and 0 < sum(values["total_ms"] for values in groups.values()) <= 1000 * trial["seconds"],
                    f"{case} missing or overlapping commit groups")
            for values in groups.values():
                ms = values["commit_ms"]
                require(0 <= ms["p50"] <= ms["p95"] <= ms["p99"] <= values["total_ms"],
                        f"{case} invalid commit times")
        require(trial["checkpoints"] == (n // 16 if cfg["journal"] == "WAL" else 0),
                f"{case} missing checkpoints")
        require([r["verified_through"] for r in records if "verified_through" in r] ==
                list(range(256, n + 1, 256)), f"{case} missing ledger checks")
        outcome(cold_reopens=2, final_count=n + 1)
    elif script == "busy":
        require(cfg["transport"] == "fuse" and cfg["journal"] == "DELETE" and cfg["synchronous"] == "EXTRA",
                f"{case} unexpected reader configuration")
        reads = [r for r in records if "action" in r]
        require([(r["action"], r["total"]) for r in reads] == [("ROLLBACK", 0), ("COMMIT", 1)]
                and all(r["expired"] == "SQLITE_BUSY" and r["retries"] > 0 for r in reads),
                f"{case} missing blocked snapshot")
        outcome(cold_reopens=2, events=["COMMIT"])
    elif script == "concurrency":
        trial = observation("reader")
        require(cfg["writers"] == len(trial["writers"]) == 4 and cfg["count"] == 16
                and trial["reader"]["total"] == 64 and trial["reader"]["busy"] >= 0
                and 0 < trial["reader"]["intermediate"] <= trial["reader"]["snapshots"],
                f"{case} incomplete workload")
        outcome(compacted=True, cold_reopens=2)
    elif script == "race":
        turns = [r for r in records if "turn" in r]
        require([r["turn"] for r in turns] == [1, 2, 3, 4] and all(
            r["winner"] in ("east", "west") and r["busy_gateways"] == r["busy_clients"] == 1
            and r["committed"] == r["turn"] and r["crashed"] == (r["turn"] == 2) for r in turns
        ), f"{case} missing exclusive winner")
        takeover = observation("busy_pairs")
        require(takeover["busy_pairs"] > 0 and takeover["takeover_seconds"] > 0,
                f"{case} admitted a successor before expiry")
        outcome(cold_reopen=True, ledger=[1, 2, 3, 4])
    elif script == "sessions":
        delayed = observation("client_delay_ms")
        require(delayed["client_delay_ms"] == 15 and
                delayed["delayed_reads"] == delayed["delayed_writes"] == 4 and
                delayed["handle_closes"] == delayed["session_releases"] == 8,
                f"{case} incomplete delayed release")
        lost, terminal = observation("lost_replies"), observation("unconfirmed_release")
        require(lost["loss"] == "replies" and lost["lost_replies"] > 0 and
                terminal["unconfirmed_release"] == "denied" and terminal["completed_releases"] == 1,
                f"{case} failed to handle an ambiguous release")
        immediate = observation("immediate_remounts")
        require(observation("busy_rejections")["busy_rejections"] == 40 and
                immediate["immediate_remounts"] == 100 and immediate["sigterm"] == 50 and
                observation("disconnect_seconds")["disconnect_seconds"] >= 0, f"{case} missing churn")
        outcome(cold_reopen=True, committed=102)
    elif script == "credentials":
        require(observation("idle_renewal")["idle_renewal"] == "pass" and
                observation("changed_subject")["changed_subject"] in ("denied", "disconnected"),
                f"{case} missing credential changes")
    elif script == "directory":
        initial = observation("initial_lookups")
        outage = observation("outage_fetches")
        recovery = observation("recovered_lookups")
        require(cfg["redis"] and initial["initial_hints"] >= 24 and initial["initial_lookups"] > 0
                and 0 < initial["initial_peer_hits"] <= 8, f"{case} missing directory reads")
        require(outage["outage_fetches"] == 8 and outage["published_during_outage"],
                f"{case} missing backing fallback")
        require(recovery["refreshed_hints"] >= 24 and recovery["recovered_lookups"] > 0
                and 0 < recovery["recovered_peer_hits"] <= 8, f"{case} missing directory recovery")
        outcome(cold_reopen=True, ledger=[1, 2])
    elif script == "peer_outage":
        outage = observation("stopped_reads")
        require(outage["stopped_reads"] == outage["cache"]["backing_fetches"] == 20 and
                outage["cache"]["peer_hits"] == 2 and outage["slow_reads"] <= 3,
                f"{case} missing cache fallback or recovery")
    elif script == "cache_recovery":
        damaged = [r for r in records if "damaged" in r]
        require(sorted(r["damaged"] for r in damaged) == ["local", "peer"] and
                all(r["integrity_failures"] == 1 and r["cache"]["backing_fetches"] > 0 for r in damaged),
                f"{case} missing corruption detection")
        outcome(peer_recovery=True, local_recovery=True, cold_reopen=True)
    elif script == "journal":
        pending = observation("pending_namespace")
        require(pending["pending_namespace"] and pending["pending_bytes"] > 0, f"{case} no pending data")
        outcome(wrong_journal="denied", recovered_bytes=49152, cold_reopen=True)
    elif script == "stall":
        paused = observation("blocked")
        require(paused["blocked"] and paused["resumed"] and paused["paused_seconds"] >= 7,
                f"{case} missing blocked commit")
        require(paused["stalled_reports"] >= 3 and paused["confirmed_after"] > paused["confirmed_before"],
                f"{case} missing live recovery counters")
        outcome(cold_reopen=True)
    elif script == "restore":
        outcome(checkpoint="packed", main=[1, 5], clone=[1, 2, 6], excluded=[3, 4],
                stale_repository="denied", cold_reopen=True)
    elif script == "snapshot":
        reader = observation("pinned_frames")
        require(reader["pinned_frames"] > 0 and reader["upgrade"] == "SQLITE_BUSY_SNAPSHOT"
                and reader["checkpoint"] == "drained", f"{case} missing pinned WAL")
        outcome(cold_reopens=2, source=[1, 2, 3], backup=[1, 4])
    else:
        raise RuntimeError(f"{case} lacks an evidence check")


def validate(row, builds):
    case, settings = row["case"], row["settings"]
    require(case in CASES and row["outcome"]["result"] == "pass", f"unknown or failed case {case}")
    script, *options = CASES[case].split()
    require(settings["gate"] == script, f"{case} reported a different gate")
    for key in ("engine", "journal", "when", "loss", "synchronous", "transactions", "catalog_delay_ms",
                "transport", "churn"):
        flag = "--" + key.replace("_", "-")
        if flag in options:
            require(str(settings[key]) == options[options.index(flag) + 1], f"{case} wrong {key}")
    for key in ("packed", "buffered", "live", "crash", "bench"):
        require(settings.get(key, False) == (("--" + key) in options), f"{case} wrong {key}")
    if script in ("run", "crash", "faults"):
        require(settings["deferred"] == ("--deferred" in options or "--buffered" in options),
                f"{case} wrong publication mode")
    if script in ("concurrency", "soak", "lost_ack", "interrupted", "crash", "run") and "journal" in settings:
        extra = "--synchronous" in options or (script in ("concurrency", "soak", "lost_ack", "interrupted")
                                               and settings["journal"] == "DELETE")
        require(settings["synchronous"] == ("EXTRA" if extra else "FULL"), f"{case} wrong sync mode")
    if script == "read_close":
        require(settings["catalog_delay_ms"] == (2 if "--catalog-delay-ms" in options else 0)
                and not settings.get("expect_read_flush"), f"{case} wrong read workload")
    if script == "run":
        require(settings["cached"] == ("--uncached" not in options), f"{case} wrong cache mode")
    host = "mac" if case in MAC else "linux"
    require(settings["binary_sha256"] == builds[host], f"{case} used a different {host} binary")
    if case.startswith("mac-linux-"):
        require(settings["linux_binary_sha256"] == builds["linux"], f"{case} used another guest")
    records = row["records"]
    require(all(r.get("result", "pass") == "pass" for r in records), f"{case} failed")
    validate_evidence(row, script)
    if script == "read_close":
        samples = [r for r in records if "fsyncs" in r]
        require(len(samples) == 1 and samples[0]["fsyncs"] == 64, f"{case} missing syncs")
        # Leave budget for renewals, even on slower hosts. Three worker
        # round trips per clean sync is a regression on the measured link.
        require(64 <= samples[0]["worker_requests"] < 96, f"{case} unexpected worker traffic")
    if script == "run":
        workloads = [r["workload"] for r in records if "workload" in r]
        phases = ["seed", "bench", "mutate", "verify", "verify-mutated", "verify"]
        if settings["engine"] == "sqlite":
            phases = phases[:3] + [p for phase in phases[3:] for p in (phase, "verify-bench")]
        require([w["phase"] for w in workloads] == phases, f"{case} missing engine phases")
        for w in workloads:
            engine = w["engine"]
            require(engine == settings["engine"], f"{case} reported a different engine")
            if w["phase"] in ("bench", "verify-bench"):
                require(w["transactions"] == settings["transactions"], f"{case} incomplete transactions")
            if engine == "postgres":
                if w["phase"] in ("seed", "bench"):
                    require(w["recoveries"] == (2 if w["phase"] == "seed" else 1),
                            "missing PostgreSQL crash recovery")
                require(w["amcheck"] == "public.items" and w["blocks_checked"] > 0,
                        "missing PostgreSQL native checks")
            elif engine == "pglite":
                if w["phase"] in ("seed", "bench"):
                    expected = ["uncommitted", "committed"] if w["phase"] == "seed" else ["bench"]
                    require([r["stage"] for r in w["results"] if r.get("signal") == "SIGKILL"] == expected,
                            "missing PGlite crash recovery")
                require(w["results"] and all(r["fsync"]["wal"] > 0 for r in w["results"]),
                        "missing host WAL sync")
            else:
                require(w["result"] == "pass", f"{case} workload failure")
                if engine == "mysql":
                    require(w["page_checksums"] and w["innodb_flush_log_at_trx_commit"] == 1
                            and w["sync_binlog"] == 1, "missing InnoDB page check or log barriers")
                    if w["phase"] in ("seed", "bench"):
                        require(w["crash_recovery"], "missing InnoDB crash recovery")
                if engine == "sqlite":
                    require(w["journal"] == settings["journal"] and w["synchronous"] == settings["synchronous"],
                            f"{case} changed SQLite journal or sync level")


def check(paths, builds):
    seen = set()
    for path in paths:
        with path.open() as stream:
            for line in stream:
                row = json.loads(line)
                validate(row, builds)
                case = row["case"]
                require(case not in seen, f"duplicate case {case}")
                seen.add(case)
    require(seen == set(CASES), f"missing cases {sorted(set(CASES) - seen)}")
    print(f"{len(seen)} mounted cases passed for the supplied Linux and macOS binaries")


def command(case, args):
    name, *options = CASES[case].split()
    cmd = [sys.executable, "-B", HERE / f"{name}.py", "--binary", args.binary,
           "--work-dir", args.work_dir, *options]
    if case in ("linux-postgres", "linux-mysql"):
        cmd.extend(["--bin-dir", args.pg_bin if case == "linux-postgres" else args.mysql_bin])
    if case == "linux-pglite" and args.pglite:
        cmd.extend(["--pglite", args.pglite])
    if case in CAPACITY:
        cmd.extend(["--scratch-tmpfs", args.scratch_tmpfs])
    if case.startswith("mac-linux-"):
        cmd.extend(["--linux-binary", args.linux_binary, "--linux-image", args.linux_image])
    require(None not in cmd, f"{case} requires additional options, see README.md")
    return cmd


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    select = parser.add_mutually_exclusive_group(required=True)
    select.add_argument("--suite", choices=SUITES)
    select.add_argument("--case", choices=CASES, action="append")
    select.add_argument("--list", action="store_true")
    select.add_argument("--check", type=Path, nargs="+", help=f"check all {len(CASES)} cases across these JSONL files")
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--linux-binary", type=Path)
    parser.add_argument("--mac-binary", type=Path)
    parser.add_argument("--linux-image")
    parser.add_argument("--work-dir", type=Path)
    parser.add_argument("--pg-bin", type=Path)
    parser.add_argument("--mysql-bin", type=Path)
    parser.add_argument("--pglite", type=Path)
    parser.add_argument("--scratch-tmpfs", type=Path)
    args = parser.parse_args()
    if args.list:
        for name, options in CASES.items():
            print(name, options)
        return
    if args.check:
        if not args.linux_binary or not args.mac_binary:
            parser.error("--check requires --linux-binary and --mac-binary")
        check(args.check, {"linux": binary_hash(args.linux_binary), "mac": binary_hash(args.mac_binary)})
        return
    if os.geteuid() == 0 or not args.binary or not args.work_dir:
        parser.error("run unprivileged with --binary and --work-dir")
    cases = list(SUITES[args.suite]) if args.suite else args.case
    if len(set(cases)) != len(cases) or len(set(cases) & CAPACITY.keys()) > 1:
        parser.error("use each case once and one capacity case per fresh tmpfs")
    host = "mac" if sys.platform == "darwin" else "linux"
    if sys.platform not in ("linux", "darwin") or any((c in MAC) != (host == "mac") for c in cases):
        parser.error("select cases for this host")
    os.umask(0o077)
    logs = Path(tempfile.mkdtemp(dir=args.work_dir, prefix="gate-"))
    builds = {host: binary_hash(args.binary)}
    if host == "mac" and args.linux_binary:
        builds["linux"] = binary_hash(args.linux_binary)
    commands = {case: command(case, args) for case in cases}
    for case, cmd in commands.items():
        log = logs / f"{case}.jsonl"
        print(f"Running {case}, private log at {log}", file=sys.stderr, flush=True)
        with log.open("xb") as output:
            subprocess.run(cmd, stdout=output, check=True)
        row = record(case, [json.loads(line) for line in log.read_text().splitlines()])
        validate(row, builds)
        print(json.dumps(row, sort_keys=True, separators=(",", ":")), flush=True)


if __name__ == "__main__":
    main()
