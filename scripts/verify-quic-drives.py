"""Check a completed QUIC drive load test against its JSON-lines audit log."""

import argparse
import hashlib
import json
import math
from pathlib import Path


def expected_requests(wire, cycles, inline=False):
    # Every client owns one drive and targets the next drive for the two
    # negative checks. IDs are unique per target, including these denials.
    if wire:
        cycle = ["open", "handle_write", "handle_read", "handle_close", "unlink"]
        # The marker stays present, so its unlink (request 5) is skipped.
        requests = dict(enumerate(cycle[:-1], 1))
        requests.update(enumerate(cycle * cycles, 6))
        denied = {100000: "stat", 100001: "unlink"}
    elif inline:
        cycle = ["write", "open_read", "unlink"]
        requests = dict(enumerate(["capabilities", *cycle[:-1]], 1))
        requests.update(enumerate(cycle * cycles, 6))
        denied = {4: "stat", 5: "unlink"}
    else:
        cycle = ["open", "handle_write", "handle_close", "open",
                 "handle_read", "handle_read", "handle_close", "unlink"]
        requests = dict(enumerate(["capabilities", *cycle[:-1]], 1))
        requests.update(enumerate(cycle * cycles, 11))
        denied = {9: "stat", 10: "unlink"}
    return requests, denied


def verify(output, log):
    lines = output.read_text().splitlines()
    rows = [line for line in lines if line.startswith(("REMOTE_CLIENTS ", "QUIC_DRIVES "))]
    if len(rows) != 1 or not any("test result: ok. 1 passed" in line for line in lines):
        raise ValueError("expected one successful load test")
    tag, data = rows[0].split(" ", 1)
    wire = tag == "QUIC_DRIVES"
    result = json.loads(data)
    inline = result.get("inline_file_io", False)
    if not isinstance(inline, bool) or (wire and inline):
        raise ValueError("invalid small-file workload")
    count, cycles = result["clients"], result["cycles"]
    if not (type(count) is int and type(cycles) is int
            and 2 <= count <= 1000 and 1 <= cycles <= 1000):
        raise ValueError("invalid workload dimensions")
    separate = result.get("separate_partitions", False)
    if type(separate) is not bool or (separate and (wire or not inline)):
        raise ValueError("invalid partition layout")
    rejected = count if separate else 0
    if type(result.get("denied_logins", 0)) is not int or result.get("denied_logins", 0) != rejected:
        raise ValueError("invalid login count")
    size = result.get("payload_bytes", 4096)
    if type(size) is not int or not 1 <= size <= 1024 * 1024:
        raise ValueError("invalid payload size")
    operations = 3 * count * cycles
    rpcs = (5 if wire else 3 if inline else 8) * count * cycles
    if not (0 < result["seconds"] < math.inf
            and result["operations"] == operations and result["reopened"] == count
            and math.isclose(result["iops"], operations / result["seconds"])):
        raise ValueError("inconsistent file operation totals")
    if wire and (result["timed_rpcs"] != rpcs or (result["signed"] and result["renewed"] != count)):
        raise ValueError("inconsistent wire operation totals")
    if not wire and result.get("timed_rpcs", rpcs) != rpcs:
        raise ValueError("inconsistent file-client RPC total")
    for key in ("all", "read", "write", "delete"):
        stats = result[key]
        if (stats["count"] != (operations if key == "all" else count * cycles)
                or not 0 <= stats["p50_us"] <= stats["p95_us"] <= stats["p99_us"] <= stats["max_us"]):
            raise ValueError(f"inconsistent {key} statistics")

    allowed, denied = expected_requests(wire, cycles, inline)
    # Compact slots keep the check bounded to one byte per expected record.
    slots = {request: i for i, request in enumerate([*allowed, *denied])}
    seen = {}
    denials = {}
    for i in range(count):
        grant = f"sandbox-{i}"
        target = (f"p-{i}", "home") if separate else ("load", grant)
        seen[target] = (grant, bytearray(len(slots)))
        denied_target = (target[0], f"sandbox-{(i+1) % count}") if separate else target
        denials[denied_target] = target
    digest = hashlib.sha256()
    denied_logins = 0
    with log.open("rb") as source:
        for number, line in enumerate(source, 1):
            digest.update(line)
            if separate and line.rstrip(b"\r\n") == b"remote authentication denied":
                denied_logins += 1
                continue
            row = json.loads(line)
            target, request = (row["partition_id"], row["drive_id"]), row["request_id"]
            if type(request) is not int or request not in slots:
                raise ValueError(f"unexpected request at line {number}")
            if request in denied:
                target = denials.get(target)
            if target not in seen:
                raise ValueError(f"unexpected partition or drive at line {number}")
            grant, entries = seen[target]
            if entries[slots[request]]:
                raise ValueError(f"unexpected or duplicate request at line {number}")
            entries[slots[request]] = 1
            if request in denied:
                valid = (row["operation"] == denied[request] and row["event"] == "remote_denial"
                         and row["outcome"] == "EACCES" and row["policy_id"] == "load-policy")
            else:
                valid = (row["operation"] == allowed[request] and row["event"] == "remote_access"
                         and row["outcome"] == "ok" and row["grant_ids"] == [grant])
            if not valid:
                raise ValueError(f"incorrect operation or authorization at line {number}")
    if denied_logins != rejected:
        raise ValueError("missing or extra cross-partition authentication failures")
    for drive, (_, entries) in seen.items():
        if 0 in entries:
            raise ValueError(f"missing audit records on {drive}")
    audit = dict(operations=operations, timed_rpcs=rpcs, audited_access=len(allowed) * count,
                 audited_denial=len(denied) * count, audit_sha256=digest.hexdigest())
    if separate:
        audit["denied_logins"] = rejected
    return audit


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="stdout of one test run with --nocapture")
    parser.add_argument("log", type=Path, help="stderr of the same run with cargo --quiet")
    args = parser.parse_args()
    print(json.dumps(verify(args.output, args.log), sort_keys=True))
