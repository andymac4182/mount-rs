#!/usr/bin/env python3
"""Repeat the main SQLite comparisons in a balanced order on a shared Linux host."""
import argparse
from itertools import product
import os
from pathlib import Path
import sys


def schedule():
    # Each treatment occupies each of the eight positions once. Within a
    # round, each step between conditions modulo eight occurs exactly once.
    # Rotating the row therefore also balances first-order carryover.
    choices = tuple(product(("WAL", "DELETE"), ("native", "catalog", "deferred", "buffered")))
    for offset in range(8):
        for position in (0, 1, 7, 2, 6, 3, 5, 4):
            journal, mode = choices[(position + offset) % 8]
            yield offset + 1, journal, mode


def validate_order(records):
    actual = []
    for row in records:
        if "start" in row:
            continue
        if not (row["test"] == "sqlite" and row["writers"] == 1 and row["transactions"] == 64
                and row["payload_bytes_per_transaction"] == 4096 and row["synchronous"] == "FULL"
                and (row["mode"] == "native" or row["block_bytes"] == 16384)):
            raise ValueError("unexpected balanced workload")
        actual.append((row["repeat"], row["journal"], row["mode"]))
    if actual != list(schedule()):
        raise ValueError("incomplete or reordered balanced series")


def main():
    from benchmark import sql_trial
    from run import binary_hash, report

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.set_defaults(transport="fuse", transactions=64, rows_per_transaction=1,
                        block_bytes=16384, packed=False, client_delay_ms=0, catalog_delay_ms=0)
    args = parser.parse_args()
    if os.geteuid() == 0 or sys.platform != "linux":
        parser.error("requires an unprivileged Linux FUSE user")
    os.umask(0o077)
    report(binary_sha256=binary_hash(args.binary), transport=args.transport, packed=args.packed,
           release=os.uname().release, catalog_delay_ms=0, client_delay_ms=0, balanced=True)
    for repeat, journal, mode in schedule():
        args.journal = journal
        report(start=mode, repeat=repeat, journal=journal, load_average_1m=os.getloadavg()[0])
        sql_trial(args, repeat, mode)
    report(result="pass")


if __name__ == "__main__":
    main()
