"""Compare release builds of disk_cache_reopen using fresh local stores."""

import argparse
import csv
import io
import subprocess
import sys


def cases(passes):
    versions = [("original", "portable"), ("files", "portable"), ("hybrid", "hybrid")]
    for trial in range(passes):
        offset = trial % len(versions)
        order = versions[offset:] + versions[:offset]
        if trial >= passes // 2:
            order.reverse()
        for size, keys in [(4096, 1024), (65536, 512)]:
            for version, layout in order:
                yield trial + 1, version, layout, size, keys


def verify(data, layout, size, keys):
    rows = list(csv.DictReader(io.StringIO(data)))
    if len(rows) != 2:
        raise ValueError(f"expected two sweeps, got {len(rows)}")
    for sweep, row in enumerate(rows, 1):
        expected = {
            "layout": layout, "clients": 25, "bytes": size, "keys": keys,
            "pass": sweep, "hits": sweep * keys, "misses": 0,
        }
        for key, value in expected.items():
            if row[key] != str(value):
                raise ValueError(f"{key} was {row[key]}, expected {value}")
        for key in ("puts_s", "open_ms", "reads_s", "p50_ms", "p99_ms"):
            if not float(row[key]) > 0:
                raise ValueError(f"invalid {key} in {row}")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before")
    parser.add_argument("after")
    parser.add_argument("--passes", type=int, default=6)
    args = parser.parse_args()
    if args.passes < 1:
        parser.error("passes must be positive")
    writer = None
    for trial, version, layout, size, keys in cases(args.passes):
        binary = args.before if version == "original" else args.after
        data = subprocess.check_output([binary, layout, str(size), str(keys)], text=True)
        for row in verify(data, layout, size, keys):
            sample = dict(version=version, trial=trial, **row)
            if writer is None:
                writer = csv.DictWriter(sys.stdout, fieldnames=list(sample), lineterminator="\n")
                writer.writeheader()
            writer.writerow(sample)
        sys.stdout.flush()


if __name__ == "__main__":
    main()
