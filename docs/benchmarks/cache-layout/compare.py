"""Interleave two release builds of the host workload example and write CSV."""

import argparse
import csv
import io
import os
from pathlib import Path
import subprocess
import sys
import time


def cases(args):
    if args.defaults:
        for case, size, clients, repeat in [
            ("warm", 4096, 1, 10),
            ("warm", 4096, 8, 2),
            ("wide", 4096, 8, 2),
            ("warm", 65536, 8, 1),
            ("warm", 1048576, 8, 1),
            ("fill", 4096, 8, 1),
            ("mixed", 4096, 8, 1),
        ]:
            yield case, {
                "SIZE": size, "BLOCK_BYTES": size, "CLIENTS": clients,
                "REPEAT": repeat, "KEYS": 1024 if case == "wide" else 64, "STREAM": 1,
            }
    elif args.fills:
        for size in (4096, 65536):
            for case in ("fill", "duplicate"):
                yield case, {"SIZE": size, "BLOCK_BYTES": size}
    elif args.segments:
        yield "mixed", {"SIZE": 65536, "BLOCK_BYTES": 65536, "REPEAT": 3}
    elif args.traffic:
        yield "warm", {"CLIENTS": 1, "SIZE": 4096, "REPEAT": 20}
        yield "warm", {"SIZE": 4096, "STREAM": 1, "REPEAT": 6}
        yield "wide", {"STREAM": 1, "REPEAT": 4, "KEYS": 4096}
    elif args.recheck:
        yield "warm", {"SIZE": 1048576}
        yield "warm", {"SIZE": 4096, "REPEAT": 3}
        yield "wide", {"STREAM": 1, "REPEAT": 4, "KEYS": 4096}
    elif args.block_bytes:
        for case in ("warm", "mixed"):
            yield case, {
                "SIZE": args.block_bytes,
                "BLOCK_BYTES": args.block_bytes,
                "REPEAT": args.block_repeats,
            }
    else:
        yield None, {"REPEAT": 3}


def cpu_seconds():
    import resource

    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime, usage.ru_stime


def check_traffic(row, options):
    """Reject faster runs that skipped inserts, evictions or backing writes."""
    case = row["workload"]
    reads, gets, puts, evictions = (
        int(row[key]) for key in ("reads", "backing_gets", "puts", "evictions")
    )
    clients = int(row["clients"])
    rounds = {
        "warm": 40 if int(row["bytes"]) == 1 << 20 else 400,
        "wide": 400,
        "cold-advice": 4,
    }.get(case, 80)
    expected_reads = clients * rounds * options.get("REPEAT", 1)
    if reads != expected_reads:
        raise ValueError(f"{case} completed {reads} reads, expected {expected_reads}")
    if case == "miss":
        # Successive overlapping misses may share a backing request.
        return
    expected_gets = reads if case == "fill" else 0
    expected_puts = 0
    expected_evictions = 0
    if case == "fill":
        expected_evictions = max(0, reads - options.get("KEYS", 64))
    if case in ("mixed", "duplicate"):
        expected_puts = reads // clients * ((clients + 4) // 5)
        if case == "mixed":
            expected_evictions = max(0, clients + expected_puts - 64)
    actual = gets, puts, evictions
    expected = expected_gets, expected_puts, expected_evictions
    if actual != expected:
        raise ValueError(
            f"{row['backend']} {case} got {actual} backing reads, puts and evictions, "
            f"expected {expected}"
        )


def collect(command, env, options, cpu):
    config = {f"CACHE_{k}": str(v) for k, v in options.items()}
    if cpu:
        user, system = cpu_seconds()
        start = time.perf_counter()
    data = subprocess.check_output(command, env={**env, **config}, text=True)
    times = {}
    if cpu:
        elapsed = time.perf_counter() - start
        end_user, end_system = cpu_seconds()
        times = {
            "elapsed_s": round(elapsed, 5),
            "process_user_s": round(end_user - user, 5),
            "process_sys_s": round(end_system - system, 5),
        }
    samples = list(csv.DictReader(io.StringIO(data)))
    if not samples or (len(command) > 2 and len(samples) != 1):
        raise ValueError(f"unexpected number of cases from {command}")
    for row in samples:
        if row["backend"] != command[1] or (len(command) > 2 and row["workload"] != command[2]):
            raise ValueError(f"wrong workload from {command}")
        if "SIZE" in options and int(row["bytes"]) != options["SIZE"]:
            raise ValueError(f"wrong payload size from {command}")
        if int(row["clients"]) != options.get("CLIENTS", 25):
            raise ValueError(f"wrong concurrency from {command}")
        check_traffic(row, options)
        if "compaction_bytes_written" not in row and row["backend"] == "portable":
            row["compaction_bytes_written"] = "0"
        yield {**row, **times}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("original", type=Path)
    parser.add_argument("candidate", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--defaults", action="store_true", help="per-key files versus the default disk configuration")
    mode.add_argument("--fills", action="store_true", help="compare distinct misses and duplicate puts")
    mode.add_argument("--segments", action="store_true", help="compare segment targets at 64 KiB")
    mode.add_argument("--traffic", action="store_true", help="single client and steady traffic")
    mode.add_argument("--recheck", action="store_true", help="rotate disk layouts and log process CPU")
    mode.add_argument("--block-bytes", type=int, help="warm and mixed traffic at a custom block size")
    parser.add_argument("--block-repeats", type=int, default=1, help="round multiplier for --block-bytes")
    parser.add_argument("--passes", type=int, default=6)
    args = parser.parse_args()
    if args.passes < 2 or args.passes % 2:
        parser.error("use a positive, even number of passes")
    if args.block_bytes is not None and not 8 <= args.block_bytes <= 16 << 20:
        parser.error("use a block size between 8 bytes and 16 MiB")
    if args.block_repeats < 1 or (args.block_repeats != 1 and args.block_bytes is None):
        parser.error("--block-repeats needs --block-bytes and a positive multiplier")
    controls = [
        ("origin", args.original, "portable"),
        ("final", args.candidate, "portable"),
        ("final", args.candidate, "hybrid"),
    ]
    if args.defaults:
        controls = [
            ("files", args.original, "portable"),
            ("default", args.candidate, "default"),
        ]
    elif args.segments:
        capacity = 64 * (65536 + 80)
        targets = {
            "origin": 0,
            "files": 0,
            "8MiB": 8 << 20,
            "quarter": capacity // 4,
            "eighth": capacity // 8,
            "sixteenth": capacity // 16,
        }
        controls = [
            (name, args.candidate if name != "origin" else args.original,
             "hybrid" if limit else "portable")
            for name, limit in targets.items()
        ]
    elif not (args.recheck or args.fills):
        controls.append(("final", args.candidate, "tiered"))
    env = {k: v for k, v in os.environ.items() if not k.startswith("CACHE_")}
    output = None
    for n in range(args.passes):
        shift = n % len(controls) if args.recheck or args.segments else 0
        order = controls[shift:] + controls[:shift]
        if (n // len(controls) if args.recheck else n) % 2:
            order.reverse()
        for case, options in cases(args):
            for label, binary, backend in order:
                command = [str(binary.resolve()), backend]
                if case:
                    command.append(case)
                trial = dict(options)
                if args.segments:
                    trial["SEGMENT_BYTES"] = targets[label]
                for row in collect(command, env, trial, args.recheck):
                    sample = {
                        "version": label,
                        "pass": n + 1,
                        "keys": options.get("KEYS", ""),
                        "stream": options.get("STREAM", 0),
                        "load": round(os.getloadavg()[0], 1),
                        **row,
                    }
                    if args.segments:
                        sample = {
                            "layout": label,
                            "pass": n + 1,
                            "segment_bytes": targets[label],
                            "load": sample["load"],
                            **row,
                        }
                    if output is None:
                        output = csv.DictWriter(sys.stdout, fieldnames=list(sample), lineterminator="\n")
                        output.writeheader()
                    output.writerow(sample)
                sys.stdout.flush()


if __name__ == "__main__":
    main()
