"""Run the pinned Agent Uplink sampler on native HTTP/3 release builds."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


def workload(log, root, binary):
    """Compare the actual test and scheduler sources from Cargo's build log."""
    with log.open() as stream:
        targets = [msg for line in stream if (msg := json.loads(line))["reason"] == "compiler-artifact"]
    test, = [msg for msg in targets if msg["target"]["name"] == "peer_stalls" and msg["executable"]]
    support, = [msg for msg in targets if msg["target"]["name"] == "mesh_test_support"]
    source = Path(test["target"]["src_path"])
    if (source.resolve() != (root / "vendor/tunnel-transport/tests/peer_stalls.rs").resolve()
            or Path(test["executable"]).resolve() != binary.resolve()):
        raise ValueError(f"unexpected peer workload or executable in {log.name}")
    scheduler = Path(support["target"]["src_path"]).with_name("capacity.rs")
    return source.read_bytes(), scheduler.read_bytes()


def compare(tmp, paths):
    from peer_event_cost import revision_schedule, run_schedule, saturation_rows

    versions = {}
    hashes = {}
    inputs = set()
    for binary, root, label in zip(paths, ("peer-baseline", "peer-middle", "."),
                                   ("baseline", "middle", "peer"), strict=True):
        inputs.add(workload(tmp / f"build-{label}.jsonl", Path(root), binary))
        versions[binary] = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=root, text=True
        ).strip()
        hashes[binary] = hashlib.sha256(binary.read_bytes()).hexdigest()
    if len(inputs) != 1 or len(set(versions.values())) != 3 or len(set(hashes.values())) != 3:
        raise ValueError("expected a common workload and three distinct revisions and binaries")
    run_schedule(revision_schedule(versions), hashes)

    # Pin both workers for the uncapped comparison only.
    cpus = sorted(os.sched_getaffinity(0))[:2]
    if len(cpus) != 2:
        raise ValueError("uncapped comparison requires two CPUs")
    os.sched_setaffinity(0, cpus)
    os.environ["TOKIO_WORKER_THREADS"] = "2"
    print(f"Comparing uncapped throughput on CPUs {cpus}", file=sys.stderr)
    with (tmp / "cost-saturation.jsonl").open("w") as stream:
        for row in saturation_rows(versions, hashes):
            print(json.dumps(row), file=stream)


def compare_events(tmp, control, compact):
    """Check the two feature graphs before measuring the same release executables."""
    from peer_event_cost import build_info, event_schedule, event_throughput_rows, run_schedule

    graphs, inputs, hashes = [], set(), {}
    for binary, label, enabled in [(control, "peer", False), (compact, "compact", True)]:
        log = tmp / f"build-{label}.jsonl"
        inputs.add(workload(log, Path.cwd(), binary))
        with log.open() as stream:
            exe, graph = build_info(map(json.loads, stream), enabled,
                                    forwarding_targets=("tunnel_transport", "peer_stalls"))
        if exe.resolve() != binary.resolve():
            raise ValueError("unexpected peer test executable")
        graphs.append(graph)
        hashes[binary] = hashlib.sha256(binary.read_bytes()).hexdigest()
    if len(inputs) != 1 or graphs[0] != graphs[1] or len(set(hashes.values())) != 2:
        raise ValueError("expected matching workloads and feature graphs with two distinct binaries")
    run_schedule(event_schedule(control, compact), hashes)
    with (tmp / "cost-uncapped.jsonl").open("w") as stream:
        for row in event_throughput_rows([control, compact], hashes):
            print(json.dumps(row), file=stream)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", action="store_true")
    parser.add_argument("tmp", type=Path)
    parser.add_argument("binaries", nargs="+", type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(Path("capacity-sampler/scripts").resolve()))
    if args.events:
        if len(args.binaries) != 2:
            parser.error("expected default and compact peer binaries")
        compare_events(args.tmp, *args.binaries)
    else:
        compare(args.tmp, args.binaries)
