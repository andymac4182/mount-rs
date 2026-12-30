"""Run the pinned Agent Uplink sampler on the three native-9p release builds."""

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
    # The workflow checks out all three source revisions and the sampler by SHA.
    sys.path.insert(0, str(Path("capacity-sampler/scripts").resolve()))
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


if __name__ == "__main__":
    compare(Path(sys.argv[1]), [Path(path) for path in sys.argv[2:]])
