"""Qualify demand paging and copy-on-write on a disposable 10 TiB Linux NBD volume."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from block_workspace import block_mount, checked, fork, fsync
from cluster import Cluster

SECTOR = 4096
VOLUME_BYTES = 10 << 40
# Leave a tail outside the filesystem to exercise raw high offsets without
# changing any ext4 fields or allocated blocks.
EXT4_BYTES = VOLUME_BYTES - (128 << 20)
LAST_SECTOR = VOLUME_BYTES - SECTOR
BASE_MARKER = b"B" * SECTOR
BASE_LAST = b"L" * SECTOR
PARENT_MARKER = b"P" * SECTOR
FORK_MARKER = b"F" * SECTOR
ZERO = bytes(SECTOR)


def prepare(cluster):
    image = cluster.root / "large.ext4"
    with image.open("xb") as output:
        output.truncate(VOLUME_BYTES)
    checked("mkfs.ext4", "-q", "-F", "-b", str(SECTOR),
            "-O", "bigalloc,sparse_super2", "-C", str(1 << 20), "-N", "65536",
            "-J", "size=32", "-E", "nodiscard,lazy_itable_init=1,lazy_journal_init=1",
            image, str(EXT4_BYTES // SECTOR))
    with image.open("r+b", buffering=0) as output:
        output.truncate(VOLUME_BYTES)
        assert os.pwrite(output.fileno(), BASE_MARKER + BASE_LAST, LAST_SECTOR - SECTOR) == 2 * SECTOR
    assert image.stat().st_size == VOLUME_BYTES
    allocated = image.stat().st_blocks * 512
    assert 0 < allocated < (128 << 20), allocated
    checked(cluster.binary, "branch", *cluster.repo_args, "put", "main",
            "/.mount-rs-volume-base", "--sparse-file", image, timeout=180,
            stdout=subprocess.DEVNULL)
    image.unlink()
    cluster.branch("mkdir", "main", "/.mount-rs-volume-log")
    cluster.heads["main"] = cluster.branch("status", "main")["head"]
    return allocated


def device_io(device, expected, new=None):
    fd = os.open(device, os.O_RDONLY if new is None else os.O_RDWR)
    try:
        assert os.pread(fd, SECTOR, EXT4_BYTES + (4 << 20)) == ZERO
        assert os.pread(fd, 2 * SECTOR, LAST_SECTOR - SECTOR) == BASE_MARKER + expected
        if new is not None:
            assert os.pwrite(fd, new, LAST_SECTOR) == SECTOR
            os.fsync(fd)
    finally:
        os.close(fd)


def read_budget(gateway):
    bytes_read = gateway.activity()[0]["activity"]["bytes_read"]
    assert 0 < bytes_read < (32 << 20), bytes_read
    return bytes_read


def qualify(cluster, device):
    with cluster.serve("catalog", cluster.coordinator()):
        with block_mount(cluster, "main", device, cached=False, block_map=True) as (
            gateway, mountpoint, _
        ):
            assert int(subprocess.check_output(["blockdev", "--getsize64", device])) == VOLUME_BYTES
            info = os.statvfs(mountpoint)
            assert info.f_blocks * info.f_frsize > (9 << 40)
            assert (mountpoint / "lost+found").is_dir()
            marker = mountpoint / "checkpoint"
            marker.write_bytes(b"parent before fork")
            fsync(marker)
            fsync(mountpoint, directory=True)
            device_io(device, BASE_LAST, PARENT_MARKER)
            fork(cluster, "main", "handoff")
            device_io(device, PARENT_MARKER, ZERO)
            marker.write_bytes(b"parent after fork")
            fsync(marker)
        budget = {"first_mount_backing_bytes": read_budget(gateway)}

    # Reload the coordinator catalog so the newly forked branch has a worker route.
    with cluster.serve("catalog", cluster.coordinator()):
        # Automatic format detection on a fresh worker without its local cache.
        with block_mount(cluster, "handoff", device, cached=False) as (gateway, mountpoint, _):
            assert (mountpoint / "checkpoint").read_bytes() == b"parent before fork"
            device_io(device, PARENT_MARKER, FORK_MARKER)
        budget["cold_fork_backing_bytes"] = read_budget(gateway)

        with block_mount(cluster, "handoff", device, cached=False) as (gateway, mountpoint, _):
            assert (mountpoint / "checkpoint").read_bytes() == b"parent before fork"
            device_io(device, FORK_MARKER)
        budget["cold_fork_reopen_backing_bytes"] = read_budget(gateway)

        with block_mount(cluster, "main", device, cached=False) as (gateway, mountpoint, _):
            assert (mountpoint / "checkpoint").read_bytes() == b"parent after fork"
            device_io(device, ZERO)
        budget["cold_parent_backing_bytes"] = read_budget(gateway)

    root = subprocess.check_output([cluster.binary, "branch", *cluster.repo_args, "cat",
                                    "main", "/.mount-rs-volume-log/map.root"])
    assert root.startswith(b"MBM2") and len(root) < SECTOR
    assert int.from_bytes(root[4:12], "big") == VOLUME_BYTES
    return budget


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--device", required=True, type=Path)
    args = parser.parse_args()
    size = Path("/sys/class/block", args.device.name, "size")
    if not size.is_file() or size.read_text().strip() != "0":
        parser.error("load the Linux NBD driver and provide a dedicated, idle device")
    with tempfile.TemporaryDirectory(dir=args.work_dir, prefix="large-block-map-") as directory:
        cluster = Cluster(args.binary, Path(directory), "fuse", block_bytes=16384,
                          buffered=True, workspace=True)
        allocated = prepare(cluster)
        budget = qualify(cluster, args.device)
    print(json.dumps({"volume_bytes": VOLUME_BYTES, "source_allocated_bytes": allocated,
                      **budget}), flush=True)


if __name__ == "__main__":
    main()
