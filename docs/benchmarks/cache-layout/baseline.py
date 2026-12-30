"""Print the current workload example adapted to the 5b97cd43 file cache."""

from pathlib import Path
import sys


def adapt(source):
    """Keep timing, preloads, concurrency and data verification identical."""
    source = source[:source.index("    let segment_bytes =")] + source[
        source.index("    let budget = match backend.as_str() {"):
    ]
    source = source[:source.index('        "hybrid" =>')] + source[source.index('        "ring" =>'):]
    source = source[:source.index('        if backend.starts_with("packed") &&')] + source[
        source.index("        let puts = "):
    ]
    source = source[:source.index("            after.descriptor_hits")] + (
        "            0, 0, 0, 0, after.fill_attempts - before.fill_attempts\n        );\n"
    ) + source[source.index('        if backend.starts_with("packed") {'):]
    return source.replace(
        "hybrid, tiered, portable, held, packed, background, ring, held-ring or packed-ring",
        "portable, background or ring",
    )


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[3]
    example = root / "filesystems/mount-rs-host/examples/disk_cache_workloads.rs"
    sys.stdout.write(adapt(example.read_text()))
