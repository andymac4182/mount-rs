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
        "default, hybrid, tiered, portable, held, packed, background, ring, held-ring or packed-ring",
        "portable, background or ring",
    )


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[3]
    examples = root / "filesystems/mount-rs-host/examples"
    if sys.argv[1:] == ["--reopen"]:
        source = (examples / "disk_cache_reopen.rs").read_text()
        source = source[:source.index('            "hybrid" =>')] + source[
            source.index('            _ => panic!'):
        ]
    elif not sys.argv[1:]:
        source = adapt((examples / "disk_cache_workloads.rs").read_text())
        backing = (examples / "cache_support/backing.rs").read_text()
        source = source.replace(
            '#[path = "cache_support/backing.rs"]\nmod backing;',
            "mod backing {\n" + backing + "}",
        )
    else:
        sys.exit("usage: baseline.py [--reopen]")
    # This historical implementation has only the per-key file format.
    source = source.replace(".with_hybrid(false)", "")
    source = source.replace('        "default" => DiskCacheBudget::default(),\n', "")
    source = source.replace('            "default" => budget,\n', "")
    source = source.replace('unwrap_or_else(|| "default".into())', 'unwrap_or_else(|| "portable".into())')
    source = source.replace("expected default, portable or hybrid", "expected portable")
    # Keep the reference example self-contained for a pristine old checkout.
    helper = (examples / "cache_support/mod.rs").read_text()
    sys.stdout.write(source.replace("mod cache_support;", "mod cache_support {\n" + helper + "}"))
