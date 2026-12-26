#!/usr/bin/env python3
"""List every lock field in production code and check the readiness doc names it.

A lock field is a struct field or a static whose type mentions one of the
in-house exclusion types. Test modules and test directories are skipped.
Exits 1 if a field is missing from docs/production-readiness.md.
"""
import os
import re
import sys

ROOTS = ["src", "apps", "bindings", "crates", "filesystems", "providers", "transports", "vendor"]
LOCK_NAMES = ("TurnCell", "ParkCell", "TurnLock", "TurnGate", "DrainGate", "AsyncGate", "Mutex", "RwLock")
STD_NAMES = ("Mutex", "RwLock", "Condvar", "parking_lot")
TYPES = re.compile(r"\b(" + "|".join(LOCK_NAMES) + r")\b")
STD = re.compile(r"\b(" + "|".join(STD_NAMES) + r")\b")
# The types' own definitions, and quinn's `Turn<T>` cell.
DEFINING = {"src/turn_cell.rs", "src/park_cell.rs", "src/turn_gate.rs", "src/drain_gate.rs"}
QUINN_TURN = re.compile(r"\bTurn<")
FIELD = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(\w+):\s*(.+?),?\s*(?://.*)?$")
STATIC = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?static\s+(\w+):\s*(.+?)\s*=")
ALIAS = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?type\s+(\w+)(?:<[^>]*>)?\s*=\s*(.+?);")
# An enum variant that carries a lock, such as `Stream(Box<TurnLock<()>>),`.
VARIANT = re.compile(r"^\s+(\w+)\(([^()]*(?:\([^()]*\)[^()]*)*)\),\s*(?://.*)?$")
STRUCT = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?struct\s+(\w+)(?:<[^>]*>)?(\(.*\);)?")
TEST_MOD = re.compile(r"^\s*#\[cfg\((?:all\()?test\b")


# Second references to a lock the doc lists under another name. Each is a
# clone of the same `Arc`, or a wrapper around it, not a lock of its own.
HANDLES = {
    ("filesystems/mount-rs-chunked", "AsyncGate.state"): "the TurnGate inside gate and lease_gate",
    ("filesystems/mount-rs-kv", "KvFileHandle.entry"): "each OpenFile",
    ("transports/mount-rs-nfs", "CellDebug.0"): "a borrowed cell, for formatting",
    ("transports/mount-rs-s3", "ConditionalPutLockRegistration.lock"): "per-key conditional-put gate",
    ("transports/mount-rs-s3", "ConditionalPutLockGuard.lock"): "per-key conditional-put gate",
}


def crate_of(path):
    parts = path.split(os.sep)
    return "/".join(parts[:2]) if parts[0] != "src" else "mount-rs-core"


def production_lines(source):
    """Lines of the file up to the first test module at the top level."""
    lines = source.splitlines()
    for index, line in enumerate(lines):
        if TEST_MOD.match(line) and not line.startswith(" "):
            following = lines[index + 1] if index + 1 < len(lines) else ""
            if following.lstrip().startswith(("mod ", "pub mod ", "pub(crate) mod ")) and "{" in following:
                return lines[:index]
    return lines


def lock_type(path, kind):
    quinn = path.startswith("vendor/quinn-proto") and QUINN_TURN.search(kind)
    return bool(TYPES.search(kind) or quinn)


def test_only_files():
    """Files pulled in by `#[cfg(test)] #[path = "..."] mod ...;`."""
    found = set()
    for root in ROOTS:
        for directory, _, files in os.walk(root):
            for name in files:
                if not name.endswith(".rs"):
                    continue
                with open(os.path.join(directory, name), encoding="utf-8", errors="replace") as file:
                    source = file.read()
                if '#[path = "' not in source:
                    continue
                lines = source.splitlines()
                for index, line in enumerate(lines[:-1]):
                    if not TEST_MOD.match(line):
                        continue
                    target = re.match(r'\s*#\[path = "([^"]+)"\]', lines[index + 1])
                    if target:
                        found.add(os.path.normpath(os.path.join(directory, target.group(1))))
    return found


def production_files():
    test_only = test_only_files()
    for root in ROOTS:
        for directory, names, files in os.walk(root):
            names[:] = [n for n in names if n not in ("tests", "benches", "examples", "target", "node_modules")]
            for name in files:
                if not name.endswith(".rs") or name.endswith("_tests.rs") or name == "tests.rs":
                    continue
                path = os.path.join(directory, name)
                if path in test_only:
                    continue
                with open(path, encoding="utf-8", errors="replace") as file:
                    source = file.read()
                # Check whole files for literal names before parsing their lines.
                # Keep the word boundaries and test exclusions in the line scanners.
                has_fields = path not in DEFINING and (
                    any(token in source for token in LOCK_NAMES)
                    or (path.startswith("vendor/quinn-proto") and "Turn<" in source)
                )
                has_std = any(token in source for token in STD_NAMES)
                if has_fields or has_std:
                    yield path, production_lines(source), has_fields, has_std


def fields(path, lines):
    owner = "?"
    previous = ""
    for number, line in enumerate(lines, 1):
        gated, previous = TEST_MOD.match(previous), line
        if gated:
            continue
        found = STRUCT.match(line)
        if found:
            owner = found.group(1)
            kind = found.group(2) or ""
            # A tuple struct that wraps a lock.
            if lock_type(path, kind):
                yield crate_of(path), path, number, owner, "0", kind.strip("();")
            continue
        # A type alias that hides a lock from the field that uses it.
        found = ALIAS.match(line)
        if found:
            if lock_type(path, found.group(2)):
                yield crate_of(path), path, number, "type", found.group(1), found.group(2)
            continue
        found = VARIANT.match(line)
        if found and found.group(1)[0].isupper() and lock_type(path, found.group(2)):
            yield crate_of(path), path, number, "variant", found.group(1), found.group(2)
            continue
        found = STATIC.match(line)
        holder = "static"
        if not found and re.match(r"    (?! )", line):
            found, holder = FIELD.match(line), owner
        if not found:
            continue
        kind = found.group(2)
        # A value in a struct literal, or a borrowed parameter.
        if re.search(r"::\w+\(|\w\(\w", kind) or kind.startswith("&"):
            continue
        if lock_type(path, kind):
            yield crate_of(path), path, number, holder, found.group(1), kind


def std_mentions(path, lines):
    """Every production line that names a standard or third-party lock at all.

    This does not depend on the line being a field, a static, an alias or a
    variant, so it also catches a local variable, an argument or a renamed
    import. Production code is meant to hold none.
    """
    gated = False
    for number, line in enumerate(lines, 1):
        code = line.split("//")[0]
        if TEST_MOD.match(line):
            gated = True
        elif gated:
            # A test-only item runs to the end of its statement.
            gated = not code.rstrip().endswith((";", "{", "}"))
        elif STD.search(code):
            yield path, number, line.strip()


def main():
    doc = open("docs/production-readiness.md", encoding="utf-8").read()
    section = doc[doc.index("## Locks"):]
    # The words each crate's table rows put in backticks.
    named = {}
    for line in section.splitlines():
        cells = [cell.strip() for cell in line.split("|")]
        if len(cells) < 4 or "/" not in cells[1]:
            continue
        words = {word for name in re.findall(r"`([^`]+)`", line) for word in re.findall(r"\w+", name)}
        for crate in cells[1].split(","):
            named.setdefault(crate.strip(), set()).update(words)
    missing = handles = 0
    rows, mentions = [], []
    for path, lines, has_fields, has_std in production_files():
        if has_fields:
            rows.extend(fields(path, lines))
        if has_std:
            mentions.extend(std_mentions(path, lines))
    rows.sort()
    for crate, path, number, owner, field, kind in rows:
        words = named.get(crate, set())
        handle = HANDLES.get((crate, f"{owner}.{field}"))
        listed = field in words or owner in words
        status = "ok     " if listed else "handle " if handle else "MISSING"
        missing += status == "MISSING"
        handles += status == "handle "
        note = f"  (= {handle})" if status == "handle " else ""
        print(f"{status} {crate:34} {owner}.{field:24} {path}:{number}  {kind}{note}")
    print(
        f"\n{len(rows)} lock fields: {len(rows) - missing - handles} named in a row for their crate in "
        f"docs/production-readiness.md, {handles} second handles to a named lock, {missing} missing"
    )
    for path, number, line in mentions:
        print(f"STD     {path}:{number}  {line}")
    print(f"{len(mentions)} production lines name a standard or third-party lock")
    return 1 if missing or mentions else 0


if __name__ == "__main__":
    sys.exit(main())
