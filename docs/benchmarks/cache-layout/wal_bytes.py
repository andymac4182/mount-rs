"""Measure the WAL cost of changing SQLite page size in a disposable database.

Run with Python's sqlite3 module. This models the hybrid schema and statements.
It measures file lengths, excluding checkpoints, segment I/O and backing writes.
"""

import csv
import hashlib
from contextlib import closing
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory


ENTRIES = 1024
REPLACEMENTS = 384


def key(i):
    return hashlib.sha256(f"record-{i}".encode()).hexdigest()


def measure(page, block, batch):
    assert REPLACEMENTS % batch == 0
    value = bytes(80 + block if block <= 16384 else 32)
    insert = "INSERT OR REPLACE INTO blocks VALUES(?,?)"
    with TemporaryDirectory() as root:
        db = Path(root) / "blocks.sqlite"
        with closing(sqlite3.connect(db)) as con:
            con.executescript(f"""
                PRAGMA page_size={page};
                PRAGMA locking_mode=EXCLUSIVE;
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;
                PRAGMA trusted_schema=OFF;
                PRAGMA cache_size=-12288;
                CREATE TABLE blocks(k TEXT PRIMARY KEY, v BLOB NOT NULL);
            """)
            assert con.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert con.execute("PRAGMA page_size").fetchone() == (page,)
            with con:
                con.executemany(insert, ((key(i), value) for i in range(ENTRIES)))
            # Measure the retained main file after a clean checkpoint, then
            # count all frames without allowing SQLite to reuse WAL space.
            checkpoint = con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            assert checkpoint == (0, 0, 0)
            db_bytes = db.stat().st_size
            con.execute("PRAGMA wal_autocheckpoint=0")
            for start in range(0, REPLACEMENTS, batch):
                with con:
                    for i in range(start, start + batch):
                        removed = con.execute("DELETE FROM blocks WHERE k=?", (key(i),))
                        assert removed.rowcount == 1
                        con.execute(insert, (key(ENTRIES + i), value))
            assert con.execute("SELECT count(*) FROM blocks").fetchone() == (ENTRIES,)
            wal_bytes = (Path(root) / "blocks.sqlite-wal").stat().st_size
            busy, frames, synced = con.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            assert busy == 0 and frames == synced
            assert wal_bytes == 32 + frames * (24 + page)
            return db_bytes, frames, wal_bytes


def main():
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["sqlite", "page", "block", "batch", "entries", "replacements",
                  "db_bytes", "frames", "wal_bytes"])
    for block in (1024, 4096, 8192, 16384, 65536):
        for batch in (1, 3):
            for page in (4096, 8192, 16384):
                sizes = measure(page, block, batch)
                out.writerow([sqlite3.sqlite_version, page, block, batch,
                              ENTRIES, REPLACEMENTS, *sizes])


if __name__ == "__main__":
    main()
