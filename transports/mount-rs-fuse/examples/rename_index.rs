//! Isolate the FUSE path index from kernel and storage costs.
//! Run the same release example on both revisions for a comparison.
use mount_rs_core::Stats;
use mount_rs_fuse::inodes::InodeTable;
use std::{hint::black_box, time::Instant};

fn file(ino: u64) -> Stats {
    Stats {
        dev: 0,
        ino,
        mode: 0o100644,
        nlink: 1,
        uid: 0,
        gid: 0,
        rdev: 0,
        size: 0,
        blksize: 4096,
        blocks: 0,
        atime_ms: 0,
        mtime_ms: 0,
        ctime_ms: 0,
        birthtime_ms: 0,
    }
}

fn main() {
    println!("unrelated,repeat,renames,rename_ns,lookups,lookup_ns");
    for unrelated in [0, 1_000, 32_000] {
        let mut table = InodeTable::default();
        for i in 0..unrelated {
            let id = table.bind(&format!("/workspace/f{i:06}"), &file(i + 10));
            table.acquire(id).unwrap();
        }
        let mut from = "/workspace/temp";
        let mut to = "/workspace/current";
        let id = table.bind(from, &file(2));
        table.acquire(id).unwrap();
        let renames = match unrelated {
            0 => 100_000,
            1_000 => 4_000,
            _ => 200,
        };
        let lookups = 100_000;
        for repeat in 1..=5 {
            let start = Instant::now();
            for _ in 0..renames {
                table.remap(from, to);
                std::mem::swap(&mut from, &mut to);
            }
            let elapsed = start.elapsed();
            assert_eq!(table.require_path(id).unwrap(), from);
            assert!(table.at(to).is_none());
            let start = Instant::now();
            for _ in 0..lookups {
                black_box(table.at(black_box(from)).unwrap());
            }
            let read = start.elapsed();
            println!(
                "{unrelated},{repeat},{renames},{},{lookups},{}",
                elapsed.as_nanos(),
                read.as_nanos()
            );
        }
    }
}
