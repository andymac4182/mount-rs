//! Measure bytes actually written through the packed provider. Each cell uses
//! a fresh catalog + object store, identical initial data and one new branch.
//! Count payload and object index traffic separately. No cold latency claims.
use mount_rs_branches::Repository;
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_core::{FsDriver, Result};
use mount_rs_packed_blocks::{PackOptions, PackStats, PackedBlockStore};
use object_store::memory::InMemory;
use std::sync::Arc;

const CHUNK: usize = 64 * 1024;
const LENGTH: usize = 8 * 1024 * 1024;
const POSITION: usize = LENGTH / 2;
const PATCH: [u8; 4096] = [0x55; 4096];
const PREFIX: &[u8] = b"short prefix\n";

#[derive(Clone, Copy)]
enum Edit {
    Prefix,
    Overwrite,
}

impl Edit {
    fn label(self) -> &'static str {
        match self {
            Self::Prefix => "insert_prefix",
            Self::Overwrite => "overwrite",
        }
    }

    fn logical_bytes(self) -> usize {
        match self {
            Self::Prefix => PREFIX.len(),
            Self::Overwrite => PATCH.len(),
        }
    }
}

fn report(label: &str, edit: Edit, start: PackStats, end: PackStats) -> u64 {
    let written = end.pack_bytes_written - start.pack_bytes_written;
    let index_written = end.index_bytes_written - start.index_bytes_written;
    let read = end.pack_bytes_read - start.pack_bytes_read;
    let index_read = end.index_bytes_read - start.index_bytes_read;
    let puts = (end.pack_puts - start.pack_puts) + (end.index_puts - start.index_puts);
    let gets = (end.pack_gets - start.pack_gets) + (end.index_gets - start.index_gets);
    let total = written + index_written;
    assert_eq!(end.pending_bytes, 0);
    println!(
        "{},{label},{},{puts},{gets},{written},{index_written},{read},{index_read},{total},{:.2}",
        edit.label(),
        edit.logical_bytes(),
        total as f64 / edit.logical_bytes() as f64
    );
    total
}

async fn measure(data: &[u8], cdc: bool, edit: Edit) -> Result<u64> {
    let directory = tempfile::tempdir().expect("temporary catalog");
    let blocks = PackedBlockStore::new(
        Arc::new(InMemory::new()),
        "packs",
        false,
        PackOptions::default(),
    )?;
    let options = if cdc {
        ChunkedOptions::fastcdc("seed", CHUNK / 4, CHUNK, CHUNK * 4)?
    } else {
        ChunkedOptions::fixed("seed", CHUNK)?
    }
    .with_atime_policy(AtimePolicy::NoAtime);
    let label = options.chunker.config().algorithm;
    let repo = Repository::init_with(directory.path(), blocks.clone(), options.clone()).await?;
    let fs = repo.checkout("main", options.clone()).await?;
    fs.write_file("/data", data).await?;
    fs.shutdown().await?;
    drop(fs);
    let base = repo.fork("main", "edited").await?;
    let mut expected = data.to_vec();
    if matches!(edit, Edit::Prefix) {
        expected.splice(..0, PREFIX.iter().copied());
    } else {
        expected[POSITION..POSITION + PATCH.len()].copy_from_slice(&PATCH);
    }
    let initial = blocks.stats();
    assert_eq!(initial.pending_bytes, 0);
    match edit {
        Edit::Prefix => {
            let fs = repo.checkout("edited", options).await?;
            fs.write_file("/data", &expected).await?;
            fs.shutdown().await?;
        }
        Edit::Overwrite => {
            repo.overwrite(
                "edited",
                "/data",
                POSITION as u64,
                &PATCH,
                Some(base.revision),
            )
            .await?;
        }
    }
    let total = report(&label, edit, initial, blocks.stats());
    assert_eq!(repo.view("main").await?.read_file("/data").await?, data);
    assert_eq!(
        repo.view("edited").await?.read_file("/data").await?,
        expected
    );
    Ok(total)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut state = 0xdab2_40cd_7720_b924_u64;
    let data: Vec<u8> = (0..LENGTH)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    println!(
        "edit,chunker,logical_bytes,object_puts,object_gets,pack_written,index_written,pack_read,index_read,total_written,write_amplification"
    );
    for edit in [Edit::Prefix, Edit::Overwrite] {
        let fixed = measure(&data, false, edit).await?;
        let cdc = measure(&data, true, edit).await?;
        assert!(
            cdc < fixed,
            "the matched edit must reduce object-store bytes on this fixture"
        );
    }
    Ok(())
}
