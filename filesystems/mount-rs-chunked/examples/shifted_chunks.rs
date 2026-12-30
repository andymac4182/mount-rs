//! Compare block reuse after inserting a short prefix into a deterministic
//! binary file. Counts logical bytes backed by existing immutable blocks.
//! Actual network traffic depends on how the provider handles duplicate puts.

use mount_rs_chunked::{ChunkedFs, ChunkedOptions};
use mount_rs_core::Result;
use mount_rs_core::driver::FsDriver;
use mount_rs_core::storage::{BlockExtent, MetadataStore, NodeData};
use mount_rs_memory::{MemoryBlockStore, MemoryMetadataStore};
use std::collections::BTreeSet;

async fn extents(metadata: &MemoryMetadataStore) -> Result<Vec<BlockExtent>> {
    let namespace = metadata
        .load()
        .await?
        .namespace
        .expect("initialized volume");
    Ok(namespace
        .nodes
        .values()
        .find_map(|node| match &node.data {
            NodeData::File(layout) => Some(layout.extents.clone()),
            _ => None,
        })
        .expect("one benchmark file"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    const TARGET: usize = 64 * 1024;
    let mut state = 0xdab2_40cd_7720_b924_u64;
    let data: Vec<u8> = (0..8 * 1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let shifted = [b"short prefix\n".as_slice(), &data].concat();
    println!("algorithm,old_bytes,new_bytes,old_blocks,new_blocks,reused_bytes,fresh_bytes");
    for options in [
        ChunkedOptions::fixed("fixed", TARGET)?,
        ChunkedOptions::fastcdc("cdc", TARGET / 4, TARGET, TARGET * 4)?,
    ] {
        let algorithm = options.chunker.config().algorithm;
        let metadata = MemoryMetadataStore::new();
        let fs = ChunkedFs::open(metadata.clone(), MemoryBlockStore::new(), options).await?;
        fs.write_file("/data", &data).await?;
        let before = extents(&metadata).await?;
        let ids = before.iter().map(|e| &e.block).collect::<BTreeSet<_>>();
        fs.write_file("/data", &shifted).await?;
        let after = extents(&metadata).await?;
        assert_eq!(fs.read_file("/data").await?, shifted);
        let reused: u64 = after
            .iter()
            .filter(|e| ids.contains(&e.block))
            .map(|e| e.length)
            .sum();
        println!(
            "{algorithm},{},{},{},{},{reused},{}",
            data.len(),
            shifted.len(),
            before.len(),
            after.len(),
            shifted.len() as u64 - reused
        );
        fs.shutdown().await?;
    }
    Ok(())
}
