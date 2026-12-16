//! Synchronous, single-host storage for independently owned volumes.
//!
//! One private directory per volume. The two stores share a random volume
//! identity, a lifetime lock and a small pool of blocking workers. Blocks
//! reach fsync before their identifiers are returned. Namespace revisions
//! and writer leases are checksummed records in a separate journal.
//!
//! Use only on a trusted local filesystem with process locks, atomic
//! rename and working file and directory fsync. On macOS the barrier is
//! POSIX fsync (as in SQLite FULL with fullfsync off). Online page reuse
//! requires coordination with the exclusive filesystem. A filesystem
//! unlink alone never proves a block is unused.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod blocks;
mod disk;
mod log;
mod metadata;
pub mod offline;
mod workers;

#[cfg(test)]
mod tests;

pub use blocks::JournalBlocks;
pub use metadata::{JournalMetadata, Reclaimer, Recycling};

use mount_rs_core::{ErrorCode, FsError, Result};
use std::path::Path;
use std::sync::Arc;

/// Maximum size of a single immutable block.
pub const MAX_BLOCK_BYTES: usize = 16 * 1024 * 1024;

/// Appends start on fresh pages, including after an interrupted write.
const PAGE: u64 = 4096;
type Volume = [u8; 16];

/// Open both halves of an exclusive volume. An absent final directory is
/// created under an existing, trusted parent. Existing directories must
/// contain a complete volume. The lock lasts until both stores and any
/// jobs already submitted by them have gone away.
///
/// The optional limit counts the block header and allocated payload pages.
/// Allow additional space for the journal, checkpoint and filesystem.
pub async fn open(
    directory: impl AsRef<Path>,
    block_max_bytes: Option<u64>,
) -> Result<(JournalMetadata, JournalBlocks)> {
    open_inner(directory.as_ref(), block_max_bytes, None).await
}

/// Open a previously enrolled volume. Never create a missing directory
/// or recover the log of a volume belonging to a different drive.
pub async fn open_existing(
    directory: impl AsRef<Path>,
    block_max_bytes: Option<u64>,
    expected_volume_id: [u8; 16],
) -> Result<(JournalMetadata, JournalBlocks)> {
    open_inner(
        directory.as_ref(),
        block_max_bytes,
        Some(expected_volume_id),
    )
    .await
}

/// As [open] or [open_existing], with a coordinator for recycling pages
/// belonging to unreachable blocks. Connect the receiver to the owning
/// filesystem's lifecycle gate before admitting traffic. Only use this
/// option when that owner can account for *all* outstanding references.
pub async fn open_with_reuse(
    directory: impl AsRef<Path>,
    block_max_bytes: Option<u64>,
    expected_volume_id: Option<[u8; 16]>,
    reuse_after_bytes: u64,
) -> Result<(JournalMetadata, JournalBlocks, Recycling)> {
    if reuse_after_bytes < PAGE {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("journal reuse threshold must fit one page"));
    }
    let (mut metadata, blocks) =
        open_inner(directory.as_ref(), block_max_bytes, expected_volume_id).await?;
    let recycling = metadata.enable_reuse(reuse_after_bytes)?;
    Ok((metadata, blocks, recycling))
}

async fn open_inner(
    directory: &Path,
    block_max_bytes: Option<u64>,
    expected_volume_id: Option<Volume>,
) -> Result<(JournalMetadata, JournalBlocks)> {
    if block_max_bytes.is_some_and(|n| n < 2 * PAGE) {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("journal block limit must fit the header and a block"));
    }
    let directory = directory.to_owned();
    let workers = workers::Workers::shared()?;
    let (pack, log) = workers
        .metadata
        .run(move || {
            let access = if expected_volume_id.is_some() {
                disk::Access::Existing
            } else {
                disk::Access::Serve
            };
            let files = disk::Files::open(&directory, access)?;
            let pack = Arc::new(blocks::Pack::open(
                files.directory.clone(),
                files.blocks,
                files.access,
                block_max_bytes,
            )?);
            if expected_volume_id.is_some_and(|id| id != pack.volume) {
                return Err(invalid("local journal volume ID does not match this drive"));
            }
            let log = log::Journal::open(files.directory, files.metadata, files.access, &pack)?;
            // Also complete an interrupted creation on reopen. Never infer
            // "empty volume" from a missing header, file or journal record.
            disk::sync(&files.parent)?;
            Ok((pack, log))
        })
        .await?;
    Ok((
        JournalMetadata::new(log, pack.clone(), workers.clone()),
        JournalBlocks::new(pack, workers),
    ))
}

fn invalid(why: &'static str) -> FsError {
    FsError::new(ErrorCode::Eio).with_message(why)
}

fn overflow() -> FsError {
    FsError::new(ErrorCode::Eoverflow).with_syscall("journal counter")
}
