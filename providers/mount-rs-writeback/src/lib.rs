//! Bounded asynchronous uploads for SHA-256 addressed immutable blocks.
//!
//! Open one [WritebackStore] per exclusive branch, outermost in the provider
//! stack. Use a verified backing ID and a stable, never-reused scope (for
//! example a repository UUID plus a branch UUID). The repository must prevent
//! re-opening without its journal, and retain uncommitted objects across GC,
//! until recovery or a final clean shutdown.
//!
//! Memory and local modes require ChunkedFs exclusive writeback. In either
//! mode syncfs, fsync and shutdown still await remote durability barriers.
//! Remote mode is write-through and should use ChunkedFs writeback disabled.
//! The journal directory requires a private, local filesystem with advisory
//! file locks and durable SQLite commits. See the crate README for recovery.

mod journal;
mod namespace;
mod queue;

use async_trait::async_trait;
pub use journal::JournalGuard;
use mount_rs_core::storage::{
    BlockExtent, BlockId, BlockRead, BlockReconcileReport, BlockStore, ConcurrentBackingId,
    FencedBlockFlush, NamespaceWriteback, SharedBlock, SharedBlockWriter, copy_block_range,
};
use mount_rs_core::{ErrorCode, FsError, Result};
use queue::{Queue, Workers};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// The durability boundary at which a write may be acknowledged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Durability {
    /// Lost if the process stops before remote commit.
    Memory,
    /// Survives process failure on a host retaining the journal directory.
    LocalJournal(PathBuf),
    /// Wait for the backing store's block barrier on each put.
    Remote,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WritebackOptions {
    pub durability: Durability,
    /// Dirty payloads plus a fixed bookkeeping charge per outstanding block.
    pub max_dirty_bytes: usize,
    pub upload_concurrency: usize,
    /// Aggregate across workers and upload retries. None means unlimited.
    pub bytes_per_second: Option<u64>,
    /// A single larger block still fits if it passes the dirty byte budget.
    pub max_batch_bytes: usize,
    pub max_batch_blocks: usize,
    /// Allow nearby writes to join an immutable object pack. An explicit
    /// flush or a full dirty budget ends the delay for pending blocks.
    pub coalesce: Duration,
    /// Timeout for each provider attempt, excluding rate limiting.
    pub upload_timeout: Duration,
    /// Retries after the first attempt. The queue retains failures until retry.
    pub max_retries: u32,
    /// None selects manual publication by sync, shutdown or reconciliation.
    pub publication_interval: Option<Duration>,
}

impl Default for WritebackOptions {
    fn default() -> Self {
        Self {
            durability: Durability::Memory,
            max_dirty_bytes: 64 * 1024 * 1024,
            upload_concurrency: 4,
            bytes_per_second: None,
            max_batch_bytes: 4 * 1024 * 1024,
            max_batch_blocks: 256,
            coalesce: Duration::from_millis(2),
            upload_timeout: Duration::from_secs(60),
            max_retries: 3,
            publication_interval: Some(Duration::from_secs(1)),
        }
    }
}

impl WritebackOptions {
    pub fn validate(&self) -> Result<()> {
        if self.max_dirty_bytes <= queue::ENTRY_CHARGE
            || !(1..=128).contains(&self.upload_concurrency)
            || self.max_batch_bytes == 0
            || self.max_batch_blocks == 0
            || self.bytes_per_second == Some(0)
            || self.max_retries > 32
            || self.upload_timeout.is_zero()
            || self.publication_interval.is_some_and(|v| v.is_zero())
        {
            return Err(FsError::new(ErrorCode::Einval).with_message("invalid writeback limits"));
        }
        Ok(())
    }
}

/// Point-in-time per-store counters. Uploaded bytes count completed logical
/// payloads, irrespective of compression or de-duplication by the provider.
#[derive(Clone, Debug, Default)]
pub struct WritebackStatus {
    pub pending_blocks: usize,
    pub pending_bytes: usize,
    pub pending_namespace: bool,
    pub charged_bytes: usize,
    pub uploading_blocks: usize,
    pub uploaded_blocks: u64,
    pub uploaded_bytes: u64,
    pub recovered_blocks: u64,
    pub retries: u64,
    pub backpressure_waits: u64,
    pub last_error: Option<FsError>,
}

/// Matches object-store and packed-block provider IDs.
pub fn content_id(bytes: &[u8]) -> BlockId {
    BlockId(format!("b{}", hex::encode(Sha256::digest(bytes))))
}

pub struct WritebackStore<B> {
    // Never give workers a reference to their own lifetime guard. Dropping
    // the last client stops workers even during a stalled provider call.
    workers: Arc<Workers>,
    queue: Arc<Queue<B>>,
}

impl<B> Clone for WritebackStore<B> {
    fn clone(&self) -> Self {
        Self {
            workers: Arc::clone(&self.workers),
            queue: Arc::clone(&self.queue),
        }
    }
}

impl<B: BlockStore + 'static> WritebackStore<B> {
    /// Open or create one scoped queue. Recovered blocks can begin uploading
    /// immediately. Only a fenced metadata owner can publish their namespace.
    pub async fn open(
        backing: B,
        authority: ConcurrentBackingId,
        scope: impl Into<String>,
        options: WritebackOptions,
    ) -> Result<Self> {
        Self::open_inner(backing, authority, scope.into(), options, None).await
    }

    /// Attach an exclusively locked journal after durably reserving it in the
    /// repository. Retain a clone of the guard to seal it after final sync.
    pub async fn open_prepared(
        backing: B,
        authority: ConcurrentBackingId,
        scope: impl Into<String>,
        options: WritebackOptions,
        guard: JournalGuard,
    ) -> Result<Self> {
        Self::open_inner(backing, authority, scope.into(), options, Some(guard)).await
    }

    async fn open_inner(
        backing: B,
        authority: ConcurrentBackingId,
        scope: String,
        options: WritebackOptions,
        guard: Option<JournalGuard>,
    ) -> Result<Self> {
        options.validate()?;
        if scope.is_empty()
            || scope.contains('\0')
            || tokio::runtime::Handle::try_current().is_err()
        {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("writeback requires a stable scope and a Tokio runtime"));
        }
        if !backing.uses_sha256_block_ids() || backing.namespace_writeback().is_some() {
            return Err(FsError::enotsup(
                "writeback requires SHA-256 block IDs without nested writeback",
            ));
        }
        if !backing.durable() && options.durability != Durability::Memory {
            return Err(FsError::enotsup(
                "durable writeback requires durable backing blocks",
            ));
        }
        if guard.is_some() && !matches!(options.durability, Durability::LocalJournal(_)) {
            return Err(
                FsError::new(ErrorCode::Einval).with_message("recovery needs a journal directory")
            );
        }
        backing.verify_concurrent_backing(authority).await?;
        let queue = Queue::open(backing, authority, scope, options, guard).await?;
        let workers = Arc::new(queue.spawn());
        Ok(Self { workers, queue })
    }

    pub fn status(&self) -> WritebackStatus {
        self.queue.status()
    }

    /// Restart failed uploads and wait for the current dirty set. A
    /// coordinator with an uncertain metadata outcome still needs a reopen.
    pub async fn retry(&self) -> Result<()> {
        self.queue.resume();
        self.flush().await
    }
}

#[async_trait]
impl<B: BlockStore + 'static> SharedBlockWriter for WritebackStore<B> {
    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.queue.admit(bytes, Some(bytes)).await
    }
}

#[async_trait]
impl<B: BlockStore + 'static> BlockStore for WritebackStore<B> {
    fn repository_id(&self) -> Option<&str> {
        self.queue.backing.repository_id()
    }

    fn durable(&self) -> bool {
        self.queue.backing.durable()
    }

    fn uses_sha256_block_ids(&self) -> bool {
        true
    }

    fn namespace_writeback(&self) -> Option<&dyn NamespaceWriteback> {
        (self.queue.options.durability != Durability::Remote)
            .then_some(self as &dyn NamespaceWriteback)
    }

    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        Some(self)
    }

    fn put_includes_flush_barrier(&self) -> bool {
        self.queue.options.durability == Durability::Remote
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        if expected != self.queue.authority {
            return Err(FsError::new(ErrorCode::Estale));
        }
        self.queue.backing.verify_concurrent_backing(expected).await
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.queue.backing.get_for_migration(id).await
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.queue.admit(bytes, None).await
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        match self.queue.pending(id) {
            Some(bytes) => Ok(bytes.as_ref().clone()),
            None => self.queue.backing.get(id).await,
        }
    }

    fn try_share_blocks(&self, extents: &[BlockExtent]) -> Option<Vec<SharedBlock>> {
        if let Some(pinned) = extents
            .iter()
            .map(|extent| {
                let bytes = self.queue.pending(&extent.block)?;
                (extent.block_offset == 0 && extent.length == bytes.len() as u64)
                    .then_some(SharedBlock(bytes))
            })
            .collect::<Option<Vec<_>>>()
        {
            return Some(pinned);
        }
        self.queue.backing.try_share_blocks(extents)
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        match self.queue.pending(id) {
            Some(bytes) => copy_block_range(&bytes, offset, buffer),
            None => self.queue.backing.read_into(id, offset, buffer).await,
        }
    }

    fn read_batch_size(&self) -> usize {
        self.queue.backing.read_batch_size()
    }

    async fn read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        // Retain range coalescing for clean reads, including mixed dirty tails.
        let mut clean = Vec::new();
        for read in reads {
            if let Some(bytes) = self.queue.pending(read.id) {
                copy_block_range(&bytes, read.offset, read.buffer)?;
            } else {
                clean.push(BlockRead {
                    id: read.id,
                    offset: read.offset,
                    buffer: read.buffer,
                });
            }
        }
        if clean.is_empty() {
            Ok(())
        } else {
            self.queue.backing.read_batch(&mut clean).await
        }
    }

    async fn flush(&self) -> Result<()> {
        self.queue.flush().await.map(drop)
    }

    async fn flush_for_commit(
        &self,
        expected: Option<ConcurrentBackingId>,
    ) -> Result<Option<FencedBlockFlush>> {
        if expected.is_some_and(|id| id != self.queue.authority) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        // The queue always drains its captured prefix before asking the
        // backing for a barrier and a fresh identity check.
        self.queue.flush().await
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        let _guard = self.queue.maintenance().await?;
        self.queue.backing.delete(id).await
    }

    async fn reconcile(
        &self,
        live: &BTreeSet<BlockId>,
        grace: Duration,
    ) -> Result<BlockReconcileReport> {
        let _guard = self.queue.maintenance().await?;
        self.queue.backing.reconcile(live, grace).await
    }
}
