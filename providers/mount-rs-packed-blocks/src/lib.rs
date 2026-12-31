//! Content-addressed blocks stored in immutable object packs.
//!
//! Clones share one bounded staging buffer. A successful [BlockStore::put]
//! makes the block readable to those clones. [BlockStore::flush] uploads the
//! bytes before publishing their locations with a conditional index update.
//! Dropping the final clone discards unflushed writes. The backing store must
//! implement atomic Create and Update with strong read-after-write semantics.
//!
//! Use a dedicated prefix. Only the repository coordinator may delete blocks
//! or reconcile against the union of *all* branches, pins and pending commits.
//! See the crate README for the on-disk layout and maintenance protocol.

mod catalog;
#[cfg(feature = "signed-reads")]
mod direct_read;
mod local;
mod maintenance;
mod read;
mod worker;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use catalog::{Catalog, Location, Rows};
use mount_rs_core::park_cell::ParkCell;
use mount_rs_core::storage::{
    BlockId, BlockInput, BlockRead, BlockReconcileReport, BlockStore, ConcurrentBackingId,
    SharedBlockWriter,
};
use mount_rs_core::turn_gate::{Turn, TurnGate};
use mount_rs_core::{ErrorCode, FsError, Result};
use object_store::path::Path;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};
use sha2::{Digest, Sha256};

#[cfg(feature = "signed-reads")]
pub use direct_read::SignedPackRead;
pub use maintenance::CompactionReport;
pub use worker::{CompactionStatus, CompactionWorker};

const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_MEMBERS: usize = 4096;
const MAX_ATTEMPTS: usize = 16;
const PACK_HEADER: &[u8] = b"MRP1";
const HEADER_LEN: u64 = PACK_HEADER.len() as u64;

/// A pack is sealed when either the byte or entry bound is reached.
/// Each block is indivisible. A block over the target (at most 64 MiB)
/// gets its own pack. These settings can change between opens.
#[derive(Clone, Copy, Debug)]
pub struct PackOptions {
    pub target_bytes: usize,
    pub max_members: usize,
    /// Maximum unused gap to bridge in a single ranged read.
    pub coalesce_gap_bytes: usize,
}

impl Default for PackOptions {
    fn default() -> Self {
        Self {
            target_bytes: 4 * 1024 * 1024,
            max_members: MAX_MEMBERS,
            coalesce_gap_bytes: 4096,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct PackStats {
    pub pack_puts: u64,
    pub pack_gets: u64,
    pub pack_bytes_written: u64,
    pub pack_bytes_read: u64,
    pub index_gets: u64,
    pub index_puts: u64,
    pub index_bytes_written: u64,
    pub index_bytes_read: u64,
    pub conflicts: u64,
    pub deduplicated: u64,
    pub pending_blocks: u64,
    pub pending_bytes: u64,
}

#[derive(Default)]
struct Counters {
    pack_puts: AtomicU64,
    pack_gets: AtomicU64,
    pack_bytes_written: AtomicU64,
    pack_bytes_read: AtomicU64,
    index_gets: AtomicU64,
    index_puts: AtomicU64,
    index_bytes_written: AtomicU64,
    index_bytes_read: AtomicU64,
    conflicts: AtomicU64,
    deduplicated: AtomicU64,
    pending_blocks: AtomicU64,
    pending_bytes: AtomicU64,
}

#[derive(Clone)]
pub struct PackedBlockStore {
    inner: Arc<Inner>,
}

struct Inner {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    durable: bool,
    options: PackOptions,
    // Writers serialize across the remote publication barrier. Readers only
    // hold a local lock to inspect staged bytes and never wait on object I/O.
    writer: TurnGate,
    compacting: AtomicBool,
    pending: ParkCell<Pending>,
    cached: ParkCell<Option<Arc<Catalog>>>,
    local_root: Option<std::path::PathBuf>,
    publisher: Option<std::path::PathBuf>,
    identity: OnceLock<ConcurrentBackingId>,
    stats: Counters,
}

/// Preserve insertion order for sequential reads, regardless of hash order.
#[derive(Clone, Default)]
struct Pending {
    order: Vec<BlockId>,
    data: BTreeMap<BlockId, Bytes>,
    bytes: usize,
}

impl Pending {
    fn should_seal(&self, options: PackOptions, next: usize) -> bool {
        !self.order.is_empty()
            && (self.bytes + next > options.target_bytes || self.order.len() >= options.max_members)
    }

    fn add(&mut self, id: BlockId, data: Bytes) {
        self.order.push(id.clone());
        self.bytes += data.len();
        self.data.insert(id, data);
    }

    fn update_stats(&self, stats: &Counters) {
        stats
            .pending_bytes
            .store(self.bytes as u64, Ordering::Relaxed);
        stats
            .pending_blocks
            .store(self.order.len() as u64, Ordering::Relaxed);
    }
}

impl PackedBlockStore {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: impl AsRef<str>,
        durable: bool,
        options: PackOptions,
    ) -> Result<Self> {
        let prefix = Path::parse(prefix).map_err(|_| invalid("invalid pack prefix"))?;
        if prefix.as_ref().is_empty()
            || !(1..=MAX_BYTES).contains(&options.target_bytes)
            || !(1..=MAX_MEMBERS).contains(&options.max_members)
            || options.coalesce_gap_bytes > MAX_BYTES
        {
            return Err(invalid("invalid pack scope or limits"));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                store,
                prefix: prefix.join("_mount-rs-packs-v1"),
                durable,
                options,
                writer: TurnGate::new(),
                compacting: AtomicBool::new(false),
                pending: ParkCell::new(Pending::default()),
                cached: ParkCell::new(None),
                local_root: None,
                publisher: None,
                identity: OnceLock::new(),
                stats: Counters::default(),
            }),
        })
    }

    /// Counters are shared by clones. GET and PUT counts include attempts
    /// (including conditional checks). Byte counts include completed transfers.
    pub fn stats(&self) -> PackStats {
        let stats = &self.inner.stats;
        PackStats {
            pack_puts: stats.pack_puts.load(Ordering::Relaxed),
            pack_gets: stats.pack_gets.load(Ordering::Relaxed),
            pack_bytes_written: stats.pack_bytes_written.load(Ordering::Relaxed),
            pack_bytes_read: stats.pack_bytes_read.load(Ordering::Relaxed),
            index_gets: stats.index_gets.load(Ordering::Relaxed),
            index_puts: stats.index_puts.load(Ordering::Relaxed),
            index_bytes_written: stats.index_bytes_written.load(Ordering::Relaxed),
            index_bytes_read: stats.index_bytes_read.load(Ordering::Relaxed),
            conflicts: stats.conflicts.load(Ordering::Relaxed),
            deduplicated: stats.deduplicated.load(Ordering::Relaxed),
            pending_blocks: stats.pending_blocks.load(Ordering::Relaxed),
            pending_bytes: stats.pending_bytes.load(Ordering::Relaxed),
        }
    }

    fn domain(&self, binding: ConcurrentBackingId) -> Path {
        self.inner.prefix.clone().join(binding.to_hex())
    }

    async fn stage(&self, gate: &Turn<'_>, bytes: &[u8]) -> Result<BlockId> {
        if bytes.len() > MAX_BYTES {
            return Err(FsError::new(ErrorCode::Efbig).with_message("packed block exceeds 64 MiB"));
        }
        let id = block_id(bytes);
        let options = self.inner.options;
        let (existing, full) = {
            let pending = self.inner.pending.lock().unwrap();
            (
                pending.data.get(&id).cloned(),
                pending.should_seal(options, bytes.len()),
            )
        };
        if let Some(existing) = existing {
            if existing.as_ref() != bytes {
                return Err(FsError::backend("duplicate block ID names different bytes"));
            }
            self.inner
                .stats
                .deduplicated
                .fetch_add(1, Ordering::Relaxed);
            return Ok(id);
        }
        if full {
            self.drain(gate).await?;
        }
        let owned = Bytes::copy_from_slice(bytes);
        let seal = {
            let mut pending = self.inner.pending.lock().unwrap();
            pending.add(id.clone(), owned);
            pending.update_stats(&self.inner.stats);
            pending.bytes >= options.target_bytes || pending.order.len() == options.max_members
        };
        if seal {
            self.drain(gate).await?;
        }
        Ok(id)
    }

    /// Keep the staged bytes until a successful root update, including across
    /// cancellation and ambiguous responses. Every retry starts with a fresh
    /// catalog and fresh object names (required by the sweep fence).
    async fn drain(&self, _gate: &Turn<'_>) -> Result<()> {
        // Cloning the Bytes handles pins their storage while reads proceed.
        let pending = self.inner.pending.lock().unwrap().clone();
        if pending.order.is_empty() {
            return Ok(());
        }
        // Acquire before reading the root. Otherwise N processes can all
        // upload the same generation's successor, discarding N-1 packs.
        // The conditional update below still fences compaction, older
        // clients, independent catalogs and detached in-flight operations.
        let _publisher = self.publication_turn().await?;
        for attempt in 0..MAX_ATTEMPTS {
            if attempt != 0 {
                // Different hosts cannot share an advisory file lock. Avoid
                // repeatedly issuing their expensive retries in lockstep.
                let window = 1000_u64 << (attempt - 1).min(7);
                let jitter = uuid::Uuid::new_v4().as_u64_pair().0 % window;
                async_io::Timer::after(Duration::from_micros(window + jitter)).await;
            }
            let before = self.catalog(true, false).await?;
            let mut fresh = Pending::default();
            let mut existing = Vec::new();
            for id in &pending.order {
                if let Some(location) = before.lookup(id) {
                    existing.push((id, location));
                } else {
                    fresh.add(id.clone(), pending.data[id].clone());
                }
            }
            // An existing entry must still refer to valid bytes. A damaged
            // object is an I/O error, not a successful deduplication.
            let duplicates = existing.len();
            let verified = self
                .fetch(before.binding(), existing, |id, data| {
                    if data != pending.data[id].as_ref() {
                        return Err(FsError::backend("duplicate block ID names different bytes"));
                    }
                    Ok(())
                })
                .await;
            if let Err(error) = verified {
                if error.is(ErrorCode::Enoent) {
                    // A compactor can retire a pack between index lookup and
                    // verification. Retry only if its replacement was published.
                    if self.catalog(false, false).await?.generation() != before.generation() {
                        continue;
                    }
                    return Err(FsError::backend("indexed duplicate has no stored bytes"));
                }
                return Err(error);
            }
            if !fresh.order.is_empty() {
                let rows = self.upload(before.binding(), &fresh).await?;
                let mut after = (*before).clone();
                self.append(&mut after, rows).await?;
                if !self.publish(after).await? {
                    continue;
                }
            }
            self.inner
                .stats
                .deduplicated
                .fetch_add(duplicates as u64, Ordering::Relaxed);
            let mut pending = self.inner.pending.lock().unwrap();
            *pending = Pending::default();
            pending.update_stats(&self.inner.stats);
            return Ok(());
        }
        Err(contended())
    }

    async fn upload(&self, binding: ConcurrentBackingId, pack: &Pending) -> Result<Rows> {
        let key = unique();
        let mut records = BTreeMap::new();
        let mut offset = HEADER_LEN;
        let mut body = Vec::with_capacity(1 + pack.order.len());
        body.push(Bytes::from_static(PACK_HEADER));
        for id in &pack.order {
            let data = &pack.data[id];
            let length = data.len() as u64;
            body.push(data.clone());
            records.insert(
                id.clone(),
                Location {
                    key: key.clone(),
                    offset,
                    length,
                },
            );
            offset += length;
        }
        let path = self.domain(binding).join("data").join(key);
        self.inner.stats.pack_puts.fetch_add(1, Ordering::Relaxed);
        self.inner
            .store
            .put_opts(
                &path,
                body.into_iter().collect::<PutPayload>(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .map_err(io)?;
        self.inner
            .stats
            .pack_bytes_written
            .fetch_add(offset, Ordering::Relaxed);
        Ok(records)
    }
}

#[async_trait]
impl SharedBlockWriter for PackedBlockStore {
    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.put(bytes).await
    }

    fn accepts_batches(&self) -> bool {
        true
    }

    async fn try_put_batch(&self, parts: &[BlockInput<'_>]) -> Result<Option<Vec<BlockId>>> {
        // Decline overlarge groups before accepting any part. The ordinary
        // put path still seals on the same byte and member boundaries.
        if parts.len() > MAX_MEMBERS {
            return Ok(None);
        }
        let mut ids = Vec::with_capacity(parts.len());
        let gate = self.inner.writer.lock().await;
        for input in parts {
            ids.push(self.stage(&gate, input.as_ref()).await?);
        }
        self.drain(&gate).await?;
        Ok(Some(ids))
    }
}

#[async_trait]
impl BlockStore for PackedBlockStore {
    fn durable(&self) -> bool {
        self.inner.durable
    }

    fn uses_sha256_block_ids(&self) -> bool {
        true
    }

    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        self.authority(true).await
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        let binding = self.authority(false).await.map_err(|error| {
            if error.is(ErrorCode::Enoent) {
                stale()
            } else {
                error
            }
        })?;
        if binding != expected {
            return Err(stale());
        }
        Ok(())
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        validate_id(id)?;
        self.remote_get(id, true).await
    }

    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        Some(self)
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        let gate = self.inner.writer.lock().await;
        self.stage(&gate, bytes).await
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        validate_id(id)?;
        let staged = self.inner.pending.lock().unwrap().data.get(id).cloned();
        if let Some(data) = staged {
            return Ok(data.to_vec());
        }
        self.remote_get(id, false).await
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        self.read_batch(&mut [BlockRead { id, offset, buffer }])
            .await
    }

    fn read_batch_size(&self) -> usize {
        128
    }

    async fn read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        self.read_many(reads).await
    }

    async fn flush(&self) -> Result<()> {
        let gate = self.inner.writer.lock().await;
        self.drain(&gate).await
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        self.remove(id).await
    }

    async fn reconcile(
        &self,
        live: &BTreeSet<BlockId>,
        grace: Duration,
    ) -> Result<BlockReconcileReport> {
        self.collect(live, grace).await
    }
}

fn block_id(bytes: &[u8]) -> BlockId {
    BlockId(format!("b{}", hex::encode(Sha256::digest(bytes))))
}

fn validate_id(id: &BlockId) -> Result<()> {
    if !id.0.strip_prefix('b').is_some_and(|s| canonical(s, 64)) {
        return Err(invalid("invalid packed block ID"));
    }
    Ok(())
}

fn unique() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn canonical(text: &str, length: usize) -> bool {
    text.len() == length
        && text
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

fn invalid(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Einval).with_message(message)
}

fn stale() -> FsError {
    FsError::new(ErrorCode::Estale).with_message("packed block authority is missing or changed")
}

fn contended() -> FsError {
    FsError::new(ErrorCode::Eagain).with_message("packed block catalog changed repeatedly")
}

fn io(error: object_store::Error) -> FsError {
    match error {
        object_store::Error::NotFound { .. } => FsError::new(ErrorCode::Enoent),
        object_store::Error::NotSupported { .. } | object_store::Error::NotImplemented { .. } => {
            FsError::enotsup("packed object operation")
        }
        _ => FsError::backend("packed object I/O failed"),
    }
}
