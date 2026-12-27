//! Immutable, verified extents in a page-aligned file. Publication of
//! a block ID waits for the entire group to reach the fsync barrier.
mod reuse;

use crate::{MAX_BLOCK_BYTES, PAGE, Volume, disk, invalid, overflow, workers::Workers};
use async_trait::async_trait;
use mount_rs_core::park_cell::ParkCell;
use mount_rs_core::storage::{BlockInput, write_group};
use mount_rs_core::{
    ErrorCode, FsError, Result,
    storage::{BlockFlushTarget, BlockId, BlockStore, Namespace, NodeData, NodeMetadata},
};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

const MAGIC: &[u8; 8] = b"MRPACK01";
const ID_LEN: usize = 1 + 32 + 16 + 8 + 64;

// The ID has a fixed-width, lower-case SHA-256 suffix. Comparing the
// encoded digest on a read needs no heap allocation.
fn digest_hex(digest: &sha2::digest::Output<Sha256>) -> [u8; 64] {
    let mut out = [0; 64];
    encode_hex(&mut out, digest);
    out
}

fn encode_hex(out: &mut [u8], bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    debug_assert_eq!(out.len(), bytes.len() * 2);
    for (pair, &byte) in out.chunks_exact_mut(2).zip(bytes) {
        pair[0] = HEX[usize::from(byte >> 4)];
        pair[1] = HEX[usize::from(byte & 15)];
    }
}

// The ID sorts by volume, offset, length and digest. Encode fixed-width
// integers in big-endian order to keep the on-disk format unchanged.
fn block_id(volume: Volume, at: u64, len: u32, digest: &sha2::digest::Output<Sha256>) -> BlockId {
    let mut id = vec![0; ID_LEN];
    id[0] = b'j';
    encode_hex(&mut id[1..33], &volume);
    encode_hex(&mut id[33..49], &at.to_be_bytes());
    encode_hex(&mut id[49..57], &len.to_be_bytes());
    encode_hex(&mut id[57..], digest);
    BlockId(String::from_utf8(id).expect("ASCII hexadecimal digits"))
}

pub(crate) struct Pack {
    directory: Arc<disk::Directory>,
    file: File,
    pub volume: Volume,
    // All references in a pack must use this exact canonical prefix.
    prefix: [u8; 33],
    // Actual end of acknowledged data, excluding padding after the last
    // extent. Only the single active append turn advances this counter.
    end: AtomicU64,
    limit: u64,
    allow_overlap: bool,
    reuse: OnceLock<reuse::Tracker>,
    // Scheduling only. Every batch still owns the sole append turn.
    batch_turns: AtomicU8,
    failed: AtomicBool,
    #[cfg(test)]
    commits: AtomicU64,
}

struct Address {
    at: u64,
    len: usize,
}

fn bad_id() -> FsError {
    invalid("invalid local journal block reference")
}

// Only after validating lower-case hex. The low nibble is the
// digit, or 1..=6 for a..=f. Only letters set bit 6, so add 9.
fn hex_value(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |acc, &b| {
        let digit = (b & 15) + 9 * (b >> 6);
        (acc << 4) | u64::from(digit)
    })
}

impl Pack {
    pub fn open(
        directory: Arc<disk::Directory>,
        file: File,
        access: disk::Access,
        limit: Option<u64>,
    ) -> Result<Self> {
        let mut page = [0; PAGE as usize];
        if access == disk::Access::Create {
            page[..8].copy_from_slice(MAGIC);
            page[8..24].copy_from_slice(&disk::identity()?);
            let sum = Sha256::digest(&page[..24]);
            page[24..56].copy_from_slice(&sum);
            file.write_all_at(&page, 0).map_err(disk::io)?;
        } else {
            file.read_exact_at(&mut page, 0).map_err(disk::io)?;
            if !page.starts_with(MAGIC)
                || page[24..56] != Sha256::digest(&page[..24])[..]
                || page[56..].iter().any(|b| *b != 0)
            {
                return Err(invalid("invalid journal block header"));
            }
        }
        if access != disk::Access::Inspect {
            disk::sync(&file)?;
        }
        let end = file.metadata().map_err(disk::io)?.len();
        let mut volume = [0; 16];
        volume.copy_from_slice(&page[8..24]);
        let mut prefix = [b'j'; 33];
        encode_hex(&mut prefix[1..], &volume);
        Ok(Self {
            directory,
            file,
            volume,
            prefix,
            end: AtomicU64::new(end),
            allow_overlap: limit.is_none(),
            limit: limit.unwrap_or(u64::MAX).min(i64::MAX as u64),
            reuse: OnceLock::new(),
            batch_turns: AtomicU8::new(0),
            failed: AtomicBool::new(false),
            #[cfg(test)]
            commits: AtomicU64::new(0),
        })
    }

    // Block and metadata submissions share this finite allowance. Consume
    // it even when the ordinary queue is empty, so a burst cannot give
    // subsequent deletes priority indefinitely. No I/O depends on it.
    pub(super) fn take_batch_turn(&self) -> bool {
        self.batch_turns
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
    }

    fn healthy(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(invalid("journal block append failed"));
        }
        Ok(())
    }

    // Fixed width and lower case so an extent has exactly one cache key.
    fn address(&self, id: &BlockId) -> Result<Address> {
        let s = &id.0;
        if s.len() != ID_LEN
            || !s.as_bytes().starts_with(&self.prefix)
            || !s.as_bytes()[33..]
                .iter()
                // Check the fixed-length field in one pass without
                // branching on every digit of a random SHA-256 digest.
                .fold(true, |valid, b| {
                    valid & (b.is_ascii_digit() | (b'a'..=b'f').contains(b))
                })
        {
            return Err(bad_id());
        }

        let at = hex_value(&s.as_bytes()[33..49]);
        let len = hex_value(&s.as_bytes()[49..57]) as usize;
        if len > MAX_BLOCK_BYTES
            || at < PAGE
            || !at.is_multiple_of(PAGE)
            || at
                .checked_add(len.max(1) as u64)
                .is_none_or(|n| n > self.end.load(Ordering::Acquire))
        {
            return Err(bad_id());
        }
        Ok(Address { at, len })
    }

    pub fn check_references(&self, ns: &Namespace) -> Result<()> {
        self.check_update(None, ns)
    }

    /// Both import and recovery verify the whole namespace. Only the
    /// locked, previously verified revision can be a publication base.
    /// Unchanged extents stay live even when the free list is rebuilt.
    /// Always check the pack itself, including on metadata-only updates.
    pub fn check_update(&self, previous: Option<&Namespace>, ns: &Namespace) -> Result<()> {
        self.check_prefix()?;
        let Some(previous) = previous else {
            for (_, node) in &ns.nodes {
                self.check_node(node)?;
            }
            return Ok(());
        };
        let mut checked = Ok(());
        previous.nodes.differences(&ns.nodes, |_, _, node| {
            if let Some(node) = node {
                checked = self.check_node(node);
            }
            checked.is_ok()
        });
        checked
    }

    fn check_node(&self, node: &NodeMetadata) -> Result<()> {
        if let NodeData::File(layout) = &node.data {
            for extent in &layout.extents {
                let block = self.address(&extent.block)?;
                if let Some(reuse) = self.reuse.get() {
                    reuse.check(&extent.block)?;
                }
                if extent
                    .block_offset
                    .checked_add(extent.length)
                    .is_none_or(|n| n > block.len as u64)
                {
                    return Err(bad_id());
                }
            }
        }
        Ok(())
    }

    // Another put can be extending the pack during publication or an
    // idle owner's heartbeat. Only the confirmed prefix must be present.
    pub fn check_prefix(&self) -> Result<()> {
        self.healthy()?;
        disk::check_file(
            &self.directory,
            disk::BLOCKS,
            &self.file,
            self.end.load(Ordering::Acquire)..,
        )
        .inspect_err(|_| self.failed.store(true, Ordering::Release))
    }

    pub fn flush(&self) -> Result<()> {
        self.check_prefix()
            .and_then(|()| disk::sync(&self.file))
            .inspect_err(|_| self.failed.store(true, Ordering::Release))
    }

    pub fn read(&self, id: &BlockId) -> Result<Vec<u8>> {
        let Address { at, len } = self.address(id)?;
        let mut bytes = vec![0; len];
        self.file.read_exact_at(&mut bytes, at).map_err(disk::io)?;
        if digest_hex(&Sha256::digest(&bytes)) != id.0.as_bytes()[57..] {
            return Err(invalid("journal block checksum mismatch"));
        }
        Ok(bytes)
    }

    fn write_block(
        &self,
        end: &mut u64,
        bytes: &[u8],
        digest: Option<sha2::digest::Output<Sha256>>,
    ) -> Result<Option<BlockId>> {
        let len = bytes.len();
        if len > MAX_BLOCK_BYTES {
            return Err(FsError::new(ErrorCode::Efbig));
        }
        let size = (len.max(1) as u64).next_multiple_of(PAGE);
        let recycled = match self.reuse.get() {
            Some(reuse) => reuse.reserve(size, self.limit)?,
            None => None,
        };
        let at = match recycled {
            Some(at) => at,
            None => end.checked_next_multiple_of(PAGE).ok_or_else(overflow)?,
        };
        let next = at.checked_add(len.max(1) as u64).ok_or_else(overflow)?;
        if next
            .checked_next_multiple_of(PAGE)
            .is_none_or(|p| p > self.limit)
        {
            // No I/O attempted. A smaller write can still fit.
            return Ok(None);
        }
        let data = if bytes.is_empty() { &[0][..] } else { bytes };
        self.file.write_all_at(data, at).map_err(disk::io)?;
        const { assert!(MAX_BLOCK_BYTES <= u32::MAX as usize) };
        let digest = digest.unwrap_or_else(|| Sha256::digest(bytes));
        *end = next.max(*end);
        Ok(Some(block_id(self.volume, at, len as u32, &digest)))
    }

    // A new offline pack has one private writer and a single barrier
    // before installing the checkpoint. No block ID escapes to a client.
    pub fn copy_block(&mut self, bytes: &[u8]) -> Result<BlockId> {
        let mut end = *self.end.get_mut();
        let id = self
            .write_block(&mut end, bytes, None)?
            .ok_or_else(|| FsError::new(ErrorCode::Enospc))?;
        *self.end.get_mut() = end;
        Ok(id)
    }

    pub fn sync_copy(&mut self) -> Result<()> {
        let end = *self.end.get_mut();
        disk::check_file(&self.directory, disk::BLOCKS, &self.file, end..=end)?;
        disk::sync(&self.file)
    }

    fn append(&self, puts: &mut [Put]) -> Result<()> {
        self.healthy()?;
        let old = self.end.load(Ordering::Acquire);
        disk::check_file(&self.directory, disk::BLOCKS, &self.file, old..=old)?;
        if let Some(reuse) = self.reuse.get() {
            reuse.start()?;
        }
        let mut end = old;
        let mut wrote = false;
        for put in puts.iter_mut() {
            let parts = put.submission.parts_mut();
            // An append-only pack cannot reclaim a prefix of a failed group.
            // Check its entire charge in the writer turn, after earlier puts.
            if parts.len() > 1 && self.reuse.get().is_none() {
                // Admission bounds each group to 2048 pages, including empty blocks.
                let pages: u64 = parts
                    .iter()
                    .map(|part| (part.bytes.len().max(1) as u64).div_ceil(PAGE))
                    .sum();
                if pages > (self.limit / PAGE).saturating_sub(end.div_ceil(PAGE)) {
                    continue;
                }
            }
            for part in parts {
                part.id = self.write_block(&mut end, &part.bytes, part.digest)?;
                wrote |= part.id.is_some();
            }
        }
        // A write to a recycled page needs exactly the same publication
        // barrier even when it didn't extend the file.
        if wrote {
            disk::sync(&self.file)?;
            #[cfg(test)]
            self.commits.fetch_add(1, Ordering::Relaxed);
            self.end.store(end, Ordering::Release);
        }
        if let Some(reuse) = self.reuse.get() {
            reuse.finish(puts)?;
        }
        Ok(())
    }
}

enum Payload {
    Owned(Vec<u8>),
    Shared(Arc<Vec<u8>>),
}

impl std::ops::Deref for Payload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Shared(bytes) => bytes,
        }
    }
}

struct Part {
    bytes: Payload,
    digest: Option<sha2::digest::Output<Sha256>>,
    id: Option<BlockId>,
}

enum Submission {
    One(Part, oneshot::Sender<Result<BlockId>>),
    Group(Vec<Part>, oneshot::Sender<Result<Vec<BlockId>>>),
}

impl Submission {
    fn parts(&self) -> &[Part] {
        match self {
            Self::One(part, _) => std::slice::from_ref(part),
            Self::Group(parts, _) => parts,
        }
    }

    fn parts_mut(&mut self) -> &mut [Part] {
        match self {
            Self::One(part, _) => std::slice::from_mut(part),
            Self::Group(parts, _) => parts,
        }
    }

    fn finish(self, commit: Result<()>) {
        let id = |part: Part| part.id.ok_or_else(|| FsError::new(ErrorCode::Enospc));
        match self {
            Self::One(part, reply) => {
                let _ = reply.send(commit.and_then(|()| id(part)));
            }
            Self::Group(parts, reply) => {
                let _ = reply.send(commit.and_then(|()| parts.into_iter().map(id).collect()));
            }
        }
    }
}

// One permit pair and one completion per submission. Keep both charges
// through the barrier, even when the waiting request is canceled.
struct Put {
    submission: Submission,
    _local: OwnedSemaphorePermit,
    _shared: OwnedSemaphorePermit,
}

fn grouped(puts: &[Put]) -> bool {
    puts.len() >= GROUP_SIZE
        || puts
            .iter()
            .map(|p| p.submission.parts().len())
            .sum::<usize>()
            >= GROUP_SIZE
}

#[derive(Default)]
struct Pending {
    scheduled: bool,
    waiting: Vec<Put>,
    // A full pack can reject one block while the rest of the file is
    // still in this queue. All affected callers can wait on one close.
    drained: Option<tokio::sync::watch::Sender<()>>,
}

/// The block half of a [local journal volume](crate::open).
pub struct JournalBlocks(Arc<Writer>);

const LOCAL_PAGES: usize = 32 * 256;
const GROUP_SIZE: usize = 4;
const BATCH_TURNS: u8 = 32;

struct Writer {
    pack: Arc<Pack>,
    workers: Arc<Workers>,
    pending: ParkCell<Pending>,
    pages: Arc<Semaphore>,
}

#[async_trait]
impl mount_rs_core::storage::SharedBlockWriter for JournalBlocks {
    fn overlap_replacements(&self) -> bool {
        // A configured pack limit can leave room for just one
        // replacement. Only use the parallel path without that limit.
        self.0.pack.allow_overlap
    }

    fn accepts_batches(&self) -> bool {
        true
    }

    async fn try_put_batch(&self, parts: &[BlockInput<'_>]) -> Result<Option<Vec<BlockId>>> {
        // Bound both the work and any rounding up to a page per part.
        // A larger group must not wait on impossible semaphore requests.
        if !(2..=64).contains(&parts.len()) {
            return Ok(None);
        }
        let mut pages = 0;
        for part in parts {
            let len = part.as_ref().len();
            if len > MAX_BLOCK_BYTES {
                return Err(FsError::new(ErrorCode::Efbig));
            }
            pages += (len.max(1) as u64).div_ceil(PAGE) as u32;
        }
        if pages > 8 * 256 {
            return Ok(None);
        }
        let local = self
            .0
            .pages
            .clone()
            .acquire_many_owned(pages)
            .await
            .map_err(|_| invalid("journal queue closed"))?;
        let shared = self
            .0
            .workers
            .pages
            .clone()
            .acquire_many_owned(pages)
            .await
            .map_err(|_| invalid("journal workers closed"))?;
        // The worker sees the entire file group on its first turn.
        // Parts never hold permits while waiting to admit their siblings.
        // Under contention overlap at most 256 KiB of hashes with
        // the previous sync. Leave larger blocks on the worker.
        let busy = pages <= 64 && self.0.pages.available_permits() < LOCAL_PAGES - pages as usize;
        let queued = parts
            .iter()
            .map(|part| Part {
                bytes: match part {
                    BlockInput::Shared(owner) if owner.len() == owner.capacity() => {
                        Payload::Shared(Arc::clone(owner))
                    }
                    _ => Payload::Owned(part.as_ref().to_vec()),
                },
                digest: (busy && part.as_ref().len() <= 64 * 1024)
                    .then(|| Sha256::digest(part.as_ref())),
                id: None,
            })
            .collect();
        let (tx, rx) = oneshot::channel();
        self.0
            .enqueue(Put {
                submission: Submission::Group(queued, tx),
                _local: local,
                _shared: shared,
            })
            .await?;
        match rx
            .await
            .map_err(|_| invalid("journal block worker dropped the request"))?
        {
            Err(error) if error.code == ErrorCode::Enospc && self.0.pack.reuse.get().is_some() => {
                self.0.full(error).await
            }
            other => other.map(Some),
        }
    }

    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.queue_put(bytes, Some(bytes)).await
    }
}

impl JournalBlocks {
    async fn queue_put(&self, bytes: &[u8], owner: Option<&Arc<Vec<u8>>>) -> Result<BlockId> {
        if bytes.len() > MAX_BLOCK_BYTES {
            return Err(FsError::new(ErrorCode::Efbig));
        }
        let pages = (bytes.len().max(1) as u64).div_ceil(PAGE) as u32;
        let local = self
            .0
            .pages
            .clone()
            .acquire_many_owned(pages)
            .await
            .map_err(|_| invalid("journal queue closed"))?;
        let shared = self
            .0
            .workers
            .pages
            .clone()
            .acquire_many_owned(pages)
            .await
            .map_err(|_| invalid("journal workers closed"))?;
        let (response, reply) = oneshot::channel();
        // Overlap a bounded hash with work already queued on this
        // drive. For a quiet drive leave it on the blocking writer.
        // Available permits are only a hint. The puts own both their
        // bytes and their permits through the end of the write turn.
        const MAX_INLINE_BYTES: usize = 64 * 1024;
        let busy = self.0.pages.available_permits()
            < LOCAL_PAGES - pages as usize - MAX_INLINE_BYTES / PAGE as usize;
        let digest = (busy && bytes.len() <= MAX_INLINE_BYTES).then(|| Sha256::digest(bytes));
        self.0
            .enqueue(Put {
                submission: Submission::One(
                    Part {
                        bytes: match owner {
                            // A tiny slice of a large allocation cannot consume
                            // more queue memory than its page permits allow.
                            Some(owner) if owner.capacity() == bytes.len() => {
                                Payload::Shared(Arc::clone(owner))
                            }
                            _ => Payload::Owned(bytes.to_vec()),
                        },
                        digest,
                        id: None,
                    },
                    response,
                ),
                _local: local,
                _shared: shared,
            })
            .await?;
        // Drop the reply temporaries before waiting. Otherwise a
        // capacity error inflates the future allocated by every put.
        let full = match reply
            .await
            .map_err(|_| invalid("journal block worker dropped the request"))?
        {
            Err(error) if error.code == ErrorCode::Enospc && self.0.pack.reuse.get().is_some() => {
                error
            }
            result => return result,
        };
        Box::pin(self.0.full(full)).await
    }

    pub(crate) fn new(pack: Arc<Pack>, workers: Arc<Workers>) -> Self {
        Self(Arc::new(Writer {
            pack,
            workers,
            pending: ParkCell::default(),
            pages: Arc::new(Semaphore::new(LOCAL_PAGES)),
        }))
    }
}

impl write_group::WriteQueue for Writer {
    fn submit(self: Arc<Self>) {
        let drained = {
            let mut pending = self.pending.lock_recovered();
            // On failure schedule fences the pack and drops every
            // queued reply, just like a failed post between turns.
            if self.schedule(&mut pending).is_ok() {
                return;
            }
            pending.scheduled = false;
            pending.drained.take()
        };
        drop(drained);
    }
}

impl Writer {
    fn enqueue(self: &Arc<Self>, put: Put) -> impl Future<Output = Result<()>> {
        // Keep one copy of Put in the caller's future. Admission and
        // handoff take one poll. Siblings share one poll context.
        let mut put = Some(put);
        std::future::poll_fn(move |cx| {
            std::task::Poll::Ready(self.push(put.take().expect("one enqueue poll"), cx))
        })
    }

    fn push(self: &Arc<Self>, put: Put, cx: &std::task::Context<'_>) -> Result<()> {
        let mut pending = self
            .pending
            .lock()
            .map_err(|_| invalid("journal block queue failed"))?;
        self.pack.healthy()?;
        pending.waiting.push(put);
        if !pending.scheduled {
            if write_group::defer(self, cx) {
                // Own this turn now. Other submissions can join it,
                // but cannot start a second append before the handoff.
                pending.scheduled = true;
            } else {
                self.schedule(&mut pending)?;
            }
        }
        Ok(())
    }

    // Schedule exactly one turn per nonempty drive. No timer on a lone
    // write. Puts arriving during the current fsync share the next one.
    fn schedule(self: &Arc<Self>, pending: &mut Pending) -> Result<()> {
        pending.scheduled = true;
        let writer = self.clone();
        let grouped = grouped(&pending.waiting) || self.pack.take_batch_turn();
        if let Err(error) = self.workers.writes.post(grouped, move || writer.turn()) {
            self.pack.failed.store(true, Ordering::Release);
            pending.waiting.clear();
            return Err(error);
        }
        Ok(())
    }

    // Wait for writes already submitted to this volume. A caller can
    // cancel its put future, but cannot cancel an append already queued
    // on a worker. An early reuse scan would either skip the active
    // batch or let a delayed put consume a newly reclaimed page.
    #[cold]
    fn pending_turn(&self) -> Result<Option<tokio::sync::watch::Receiver<()>>> {
        let mut pending = self
            .pending
            .lock()
            .map_err(|_| invalid("journal block queue failed"))?;
        self.pack.healthy()?;
        if !pending.scheduled {
            return Ok(None);
        }
        let done = pending
            .drained
            .get_or_insert_with(|| tokio::sync::watch::channel(()).0);
        Ok(Some(done.subscribe()))
    }

    // Keep the watch and error out of the ordinary put future.
    async fn full<T>(&self, error: FsError) -> Result<T> {
        if let Some(mut done) = self.pending_turn()? {
            let _ = done.changed().await;
            self.pack.healthy()?;
        }
        Err(error)
    }

    fn turn(self: Arc<Self>) {
        let (mut batch, drained) = {
            let mut pending = self.pending.lock_recovered();
            (std::mem::take(&mut pending.waiting), pending.drained.take())
        };
        // The first put on a quiet drive starts immediately. Later arrivals
        // can share this turn. Let the next block or metadata job use that
        // information instead of delaying lone writes to form a group.
        if grouped(&batch) {
            self.pack.batch_turns.store(BATCH_TURNS, Ordering::Relaxed);
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.pack.append(&mut batch)
        }))
        .unwrap_or_else(|_| Err(invalid("journal block worker failed")));
        let idle = {
            let mut pending = self.pending.lock_recovered();
            if result.is_err() {
                // An ambiguous write must never make its offset available
                // to a later caller. Reopen from the actual file length.
                self.pack.failed.store(true, Ordering::Release);
                pending.waiting.clear();
            }
            if pending.waiting.is_empty() || self.schedule(&mut pending).is_err() {
                pending.scheduled = false;
                pending.drained.take()
            } else {
                None
            }
        };
        // Wake outside the lock. A waiter joining during this turn
        // waits at most one further batch, even under continuous load.
        drop((drained, idle));
        drop(self);
        for put in batch {
            put.submission.finish(result.clone());
        }
    }
}

#[async_trait]
impl BlockStore for JournalBlocks {
    fn flush_target(&self) -> Option<BlockFlushTarget> {
        Some(BlockFlushTarget::new(self.0.pack.clone()))
    }

    fn durable(&self) -> bool {
        true
    }
    fn put_includes_flush_barrier(&self) -> bool {
        true
    }
    fn shared_writer(&self) -> Option<&dyn mount_rs_core::storage::SharedBlockWriter> {
        Some(self)
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.queue_put(bytes, None).await
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        let pack = self.0.pack.clone();
        let id = id.clone();
        self.0.workers.reads.run(move || pack.read(&id)).await
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.get(id).await
    }

    async fn flush(&self) -> Result<()> {
        let pack = self.0.pack.clone();
        self.0.workers.writes.run(move || pack.flush()).await
    }

    async fn delete(&self, _: &BlockId) -> Result<()> {
        Err(FsError::enotsup("delete from journal block file"))
    }
}

#[cfg(test)]
#[tokio::test]
async fn journal_addresses_require_the_exact_volume_and_canonical_digits() {
    let root = tempfile::tempdir().unwrap();
    let (_, store) = crate::open(root.path().join("v"), None).await.unwrap();
    let pack = &store.0.pack;
    let id = store.put(&[0xa5; 31]).await.unwrap();
    assert_eq!(pack.address(&id).unwrap().at, PAGE);
    for index in 0..ID_LEN {
        // Every position must reject a non-digit, including the checksum.
        for byte in ["+", ":", "A", "G", "_", "g"] {
            let mut altered = id.clone();
            altered.0.replace_range(index..index + 1, byte);
            assert!(pack.address(&altered).is_err());
        }
    }
    for start in [0, 1, 32, 33, 48, 49, 56, 57, ID_LEN - 2] {
        // A byte boundary between fields can fall inside a UTF-8 scalar.
        let mut altered = id.clone();
        altered.0.replace_range(start..start + 2, "λ");
        assert!(pack.address(&altered).is_err());
    }
    let mut other = pack.volume;
    other[15] ^= 1;
    let digest = Sha256::digest([0xa5; 31]);
    assert!(pack.address(&block_id(other, PAGE, 31, &digest)).is_err());
    for (at, len) in [
        (0, 0),
        (PAGE - 1, 1),
        (PAGE + 1, 1),
        (PAGE, 32),
        (!(PAGE - 1), 31),
    ] {
        assert!(
            pack.address(&block_id(pack.volume, at, len, &digest))
                .is_err()
        );
    }
    for bad in [String::new(), id.0[1..].to_owned(), format!("{}0", id.0)] {
        assert!(pack.address(&BlockId(bad)).is_err());
    }
}

#[cfg(test)]
#[tokio::test]
async fn journal_block_ids_keep_the_original_width_and_lexical_order() {
    let root = tempfile::tempdir().unwrap();
    let (_, store) = crate::open(root.path().join("v"), None).await.unwrap();
    let pack = &store.0.pack;
    let volume = u128::from_be_bytes(pack.volume);
    let mut offset = PAGE;
    let mut previous = None;
    for len in [0usize, 1, 17, 4096, 4097, 65_535, 262_144] {
        let data: Vec<_> = (0..len).map(|n| n as u8).collect();
        let id = store.put(&data).await.unwrap();
        use std::fmt::Write;
        let mut suffix = String::new();
        for byte in Sha256::digest(&data) {
            write!(suffix, "{byte:02x}").unwrap();
        }
        assert_eq!(
            id.0,
            format!("j{volume:032x}{offset:016x}{len:08x}{suffix}")
        );
        assert_eq!(id.0.len(), 121);
        assert!(previous.as_ref().is_none_or(|p| p < &id));
        assert_eq!(store.get(&id).await.unwrap(), data);
        previous = Some(id);
        offset += (len.max(1) as u64).next_multiple_of(PAGE);
    }
}

#[cfg(test)]
#[tokio::test]
async fn reusing_pages_still_waits_for_a_sync_and_an_active_batch_prevents_a_scan() {
    use mount_rs_core::storage::MetadataStore;
    let root = tempfile::tempdir().unwrap();
    let (metadata, blocks, reuse) =
        crate::open_with_reuse(root.path().join("v"), Some(2 * PAGE), None, PAGE)
            .await
            .unwrap();
    let lease = metadata
        .acquire_writer("owner", std::time::Duration::from_secs(10))
        .await
        .unwrap();
    let pack = &blocks.0.pack;
    blocks.put(b"abc").await.unwrap();
    let tracker = pack.reuse.get().unwrap();
    tracker.start().unwrap();
    reuse
        .reclaimer
        .apply(&lease, 0, Default::default())
        .unwrap();
    assert_eq!(tracker.reserve(PAGE, 2 * PAGE).unwrap(), None);
    tracker.finish(&[]).unwrap();
    reuse
        .reclaimer
        .apply(&lease, 0, Default::default())
        .unwrap();
    let end = pack.end.load(Ordering::Acquire);
    let id = blocks.put(b"def").await.unwrap();
    assert_eq!(pack.end.load(Ordering::Acquire), end);
    assert_eq!(pack.commits.load(Ordering::Relaxed), 2);
    assert_eq!(blocks.get(&id).await.unwrap(), b"def");
}

#[cfg(test)]
#[tokio::test]
async fn a_batch_can_only_bypass_a_finite_number_of_other_turns() {
    let tmp = tempfile::tempdir().unwrap();
    let (metadata, blocks) = crate::open(tmp.path().join("v"), None).await.unwrap();
    let pack = &blocks.0.pack;
    assert!(!pack.take_batch_turn());
    blocks.put(b"one").await.unwrap();
    assert!(!pack.take_batch_turn());
    pack.batch_turns.store(BATCH_TURNS, Ordering::Relaxed);
    // A metadata-only stream must drain the allowance too.
    use mount_rs_core::storage::MetadataStore;
    for _ in 0..BATCH_TURNS - 1 {
        metadata.load().await.unwrap();
    }
    assert_eq!(pack.batch_turns.load(Ordering::Relaxed), 1);
    blocks.put(b"two").await.unwrap();
    assert!(!pack.take_batch_turn());
    assert!(!pack.take_batch_turn());
}

#[cfg(test)]
#[tokio::test]
async fn a_full_pack_reports_pressure_after_its_submitted_siblings_finish() {
    use mount_rs_core::storage::MetadataStore;
    use std::{task::Poll, time::Duration};
    let tmp = tempfile::tempdir().unwrap();
    let (metadata, mut blocks, reuse) =
        crate::open_with_reuse(tmp.path().join("v"), Some(2 * PAGE), None, PAGE)
            .await
            .unwrap();
    Arc::get_mut(&mut blocks.0).unwrap().workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let lease = metadata
        .acquire_writer("owner", Duration::from_secs(30))
        .await
        .unwrap();
    let key = blocks.put(b"old").await.unwrap();
    let workers = &blocks.0.workers;
    // Complete one rejected put on the worker but leave its caller
    // unpolled while we submit a sibling to the next turn.
    let start = workers.writes.pause();
    let mut first = blocks.put(b"first");
    std::future::poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    start.send(()).unwrap();
    workers.writes.run(|| Ok(())).await.unwrap();
    let release = workers.writes.pause();
    let mut sibling = blocks.put(b"second");
    std::future::poll_fn(|cx| {
        assert!(sibling.as_mut().poll(cx).is_pending());
        assert!(
            first.as_mut().poll(cx).is_pending(),
            "the first error raced a queued sibling"
        );
        Poll::Ready(())
    })
    .await;
    drop(sibling);
    assert_eq!(blocks.get(&key).await.unwrap(), b"old");
    release.send(()).unwrap();
    let err = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Enospc);
    reuse
        .reclaimer
        .apply(&lease, 0, Default::default())
        .unwrap();
    let new = blocks.put(b"retry").await.unwrap();
    assert_eq!(blocks.get(&new).await.unwrap(), b"retry");
}

#[cfg(test)]
#[tokio::test]
async fn cancelled_pressure_waiters_do_not_mask_a_later_append_failure() {
    use std::{task::Poll, time::Duration};
    let tmp = tempfile::tempdir().unwrap();
    let (_, mut blocks, _) =
        crate::open_with_reuse(tmp.path().join("v"), Some(2 * PAGE), None, PAGE)
            .await
            .unwrap();
    Arc::get_mut(&mut blocks.0).unwrap().workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let release = blocks.0.workers.writes.pause();
    let mut put = blocks.put(b"stalled");
    let full = || Box::pin(blocks.0.full::<BlockId>(FsError::new(ErrorCode::Enospc)));
    let mut canceled = full();
    let mut waiter = full();
    std::future::poll_fn(|cx| {
        assert!(put.as_mut().poll(cx).is_pending());
        assert!(canceled.as_mut().poll(cx).is_pending());
        assert!(waiter.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(canceled);
    blocks.0.pack.failed.store(true, Ordering::Release);
    release.send(()).unwrap();
    for result in [
        tokio::time::timeout(Duration::from_secs(5), waiter).await,
        tokio::time::timeout(Duration::from_secs(5), put).await,
    ] {
        assert_eq!(result.unwrap().unwrap_err().code, ErrorCode::Eio);
    }
    assert!(blocks.0.pending.lock().unwrap().drained.is_none());
    blocks.0.workers.writes.run(|| Ok(())).await.unwrap();
    assert_eq!(blocks.0.pages.available_permits(), LOCAL_PAGES);
}

#[cfg(test)]
#[tokio::test]
async fn one_group_holds_all_page_permits_through_a_single_barrier() {
    let tmp = tempfile::tempdir().unwrap();
    let (_, mut store) = crate::open(tmp.path().join("v"), None).await.unwrap();
    Arc::get_mut(&mut store.0).unwrap().workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let writer = store.shared_writer().unwrap();
    let worker = &store.0.workers;
    let available = worker.pages.available_permits();

    let mut wide = Vec::with_capacity(3 << 20);
    wide.push(8);
    let exact = Arc::new(vec![1; 4097]);
    let wide = Arc::new(wide);
    let parts = [
        BlockInput::Shared(exact.clone()),
        BlockInput::Borrowed(b""),
        BlockInput::Shared(wide.clone()),
    ];
    let short: Vec<_> = (0..65).map(|_| BlockInput::Borrowed(&b"x"[..])).collect();
    assert!(writer.try_put_batch(&short).await.unwrap().is_none());
    let large = vec![0; 4 * 1024 * 1024 + 1];
    assert!(
        writer
            .try_put_batch(&[BlockInput::Borrowed(&large), BlockInput::Borrowed(&large)])
            .await
            .unwrap()
            .is_none()
    );

    let release = worker.writes.pause();
    let mut first = writer.try_put_batch(&parts);
    let mut canceled = writer.try_put_batch(&parts);
    std::future::poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(canceled.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(canceled);
    assert_eq!(store.0.pages.available_permits(), LOCAL_PAGES - 8);
    assert_eq!(worker.pages.available_permits(), available - 8);
    assert_eq!(Arc::strong_count(&exact), 4);
    assert_eq!(Arc::strong_count(&wide), 2);
    assert_eq!(store.0.pack.commits.load(Ordering::Relaxed), 0);
    release.send(()).unwrap();
    let ids = first.await.unwrap().unwrap();
    assert_eq!(ids.len(), parts.len());
    assert_eq!(store.0.pack.commits.load(Ordering::Relaxed), 1);
    for (part, id) in parts.iter().zip(&ids) {
        assert_eq!(store.get(id).await.unwrap(), part.as_ref());
    }
    worker.writes.run(|| Ok(())).await.unwrap();
    assert_eq!(store.0.pages.available_permits(), LOCAL_PAGES);
    assert_eq!(worker.pages.available_permits(), available);
    assert_eq!(Arc::strong_count(&exact), 2);
}

#[cfg(test)]
#[tokio::test]
async fn rejected_append_only_group_preserves_capacity_across_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("v");
    let limit = Some(4 * PAGE - 1);
    let old = {
        let (_metadata, store) = crate::open(&dir, limit).await.unwrap();
        let old = store.put(b"before").await.unwrap();
        let writer = store.shared_writer().unwrap();
        let err = writer
            .try_put_batch(&[BlockInput::Borrowed(b""), BlockInput::Borrowed(b"over")])
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Enospc);
        assert_eq!(store.0.pack.commits.load(Ordering::Relaxed), 1);
        old
    };
    let (_metadata, store) = crate::open(&dir, limit).await.unwrap();
    let new = store.put(b"retry").await.unwrap();
    assert_eq!(store.get(&new).await.unwrap(), b"retry");
    assert_eq!(store.get(&old).await.unwrap(), b"before");
}

#[cfg(test)]
#[tokio::test]
async fn no_partial_group_receipt_when_only_a_prefix_fits() {
    use mount_rs_core::storage::MetadataStore;
    let tmp = tempfile::tempdir().unwrap();
    let (metadata, store, reuse) =
        crate::open_with_reuse(tmp.path().join("v"), Some(3 * PAGE), None, PAGE)
            .await
            .unwrap();
    let lease = metadata
        .acquire_writer("writer", std::time::Duration::from_secs(30))
        .await
        .unwrap();
    let old = store.put(b"before").await.unwrap();
    let writer = store.shared_writer().unwrap();
    let result = writer
        .try_put_batch(&[BlockInput::Borrowed(b"fits"), BlockInput::Borrowed(b"over")])
        .await;
    assert_eq!(result.unwrap_err().code, ErrorCode::Enospc);
    assert_eq!(store.get(&old).await.unwrap(), b"before");
    reuse
        .reclaimer
        .apply(&lease, 0, [old.clone()].into_iter().collect())
        .unwrap();
    let new = store.put(b"fits now").await.unwrap();
    assert_eq!(store.get(&new).await.unwrap(), b"fits now");
    assert_eq!(store.get(&old).await.unwrap(), b"before");
}

#[cfg(test)]
#[tokio::test]
async fn a_poll_group_submits_one_barrier_even_if_the_first_waiter_cancels() {
    use std::future::poll_fn;
    use std::task::Poll;
    let tmp = tempfile::tempdir().unwrap();
    let (_, mut store) = crate::open(tmp.path().join("drive"), None).await.unwrap();
    Arc::get_mut(&mut store.0).unwrap().workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let data: Vec<_> = (0..8u8).map(|i| vec![i; 4096]).collect();
    let mut puts: Vec<_> = data.iter().map(|bytes| store.put(bytes)).collect();
    write_group::run(poll_fn(|cx| {
        for put in &mut puts {
            assert!(put.as_mut().poll(cx).is_pending());
        }
        drop(puts.remove(0));
        let pending = store.0.pending.lock().unwrap();
        assert!(pending.scheduled);
        assert_eq!(pending.waiting.len(), 8);
        assert_eq!(store.0.pack.commits.load(Ordering::Relaxed), 0);
        assert_eq!(store.0.pages.available_permits(), LOCAL_PAGES - 8);
        Poll::Ready(())
    }))
    .await;
    for (put, bytes) in puts.into_iter().zip(&data[1..]) {
        let id = put.await.unwrap();
        assert_eq!(store.get(&id).await.unwrap(), bytes.as_slice());
    }
    store.0.workers.writes.run(|| Ok(())).await.unwrap();
    assert_eq!(store.0.pack.commits.load(Ordering::Relaxed), 1);
    assert_eq!(store.0.pages.available_permits(), LOCAL_PAGES);
    assert_eq!(store.0.workers.pages.available_permits(), 128 * 256);
    // A subsequent ungrouped put makes progress without another poll group.
    let id = store.put(b"next").await.unwrap();
    assert_eq!(store.get(&id).await.unwrap(), b"next");
    assert_eq!(store.0.pack.commits.load(Ordering::Relaxed), 2);
}

#[cfg(test)]
#[tokio::test]
async fn failed_poll_group_releases_the_queue_and_drain_waiters() {
    use std::task::Poll;
    let tmp = tempfile::tempdir().unwrap();
    let (_, mut store) = crate::open(tmp.path().join("drive"), None).await.unwrap();
    Arc::get_mut(&mut store.0).unwrap().workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let mut first = store.put(b"first");
    let mut next = store.put(b"next");
    let mut drained = write_group::run(std::future::poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(next.as_mut().poll(cx).is_pending());
        let waiter = store.0.pending_turn().unwrap().unwrap();
        store.0.pack.failed.store(true, Ordering::Release);
        Poll::Ready(waiter)
    }))
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        assert!(drained.changed().await.is_err());
        assert_eq!(first.await.unwrap_err().code, ErrorCode::Eio);
        assert_eq!(next.await.unwrap_err().code, ErrorCode::Eio);
    })
    .await
    .unwrap();
    assert_eq!(store.put(b"after").await.unwrap_err().code, ErrorCode::Eio);
    store.0.workers.writes.run(|| Ok(())).await.unwrap();
    assert_eq!(store.0.pack.commits.load(Ordering::Relaxed), 0);
    assert!(!store.0.pending.lock().unwrap().scheduled);
    assert_eq!(store.0.pages.available_permits(), LOCAL_PAGES);
}

#[cfg(test)]
#[tokio::test]
async fn queue_shares_only_tightly_sized_cache_allocations() {
    let tmp = tempfile::tempdir().unwrap();
    let (_, mut blocks) = crate::open(tmp.path().join("v"), None).await.unwrap();
    let writer = Arc::get_mut(&mut blocks.0).unwrap();
    writer.workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let shared = blocks.shared_writer().unwrap();
    let release = blocks.0.workers.writes.pause();
    let mut wide = Vec::with_capacity(1 << 20);
    wide.extend_from_slice(b"123");
    let a = Arc::new(b"abc".to_vec());
    let b = Arc::new(wide);
    let mut canceled = shared.put_shared(&a);
    let mut live = shared.put_shared(&b);
    std::future::poll_fn(|cx| {
        assert!(canceled.as_mut().poll(cx).is_pending());
        assert!(live.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(Arc::strong_count(&a), 2);
    assert_eq!(Arc::strong_count(&b), 1);
    drop(canceled);
    release.send(()).unwrap();
    let id = live.await.unwrap();
    assert_eq!(blocks.get(&id).await.unwrap(), b"123");
    assert_eq!(Arc::strong_count(&a), 1);
    let same = shared.put_shared(&a).await.unwrap();
    assert_eq!(blocks.get(&same).await.unwrap(), b"abc");
}

#[cfg(test)]
#[tokio::test]
async fn a_cancelled_put_cannot_strand_a_batch_or_hold_back_reads() {
    use std::task::Poll;
    let tmp = tempfile::tempdir().unwrap();
    let (_, mut blocks) = crate::open(tmp.path().join("drive"), None).await.unwrap();
    let writer = Arc::get_mut(&mut blocks.0).unwrap();
    writer.workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let key = blocks.put(b"read me").await.unwrap();
    let release = blocks.0.workers.writes.pause();
    // Mix blocks hashed by the caller with blocks hashed by the
    // writer. Cancel a caller after its digest has entered the batch.
    let sizes = [32 * 1024, 1024, 64 * 1024, 64 * 1024 + 1];
    let payloads: Vec<_> = (0..32u8)
        .map(|n| vec![n; sizes[usize::from(n) % sizes.len()]])
        .collect();
    let mut puts = Vec::new();
    for bytes in &payloads {
        let mut put = blocks.put(bytes);
        std::future::poll_fn(|cx| {
            assert!(put.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        puts.push(put);
    }
    drop(puts.remove(4));
    {
        let pending = blocks.0.pending.lock().unwrap();
        assert_eq!(pending.waiting.len(), 32);
        for (i, (put, bytes)) in pending.waiting.iter().zip(&payloads).enumerate() {
            let expected = (i >= 4 && bytes.len() <= 65_536).then(|| Sha256::digest(bytes));
            assert_eq!(put.submission.parts()[0].digest, expected);
        }
    }
    assert_eq!(blocks.0.pack.commits.load(Ordering::Relaxed), 1);
    assert_eq!(blocks.get(&key).await.unwrap(), b"read me");
    release.send(()).unwrap();
    let expected = payloads.iter().take(4).chain(payloads.iter().skip(5));
    for (put, expected) in puts.into_iter().zip(expected) {
        let key = put.await.unwrap();
        assert_eq!(blocks.get(&key).await.unwrap(), expected.as_slice());
    }
    assert_eq!(blocks.0.pack.commits.load(Ordering::Relaxed), 2);
    assert_eq!(blocks.0.pages.available_permits(), 32 * 256);
    assert_eq!(blocks.0.workers.pages.available_permits(), 128 * 256);
}
