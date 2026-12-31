//! Repository-only bulk paths. Keep the ordinary drive's admission and
//! publication rules, including the same in-flight counters for every put.
use super::*;
use mount_rs_core::storage::{
    BlockFlushTarget, BlockInput, BlockRead, FencedBlockFlush, SharedBlockWriter,
};

impl CachedBlockStore {
    pub(crate) async fn bind_repository(&mut self, expected: ConcurrentBackingId) -> Result<()> {
        if !self.identity.drive.starts_with(repository::TAG) {
            return Err(error());
        }
        self.backing.verify_concurrent_backing(expected).await?;
        self.barrier_on_put = self.backing.put_includes_flush_barrier();
        self.activate_verified(expected)
    }
    pub(crate) fn repository_put_barrier(&self) -> bool {
        self.barrier_on_put
    }
    pub(crate) fn repository_publish_flush_target(
        &self,
        expected: ConcurrentBackingId,
    ) -> Option<BlockFlushTarget> {
        // A cancelled or out-of-order put retains the full cache barrier.
        if self.barrier_on_put && !self.dirty() && self.check_repository(expected).is_ok() {
            return self.backing.publish_flush_target();
        }
        None
    }

    pub(crate) async fn flush_repository(
        &self,
        expected: Option<ConcurrentBackingId>,
    ) -> Result<Option<FencedBlockFlush>> {
        let result = self
            .flush_covering(self.backing.flush_for_commit(expected))
            .await;
        if let Some(id) = expected {
            if result.is_err() {
                // The backing could have failed the post-flush identity
                // check. Do not serve any more hits under the old scope.
                self.deactivate();
            } else {
                self.check_repository(id)?;
            }
        }
        result
    }

    pub(crate) async fn recheck_repository(&self, expected: ConcurrentBackingId) -> Result<()> {
        if let Err(e) = self.backing.verify_concurrent_backing(expected).await {
            self.deactivate();
            return Err(e);
        }
        self.check_repository(expected)
    }
    pub(crate) fn check_repository(&self, expected: ConcurrentBackingId) -> Result<()> {
        if self
            .scope
            .load()
            .as_ref()
            .is_some_and(|s| s.0.backing == expected)
        {
            Ok(())
        } else {
            Err(FsError::new(ErrorCode::Estale).with_syscall("repository cache"))
        }
    }
    /// Reuse the demand fill path (including peer checks, flights and the
    /// dirty-write barrier) without allocating a disposable output buffer.
    pub(crate) async fn warm(&self, id: &BlockId) -> Result<Option<usize>> {
        let (scope, fingerprint) = self.current_hashed().ok_or_else(error)?;
        let key = LocalCache::key_hashed(&fingerprint, id);
        if let Some(bytes) = self.cache.get_memory_shared_hashed(&key) {
            return Ok(Some(bytes.len()));
        }
        if self.dirty() {
            return Ok(None);
        }
        self.read_miss(scope, key, id, |bytes| Ok(Some(bytes.len())))
            .await
    }
    pub(crate) fn repository_writer(&self) -> Option<&dyn SharedBlockWriter> {
        self.backing.shared_writer()
    }

    pub(crate) async fn repository_put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        let Some(writer) = self.repository_writer() else {
            return self.put(bytes).await;
        };
        let inflight = self.begin_put().await;
        let id = writer.put_shared(bytes).await?;
        self.stage_pending(&id, bytes);
        self.complete_put(inflight);
        Ok(id)
    }

    pub(crate) async fn repository_put_batch(
        &self,
        parts: &[BlockInput<'_>],
        expected: Option<ConcurrentBackingId>,
        barrier: bool,
    ) -> Result<Option<Vec<BlockId>>> {
        let Some(writer) = self.repository_writer() else {
            return Ok(None);
        };
        if !writer.accepts_batches() {
            return Ok(None);
        }
        let inflight = self.begin_put().await;
        let response = match (barrier, expected) {
            (true, expected) => writer.try_put_barrier_batch(expected, parts).await,
            (false, Some(expected)) => writer.try_put_verified_batch(expected, parts).await,
            (false, None) => writer.try_put_batch(parts).await,
        };
        if expected.is_some() && response.is_err() {
            // A failed backing check bars hits for every clone.
            self.deactivate();
        }
        let ids = response?;
        if let Some(expected) = expected {
            self.check_repository(expected)?;
        }
        let Some(ids) = ids else {
            // A declined batch has not submitted anything.
            self.complete_put(inflight);
            return Ok(None);
        };
        if ids.len() != parts.len() {
            return Err(error());
        }
        for (id, part) in ids.iter().zip(parts) {
            self.stage_pending(id, part.as_ref());
        }
        self.complete_put(inflight);
        Ok(Some(ids))
    }

    pub(crate) fn repository_batch_size(&self) -> usize {
        // Preserve distributed request budgets and peer discovery. Only a
        // content digest lets us prove that a range spans the full block.
        if self.distributed.is_none()
            && self.backing.uses_sha256_block_ids()
            && matches!(
                self.policy,
                IntegrityPolicy::Sha256Prefixed | IntegrityPolicy::ObjectStoreSha256OrOpaque
            )
        {
            self.backing.read_batch_size().clamp(1, 128)
        } else {
            1
        }
    }

    pub(crate) async fn repository_read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        let size = self.repository_batch_size();
        for group in reads.chunks_mut(size) {
            if group.len() == 1 || self.dirty() {
                for read in group {
                    self.read_into(read.id, read.offset, read.buffer).await?;
                }
                continue;
            }
            let (scope, fingerprint) = self.current_hashed().ok_or_else(error)?;
            let mut misses = Vec::with_capacity(group.len());
            for read in group {
                let key = LocalCache::key_hashed(&fingerprint, read.id);
                if let Some(bytes) = self.memory_hit(&scope, read.id, &key) {
                    copy_block_range(&bytes, read.offset, read.buffer)?;
                } else if read.offset != 0
                    || read.id.0.len() != 65
                    || self.cache.disk_read(key).is_some()
                {
                    self.read_into(read.id, read.offset, read.buffer).await?;
                } else {
                    misses.push(BlockRead {
                        id: read.id,
                        offset: 0,
                        buffer: read.buffer,
                    });
                }
            }
            if misses.is_empty() {
                continue;
            }
            self.metrics
                .backing_fetches
                .fetch_add(misses.len() as u64, Ordering::Relaxed);
            let publication = self.publication.read().await;
            self.backing.read_batch(&mut misses).await?;
            let mut fallback = Vec::new();
            for read in misses {
                // A read at zero may be just a prefix. In that case use the
                // ordinary full-block path, which also catches corrupt data.
                if IntegrityPolicy::Sha256Prefixed
                    .verify(read.id, read.buffer)
                    .is_err()
                {
                    fallback.push(read);
                } else if !self.dirty() && self.current().is_some() {
                    self.fill(&scope, read.id, &mut FillBytes::Borrowed(read.buffer), None);
                }
            }
            // The full-block path may itself need a publication lease.
            drop(publication);
            for read in fallback {
                self.read_into(read.id, 0, read.buffer).await?;
            }
        }
        Ok(())
    }
}
