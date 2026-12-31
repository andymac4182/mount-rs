//! The local manifest and the immutable payloads have independent receipts.
//! The former can be removed only after the latter are durably available and
//! the remote owner has published the same candidate with a fenced CAS.
use super::queue::blocking;
use super::{WritebackStore, content_id};
use async_trait::async_trait;
use mount_rs_core::storage::{
    BlockId, BlockStore, MetadataStore, Namespace, NamespaceWriteback, NodeData, WriterLease,
};
use mount_rs_core::{ErrorCode, FsError, Result, backend_error};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

fn required_lengths(namespace: &Namespace) -> Result<BTreeMap<BlockId, u64>> {
    let mut required = BTreeMap::<BlockId, u64>::new();
    for node in namespace.nodes.values() {
        if let NodeData::File(layout) = &node.data {
            for extent in &layout.extents {
                let end = extent
                    .block_offset
                    .checked_add(extent.length)
                    .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                let current = required.entry(extent.block.clone()).or_default();
                *current = (*current).max(end);
            }
        }
    }
    Ok(required)
}

impl<B: BlockStore + 'static> WritebackStore<B> {
    /// Check newly referenced extents directly at the authority. A crash
    /// after a payload barrier can leave a manifest referring to blocks no
    /// longer in the dirty table. Unchanged base extents need no extra GET.
    async fn prepare_replay(
        &self,
        metadata: &dyn MetadataStore,
        reader: Arc<super::journal::Journal>,
    ) -> Result<Option<(u64, Namespace, bool)>> {
        let pending = blocking(move || reader.namespace()).await?;
        let Some((expected, candidate)) = pending else {
            return Ok(None);
        };
        let remote = metadata.load().await?;
        let publish = remote.revision == expected;
        let (candidate, additions) = blocking(move || {
            remote.validate()?;
            // A previous attempt may have committed before its process died.
            // A later identical state needs no publication. Anything different
            // is a conflict, and must never be overwritten by replay.
            if !publish {
                if remote.revision > expected
                    && let Some(current) = remote.namespace
                    && serde_json::to_vec(&current).map_err(backend_error)?
                        == serde_json::to_vec(&candidate).map_err(backend_error)?
                {
                    return Ok((candidate, BTreeMap::new()));
                }
                return Err(FsError::new(ErrorCode::Eagain)
                    .with_message("writeback base revision changed, journal preserved"));
            }
            let live = remote
                .namespace
                .as_ref()
                .map(required_lengths)
                .transpose()?
                .unwrap_or_default();
            let mut additions = required_lengths(&candidate)?;
            additions.retain(|id, end| live.get(id).is_none_or(|known| *known < *end));
            Ok((candidate, additions))
        })
        .await?;
        self.flush().await?;
        for (id, end) in additions {
            let bytes = tokio::time::timeout(
                self.queue.options.upload_timeout,
                self.queue.backing.get_for_migration(&id),
            )
            .await
            .map_err(|_| FsError::backend("writeback recovery read timed out"))??;
            if (bytes.len() as u64) < end || content_id(&bytes) != id {
                return Err(FsError::new(ErrorCode::Estale)
                    .with_message("a recovered extent has no matching authoritative block"));
            }
        }
        Ok(Some((expected, candidate, publish)))
    }
}

#[async_trait]
impl<B: BlockStore + 'static> NamespaceWriteback for WritebackStore<B> {
    fn publication_interval(&self) -> Option<Duration> {
        self.queue.options.publication_interval
    }

    fn supports_live_checkpoint(&self) -> bool {
        self.queue.options.durability == crate::Durability::Memory
    }

    async fn recover(
        &self,
        metadata: &dyn MetadataStore,
        lease: &mut WriterLease,
        ttl: Duration,
    ) -> Result<()> {
        let Some(journal) = &self.queue.journal else {
            return Ok(());
        };
        if !metadata.durable() {
            return Err(FsError::enotsup(
                "local writeback requires durable metadata",
            ));
        }
        let gate = self.queue.namespace_gate.clone().lock_owned().await;
        // The normal heartbeat starts only after open. Keep the same replay
        // future alive across renewals so a large recovery can make progress
        // even when its immutable reads take longer than the lease TTL.
        let interval = (ttl / 3).max(Duration::from_millis(1));
        let mut replay = std::pin::pin!(self.prepare_replay(metadata, Arc::clone(journal)));
        let pending = loop {
            match tokio::time::timeout(interval, replay.as_mut()).await {
                Ok(result) => break result?,
                Err(_) => *lease = metadata.renew_writer(lease, ttl).await?,
            }
        };
        let Some((expected, candidate, publish)) = pending else {
            return Ok(());
        };
        *lease = metadata.renew_writer(lease, ttl).await?;
        if publish {
            // Never retry an ambiguous commit. On the next open the exact
            // candidate above identifies a commit with a lost response.
            metadata.publish(expected, lease, candidate.clone()).await?;
        }
        metadata.flush().await?;
        let queue = Arc::clone(&self.queue);
        let journal = Arc::clone(journal);
        blocking(move || {
            let _gate = gate;
            journal.clear_namespace(expected, &candidate)?;
            queue.mark_namespace(false);
            Ok(())
        })
        .await
    }

    async fn drain_for_publish(&self, metadata: &dyn MetadataStore) -> Result<bool> {
        if self.queue.options.durability != crate::Durability::Memory {
            return Ok(false);
        }
        self.queue.drain_pending().await?;
        Ok(self
            .queue
            .backing
            .publish_flush_target()
            .is_some_and(|target| metadata.flushes_blocks_during_publish(&target)))
    }

    async fn stage(&self, expected_revision: u64, candidate: &Namespace) -> Result<()> {
        let Some(journal) = &self.queue.journal else {
            self.queue.mark_namespace(true);
            return Ok(());
        };
        let gate = self.queue.namespace_gate.clone().lock_owned().await;
        let journal = Arc::clone(journal);
        let queue = Arc::clone(&self.queue);
        let candidate = candidate.clone();
        blocking(move || {
            let _gate = gate;
            journal.stage_namespace(expected_revision, &candidate)?;
            queue.mark_namespace(true);
            Ok(())
        })
        .await
    }

    async fn retire(&self, expected_revision: u64, candidate: &Namespace) -> Result<()> {
        let Some(journal) = &self.queue.journal else {
            self.queue.mark_namespace(false);
            return Ok(());
        };
        let gate = self.queue.namespace_gate.clone().lock_owned().await;
        let journal = Arc::clone(journal);
        let queue = Arc::clone(&self.queue);
        let candidate = candidate.clone();
        blocking(move || {
            let _gate = gate;
            journal.clear_namespace(expected_revision, &candidate)?;
            queue.mark_namespace(false);
            Ok(())
        })
        .await
    }
}
