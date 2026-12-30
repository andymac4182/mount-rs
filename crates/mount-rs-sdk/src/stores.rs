//! Type-erased provider adapters and optional operation telemetry.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "observability")]
use crate::Telemetry;
use async_trait::async_trait;
use mount_rs_core::Result;
use mount_rs_core::diagnostics::profile::{Event, Span, add};
use mount_rs_core::storage::InodeId;
use mount_rs_core::storage::{
    BlockFlushTarget, BlockId, BlockRead, BlockReconcileReport, BlockStore, CheckoutRequest,
    ConcurrentBackingId, ConcurrentModeState, DelegatedCheckin, DelegatedPublish,
    DelegatedRecovery, DelegationState, DirectoryGrant, FencedMetadataFlush, InodeMetadataSnapshot,
    InodeModeState, InodeVersion, LoadedInode, LoadedMetadata, MetadataStore, Namespace,
    NodeMetadata, WriterLease,
};
use mount_rs_core::versioning::VolumeId;

#[derive(Clone)]
pub(crate) struct ErasedMetadataStore {
    inner: Arc<dyn MetadataStore>,
    #[cfg(feature = "observability")]
    telemetry: Telemetry,
}

impl ErasedMetadataStore {
    #[cfg(feature = "observability")]
    pub(crate) fn new(inner: Arc<dyn MetadataStore>, telemetry: Telemetry) -> Self {
        Self { inner, telemetry }
    }

    #[cfg(not(feature = "observability"))]
    pub(crate) fn new(inner: Arc<dyn MetadataStore>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl MetadataStore for ErasedMetadataStore {
    fn fenced_flush(&self) -> Option<&dyn FencedMetadataFlush> {
        // Keep lease and flush events on the instrumented path.
        #[cfg(feature = "observability")]
        if self.telemetry.is_enabled() {
            return None;
        }
        self.inner.fenced_flush()
    }

    async fn inode_mode_state(&self) -> Result<Option<InodeModeState>> {
        let _profile = Span::new(Event::MetadataConditional);
        #[cfg(feature = "observability")]
        let result = self
            .telemetry
            .observe_fs(
                "provider.metadata",
                "inode.mode",
                None,
                self.inner.inode_mode_state(),
            )
            .await;
        #[cfg(not(feature = "observability"))]
        let result = self.inner.inode_mode_state().await;
        result
    }

    async fn prepare_inode_mode(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
    ) -> Result<()> {
        let _profile = Span::new(Event::MetadataConditional);
        #[cfg(feature = "observability")]
        let result = self
            .telemetry
            .observe_fs(
                "provider.metadata",
                "inode.prepare",
                None,
                self.inner.prepare_inode_mode(backing, expected_revision),
            )
            .await;
        #[cfg(not(feature = "observability"))]
        let result = self
            .inner
            .prepare_inode_mode(backing, expected_revision)
            .await;
        result
    }

    async fn load_inode_snapshot(
        &self,
        backing: ConcurrentBackingId,
    ) -> Result<InodeMetadataSnapshot> {
        let _profile = Span::new(Event::MetadataLoad);
        #[cfg(feature = "observability")]
        let result = self
            .telemetry
            .observe_fs(
                "provider.metadata",
                "inode.snapshot",
                None,
                self.inner.load_inode_snapshot(backing),
            )
            .await;
        #[cfg(not(feature = "observability"))]
        let result = self.inner.load_inode_snapshot(backing).await;
        result
    }

    async fn load_inode(
        &self,
        backing: ConcurrentBackingId,
        inode: InodeId,
    ) -> Result<LoadedInode> {
        let _profile = Span::new(Event::InodeLoad);
        #[cfg(feature = "observability")]
        let result = self
            .telemetry
            .observe_fs(
                "provider.metadata",
                "inode.load",
                None,
                self.inner.load_inode(backing, inode),
            )
            .await;
        #[cfg(not(feature = "observability"))]
        let result = self.inner.load_inode(backing, inode).await;
        result
    }

    async fn load_inode_if_changed(
        &self,
        backing: ConcurrentBackingId,
        inode: InodeId,
        known: Option<InodeVersion>,
    ) -> Result<Option<LoadedInode>> {
        let _profile = Span::new(Event::InodeConditional);
        #[cfg(feature = "observability")]
        let result = self
            .telemetry
            .observe_fs(
                "provider.metadata",
                "inode.load_if_changed",
                None,
                self.inner.load_inode_if_changed(backing, inode, known),
            )
            .await;
        #[cfg(not(feature = "observability"))]
        let result = self
            .inner
            .load_inode_if_changed(backing, inode, known)
            .await;
        result
    }

    async fn publish_inode_if_version(
        &self,
        backing: ConcurrentBackingId,
        inode: InodeId,
        expected: InodeVersion,
        node: NodeMetadata,
    ) -> Result<InodeVersion> {
        let _profile = Span::new(Event::InodePublication);
        #[cfg(feature = "observability")]
        let result = self
            .telemetry
            .observe_fs(
                "provider.metadata",
                "inode.publish",
                None,
                self.inner
                    .publish_inode_if_version(backing, inode, expected, node),
            )
            .await;
        #[cfg(not(feature = "observability"))]
        let result = self
            .inner
            .publish_inode_if_version(backing, inode, expected, node)
            .await;
        if result
            .as_ref()
            .is_err_and(|error| error.code == mount_rs_core::ErrorCode::Eagain)
        {
            add(Event::InodeConflict, 1);
        }
        result
    }

    async fn publish_structure_if_versions(
        &self,
        backing: ConcurrentBackingId,
        expected_generation: u64,
        expected_inode_revisions: &BTreeMap<InodeId, u64>,
        namespace: Namespace,
    ) -> Result<u64> {
        let _profile = Span::new(Event::Publication).units(namespace.nodes.len() as u64);
        #[cfg(feature = "observability")]
        let result = self
            .telemetry
            .observe_fs(
                "provider.metadata",
                "inode.publish_structure",
                None,
                self.inner.publish_structure_if_versions(
                    backing,
                    expected_generation,
                    expected_inode_revisions,
                    namespace,
                ),
            )
            .await;
        #[cfg(not(feature = "observability"))]
        let result = self
            .inner
            .publish_structure_if_versions(
                backing,
                expected_generation,
                expected_inode_revisions,
                namespace,
            )
            .await;
        if result
            .as_ref()
            .is_err_and(|error| error.code == mount_rs_core::ErrorCode::Eagain)
        {
            add(Event::PublishConflict, 1);
        }
        result
    }

    async fn delegation_state(&self) -> Result<Option<DelegationState>> {
        self.inner.delegation_state().await
    }

    async fn prepare_delegated_mode(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
    ) -> Result<()> {
        self.inner
            .prepare_delegated_mode(backing, expected_revision)
            .await
    }

    async fn checkout(&self, request: &CheckoutRequest) -> Result<DirectoryGrant> {
        self.inner.checkout(request).await
    }

    async fn publish_delegated(
        &self,
        request: &DelegatedPublish,
        namespace: Namespace,
    ) -> Result<u64> {
        self.inner.publish_delegated(request, namespace).await
    }

    async fn checkin(&self, request: &DelegatedCheckin) -> Result<()> {
        self.inner.checkin(request).await
    }

    async fn recover(&self, request: &DelegatedRecovery) -> Result<()> {
        self.inner.recover(request).await
    }

    fn durable(&self) -> bool {
        self.inner.durable()
    }

    fn publish_includes_flush_barrier(&self) -> bool {
        self.inner.publish_includes_flush_barrier()
    }

    async fn load(&self) -> Result<LoadedMetadata> {
        let _profile = Span::new(Event::MetadataLoad);
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs("provider.metadata", "load", None, self.inner.load())
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.load().await
    }

    async fn load_if_changed(&self, known_revision: u64) -> Result<Option<LoadedMetadata>> {
        let _profile = Span::new(Event::MetadataConditional);
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "load",
                    None,
                    self.inner.load_if_changed(known_revision),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.load_if_changed(known_revision).await
    }

    async fn concurrent_mode_state(&self) -> Result<ConcurrentModeState> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.mode",
                    None,
                    self.inner.concurrent_mode_state(),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.concurrent_mode_state().await
    }

    async fn preflight_new_bound_mode(&self) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.preflight_new",
                    None,
                    self.inner.preflight_new_bound_mode(),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.preflight_new_bound_mode().await
    }

    async fn prepare_bound_concurrent_mode(&self, backing: ConcurrentBackingId) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.prepare_bound",
                    None,
                    self.inner.prepare_bound_concurrent_mode(backing),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.prepare_bound_concurrent_mode(backing).await
    }

    async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "lease.acquire",
                    None,
                    self.inner.acquire_writer(owner, ttl),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.acquire_writer(owner, ttl).await
    }

    async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "lease.renew",
                    None,
                    self.inner.renew_writer(lease, ttl),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.renew_writer(lease, ttl).await
    }

    async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "lease.release",
                    None,
                    self.inner.release_writer(lease),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.release_writer(lease).await
    }

    async fn publish(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "publish",
                    None,
                    self.inner.publish(expected_revision, lease, namespace),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner
            .publish(expected_revision, lease, namespace)
            .await
    }

    async fn publish_bound_if_revision(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
        namespace: Namespace,
    ) -> Result<u64> {
        let _profile = Span::new(Event::Publication).units(namespace.nodes.len() as u64);
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.publish_bound",
                    None,
                    self.inner
                        .publish_bound_if_revision(backing, expected_revision, namespace),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner
            .publish_bound_if_revision(backing, expected_revision, namespace)
            .await
    }

    async fn migrate_mrc1_to_bound_mode(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
    ) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.migrate",
                    None,
                    self.inner
                        .migrate_mrc1_to_bound_mode(backing, expected_revision),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner
            .migrate_mrc1_to_bound_mode(backing, expected_revision)
            .await
    }

    async fn preflight_mrc1_to_bound_mode(&self, expected_revision: u64) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.preflight_mrc1",
                    None,
                    self.inner.preflight_mrc1_to_bound_mode(expected_revision),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner
            .preflight_mrc1_to_bound_mode(expected_revision)
            .await
    }

    async fn preflight_trusted_unstamped_mrc1(
        &self,
        expected_revision: u64,
        expected_volume: VolumeId,
    ) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.preflight_trusted_mrc1",
                    None,
                    self.inner
                        .preflight_trusted_unstamped_mrc1(expected_revision, expected_volume),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner
            .preflight_trusted_unstamped_mrc1(expected_revision, expected_volume)
            .await
    }

    async fn migrate_trusted_unstamped_mrc1(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
        expected_volume: VolumeId,
    ) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.metadata",
                    "concurrent.migrate_trusted_mrc1",
                    None,
                    self.inner.migrate_trusted_unstamped_mrc1(
                        backing,
                        expected_revision,
                        expected_volume,
                    ),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner
            .migrate_trusted_unstamped_mrc1(backing, expected_revision, expected_volume)
            .await
    }

    async fn flush(&self) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs("provider.metadata", "flush", None, self.inner.flush())
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.flush().await
    }
}

#[derive(Clone)]
pub(crate) struct ErasedBlockStore {
    inner: Arc<dyn BlockStore>,
    #[cfg(feature = "observability")]
    telemetry: Telemetry,
}

impl ErasedBlockStore {
    #[cfg(feature = "observability")]
    pub(crate) fn new(inner: Arc<dyn BlockStore>, telemetry: Telemetry) -> Self {
        Self { inner, telemetry }
    }

    #[cfg(not(feature = "observability"))]
    pub(crate) fn new(inner: Arc<dyn BlockStore>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl BlockStore for ErasedBlockStore {
    fn repository_id(&self) -> Option<&str> {
        self.inner.repository_id()
    }

    fn uses_sha256_block_ids(&self) -> bool {
        self.inner.uses_sha256_block_ids()
    }

    fn namespace_writeback(&self) -> Option<&dyn mount_rs_core::storage::NamespaceWriteback> {
        self.inner.namespace_writeback()
    }

    fn flush_target(&self) -> Option<BlockFlushTarget> {
        #[cfg(feature = "observability")]
        if self.telemetry.is_enabled() {
            return None;
        }
        if mount_rs_core::diagnostics::profile::enabled() {
            return None;
        }
        self.inner.flush_target()
    }

    fn durable(&self) -> bool {
        self.inner.durable()
    }

    fn put_includes_flush_barrier(&self) -> bool {
        self.inner.put_includes_flush_barrier()
    }

    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.blocks",
                    "concurrent.prepare_backing",
                    None,
                    self.inner.prepare_concurrent_backing(),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.prepare_concurrent_backing().await
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        let _profile = Span::new(Event::BackingVerify);
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.blocks",
                    "concurrent.verify_backing",
                    None,
                    self.inner.verify_concurrent_backing(expected),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.verify_concurrent_backing(expected).await
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs(
                    "provider.blocks",
                    "concurrent.migration_read",
                    None,
                    self.inner.get_for_migration(id),
                )
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.get_for_migration(id).await
    }

    fn shared_writer(&self) -> Option<&dyn mount_rs_core::storage::SharedBlockWriter> {
        // Keep normal byte counts, errors and operation timing when
        // observability or server profiling is enabled.
        #[cfg(feature = "observability")]
        if self.telemetry.is_enabled() {
            return None;
        }
        if mount_rs_core::diagnostics::profile::enabled() {
            return None;
        }
        self.inner.shared_writer()
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        let _profile = Span::new(Event::BlockPut).units(bytes.len() as u64);
        #[cfg(feature = "observability")]
        {
            let count = bytes.len() as u64;
            let result = self
                .telemetry
                .observe_fs("provider.blocks", "put", None, self.inner.put(bytes))
                .await?;
            self.telemetry.record_bytes("write", count);
            return Ok(result);
        }
        #[cfg(not(feature = "observability"))]
        self.inner.put(bytes).await
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        let mut profile = Span::new(Event::BlockGet);
        #[cfg(feature = "observability")]
        {
            let result = self
                .telemetry
                .observe_fs("provider.blocks", "get", None, self.inner.get(id))
                .await?;
            profile.set_units(result.len() as u64);
            self.telemetry.record_bytes("read", result.len() as u64);
            return Ok(result);
        }
        #[cfg(not(feature = "observability"))]
        {
            let result = self.inner.get(id).await;
            if let Ok(bytes) = &result {
                profile.set_units(bytes.len() as u64);
            }
            result
        }
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        let mut profile = Span::new(Event::BlockGet);
        profile.set_units(buffer.len() as u64);
        #[cfg(feature = "observability")]
        {
            let length = buffer.len() as u64;
            self.telemetry
                .observe_fs(
                    "provider.blocks",
                    "get",
                    None,
                    self.inner.read_into(id, offset, buffer),
                )
                .await?;
            self.telemetry.record_bytes("read", length);
            return Ok(());
        }
        #[cfg(not(feature = "observability"))]
        self.inner.read_into(id, offset, buffer).await
    }

    fn try_share_blocks(
        &self,
        extents: &[mount_rs_core::storage::BlockExtent],
    ) -> Option<Vec<mount_rs_core::storage::SharedBlock>> {
        // Instrumented reads still use read_batch so their timing, byte,
        // and operation accounting follow the regular provider path.
        #[cfg(feature = "observability")]
        if self.telemetry.is_enabled() {
            return None;
        }
        if mount_rs_core::diagnostics::profile::enabled() {
            return None;
        }
        self.inner.try_share_blocks(extents)
    }

    fn read_batch_size(&self) -> usize {
        self.inner.read_batch_size()
    }

    async fn read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        let mut profile = Span::new(Event::BlockGet);
        let length = reads.iter().map(|read| read.buffer.len() as u64).sum();
        profile.set_units(length);
        #[cfg(feature = "observability")]
        {
            self.telemetry
                .observe_fs("provider.blocks", "get", None, self.inner.read_batch(reads))
                .await?;
            self.telemetry.record_bytes("read", length);
            return Ok(());
        }
        #[cfg(not(feature = "observability"))]
        self.inner.read_batch(reads).await
    }

    async fn flush(&self) -> Result<()> {
        let _profile = Span::new(Event::BlockFlush);
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs("provider.blocks", "flush", None, self.inner.flush())
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.flush().await
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        #[cfg(feature = "observability")]
        {
            return self
                .telemetry
                .observe_fs("provider.blocks", "delete", None, self.inner.delete(id))
                .await;
        }
        #[cfg(not(feature = "observability"))]
        self.inner.delete(id).await
    }

    async fn reconcile(
        &self,
        live: &std::collections::BTreeSet<BlockId>,
        grace: Duration,
    ) -> Result<BlockReconcileReport> {
        #[cfg(feature = "observability")]
        {
            let report = self
                .telemetry
                .observe_fs(
                    "provider.blocks",
                    "reconcile",
                    None,
                    self.inner.reconcile(live, grace),
                )
                .await?;
            self.telemetry.record_reconcile(&report);
            return Ok(report);
        }
        #[cfg(not(feature = "observability"))]
        self.inner.reconcile(live, grace).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::chunking::ChunkerConfig;
    use mount_rs_core::{ErrorCode, FsError};
    use mount_rs_sqlite::SqliteBlockStore;
    use std::collections::BTreeMap;

    struct IdentityProbeBlockStore(ConcurrentBackingId);

    #[async_trait]
    impl mount_rs_core::storage::NamespaceWriteback for IdentityProbeBlockStore {
        fn publication_interval(&self) -> Option<Duration> {
            Some(Duration::from_secs(7))
        }

        async fn recover(
            &self,
            _: &dyn MetadataStore,
            _: &mut WriterLease,
            _: Duration,
        ) -> Result<()> {
            unreachable!()
        }

        async fn stage(&self, _: u64, _: &Namespace) -> Result<()> {
            unreachable!()
        }

        async fn retire(&self, _: u64, _: &Namespace) -> Result<()> {
            unreachable!()
        }
    }

    #[async_trait]
    impl BlockStore for IdentityProbeBlockStore {
        fn repository_id(&self) -> Option<&str> {
            Some("test-repository")
        }

        fn uses_sha256_block_ids(&self) -> bool {
            true
        }

        fn namespace_writeback(&self) -> Option<&dyn mount_rs_core::storage::NamespaceWriteback> {
            Some(self)
        }

        fn durable(&self) -> bool {
            true
        }

        async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
            Ok(self.0)
        }

        async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
            if expected == self.0 {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Estale))
            }
        }

        async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
            Ok(id.0.as_bytes().to_vec())
        }

        async fn put(&self, _bytes: &[u8]) -> Result<BlockId> {
            unreachable!()
        }

        async fn get(&self, _id: &BlockId) -> Result<Vec<u8>> {
            unreachable!()
        }

        async fn flush(&self) -> Result<()> {
            unreachable!()
        }

        async fn delete(&self, _id: &BlockId) -> Result<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn erased_blocks_forward_backing_authority_and_direct_migration_read() {
        let id = ConcurrentBackingId::from_bytes([0x91; 16]).unwrap();
        let inner = Arc::new(IdentityProbeBlockStore(id)) as Arc<dyn BlockStore>;
        #[cfg(feature = "observability")]
        let erased = ErasedBlockStore::new(inner, Telemetry::disabled());
        #[cfg(not(feature = "observability"))]
        let erased = ErasedBlockStore::new(inner);
        assert_eq!(erased.repository_id(), Some("test-repository"));
        assert!(erased.uses_sha256_block_ids());
        assert_eq!(
            erased.namespace_writeback().unwrap().publication_interval(),
            Some(Duration::from_secs(7))
        );
        assert!(!erased.put_includes_flush_barrier());
        assert_eq!(erased.prepare_concurrent_backing().await.unwrap(), id);
        erased.verify_concurrent_backing(id).await.unwrap();
        let different = ConcurrentBackingId::from_bytes([0x92; 16]).unwrap();
        assert_eq!(
            erased
                .verify_concurrent_backing(different)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        assert_eq!(
            erased
                .get_for_migration(&BlockId("direct".into()))
                .await
                .unwrap(),
            b"direct"
        );
    }

    struct IdentityProbeMetadataStore(ConcurrentBackingId);

    #[async_trait]
    impl MetadataStore for IdentityProbeMetadataStore {
        async fn inode_mode_state(&self) -> Result<Option<InodeModeState>> {
            Ok(Some(InodeModeState {
                backing: self.0,
                structural_generation: 5,
            }))
        }
        async fn prepare_inode_mode(
            &self,
            backing: ConcurrentBackingId,
            revision: u64,
        ) -> Result<()> {
            assert_eq!(backing, self.0);
            assert_eq!(revision, 7);
            Err(FsError::new(ErrorCode::Eio))
        }
        async fn load_inode_snapshot(
            &self,
            backing: ConcurrentBackingId,
        ) -> Result<InodeMetadataSnapshot> {
            assert_eq!(backing, self.0);
            Err(FsError::new(ErrorCode::Eio))
        }
        async fn load_inode(
            &self,
            backing: ConcurrentBackingId,
            inode: InodeId,
        ) -> Result<LoadedInode> {
            assert_eq!(backing, self.0);
            assert_eq!(inode, 2);
            Err(FsError::new(ErrorCode::Eio))
        }
        async fn load_inode_if_changed(
            &self,
            backing: ConcurrentBackingId,
            inode: InodeId,
            known: Option<InodeVersion>,
        ) -> Result<Option<LoadedInode>> {
            assert_eq!(backing, self.0);
            assert_eq!(inode, 2);
            assert_eq!(
                known,
                Some(InodeVersion {
                    structural_generation: 5,
                    inode_revision: 7
                })
            );
            Ok(None)
        }
        async fn publish_inode_if_version(
            &self,
            backing: ConcurrentBackingId,
            inode: InodeId,
            expected: InodeVersion,
            node: NodeMetadata,
        ) -> Result<InodeVersion> {
            assert_eq!(backing, self.0);
            assert_eq!(inode, 2);
            assert_eq!(node.stats.ino, 2);
            assert_eq!(
                expected,
                InodeVersion {
                    structural_generation: 5,
                    inode_revision: 7
                }
            );
            Err(FsError::new(ErrorCode::Eio))
        }
        async fn publish_structure_if_versions(
            &self,
            backing: ConcurrentBackingId,
            generation: u64,
            revisions: &BTreeMap<InodeId, u64>,
            namespace: Namespace,
        ) -> Result<u64> {
            assert_eq!(backing, self.0);
            assert_eq!(generation, 5);
            assert_eq!(revisions, &BTreeMap::from([(2, 7)]));
            assert_eq!(namespace.root, 1);
            Err(FsError::new(ErrorCode::Eio))
        }

        fn durable(&self) -> bool {
            true
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            unreachable!()
        }

        async fn load_if_changed(&self, known_revision: u64) -> Result<Option<LoadedMetadata>> {
            match known_revision {
                7 => Ok(None),
                0 => Ok(Some(LoadedMetadata {
                    revision: 0,
                    namespace: None,
                })),
                _ => Err(FsError::new(ErrorCode::Eio)),
            }
        }

        async fn concurrent_mode_state(&self) -> Result<ConcurrentModeState> {
            Ok(ConcurrentModeState::Mrc2(self.0))
        }

        async fn preflight_new_bound_mode(&self) -> Result<()> {
            Ok(())
        }

        async fn preflight_mrc1_to_bound_mode(&self, expected_revision: u64) -> Result<()> {
            if expected_revision == 7 {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Eagain))
            }
        }

        async fn preflight_trusted_unstamped_mrc1(
            &self,
            expected_revision: u64,
            expected_volume: VolumeId,
        ) -> Result<()> {
            self.preflight_mrc1_to_bound_mode(expected_revision).await?;
            if expected_volume.as_str() == "selected-volume" {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Estale))
            }
        }

        async fn migrate_trusted_unstamped_mrc1(
            &self,
            backing: ConcurrentBackingId,
            expected_revision: u64,
            expected_volume: VolumeId,
        ) -> Result<()> {
            self.preflight_trusted_unstamped_mrc1(expected_revision, expected_volume)
                .await?;
            self.prepare_bound_concurrent_mode(backing).await
        }

        async fn prepare_bound_concurrent_mode(&self, backing: ConcurrentBackingId) -> Result<()> {
            if backing == self.0 {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Estale))
            }
        }

        async fn acquire_writer(&self, _owner: &str, _ttl: Duration) -> Result<WriterLease> {
            unreachable!()
        }

        async fn renew_writer(&self, _lease: &WriterLease, _ttl: Duration) -> Result<WriterLease> {
            unreachable!()
        }

        async fn release_writer(&self, _lease: &WriterLease) -> Result<()> {
            unreachable!()
        }

        async fn publish(
            &self,
            _expected_revision: u64,
            _lease: &WriterLease,
            _namespace: Namespace,
        ) -> Result<u64> {
            unreachable!()
        }

        async fn publish_bound_if_revision(
            &self,
            backing: ConcurrentBackingId,
            expected_revision: u64,
            _namespace: Namespace,
        ) -> Result<u64> {
            if backing == self.0 {
                Ok(expected_revision + 1)
            } else {
                Err(FsError::new(ErrorCode::Estale))
            }
        }

        async fn migrate_mrc1_to_bound_mode(
            &self,
            backing: ConcurrentBackingId,
            expected_revision: u64,
        ) -> Result<()> {
            if backing == self.0 && expected_revision == 7 {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Estale))
            }
        }

        async fn flush(&self) -> Result<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn erased_metadata_forwards_conditional_load_and_provider_errors() {
        let id = ConcurrentBackingId::from_bytes([0x95; 16]).unwrap();
        let inner = Arc::new(IdentityProbeMetadataStore(id)) as Arc<dyn MetadataStore>;
        #[cfg(feature = "observability")]
        let telemetry = Telemetry::new(mount_rs_observability::TelemetryConfig::enabled(
            "conditional-load-test",
        ));
        #[cfg(feature = "observability")]
        let erased = ErasedMetadataStore::new(inner, telemetry.clone());
        #[cfg(not(feature = "observability"))]
        let erased = ErasedMetadataStore::new(inner);

        assert!(erased.load_if_changed(7).await.unwrap().is_none());
        let loaded = erased.load_if_changed(0).await.unwrap().unwrap();
        assert_eq!(loaded.revision, 0);
        assert!(loaded.namespace.is_none());
        assert_eq!(
            erased.load_if_changed(8).await.unwrap_err().code,
            ErrorCode::Eio
        );
        #[cfg(feature = "observability")]
        {
            assert_eq!(telemetry.snapshot().operations, 3);
            assert_eq!(telemetry.snapshot().errors, 1);
        }
    }

    #[tokio::test]
    async fn erased_metadata_forwards_bound_mode_cas_and_migration() {
        let id = ConcurrentBackingId::from_bytes([0x93; 16]).unwrap();
        let other = ConcurrentBackingId::from_bytes([0x94; 16]).unwrap();
        let inner = Arc::new(IdentityProbeMetadataStore(id)) as Arc<dyn MetadataStore>;
        #[cfg(feature = "observability")]
        let erased = ErasedMetadataStore::new(inner, Telemetry::disabled());
        #[cfg(not(feature = "observability"))]
        let erased = ErasedMetadataStore::new(inner);
        assert_eq!(
            erased.concurrent_mode_state().await.unwrap(),
            ConcurrentModeState::Mrc2(id)
        );
        erased.preflight_new_bound_mode().await.unwrap();
        erased.preflight_mrc1_to_bound_mode(7).await.unwrap();
        assert_eq!(
            erased
                .preflight_mrc1_to_bound_mode(8)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eagain
        );
        let volume = VolumeId::new("selected-volume").unwrap();
        erased
            .preflight_trusted_unstamped_mrc1(7, volume.clone())
            .await
            .unwrap();
        erased
            .migrate_trusted_unstamped_mrc1(id, 7, volume.clone())
            .await
            .unwrap();
        assert_eq!(
            erased
                .migrate_trusted_unstamped_mrc1(other, 7, volume)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        erased.prepare_bound_concurrent_mode(id).await.unwrap();
        assert_eq!(
            erased
                .prepare_bound_concurrent_mode(other)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        let namespace = Namespace {
            format_version: 1,
            root: 1,
            next_inode: 2,
            default_uid: 0,
            default_gid: 0,
            umask: 0,
            default_chunker: ChunkerConfig {
                algorithm: "fixed-size".into(),
                version: 1,
                parameters: BTreeMap::from([("chunk_size".into(), 4096)]),
            },
            nodes: BTreeMap::new().into(),
        };
        assert_eq!(
            erased
                .publish_bound_if_revision(id, 7, namespace.clone())
                .await
                .unwrap(),
            8
        );
        assert_eq!(
            erased
                .publish_bound_if_revision(other, 7, namespace.clone())
                .await
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        let version = InodeVersion {
            structural_generation: 5,
            inode_revision: 7,
        };
        assert_eq!(
            erased.inode_mode_state().await.unwrap(),
            Some(InodeModeState {
                backing: id,
                structural_generation: 5
            })
        );
        assert_eq!(
            erased.prepare_inode_mode(id, 7).await.unwrap_err().code,
            ErrorCode::Eio
        );
        assert_eq!(
            erased.load_inode_snapshot(id).await.unwrap_err().code,
            ErrorCode::Eio
        );
        assert_eq!(
            erased.load_inode(id, 2).await.unwrap_err().code,
            ErrorCode::Eio
        );
        assert!(
            erased
                .load_inode_if_changed(id, 2, Some(version))
                .await
                .unwrap()
                .is_none()
        );
        let node = NodeMetadata {
            stats: mount_rs_core::types::Stats {
                dev: 0,
                ino: 2,
                mode: 0,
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
            },
            data: mount_rs_core::storage::NodeData::Special,
        };
        assert_eq!(
            erased
                .publish_inode_if_version(id, 2, version, node)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        assert_eq!(
            erased
                .publish_structure_if_versions(id, 5, &BTreeMap::from([(2, 7)]), namespace)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        erased.migrate_mrc1_to_bound_mode(id, 7).await.unwrap();
        assert_eq!(
            erased
                .migrate_mrc1_to_bound_mode(other, 7)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn erased_cache_forwards_flush_target_only_without_instrumentation() {
        let root = tempfile::tempdir().unwrap();
        let (metadata, store) = mount_rs_journal::open(root.path().join("drive"), None)
            .await
            .unwrap();
        let lease = Arc::new(
            metadata
                .acquire_writer("owner", Duration::from_secs(30))
                .await
                .unwrap(),
        );
        let cache = mount_rs_chunked::CachedBlockStore::new(store, 64, 16);
        let inner = Arc::new(cache) as Arc<dyn BlockStore>;
        #[cfg(feature = "observability")]
        {
            let telemetry = Telemetry::new(mount_rs_observability::TelemetryConfig::enabled(
                "flush-test",
            ));
            let observed = ErasedBlockStore::new(inner.clone(), telemetry.clone());
            assert!(observed.flush_target().is_none());
            observed.flush().await.unwrap();
            assert_eq!(telemetry.snapshot().operations, 1);
        }
        #[cfg(feature = "observability")]
        let erased = ErasedBlockStore::new(inner, Telemetry::disabled());
        #[cfg(not(feature = "observability"))]
        let erased = ErasedBlockStore::new(inner);
        if mount_rs_core::diagnostics::profile::enabled() {
            assert!(erased.flush_target().is_none());
        } else {
            let target = erased.flush_target().unwrap();
            assert!(
                metadata
                    .fenced_flush()
                    .unwrap()
                    .flush_pair_if_current(lease, target)
                    .await
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn erased_blocks_forward_shared_reads_without_bypassing_telemetry() {
        let store = SqliteBlockStore::open(":memory:").unwrap();
        let cache = mount_rs_chunked::CachedBlockStore::new(store, 64, 16);
        let id = cache.put(b"abcd").await.unwrap();
        let extents = [mount_rs_core::storage::BlockExtent {
            file_offset: 0,
            block: id,
            block_offset: 0,
            length: 4,
        }];
        let inner = Arc::new(cache.clone()) as Arc<dyn BlockStore>;
        #[cfg(feature = "observability")]
        {
            let telemetry = Telemetry::new(mount_rs_observability::TelemetryConfig::enabled(
                "shared-block-test",
            ));
            let observed = ErasedBlockStore::new(inner.clone(), telemetry.clone());
            assert!(observed.try_share_blocks(&extents).is_none());
            assert_eq!(observed.get(&extents[0].block).await.unwrap(), b"abcd");
            assert_eq!(telemetry.snapshot().operations, 1);
        }
        #[cfg(feature = "observability")]
        let erased = ErasedBlockStore::new(inner, Telemetry::disabled());
        #[cfg(not(feature = "observability"))]
        let erased = ErasedBlockStore::new(inner);
        if mount_rs_core::diagnostics::profile::enabled() {
            assert!(erased.try_share_blocks(&extents).is_none());
            return;
        }
        let pinned = erased.try_share_blocks(&extents).unwrap();
        let direct = cache.try_share_blocks(&extents).unwrap();
        assert!(Arc::ptr_eq(&pinned[0].0, &direct[0].0));
        drop(direct);
        cache.clear().await;
        assert!(erased.try_share_blocks(&extents).is_none());
        assert_eq!(pinned[0].as_ref(), b"abcd");
    }

    #[tokio::test]
    async fn erased_blocks_forward_concurrent_backing_failure() {
        let inner = Arc::new(SqliteBlockStore::open(":memory:").unwrap()) as Arc<dyn BlockStore>;
        #[cfg(feature = "observability")]
        let erased = ErasedBlockStore::new(inner, Telemetry::disabled());
        #[cfg(not(feature = "observability"))]
        let erased = ErasedBlockStore::new(inner);
        assert!(erased.put_includes_flush_barrier());
        let error = erased
            .prepare_concurrent_backing()
            .await
            .expect_err("volatile SQLite block preflight must reach the provider");
        assert_eq!(error.code, ErrorCode::Enotsup);
    }
}
