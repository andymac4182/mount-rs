//! Copies across storage authorities create independent roots. The only
//! block IDs published are those returned by the destination's own puts.
use super::*;
use mount_rs_core::storage::Namespace;
use mount_rs_core::versioning::{VersionId, VersionedMetadataStore};
use mount_rs_versioned::{VersionedCoordinator, copy_pinned_namespace};

impl<B: BlockStore + Clone + 'static> Repository<B> {
    /// Import one retained version from the standalone version coordinator.
    /// Its lease is renewed during transfer and released before the new
    /// branch is published. A failed transfer may leave unreferenced blocks.
    pub async fn import_version<M, S>(
        &self,
        source: &VersionedCoordinator<M, S>,
        version: &VersionId,
        name: &str,
    ) -> Result<Head>
    where
        M: VersionedMetadataStore + Clone + 'static,
        S: BlockStore + Clone + 'static,
    {
        let pin = self.prepare_import(name).await?;
        let view = source.view(version).await?;
        let copied = if view.version() != version {
            Err(backend_error(
                "provider returned a different source version",
            ))
        } else {
            view.copy_namespace_to(&self.blocks).await
        };
        let closed = view.close().await;
        let namespace = copied?;
        closed?;
        self.publish_import(name, namespace, pin).await
    }

    /// Copy a committed branch, snapshot or explicit revision to a fresh
    /// writable branch in this repository. This copies every distinct block
    /// once, even when provider labels happen to match. For a shared branch
    /// with ancestry in this repository, use [`Self::fork`].
    pub async fn fork_copy<S: BlockStore + Clone + 'static>(
        &self,
        source: &Repository<S>,
        reference: &str,
        name: &str,
    ) -> Result<Head> {
        let pin = self.prepare_import(name).await?;
        let source_pin = source.pin(false)?;
        source
            .blocks
            .verify_concurrent_backing(source.authority)
            .await?;
        let selector = reference.to_owned();
        let (namespace, _source_pin) = source
            .db(move |db| {
                let rev = resolve(db, &selector)?;
                Ok((pages::load(db, &rev.root)?, source_pin))
            })
            .await?;
        let copied = copy_pinned_namespace(namespace, &source.blocks, &self.blocks).await?;
        source
            .blocks
            .verify_concurrent_backing(source.authority)
            .await?;
        self.publish_import(name, copied, pin).await
    }

    async fn prepare_import(&self, name: &str) -> Result<Arc<Pin>> {
        validate_name(name)?;
        let pin = self.pin(false)?;
        // Avoid a large transfer for an existing name. insert_head performs
        // the authoritative check inside the publication transaction.
        match self.named_head(name).await {
            Ok(_) => return Err(FsError::new(ErrorCode::Eexist)),
            Err(e) if e.code == ErrorCode::Enoent => {}
            Err(e) => return Err(e),
        }
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        Ok(pin)
    }

    async fn publish_import(
        &self,
        name: &str,
        namespace: Namespace,
        pin: Arc<Pin>,
    ) -> Result<Head> {
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let name = name.to_owned();
        let (head, _pin) = self
            .transaction(move |db| {
                // Validation guarantees next_inode exceeds every live inode.
                // Preserve the source high-water mark even after deletions.
                let floor = i64::try_from(namespace.next_inode)
                    .map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
                db.execute(
                    "UPDATE repository SET next_range=max(next_range,?1) WHERE singleton=1",
                    [floor],
                )
                .map_err(backend_error)?;
                // Check allocation overflow before writing metadata pages.
                next_range(db)?;
                let root = pages::store(db, &namespace, None)?;
                // Revision numbers and inode identities are local to a
                // lineage. Never use a foreign revision as parent or origin.
                let revision = record(db, &root, &[], "import", None)?.id;
                let id = insert_head(db, &name, revision, false)?;
                // Retain the target pin through commit even if this future
                // is cancelled while the database worker is running.
                Ok((
                    Head {
                        id,
                        name,
                        revision,
                        snapshot: false,
                    },
                    pin,
                ))
            })
            .await?;
        Ok(head)
    }
}
