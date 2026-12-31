//! The existing exclusive ChunkedFs writer owns one branch. A branch's
//! incarnation, lease fence, expiry and head are checked at publication.
use super::*;
use async_trait::async_trait;
use mount_rs_core::storage::{LoadedMetadata, MetadataStore, Namespace, WriterLease};

struct Base {
    revision: Revision,
    namespace: Namespace,
}

/// Constructed only by Repository. A provider cannot independently substitute
/// a different block store, branch incarnation, or recovery journal.
#[derive(Clone)]
pub struct BranchMetadata<B> {
    repo: Repository<B>,
    pub(crate) id: u64,
    selector: String,
    pub(crate) journal: Option<String>,
    cached: Arc<ParkCell<Option<Base>>>,
    _pin: Arc<Pin>,
}

fn stale() -> FsError {
    FsError::new(ErrorCode::Estale).with_message("branch writer is stale")
}
fn expiry(at: u64, ttl: Duration) -> Result<u64> {
    let delta = u64::try_from(ttl.as_millis()).map_err(backend_error)?;
    if delta == 0 {
        return Err(FsError::new(ErrorCode::Einval));
    }
    at.checked_add(delta)
        .filter(|v| *v <= i64::MAX as u64)
        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))
}

impl<B: BlockStore + Clone + 'static> Repository<B> {
    /// Use the selector name#id to bind access to one incarnation. Recreating
    /// a deleted name never transfers grants authorized for its previous ID.
    pub async fn named_head(&self, selector: &str) -> Result<Head> {
        let selector = selector.to_owned();
        self.db(move |db| Ok(branch(db, &selector)?.head)).await
    }

    /// Check an existing worker backing without provisioning a new one.
    pub async fn verify_worker_backing(&self) -> Result<()> {
        if !self.blocks.durable() || !self.blocks.uses_sha256_block_ids() {
            return Err(FsError::enotsup(
                "remote branch workers require durable SHA-256 blocks",
            ));
        }
        self.blocks.verify_concurrent_backing(self.authority).await
    }

    /// Prepare the two halves of one exclusive checkout for a trusted worker.
    /// Keep this object on the catalog host. Its lifetime pins the local
    /// retention lock even while the worker is publishing over a network.
    /// An existing durable journal must first be recovered by its owner.
    pub async fn worker_stores(&self, branch: &str) -> Result<(BranchMetadata<B>, B)> {
        if !self.blocks.durable() || !self.blocks.uses_sha256_block_ids() {
            return Err(FsError::enotsup(
                "remote branch workers require durable SHA-256 blocks",
            ));
        }
        let head = self.named_head(branch).await?;
        let metadata = self.prepare_checkout(branch, head.id, None, None).await?;
        Ok((metadata, self.blocks.clone()))
    }

    pub async fn checkout(&self, branch: &str, options: ChunkedOptions) -> Result<BranchFs<B>> {
        let id = self.named_head(branch).await?.id;
        let metadata = self.prepare_checkout(branch, id, None, None).await?;
        ChunkedFs::open(metadata, self.blocks.clone(), options).await
    }

    pub(super) async fn checkout_identity(&self, selector: &str) -> Result<(u64, Option<String>)> {
        let selector = selector.to_owned();
        self.db(move |db| {
            let row = branch(db, &selector)?;
            if row.head.snapshot {
                return Err(FsError::new(ErrorCode::Erofs));
            }
            Ok((row.head.id, row.journal))
        })
        .await
    }

    pub(super) async fn prepare_checkout(
        &self,
        selector: &str,
        expected_id: u64,
        journal: Option<&str>,
        guard: Option<mount_rs_writeback::JournalGuard>,
    ) -> Result<BranchMetadata<B>> {
        let pin = self.pin(false)?;
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let selector = selector.to_owned();
        let marker = journal.map(str::to_owned);
        let held = pin.clone();
        let (name, _guard, _held) = self
            .transaction(move |db| {
                let row = branch(db, &selector)?;
                if row.head.id != expected_id {
                    return Err(stale());
                }
                if row.head.snapshot {
                    return Err(FsError::new(ErrorCode::Erofs));
                }
                if row.expires > now()? {
                    return Err(
                        FsError::new(ErrorCode::Ebusy).with_message("branch already has a writer")
                    );
                }
                if row.journal != marker {
                    if row.journal.is_some() {
                        return Err(FsError::new(ErrorCode::Ebusy)
                            .with_message("recover the reserved branch journal first"));
                    }
                    db.execute(
                        "UPDATE heads SET journal=?1 WHERE id=?2",
                        params![marker, expected_id],
                    )
                    .map_err(backend_error)?;
                }
                Ok((row.head.name, guard, held))
            })
            .await?;
        Ok(BranchMetadata {
            repo: self.clone(),
            id: expected_id,
            selector: format!("{name}#{expected_id}"),
            journal: journal.map(str::to_owned),
            cached: Arc::new(ParkCell::new(None)),
            _pin: pin,
        })
    }

    pub(super) async fn clear_journal(
        &self,
        id: u64,
        marker: &str,
        guard: mount_rs_writeback::JournalGuard,
    ) -> Result<()> {
        let marker = marker.to_owned();
        self.transaction(move |db| {
            let changed = db
                .execute(
                    "UPDATE heads SET journal=NULL WHERE id=?1 AND journal=?2 AND owner IS NULL",
                    params![id, marker],
                )
                .map_err(backend_error)?;
            if changed != 1 {
                return Err(stale());
            }
            Ok(guard)
        })
        .await
        .map(drop)
    }
}

impl<B: BlockStore + Clone + 'static> BranchMetadata<B> {
    fn current(&self, db: &Connection) -> Result<Branch> {
        let row = branch(db, &self.selector).map_err(|e| {
            if e.code == ErrorCode::Enoent {
                stale()
            } else {
                e
            }
        })?;
        if row.head.id != self.id || row.head.snapshot || row.journal != self.journal {
            return Err(stale());
        }
        Ok(row)
    }
    fn load_at(&self, db: &Connection, row: &Branch) -> Result<LoadedMetadata> {
        let current = revision(db, row.head.revision)?;
        let mut namespace = pages::load(db, &current.root)?;
        let mut cached = self
            .cached
            .lock()
            .map_err(|_| backend_error("branch base mutex poisoned"))?;
        *cached = Some(Base {
            revision: current,
            namespace: namespace.clone(),
        });
        namespace.next_inode = namespace.next_inode.max(row.floor);
        if namespace.next_inode > row.ceiling {
            return Err(backend_error("invalid inode allocation range"));
        }
        Ok(LoadedMetadata {
            revision: row.head.revision,
            namespace: Some(namespace),
        })
    }
}

#[async_trait]
impl<B: BlockStore + Clone + 'static> MetadataStore for BranchMetadata<B> {
    fn fenced_flush(&self) -> Option<&dyn mount_rs_core::storage::FencedMetadataFlush> {
        Some(self)
    }

    fn durable(&self) -> bool {
        true
    }
    fn publish_includes_flush_barrier(&self) -> bool {
        true
    }
    async fn load(&self) -> Result<LoadedMetadata> {
        let this = self.clone();
        self.repo
            .db(move |db| {
                let tx = db.unchecked_transaction().map_err(backend_error)?;
                this.load_at(&tx, &this.current(&tx)?)
            })
            .await
    }
    async fn load_if_changed(&self, known: u64) -> Result<Option<LoadedMetadata>> {
        let this = self.clone();
        self.repo
            .db(move |db| {
                let tx = db.unchecked_transaction().map_err(backend_error)?;
                let row = this.current(&tx)?;
                if row.head.revision == known {
                    return Ok(None);
                }
                this.load_at(&tx, &row).map(Some)
            })
            .await
    }
    async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
        if owner.is_empty() {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let owner = owner.to_owned();
        let this = self.clone();
        self.repo
            .transaction(move |db| {
                let row = this.current(db)?;
                let at = now()?;
                let end = expiry(at, ttl)?;
                // Another prepared checkout can claim the lease between
                // prepare_checkout and this IMMEDIATE transaction. Keep
                // the metadata conflict distinct from fence exhaustion.
                if row.expires > at {
                    return Err(
                        FsError::new(ErrorCode::Eagain).with_message("writer already active")
                    );
                }
                let fence = db
                    .query_row(
                        "UPDATE heads SET owner=?1,expires=?2,fence=fence+1
                         WHERE id=?3 AND expires<=?4 AND fence<9223372036854775807 RETURNING fence",
                        params![owner, end, this.id, at],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(backend_error)?
                    .ok_or_else(|| {
                        FsError::new(ErrorCode::Eoverflow)
                            .with_message("writer lease fence exhausted")
                    })?;
                Ok(WriterLease {
                    owner,
                    fence,
                    expires_at_ms: end,
                })
            })
            .await
    }
    async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
        let lease = lease.clone();
        let id = self.id;
        self.repo
            .transaction(move |db| {
                let at = now()?;
                let end = expiry(at, ttl)?;
                let n = db
                    .execute(
                        "UPDATE heads SET expires=?1
                         WHERE id=?2 AND owner=?3 AND fence=?4 AND expires=?5 AND expires>?6",
                        params![end, id, lease.owner, lease.fence, lease.expires_at_ms, at],
                    )
                    .map_err(backend_error)?;
                if n != 1 {
                    return Err(stale());
                }
                Ok(WriterLease {
                    expires_at_ms: end,
                    ..lease
                })
            })
            .await
    }

    async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
        let lease = lease.clone();
        let id = self.id;
        self.repo
            .transaction(move |db| {
                let n = db
                    .execute(
                        "UPDATE heads SET owner=NULL,expires=0
                         WHERE id=?1 AND owner=?2 AND fence=?3 AND expires=?4",
                        params![id, lease.owner, lease.fence, lease.expires_at_ms],
                    )
                    .map_err(backend_error)?;
                if n != 1 {
                    return Err(stale());
                }
                Ok(())
            })
            .await
    }

    async fn publish(
        &self,
        expected: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64> {
        let this = self.clone();
        let lease = lease.clone();
        self.repo
            .transaction(move |db| {
                let row = this.current(db)?;
                if row.head.revision != expected {
                    return Err(FsError::new(ErrorCode::Eagain));
                }
                if namespace.next_inode < row.floor || namespace.next_inode > row.ceiling {
                    return Err(FsError::new(ErrorCode::Eoverflow)
                        .with_message("branch inode range exhausted"));
                }
                let mut cached = this
                    .cached
                    .lock()
                    .map_err(|_| backend_error("branch base mutex poisoned"))?;
                let base = cached
                    .as_ref()
                    .filter(|b| b.revision.id == expected)
                    .map(|b| (b.revision.root.as_str(), &b.namespace));
                let root = pages::store(db, &namespace, base)?;
                let rev = record(db, &root, &[expected], "write", None)?;
                // Check after page construction. Expiry, fencing and publication
                // are evaluated under the same SQLite write transaction.
                let changed = db
                    .execute(
                        "UPDATE heads SET revision=?1 WHERE id=?2 AND revision=?3
                         AND owner=?4 AND fence=?5 AND expires=?6 AND expires>?7",
                        params![
                            rev.id,
                            this.id,
                            expected,
                            lease.owner,
                            lease.fence,
                            lease.expires_at_ms,
                            now()?
                        ],
                    )
                    .map_err(backend_error)?;
                if changed != 1 {
                    return Err(stale());
                }
                let id = rev.id;
                *cached = Some(Base {
                    revision: rev,
                    namespace,
                });
                Ok(id)
            })
            .await
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl<B: BlockStore + Clone + 'static> mount_rs_core::storage::FencedMetadataFlush
    for BranchMetadata<B>
{
    async fn flush_if_current(&self, lease: Arc<WriterLease>) -> Result<bool> {
        // SQLite FULL commits already include the metadata barrier. Check
        // the exact owner generation after the block barrier, without an
        // otherwise unnecessary FULL commit just to renew a fresh token.
        let this = self.clone();
        self.repo
            .db(move |db| {
                let tx = db.unchecked_transaction().map_err(backend_error)?;
                this.current(&tx)?;
                tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM heads WHERE id=?1 AND owner=?2
                 AND fence=?3 AND expires=?4 AND expires>?5)",
                    params![
                        this.id,
                        lease.owner,
                        lease.fence,
                        lease.expires_at_ms,
                        now()?
                    ],
                    |r| r.get(0),
                )
                .map_err(backend_error)
            })
            .await
    }
}

// This fixture uses Repository::init with a private SQLite block store.
#[cfg(all(
    test,
    any(target_os = "macos", all(target_os = "linux", target_env = "gnu"))
))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn prepared_workers_contend_for_the_last_fence_without_wrapping() {
        let root = tempfile::tempdir().unwrap();
        let repo = Repository::init(
            root.path().join("repo"),
            ChunkedOptions::fixed("owner", 4096).unwrap(),
        )
        .await
        .unwrap();
        repo.transaction(|db| {
            db.execute(
                "UPDATE heads SET fence=?1 WHERE name='main'",
                [i64::MAX - 1],
            )
            .map_err(backend_error)?;
            Ok(())
        })
        .await
        .unwrap();
        // Prepare both before acquiring, just like two simultaneous
        // gateways. The loser cannot replace or clear the winner.
        let (one, _) = repo.worker_stores("main").await.unwrap();
        let (two, _) = repo.worker_stores("main").await.unwrap();
        let ttl = Duration::from_secs(30);
        let lease = one.acquire_writer("first", ttl).await.unwrap();
        assert_eq!(lease.fence, i64::MAX as u64);
        let conflict = two.acquire_writer("second", ttl).await.unwrap_err();
        assert_eq!(conflict.code, ErrorCode::Eagain);
        assert!(matches!(
            repo.worker_stores("main").await,
            Err(err) if err.code == ErrorCode::Ebusy
        ));
        one.release_writer(&lease).await.unwrap();
        let exhausted = two.acquire_writer("second", ttl).await.unwrap_err();
        assert_eq!(exhausted.code, ErrorCode::Eoverflow);
        assert!(one.renew_writer(&lease, ttl).await.is_err());
    }
}
