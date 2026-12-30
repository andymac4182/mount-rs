//! The durable catalog reservation outlives the writer lease. Losing the
//! lease alone must never permit GC or a second owner to bypass local edits.
//! The journal's private lock spans reservation through final clean detach.

use super::{BranchMetadata, Repository, blocking, catalog};
use mount_rs_chunked::{ChunkedFs, ChunkedOptions};
use mount_rs_core::storage::BlockStore;
use mount_rs_core::{ErrorCode, FsError, Result, backend_error};
use mount_rs_writeback::{Durability, JournalGuard, WritebackOptions, WritebackStore};
use serde::{Deserialize, Serialize};
use std::ops::Deref;
use std::path::PathBuf;
use std::time::Duration;

type Filesystem<B> = ChunkedFs<BranchMetadata<B>, WritebackStore<B>>;

/// The journal is private to its owner. When locked, live counters are
/// available from the owning checkout and are unknown to another process.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BranchWritebackStatus {
    pub journal_path: PathBuf,
    pub locked: bool,
    pub pending_blocks: Option<usize>,
    pub pending_bytes: Option<u64>,
    pub pending_namespace: Option<bool>,
}

struct Reservation {
    guard: JournalGuard,
    marker: String,
    branch_id: u64,
}

/// Owns a single writer and its upload queue. Close transport handles first,
/// then call this wrapper's `shutdown` to release the journal reservation.
/// Dropping it without shutdown leaves a recoverable journal on the branch.
pub struct WritebackCheckout<B: BlockStore + Clone + 'static> {
    repo: Repository<B>,
    filesystem: Filesystem<B>,
    reservation: Option<Reservation>,
}

impl<B: BlockStore + Clone + 'static> Deref for WritebackCheckout<B> {
    type Target = Filesystem<B>;

    fn deref(&self) -> &Self::Target {
        &self.filesystem
    }
}

impl<B: BlockStore + Clone + 'static> WritebackCheckout<B> {
    /// Clone the filesystem for transports. Keep the checkout itself to
    /// complete the remote barrier and release the durable reservation.
    pub fn filesystem(&self) -> &Filesystem<B> {
        &self.filesystem
    }

    /// Stop accepting mutations, publish any dirty namespace, drain even
    /// unreferenced staged blocks, then fence any delayed local staging job.
    pub async fn shutdown(self) -> Result<()> {
        self.filesystem.shutdown().await?;
        let blocks = self.filesystem.block_store();
        blocks.flush().await?;
        if let Some(reservation) = self.reservation {
            self.repo.detach_journal(reservation).await?;
        } else if blocks.status().pending_namespace {
            return Err(FsError::backend("a writeback namespace was not published"));
        }
        Ok(())
    }
}

fn check_exclusive(options: &ChunkedOptions) -> Result<()> {
    if options.concurrent_writes
        || options.delegated
        || options.inode_updates
        || options.checkout_path.is_some()
        || options.owner.is_empty()
        || options.lease_ttl.as_millis() == 0
        || (!options.read_lease_cache_window.is_zero()
            && (options.read_lease_cache_window < Duration::from_millis(20)
                || options.read_lease_cache_window > options.lease_ttl / 4))
    {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("branch writeback requires a valid exclusive writer lease"));
    }
    Ok(())
}

impl<B: BlockStore + Clone + 'static> Repository<B> {
    fn journal_scope(&self, branch_id: u64) -> String {
        format!("mount-rs-branches-v1/{}/{branch_id}", self.catalog.id)
    }

    /// Inspect the durable reservation without replaying pending changes.
    /// A missing or replaced reserved journal is an error, never a clean one.
    /// Volatile and write-through checkouts have no on-disk reservation.
    pub async fn writeback_status(&self, branch: &str) -> Result<Option<BranchWritebackStatus>> {
        let selector = branch.to_owned();
        let row = self.db(move |db| catalog::branch(db, &selector)).await?;
        let Some(marker) = row.journal else {
            return Ok(None);
        };
        let (path, id): (PathBuf, String) = serde_json::from_str(&marker).map_err(backend_error)?;
        let authority = self.authority;
        let scope = self.journal_scope(row.head.id);
        blocking(move || {
            let counts = match JournalGuard::open(&path, authority, &scope, Some(&id)) {
                Ok(guard) => Some(guard.pending_counts()?),
                Err(error) if error.code == ErrorCode::Ebusy => None,
                Err(error) => return Err(error),
            };
            Ok(Some(BranchWritebackStatus {
                journal_path: path,
                locked: counts.is_none(),
                pending_blocks: counts.map(|(blocks, _, _)| blocks),
                pending_bytes: counts.map(|(_, bytes, _)| bytes),
                pending_namespace: counts.map(|(_, _, pending)| pending),
            }))
        })
        .await
    }

    /// Open a per-branch upload queue. Local durability requires both the
    /// original repository and its private journal directory on restart.
    /// A branch incarnation is never re-used after deletion and recreation.
    pub async fn checkout_with_writeback(
        &self,
        branch: &str,
        options: ChunkedOptions,
        writeback: WritebackOptions,
    ) -> Result<WritebackCheckout<B>> {
        check_exclusive(&options)?;
        writeback.validate()?;
        if !self.blocks.uses_sha256_block_ids() {
            return Err(FsError::enotsup(
                "writeback requires content-addressed SHA-256 blocks",
            ));
        }
        if writeback.durability != Durability::Memory && !self.blocks.durable() {
            return Err(FsError::enotsup(
                "durable writeback requires durable blocks",
            ));
        }
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let (branch_id, previous) = self.checkout_identity(branch).await?;
        let scope = self.journal_scope(branch_id);
        let options = options.with_writeback(writeback.durability != Durability::Remote);
        let reservation = if let Durability::LocalJournal(path) = &writeback.durability {
            let authority = self.authority;
            let path = path.clone();
            let binding = scope.clone();
            let old = previous.clone();
            Some(
                blocking(move || {
                    let expected: Option<(PathBuf, String)> = old
                        .as_deref()
                        .map(serde_json::from_str)
                        .transpose()
                        .map_err(backend_error)?;
                    if let Some((original, _)) = &expected
                        && path.canonicalize().as_ref().ok() != Some(original)
                    {
                        return Err(FsError::new(ErrorCode::Estale).with_message(
                            "recovery requires the original branch journal directory",
                        ));
                    }
                    let guard = JournalGuard::open(
                        &path,
                        authority,
                        &binding,
                        expected.as_ref().map(|(_, id)| id.as_str()),
                    )?;
                    let marker = serde_json::to_string(&(guard.path(), guard.id()))
                        .map_err(backend_error)?;
                    Ok(Reservation {
                        guard,
                        marker,
                        branch_id,
                    })
                })
                .await?,
            )
        } else {
            if previous.is_some() {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_message("recover this branch's journal first"));
            }
            None
        };
        let metadata = self
            .prepare_checkout(
                branch,
                branch_id,
                reservation.as_ref().map(|r| r.marker.as_str()),
                reservation.as_ref().map(|r| r.guard.clone()),
            )
            .await?;

        let opened = async {
            let blocks = match &reservation {
                Some(r) => {
                    WritebackStore::open_prepared(
                        self.blocks.clone(),
                        self.authority,
                        scope,
                        writeback,
                        r.guard.clone(),
                    )
                    .await?
                }
                None => {
                    WritebackStore::open(self.blocks.clone(), self.authority, scope, writeback)
                        .await?
                }
            };
            ChunkedFs::open(metadata, blocks, options).await
        }
        .await;
        match opened {
            Ok(filesystem) => Ok(WritebackCheckout {
                repo: self.clone(),
                filesystem,
                reservation,
            }),
            Err(error) => {
                // Release an unused fresh reservation only when both the
                // journal and catalog prove no writer or pending work remains.
                if previous.is_none()
                    && let Some(reservation) = reservation
                {
                    let _ = self.detach_journal(reservation).await;
                }
                Err(error)
            }
        }
    }

    async fn detach_journal(&self, reservation: Reservation) -> Result<()> {
        let Reservation {
            guard,
            marker,
            branch_id,
        } = reservation;
        let guard = blocking(move || {
            guard.try_seal()?;
            Ok(guard)
        })
        .await?;
        self.clear_journal(branch_id, &marker, guard).await
    }
}
