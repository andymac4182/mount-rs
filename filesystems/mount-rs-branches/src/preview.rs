//! A replay preview may need the bytes produced by an earlier step. Keep
//! them private to one plan, with no write, flush or delete on the provider.
//! The repository pins the immutable inputs for the lifetime of the replay.

use async_trait::async_trait;
use mount_rs_core::park_cell::{ParkCell, ParkCellGuard};
use mount_rs_core::storage::{BlockId, BlockStore, checked_buffer_reservation, copy_block_range};
use mount_rs_core::{ErrorCode, FsError, Result, backend_error};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, hash_map::RandomState};
use std::hash::BuildHasher;

const STAGING_LIMIT: usize = 64 * 1024 * 1024;
const ENTRY_CHARGE: usize = 256;

#[derive(Default)]
struct Staged {
    reserved: usize,
    entries: BTreeMap<BlockId, Box<[u8]>>,
}

pub(super) struct PreviewBlocks<'a, B: BlockStore> {
    backing: &'a B,
    staged: ParkCell<Staged>,
    scope: u64,
    limit: usize,
}

impl<'a, B: BlockStore> PreviewBlocks<'a, B> {
    pub(super) fn new(backing: &'a B) -> Self {
        Self {
            backing,
            staged: ParkCell::default(),
            scope: RandomState::new().hash_one("mount-rs preview"),
            limit: STAGING_LIMIT,
        }
    }

    fn lock(&self) -> Result<ParkCellGuard<'_, Staged>> {
        self.staged
            .lock()
            .map_err(|_| backend_error("preview staging mutex poisoned"))
    }
}

fn full() -> FsError {
    FsError::new(ErrorCode::Enospc)
        .with_syscall("preview")
        .with_message("replay preview exceeds its in-memory staging budget")
}

#[async_trait]
impl<B: BlockStore> BlockStore for PreviewBlocks<'_, B> {
    fn durable(&self) -> bool {
        false
    }

    fn uses_sha256_block_ids(&self) -> bool {
        self.backing.uses_sha256_block_ids()
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        checked_buffer_reservation(0, bytes.len(), ENTRY_CHARGE, self.limit).ok_or_else(full)?;
        // Preserve layout equality when the provider guarantees canonical
        // content addresses. For opaque providers that assign fresh IDs
        // to each put, emulate that with IDs scoped to this one preview.
        let digest = self
            .uses_sha256_block_ids()
            .then(|| BlockId(format!("b{:x}", Sha256::digest(bytes))));
        let mut staged = self.lock()?;
        let id = digest.unwrap_or_else(|| {
            BlockId(format!(
                "preview:{:016x}:{}",
                self.scope,
                staged.entries.len()
            ))
        });
        if let Some(present) = staged.entries.get(&id) {
            if present.as_ref() != bytes {
                return Err(backend_error("preview block ID collision"));
            }
            return Ok(id);
        }
        staged.reserved =
            checked_buffer_reservation(staged.reserved, bytes.len(), ENTRY_CHARGE, self.limit)
                .ok_or_else(full)?;
        staged.entries.insert(id.clone(), bytes.into());
        Ok(id)
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        if let Some(bytes) = self.lock()?.entries.get(id) {
            return Ok(bytes.to_vec());
        }
        self.backing.get(id).await
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        if let Some(bytes) = self.lock()?.entries.get(id) {
            return copy_block_range(bytes, offset, buffer);
        }
        self.backing.read_into(id, offset, buffer).await
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }

    async fn delete(&self, _id: &BlockId) -> Result<()> {
        Err(FsError::new(ErrorCode::Erofs).with_syscall("preview delete"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ReadOnly {
        canonical: bool,
    }

    #[async_trait]
    impl BlockStore for ReadOnly {
        fn durable(&self) -> bool {
            true
        }
        fn uses_sha256_block_ids(&self) -> bool {
            self.canonical
        }
        async fn put(&self, _: &[u8]) -> Result<BlockId> {
            panic!("provider put during preview")
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            match id.0.as_str() {
                "original" => Ok(b"original".to_vec()),
                _ => Err(FsError::new(ErrorCode::Enoent)),
            }
        }
        async fn read_into(&self, id: &BlockId, offset: usize, buf: &mut [u8]) -> Result<()> {
            assert_eq!(id.0, "range");
            copy_block_range(b"provider", offset, buf)
        }
        async fn flush(&self) -> Result<()> {
            panic!("provider flush during preview")
        }
        async fn delete(&self, _: &BlockId) -> Result<()> {
            panic!("provider delete during preview")
        }
    }

    #[tokio::test]
    async fn staged_blocks_are_private_and_never_write_through() {
        let backing = ReadOnly { canonical: false };
        let overlay = PreviewBlocks::new(&backing);
        assert!(!overlay.durable());
        let a = overlay.put(b"first").await.unwrap();
        let b = overlay.put(b"first").await.unwrap();
        assert_ne!(a, b);
        assert!(a.0.starts_with("preview:"));
        let mut range = [0; 3];
        overlay.read_into(&a, 1, &mut range).await.unwrap();
        assert_eq!(&range, b"irs");
        let second = overlay.put(&range).await.unwrap();
        assert_eq!(overlay.get(&second).await.unwrap(), b"irs");
        assert_eq!(
            overlay
                .read_into(&a, usize::MAX, &mut range)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        overlay.flush().await.unwrap();
        for id in [&a, &BlockId("original".into())] {
            assert_eq!(overlay.delete(id).await.unwrap_err().code, ErrorCode::Erofs);
        }
        assert_eq!(overlay.get(&a).await.unwrap(), b"first");
        assert_eq!(
            overlay.get(&BlockId("original".into())).await.unwrap(),
            b"original"
        );
        overlay
            .read_into(&BlockId("range".into()), 2, &mut range)
            .await
            .unwrap();
        assert_eq!(&range, b"ovi");
        let other = PreviewBlocks::new(&backing);
        assert_eq!(other.get(&a).await.unwrap_err().code, ErrorCode::Enoent);
    }

    #[tokio::test]
    async fn canonical_replays_deduplicate_before_charging_again() {
        let backing = ReadOnly { canonical: true };
        let mut overlay = PreviewBlocks::new(&backing);
        overlay.limit = ENTRY_CHARGE + 3;
        let id = overlay.put(b"abc").await.unwrap();
        assert_eq!(
            id.0,
            "bba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(overlay.put(b"abc").await.unwrap(), id);
        assert_eq!(
            overlay.put(b"other").await.unwrap_err().code,
            ErrorCode::Enospc
        );
        assert_eq!(overlay.put(b"").await.unwrap_err().code, ErrorCode::Enospc);
        assert_eq!(overlay.get(&id).await.unwrap(), b"abc");
        let state = overlay.lock().unwrap();
        assert_eq!(state.reserved, overlay.limit);
        assert_eq!(state.entries.len(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn replay_preview_observes_intermediate_conflict_without_leaving_payloads() {
        use crate::{ChunkedOptions, LandMode, MergeOptions, MergePolicy, Repository};
        use mount_rs_core::FsDriver;

        async fn write(repo: &Repository, name: &str, bytes: &[u8]) {
            let options = ChunkedOptions::fixed(name, 4096)
                .unwrap()
                .with_writeback(true);
            let fs = repo.checkout(name, options).await.unwrap();
            fs.write_file("/f", bytes).await.unwrap();
            fs.syncfs().await.unwrap();
            fs.shutdown().await.unwrap();
        }

        let dir = tempfile::tempdir().unwrap();
        let options = ChunkedOptions::fixed("init", 4096).unwrap();
        let repo = Repository::init(dir.path(), options).await.unwrap();
        write(&repo, "main", b"a\nb\nc\n").await;
        repo.fork("main", "worker").await.unwrap();
        write(&repo, "main", b"A\nb\nc\n").await;
        // The first replay produces "A B c" in a new immutable block. The
        // second must read that exact result to detect the competing edit.
        // The third undoes the conflict, so comparing only tips would miss it.
        write(&repo, "worker", b"a\nB\nc\n").await;
        write(&repo, "worker", b"x\nB\nc\n").await;
        write(&repo, "worker", b"a\nB\nC\n").await;
        let options = MergeOptions {
            policy: MergePolicy::Text,
            ..Default::default()
        };
        repo.gc().await.unwrap();
        let heads = repo.list().await.unwrap();
        assert!(
            repo.preview("main", "worker", &options)
                .await
                .unwrap()
                .is_empty()
        );
        let conflicts = repo
            .preview_mode("main", "worker", LandMode::Rebase, &options)
            .await
            .unwrap();
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].path, "/f");
        assert_eq!(repo.list().await.unwrap(), heads);
        let gc = repo.gc().await.unwrap();
        assert_eq!(gc.local_blocks_removed, Some(0));
        assert_eq!((gc.pages_removed, gc.revisions_removed), (0, 0));
        let result = repo
            .land("main", "worker", LandMode::Rebase, &options)
            .await
            .unwrap();
        assert_eq!(result.conflicts, conflicts);
        assert!(result.revision.is_none());
    }
}
