//! Exercise actual fsynced pack files across independent repository lifetimes.
#![cfg(unix)]

use std::path::Path;

use mount_rs_branches::{Checkpoint, LandMode, MergeOptions, Repository};
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_core::storage::BlockStore;
use mount_rs_core::{ErrorCode, FsDriver};
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use mount_rs_writeback::{Durability, WritebackOptions};
use rusqlite::Connection;

fn packed(path: &Path) -> PackedBlockStore {
    PackedBlockStore::open_local(path.join("packs"), PackOptions::default()).unwrap()
}

fn options() -> ChunkedOptions {
    ChunkedOptions::fixed("worker", 4096)
        .unwrap()
        .with_writeback(true)
        .with_atime_policy(AtimePolicy::NoAtime)
}

async fn write(repo: &Repository<PackedBlockStore>, name: &str, file: &str, data: &[u8]) {
    let writer = repo.checkout(name, options()).await.unwrap();
    writer.write_file(file, data).await.unwrap();
    writer.shutdown().await.unwrap();
}

fn database(path: &Path) -> Connection {
    Connection::open(path.join("revisions.sqlite3")).unwrap()
}

fn next_range(path: &Path) -> u64 {
    database(path)
        .query_row("SELECT next_range FROM repository", [], |r| r.get(0))
        .unwrap()
}

#[tokio::test]
async fn direct_read_layout_stays_pinned_and_clips_to_requested_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init_with(&dir.path().join("repo"), packed(dir.path()), options())
        .await
        .unwrap();
    write(&repo, "main", "/file", b"abcdefg").await;
    let pinned = repo.view("main").await.unwrap();
    write(&repo, "main", "/file", b"replacement").await;

    let (length, extents) = pinned.file_read_extents("/file", 4, 8).await.unwrap();
    assert_eq!(length, 3);
    assert_eq!(extents.len(), 1);
    assert_eq!(extents[0].file_offset, 4);
    assert_eq!(extents[0].block_offset, 4);
    assert_eq!(extents[0].length, 3);
    let current = repo.view("main").await.unwrap();
    let (_, next_extents) = current.file_read_extents("/file", 4, 3).await.unwrap();
    assert_ne!(extents[0].block, next_extents[0].block);
    assert_eq!(
        pinned.file_read_extents("/file", 7, 8).await.unwrap(),
        (0, Vec::new())
    );
}

#[tokio::test]
async fn fresh_host_recovers_graph_pages_lineages_and_deleted_high_water_marks() {
    let host = tempfile::tempdir().unwrap();
    let external = tempfile::tempdir().unwrap();
    let source = host.path().join("repository");
    let repo = Repository::init_with(&source, packed(external.path()), options())
        .await
        .unwrap();
    write(&repo, "main", "/file", b"snapshot bytes").await;
    let old_inode = repo
        .view("main")
        .await
        .unwrap()
        .stat("/file")
        .await
        .unwrap()
        .ino;
    repo.snapshot("main", "before").await.unwrap();
    repo.fork("main", "feature").await.unwrap();
    write(&repo, "feature", "/feature", b"child").await;
    write(&repo, "main", "/file", b"replacement").await;
    let merged = repo
        .land("main", "feature", LandMode::Merge, &MergeOptions::default())
        .await
        .unwrap()
        .revision
        .unwrap();
    assert_eq!(merged.parents.len(), 2);
    repo.snapshot("main", "merged").await.unwrap();
    let restored = repo.restore("main", "before").await.unwrap();
    assert!(restored.origin.is_some());
    repo.fork_copy(&repo, "main", "independent").await.unwrap();

    let deleted_head = repo.fork("feature", "transient").await.unwrap().id;
    write(&repo, "transient", "/gone", b"transient").await;
    let deleted_revision = repo.head("transient").await.unwrap().id;
    repo.delete("transient").await.unwrap();
    assert!(repo.gc().await.unwrap().revisions_removed > 0);
    let next_inode = next_range(&source);

    // Force a chunk split through one string and prove message text remains
    // inert when bound into the new database.
    let message = format!("';DROP TABLE heads;--\n{}", "x".repeat(1_100_000));
    database(&source)
        .execute("UPDATE revisions SET message=?1 WHERE id=1", [&message])
        .unwrap();
    let heads = repo.list().await.unwrap();
    let history = repo.history("main", 100).await.unwrap();
    let receipt = repo.checkpoint().await.unwrap();
    assert!(receipt.chunks >= 2);
    assert_eq!(receipt.repository_id, repo.repository_id());
    assert_eq!(receipt.authority, repo.authority());
    let serialized = serde_json::to_vec(&receipt).unwrap();
    // Later changes cannot alter the checkpoint.
    write(&repo, "main", "/file", b"newer").await;
    drop(repo);
    host.close().unwrap();

    let receipt: Checkpoint = serde_json::from_slice(&serialized).unwrap();
    let replacement = tempfile::tempdir().unwrap();
    let target = replacement.path().join("restored");
    let blocks = packed(external.path());
    let repo = Repository::recover_checkpoint(&target, blocks.clone(), &receipt)
        .await
        .unwrap();
    assert_eq!(blocks.stats().pack_puts, 0);
    assert_eq!(repo.authority(), receipt.authority);
    assert_ne!(repo.repository_id(), receipt.repository_id);
    assert_eq!(repo.list().await.unwrap(), heads);
    assert_eq!(repo.history("main", 100).await.unwrap(), history);
    assert_eq!(repo.head("merged").await.unwrap(), merged);
    assert_eq!(repo.head("main").await.unwrap(), restored);
    assert_eq!(repo.head("@1").await.unwrap().message, message);
    assert_eq!(next_range(&target), next_inode);
    let main = repo.view("main").await.unwrap();
    assert_eq!(main.stat("/file").await.unwrap().ino, old_inode);
    assert_eq!(main.read_file("/file").await.unwrap(), b"snapshot bytes");
    let branch = repo.view("merged").await.unwrap();
    assert_eq!(branch.read_file("/feature").await.unwrap(), b"child");
    assert_eq!(branch.read_file("/file").await.unwrap(), b"replacement");
    let err = repo.checkout("before", options()).await.err().unwrap();
    assert_eq!(err.code, ErrorCode::Erofs);
    let err = repo.restore("main", "independent").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Exdev);

    let new = repo.fork("main", "transient").await.unwrap();
    assert!(new.id > deleted_head);
    write(&repo, "transient", "/next", b"new").await;
    assert!(repo.head("transient").await.unwrap().id > deleted_revision);
    let view = repo.view("transient").await.unwrap();
    assert_eq!(view.stat("/next").await.unwrap().ino, next_inode);
    drop((repo, view, branch, main));
    let reopened = Repository::open_with(&target, packed(external.path()))
        .await
        .unwrap();
    assert_eq!(
        reopened
            .view("transient")
            .await
            .unwrap()
            .read_file("/next")
            .await
            .unwrap(),
        b"new"
    );
}

#[tokio::test]
async fn live_checkpoint_keeps_published_head_and_excludes_pending_and_later_edits() {
    let root = tempfile::tempdir().unwrap();
    let blocks = packed(root.path());
    let repo = Repository::init_with(root.path().join("source"), blocks.clone(), options())
        .await
        .unwrap();
    let writer = repo.checkout("main", options()).await.unwrap();
    writer.write_file("/ledger", b"committed").await.unwrap();
    writer.syncfs().await.unwrap();
    writer.write_file("/ledger", b"pending").await.unwrap();
    assert_eq!(writer.read_file("/ledger").await.unwrap(), b"pending");

    // An independent publication may hold SQLite's writer lock while the
    // backup reads its committed catalog snapshot.
    let catalog = database(&root.path().join("source"));
    catalog.execute_batch("BEGIN IMMEDIATE").unwrap();
    let receipt = repo.checkpoint_published().await.unwrap();
    catalog.execute_batch("ROLLBACK").unwrap();
    writer.syncfs().await.unwrap();
    writer.write_file("/later", b"later").await.unwrap();
    writer.shutdown().await.unwrap();

    let recovered =
        Repository::recover_checkpoint(root.path().join("replacement"), blocks, &receipt)
            .await
            .unwrap();
    assert_ne!(repo.repository_id(), recovered.repository_id());
    let view = recovered.view("main").await.unwrap();
    assert_eq!(view.read_file("/ledger").await.unwrap(), b"committed");
    assert_eq!(
        view.stat("/later").await.unwrap_err().code,
        ErrorCode::Enoent
    );
    assert_eq!(
        repo.view("main")
            .await
            .unwrap()
            .read_file("/ledger")
            .await
            .unwrap(),
        b"pending"
    );
}

#[tokio::test]
async fn refuses_local_repository_live_writer_and_idle_journal_reservation() {
    let root = tempfile::tempdir().unwrap();
    let local = Repository::init(root.path().join("local"), options())
        .await
        .unwrap();
    assert_eq!(
        local.checkpoint().await.unwrap_err().code,
        ErrorCode::Enotsup
    );
    let repo = Repository::init_with(root.path().join("repo"), packed(root.path()), options())
        .await
        .unwrap();
    let writer = repo.checkout("main", options()).await.unwrap();
    assert_eq!(repo.checkpoint().await.unwrap_err().code, ErrorCode::Ebusy);
    writer.shutdown().await.unwrap();
    let journal = repo
        .checkout_with_writeback(
            "main",
            options(),
            WritebackOptions {
                durability: Durability::LocalJournal(root.path().join("journal")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    journal.write_file("/edit", b"saved").await.unwrap();
    // Release the lease without releasing the separate journal reservation.
    journal.filesystem().shutdown().await.unwrap();
    assert!(repo.writeback_status("main").await.unwrap().is_some());
    assert_eq!(repo.checkpoint().await.unwrap_err().code, ErrorCode::Ebusy);
    journal.shutdown().await.unwrap();
    repo.checkpoint().await.unwrap();
}

#[tokio::test]
async fn refuses_replaced_store_modified_receipt_and_existing_directory() {
    let root = tempfile::tempdir().unwrap();
    let blocks = packed(root.path());
    let repo = Repository::init_with(root.path().join("source"), blocks.clone(), options())
        .await
        .unwrap();
    let receipt = repo.checkpoint().await.unwrap();
    let target = root.path().join("target");
    let replacement = packed(&root.path().join("replacement"));
    replacement.prepare_concurrent_backing().await.unwrap();
    assert!(
        Repository::recover_checkpoint(&target, replacement, &receipt)
            .await
            .is_err()
    );
    let mut changed = receipt.clone();
    changed.digest = "00".repeat(32);
    assert!(
        Repository::recover_checkpoint(&target, blocks.clone(), &changed)
            .await
            .is_err()
    );
    changed = receipt.clone();
    changed.repository_id = "00".repeat(16);
    assert!(
        Repository::recover_checkpoint(&target, blocks.clone(), &changed)
            .await
            .is_err()
    );
    assert!(!target.exists());
    std::fs::create_dir(&target).unwrap();
    let error = Repository::recover_checkpoint(&target, blocks.clone(), &receipt)
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, ErrorCode::Eexist);
    assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
    let error = Repository::recover_checkpoint(root.path().join("source"), blocks, &receipt)
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, ErrorCode::Eexist);
    assert_eq!(repo.checkpoint().await.unwrap(), receipt);
}

mod faults {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use async_trait::async_trait;
    use mount_rs_core::storage::{BlockId, ConcurrentBackingId};
    use mount_rs_core::{FsError, Result};
    use mount_rs_writeback::content_id;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct Fault {
        flushes: AtomicUsize,
        puts: AtomicUsize,
        fail_flush: usize,
        truncate: Option<BlockId>,
        pause: bool,
        entered: Notify,
        resume: Notify,
    }

    #[derive(Clone)]
    struct Probe(PackedBlockStore, Arc<Fault>);

    #[async_trait]
    impl BlockStore for Probe {
        fn durable(&self) -> bool {
            self.0.durable()
        }

        fn uses_sha256_block_ids(&self) -> bool {
            true
        }

        async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
            self.0.verify_concurrent_backing(expected).await
        }

        async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
            let mut bytes = self.0.get_for_migration(id).await?;
            if self.1.truncate.as_ref() == Some(id) {
                bytes.pop();
            }
            Ok(bytes)
        }

        async fn get(&self, _: &BlockId) -> Result<Vec<u8>> {
            panic!("checkpoint must bypass the ordinary read cache")
        }

        async fn put(&self, data: &[u8]) -> Result<BlockId> {
            self.1.puts.fetch_add(1, SeqCst);
            self.0.put(data).await
        }

        async fn delete(&self, _: &BlockId) -> Result<()> {
            panic!("checkpoint must never delete external blocks")
        }

        async fn flush(&self) -> Result<()> {
            let n = 1 + self.1.flushes.fetch_add(1, SeqCst);
            if self.1.pause && n == 1 {
                self.1.entered.notify_one();
                self.1.resume.notified().await;
            }
            if n == self.1.fail_flush {
                return Err(FsError::new(ErrorCode::Eio));
            }
            self.0.flush().await
        }
    }

    #[tokio::test]
    async fn refuses_torn_manifest_catalog_and_historical_payload_before_publication() {
        let root = tempfile::tempdir().unwrap();
        let blocks = packed(root.path());
        let path = root.path().join("source");
        let repo = Repository::init_with(&path, blocks.clone(), options())
            .await
            .unwrap();
        write(&repo, "main", "/file", b"old").await;
        write(&repo, "main", "/file", b"current").await;
        let receipt = repo.checkpoint().await.unwrap();
        let manifest: serde_json::Value =
            serde_json::from_slice(&blocks.get_for_migration(&receipt.id).await.unwrap()).unwrap();
        let first_chunk = BlockId(manifest["chunks"][0].as_str().unwrap().to_owned());
        let target = root.path().join("target");
        for id in [receipt.id.clone(), first_chunk, content_id(b"old")] {
            let fault = Arc::new(Fault {
                truncate: Some(id),
                ..Fault::default()
            });
            let blocks = Probe(blocks.clone(), fault.clone());
            assert!(
                Repository::recover_checkpoint(&target, blocks, &receipt)
                    .await
                    .is_err()
            );
            assert_eq!(fault.puts.load(SeqCst), 0);
            assert!(!target.exists());
        }
        let fault = Arc::new(Fault {
            truncate: Some(content_id(b"old")),
            ..Fault::default()
        });
        let repo = Repository::open_with(&path, Probe(blocks, fault.clone()))
            .await
            .unwrap();
        assert!(repo.checkpoint().await.is_err());
        assert_eq!(fault.puts.load(SeqCst), 0);
    }

    #[tokio::test]
    async fn failed_barriers_never_return_a_receipt_or_publish_a_manifest_early() {
        for fail_flush in 1..=3 {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("source");
            let blocks = packed(root.path());
            let repo = Repository::init_with(&path, blocks.clone(), options())
                .await
                .unwrap();
            let fault = Arc::new(Fault {
                fail_flush,
                ..Fault::default()
            });
            let probe = Repository::open_with(&path, Probe(blocks, fault.clone()))
                .await
                .unwrap();
            assert_eq!(probe.checkpoint().await.unwrap_err().code, ErrorCode::Eio);
            // An empty repository occupies one catalog chunk, then one manifest.
            assert_eq!(fault.puts.load(SeqCst), fail_flush - 1);
            let receipt = repo.checkpoint().await.unwrap();
            Repository::recover_checkpoint(
                root.path().join("target"),
                packed(root.path()),
                &receipt,
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn checkpoint_pins_its_exact_snapshot_through_remote_io() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source");
        let blocks = packed(root.path());
        let repo = Repository::init_with(&path, blocks.clone(), options())
            .await
            .unwrap();
        repo.fork("main", "old").await.unwrap();
        let heads = repo.list().await.unwrap();
        let fault = Arc::new(Fault {
            pause: true,
            ..Fault::default()
        });
        let probe = Repository::open_with(&path, Probe(blocks.clone(), fault.clone()))
            .await
            .unwrap();
        let task = tokio::spawn(async move { probe.checkpoint().await });
        tokio::time::timeout(std::time::Duration::from_secs(10), fault.entered.notified())
            .await
            .unwrap();
        repo.delete("old").await.unwrap();
        repo.fork("main", "new").await.unwrap();
        assert_eq!(repo.gc().await.unwrap_err().code, ErrorCode::Ebusy);
        fault.resume.notify_one();
        let receipt = task.await.unwrap().unwrap();
        let recovered =
            Repository::recover_checkpoint(root.path().join("target"), blocks, &receipt)
                .await
                .unwrap();
        assert_eq!(recovered.list().await.unwrap(), heads);
        repo.gc().await.unwrap();
    }
}

#[tokio::test]
async fn rejects_volatile_backing_and_corrupt_source_catalog() {
    let root = tempfile::tempdir().unwrap();
    let volatile = PackedBlockStore::new(
        std::sync::Arc::new(object_store::memory::InMemory::new()),
        "volatile",
        false,
        PackOptions::default(),
    )
    .unwrap();
    let repo = Repository::init_with(root.path().join("volatile"), volatile, options())
        .await
        .unwrap();
    assert_eq!(
        repo.checkpoint().await.unwrap_err().code,
        ErrorCode::Enotsup
    );
    let path = root.path().join("source");
    let repo = Repository::init_with(&path, packed(root.path()), options())
        .await
        .unwrap();
    repo.fork("main", "other").await.unwrap();
    let db = database(&path);
    for (break_it, repair) in [
        (
            "UPDATE heads SET floor=2 WHERE name='other'",
            "UPDATE heads SET floor=(SELECT ceiling FROM heads WHERE name='main') WHERE name='other'",
        ),
        (
            "UPDATE revisions SET lineage=99",
            "UPDATE revisions SET lineage=NULL",
        ),
        (
            "UPDATE sqlite_sequence SET seq=0 WHERE name='heads'",
            "UPDATE sqlite_sequence SET seq=2 WHERE name='heads'",
        ),
        (
            "UPDATE repository SET authority='bad'",
            "UPDATE repository SET authority=?1",
        ),
    ] {
        db.execute(break_it, []).unwrap();
        assert!(repo.checkpoint().await.is_err(), "{break_it}");
        if repair.contains("?1") {
            db.execute(repair, [repo.authority().to_hex()]).unwrap();
        } else {
            db.execute(repair, []).unwrap();
        }
    }
    repo.checkpoint().await.unwrap();
    db.execute("UPDATE branch_pages SET data=x'00'", [])
        .unwrap();
    assert!(repo.checkpoint().await.is_err());
}

#[tokio::test]
async fn one_recovery_wins_without_restoring_expired_writer_authority() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source");
    let blocks = packed(root.path());
    let repo = Repository::init_with(&path, blocks.clone(), options())
        .await
        .unwrap();
    database(&path)
        .execute(
            "UPDATE heads SET owner='expired-writer',expires=1,fence=42 WHERE name='main'",
            [],
        )
        .unwrap();
    let receipt = repo.checkpoint().await.unwrap();
    let target = root.path().join("target");
    let (a, b) = tokio::join!(
        Repository::recover_checkpoint(&target, blocks.clone(), &receipt),
        Repository::recover_checkpoint(&target, blocks, &receipt)
    );
    let (recovered, error) = match (a, b) {
        (Ok(repo), Err(e)) | (Err(e), Ok(repo)) => (repo, e),
        _ => panic!("one recovery must win"),
    };
    assert_eq!(error.code, ErrorCode::Eexist);
    let clean: bool = database(&target).query_row(
        "SELECT owner IS NULL AND expires=0 AND fence=42 AND journal IS NULL FROM heads WHERE name='main'",
        [], |r| r.get(0)
    ).unwrap();
    assert!(clean);
    write(&recovered, "main", "/new", b"fresh").await;
}

#[tokio::test]
async fn missing_directory_lookup_pages_prevent_checkpoint_publication() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source");
    let repo = Repository::init_with(&path, packed(root.path()), options())
        .await
        .unwrap();
    let writer = repo.checkout("main", options()).await.unwrap();
    for n in 0..66 {
        writer
            .write_file(&format!("/file-{n}"), b"x")
            .await
            .unwrap();
    }
    writer.shutdown().await.unwrap();
    repo.checkpoint().await.unwrap();
    let removed = database(&path)
        .execute(
            r#"DELETE FROM branch_pages WHERE CAST(data AS TEXT) LIKE '{"Names":%'"#,
            [],
        )
        .unwrap();
    assert!(removed > 0);
    assert!(repo.checkpoint().await.is_err());
}

#[tokio::test]
async fn disjoint_edits_to_a_sparse_tebibyte_survive_compaction_and_recovery() {
    const SIZE: u64 = 1 << 40;
    const LEFT: u64 = SIZE / 4 + 8191;
    const RIGHT: u64 = 3 * (SIZE / 4) + 209;
    for config in [
        options(),
        ChunkedOptions::fastcdc("worker", 1024, 4096, 16384)
            .unwrap()
            .with_atime_policy(AtimePolicy::NoAtime),
    ] {
        let host = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let source = host.path().join("repo");
        let blocks = packed(external.path());
        let repo = Repository::init_with(&source, blocks.clone(), config.clone())
            .await
            .unwrap();
        let writer = repo.checkout("main", config).await.unwrap();
        writer.write_file("/disk", b"start").await.unwrap();
        writer.shutdown().await.unwrap();
        drop(writer);
        repo.overwrite("main", "/disk", SIZE - 8, b"lastpage", None)
            .await
            .unwrap();
        let base = repo.snapshot("main", "before").await.unwrap();
        let worker = repo.fork("before", "worker").await.unwrap();
        assert_eq!(base.revision, worker.revision);
        for (branch, offset, patch) in [("main", LEFT, b"left"), ("worker", RIGHT, b"edit")] {
            repo.overwrite(branch, "/disk", offset, patch, Some(base.revision))
                .await
                .unwrap();
        }
        assert!(blocks.stats().pack_bytes_written < 64 * 1024);
        drop(repo);
        drop(blocks);

        // Plan from an empty provider cache. Merging a hole must not
        // reconstruct the file or even read the few populated ranges.
        let blocks = packed(external.path());
        let repo = Repository::open_with(&source, blocks.clone())
            .await
            .unwrap();
        let policy = MergeOptions {
            merge_extents: true,
            ..Default::default()
        };
        let plan = repo
            .review("main", "worker", LandMode::Merge, &policy)
            .await
            .unwrap();
        assert!(plan.conflicts.is_empty());
        let result = repo
            .land_reviewed(
                "main",
                "worker",
                LandMode::Merge,
                &policy,
                plan.target_revision,
                plan.source_revision,
            )
            .await
            .unwrap();
        assert_eq!(
            result.revision.unwrap().parents,
            [plan.target_revision, plan.source_revision]
        );
        assert_eq!(blocks.stats().pack_gets, 0);
        assert_eq!(blocks.stats().pack_puts, 0);
        repo.delete("worker").await.unwrap();
        repo.gc().await.unwrap();
        let receipt = repo.checkpoint().await.unwrap();
        drop(repo);
        blocks.compact().await.unwrap();
        drop(blocks);
        host.close().unwrap();

        let fresh = tempfile::tempdir().unwrap();
        let restored = Repository::recover_checkpoint(
            fresh.path().join("recovered"),
            packed(external.path()),
            &receipt,
        )
        .await
        .unwrap();
        for name in ["main", "before"] {
            let view = restored.view(name).await.unwrap();
            assert_eq!(view.stat("/disk").await.unwrap().size, SIZE);
            let handle = view.open("/disk", "r", 0).await.unwrap();
            for (offset, patch) in [(LEFT, b"left"), (RIGHT, b"edit"), (SIZE / 2, &[0; 4])] {
                let mut buf = [0xff; 16];
                let mut expected = [0; 16];
                if name == "main" {
                    expected[6..10].copy_from_slice(patch);
                }
                assert_eq!(handle.read(&mut buf, Some(offset - 6)).await.unwrap(), 16);
                assert_eq!(buf, expected);
            }
            let mut buf = [0xff; 12];
            assert_eq!(handle.read(&mut buf, Some(SIZE - 8)).await.unwrap(), 8);
            assert_eq!(&buf[..8], b"lastpage");
            assert_eq!(handle.read(&mut buf, Some(SIZE)).await.unwrap(), 0);
            handle.close().await.unwrap();
        }
    }
}
