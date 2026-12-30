//! The in-memory bucket stays alive across independent filesystem runtimes.
//! Process-exit cases use an on-disk packed store, catalog and journal.

use mount_rs_branches::{LandMode, MergeOptions, Repository};
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_core::{ErrorCode, FsDriver};
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use mount_rs_writeback::{Durability, WritebackOptions};
use object_store::memory::InMemory;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn backing(bucket: &Arc<InMemory>) -> PackedBlockStore {
    PackedBlockStore::new(bucket.clone(), "project", true, PackOptions::default()).unwrap()
}

fn options() -> ChunkedOptions {
    ChunkedOptions::fixed("worker", 4096)
        .unwrap()
        .with_atime_policy(AtimePolicy::NoAtime)
}

fn journal(dir: &Path) -> WritebackOptions {
    WritebackOptions {
        durability: Durability::LocalJournal(dir.to_owned()),
        publication_interval: None,
        ..Default::default()
    }
}

#[test]
fn reserved_branch_recovers_dirty_objects_and_namespace_after_runtime_loss() {
    let dir = tempfile::tempdir().unwrap();
    let repo_path = dir.path().join("repo");
    let staging = dir.path().join("journal");
    let bucket = Arc::new(InMemory::new());
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    };
    let ttl = Duration::from_secs(1);
    let data = b"locally durable edits";
    let incarnation = runtime().block_on(async {
        let blocks = backing(&bucket);
        let repo = Repository::init_with(&repo_path, blocks.clone(), options())
            .await
            .unwrap();
        let worker = repo.fork("main", "worker").await.unwrap();
        let mut config = journal(&staging);
        // Withhold the first outbound pack until this runtime disappears.
        config.coalesce = Duration::from_secs(600);
        let checkout = repo
            .checkout_with_writeback("worker", options().with_lease_ttl(ttl), config)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), checkout.write_file("/work", data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(checkout.read_file("/work").await.unwrap(), data);
        assert_eq!(blocks.stats().pack_puts, 0);
        assert_eq!(checkout.block_store().status().pending_blocks, 1);
        assert!(checkout.block_store().status().pending_namespace);
        assert!(
            repo.writeback_status("worker")
                .await
                .unwrap()
                .unwrap()
                .locked
        );
        assert_eq!(repo.head("worker").await.unwrap().id, worker.revision);
        // Abandon the writer and its worker tasks with no sync or shutdown.
        worker.id
    });

    runtime().block_on(async {
        let repo = Repository::open_with(&repo_path, backing(&bucket))
            .await
            .unwrap();
        // Wait through the actual branch lease, proving the reservation alone
        // continues to protect the replay and all its unpublished references.
        tokio::time::sleep(ttl + Duration::from_millis(50)).await;
        let selector = format!("worker#{incarnation}");
        let pending = repo.writeback_status(&selector).await.unwrap().unwrap();
        assert!(!pending.locked);
        assert_eq!(pending.pending_bytes, Some(data.len() as u64));
        assert_eq!(pending.pending_blocks, Some(1));
        assert_eq!(pending.pending_namespace, Some(true));
        assert!(
            matches!(repo.checkout("worker", options()).await, Err(e) if e.code == ErrorCode::Ebusy)
        );
        assert_eq!(repo.gc().await.unwrap_err().code, ErrorCode::Ebusy);
        assert_eq!(
            repo.delete("worker").await.unwrap_err().code,
            ErrorCode::Ebusy
        );
        assert_eq!(
            repo.restore("worker", "main").await.unwrap_err().code,
            ErrorCode::Ebusy
        );
        assert_eq!(
            repo.land("worker", "main", LandMode::Merge, &MergeOptions::default())
                .await
                .unwrap_err()
                .code,
            ErrorCode::Ebusy
        );

        let other = dir.path().join("unused");
        assert!(
            repo.checkout_with_writeback("worker", options(), journal(&other))
                .await
                .is_err()
        );
        assert!(!other.exists());
        let displaced = dir.path().join("displaced");
        std::fs::rename(&staging, &displaced).unwrap();
        assert!(
            repo.checkout_with_writeback("worker", options(), journal(&staging))
                .await
                .is_err()
        );
        assert!(!staging.exists());
        assert!(repo.writeback_status("worker").await.is_err());
        std::fs::rename(&displaced, &staging).unwrap();

        let mut reduced = journal(&staging);
        reduced.max_dirty_bytes = 257;
        assert!(matches!(
            repo.checkout_with_writeback(&selector, options(), reduced).await,
            Err(e) if e.code == ErrorCode::Enospc
        ));
        assert_eq!(
            repo.writeback_status(&selector).await.unwrap().unwrap(),
            pending
        );

        let recovered = repo
            .checkout_with_writeback(&selector, options(), journal(&staging))
            .await
            .unwrap();
        assert_eq!(recovered.block_store().status().recovered_blocks, 1);
        assert_eq!(recovered.read_file("/work").await.unwrap(), data);
        assert_eq!(
            repo.view(&selector)
                .await
                .unwrap()
                .read_file("/work")
                .await
                .unwrap(),
            data
        );
        assert!(
            repo.view("main")
                .await
                .unwrap()
                .stat("/work")
                .await
                .is_err()
        );
        recovered.shutdown().await.unwrap();
        assert!(repo.writeback_status(&selector).await.unwrap().is_none());
        repo.gc().await.unwrap();
        repo.land(
            "main",
            "worker",
            LandMode::FastForward,
            &MergeOptions::default(),
        )
        .await
        .unwrap();
        repo.delete("worker").await.unwrap();
        let worker = repo.fork("main", "worker").await.unwrap();
        assert_ne!(worker.id, incarnation);
        // A recycled name cannot adopt a previous branch's local journal.
        assert!(matches!(
            repo.checkout_with_writeback("worker", options(), journal(&staging)).await,
            Err(e) if e.code == ErrorCode::Exdev
        ));
        assert!(repo.writeback_status("worker").await.unwrap().is_none());
    });
    runtime().block_on(async {
        let repo = Repository::open_with(&repo_path, backing(&bucket))
            .await
            .unwrap();
        assert_eq!(
            repo.view("main")
                .await
                .unwrap()
                .read_file("/work")
                .await
                .unwrap(),
            data
        );
    });
}

#[tokio::test]
async fn three_durability_modes_publish_at_the_requested_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Arc::new(InMemory::new());
    let repo = Repository::init_with(dir.path().join("repo"), backing(&bucket), options())
        .await
        .unwrap();
    let staging = dir.path().join("journal");
    for (index, durability) in [
        Durability::Memory,
        Durability::LocalJournal(staging),
        Durability::Remote,
    ]
    .into_iter()
    .enumerate()
    {
        let before = repo.head("main").await.unwrap().id;
        let remote = durability == Durability::Remote;
        let local = matches!(durability, Durability::LocalJournal(_));
        let checkout = repo
            .checkout_with_writeback(
                "main",
                options(),
                WritebackOptions {
                    durability,
                    publication_interval: None,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let bytes = format!("version {index}");
        checkout
            .write_file("/file", bytes.as_bytes())
            .await
            .unwrap();
        assert_eq!(checkout.block_store().status().pending_namespace, !remote);
        assert_eq!(
            repo.writeback_status("main").await.unwrap().is_some(),
            local
        );
        assert_eq!(repo.head("main").await.unwrap().id != before, remote);
        checkout.syncfs().await.unwrap();
        assert!(!checkout.block_store().status().pending_namespace);
        assert_eq!(checkout.block_store().status().pending_blocks, 0);
        assert_eq!(
            repo.view("main")
                .await
                .unwrap()
                .read_file("/file")
                .await
                .unwrap(),
            bytes.as_bytes()
        );
        checkout.shutdown().await.unwrap();
        assert!(repo.writeback_status("main").await.unwrap().is_none());
    }
    repo.checkout("main", options())
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
}

#[tokio::test]
async fn invalid_configuration_and_read_only_views_never_reserve_a_journal() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Arc::new(InMemory::new());
    let repo = Repository::init_with(dir.path().join("repo"), backing(&bucket), options())
        .await
        .unwrap();
    let staging = dir.path().join("journal");
    repo.snapshot("main", "saved").await.unwrap();
    let mut invalid = journal(&staging);
    invalid.upload_concurrency = 0;
    assert!(
        repo.checkout_with_writeback("main", options(), invalid)
            .await
            .is_err()
    );
    assert!(
        repo.checkout_with_writeback(
            "main",
            options().with_concurrent_writes(true),
            journal(&staging)
        )
        .await
        .is_err()
    );
    assert!(
        matches!(repo.checkout_with_writeback("saved", options(), journal(&staging)).await, Err(e) if e.code == ErrorCode::Erofs)
    );
    assert!(repo.writeback_status("saved").await.unwrap().is_none());
    assert!(repo.writeback_status("main").await.unwrap().is_none());
    assert!(!staging.exists());
}

#[tokio::test]
async fn published_revision_is_not_duplicated_when_local_receipt_fails() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Arc::new(InMemory::new());
    let repo = Repository::init_with(dir.path().join("repo"), backing(&bucket), options())
        .await
        .unwrap();
    let original = repo.head("main").await.unwrap();
    let staging = dir.path().join("journal");
    let writer = repo
        .checkout_with_writeback("main", options(), journal(&staging))
        .await
        .unwrap();
    writer
        .write_file("/work", b"remote committed")
        .await
        .unwrap();

    // Make remote publication succeed but fail the following local receipt
    // transaction. The only safe automatic recovery is exact reconciliation.
    let db = staging.join("writeback.sqlite3");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER lost_ack BEFORE DELETE ON pending
         BEGIN SELECT RAISE(ABORT, 'receipt failed'); END;",
        )
        .unwrap();
    assert!(writer.syncfs().await.is_err());
    let committed = repo.head("main").await.unwrap();
    assert_eq!(committed.parents, [original.id]);
    assert!(writer.shutdown().await.is_err());
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("DROP TRIGGER lost_ack")
        .unwrap();
    assert_eq!(
        repo.writeback_status("main")
            .await
            .unwrap()
            .unwrap()
            .pending_namespace,
        Some(true)
    );

    let recovered = repo
        .checkout_with_writeback("main", options(), journal(&staging))
        .await
        .unwrap();
    assert_eq!(
        recovered.read_file("/work").await.unwrap(),
        b"remote committed"
    );
    recovered.shutdown().await.unwrap();
    assert_eq!(repo.head("main").await.unwrap(), committed);
    assert!(repo.writeback_status("main").await.unwrap().is_none());
}

/// After the data barrier but before the branch CAS, the journal may contain
/// only a manifest. A fresh process must verify its remote extents and finish
/// publication without re-uploading or handing out an older writable base.
#[cfg(unix)]
#[tokio::test]
async fn process_exit_after_pack_receipt_recovers_branch_without_reuploading() {
    recover_after_exit(
        "process_exit_after_pack_receipt_recovers_branch_without_reuploading",
        true,
    )
    .await;
}

/// The writer can exit as soon as a local write returns. The restarted
/// process must supply both the missing remote bytes and the branch head.
#[cfg(unix)]
#[tokio::test]
async fn process_exit_before_pack_upload_publishes_the_acknowledged_file() {
    recover_after_exit(
        "process_exit_before_pack_upload_publishes_the_acknowledged_file",
        false,
    )
    .await;
}

#[cfg(unix)]
async fn recover_after_exit(case: &str, uploaded: bool) {
    use mount_rs_core::storage::BlockStore;
    const CHILD: &str = "MOUNT_RS_PACK_RECEIPT_EXIT_CHILD";
    const EXIT: i32 = 75;
    let open = |path: &Path| {
        PackedBlockStore::open_local(path.join("objects"), PackOptions::default()).unwrap()
    };
    let data = b"locally acknowledged, unpublished branch";
    let pending_count = usize::from(!uploaded);
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let blocks = open(path);
        let repo = Repository::init_with(path.join("repo"), blocks.clone(), options())
            .await
            .unwrap();
        let mut config = journal(&path.join("journal"));
        if !uploaded {
            config.coalesce = Duration::from_secs(600);
        }
        let writer = repo
            .checkout_with_writeback(
                "main",
                options().with_lease_ttl(Duration::from_secs(1)),
                config,
            )
            .await
            .unwrap();
        writer.write_file("/file", data).await.unwrap();
        let store = writer.block_store();
        if uploaded {
            tokio::time::timeout(Duration::from_secs(8), store.flush())
                .await
                .unwrap()
                .unwrap();
        }
        assert!(store.status().pending_namespace);
        assert_eq!(store.status().pending_blocks, pending_count);
        assert_eq!(blocks.stats().pack_puts, u64::from(uploaded));
        assert!(
            repo.view("main")
                .await
                .unwrap()
                .stat("/file")
                .await
                .is_err()
        );
        std::process::exit(EXIT);
    }

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let exit = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", case])
        .env(CHILD, path)
        .output()
        .unwrap();
    assert_eq!(exit.status.code(), Some(EXIT), "{exit:?}");

    let blocks = open(path);
    let repo = Repository::open_with(path.join("repo"), blocks.clone())
        .await
        .unwrap();
    let pending = repo.writeback_status("main").await.unwrap().unwrap();
    assert_eq!(pending.pending_namespace, Some(true));
    assert_eq!(pending.pending_blocks, Some(pending_count));
    tokio::time::sleep(Duration::from_millis(1050)).await;
    let recovered = repo
        .checkout_with_writeback("main", options(), journal(&path.join("journal")))
        .await
        .unwrap();
    assert_eq!(
        recovered.block_store().status().recovered_blocks,
        u64::from(!uploaded)
    );
    assert_eq!(recovered.read_file("/file").await.unwrap(), data);
    recovered.shutdown().await.unwrap();
    assert!(repo.writeback_status("main").await.unwrap().is_none());
    assert_eq!(blocks.stats().pack_puts, u64::from(!uploaded));
    drop(repo);
    drop(blocks);
    let repo = Repository::open_with(path.join("repo"), open(path))
        .await
        .unwrap();
    assert_eq!(
        repo.view("main")
            .await
            .unwrap()
            .read_file("/file")
            .await
            .unwrap(),
        data
    );
}
