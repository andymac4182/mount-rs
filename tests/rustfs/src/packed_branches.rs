//! End-to-end test through signed, loopback S3 requests. The subprocess
//! exits without dropping its checkout or giving the uploader a turn.
use super::{local_config, test_prefix};
use mount_rs_branches::{LandMode, MergeOptions, Repository};
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_core::FsDriver;
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use mount_rs_writeback::{Durability, WritebackOptions};
use std::{env, path::PathBuf, process::Command, time::Duration};

const CHILD: &str = "MOUNT_RS_TEST_RUSTFS_DIRTY_EXIT";
const TTL: Duration = Duration::from_secs(3);
const EDIT: &[u8] = b"acknowledged before upload";
const PUBLISHERS: u8 = 8;

fn store() -> PackedBlockStore {
    PackedBlockStore::new(
        local_config().build_store().unwrap(),
        format!("{}/packed-branches", test_prefix()),
        true,
        PackOptions::default(),
    )
    .unwrap()
}

fn options() -> ChunkedOptions {
    ChunkedOptions::fixed("rustfs-branch-test", 4096)
        .unwrap()
        .with_atime_policy(AtimePolicy::NoAtime)
}

#[tokio::test]
async fn real_rustfs_packed_branch_recovery() {
    let root = PathBuf::from(env::var_os("RUSTFS_RUN_DIR").unwrap());
    let path = root.join("branch-catalog");
    let journal = WritebackOptions {
        durability: Durability::LocalJournal(root.join("branch-journal")),
        publication_interval: None,
        ..Default::default()
    };
    if env::var_os(CHILD).is_some() {
        let blocks = store();
        let repo = Repository::open_with(&path, blocks.clone()).await.unwrap();
        let writer = repo
            .checkout_with_writeback(
                "worker",
                options().with_lease_ttl(TTL),
                WritebackOptions {
                    coalesce: Duration::from_secs(600),
                    ..journal
                },
            )
            .await
            .unwrap();
        writer.write_file("/edit", EDIT).await.unwrap();
        let dirty = writer.block_store().status();
        assert_eq!(dirty.pending_bytes, EDIT.len());
        assert!(dirty.pending_namespace);
        assert_eq!(blocks.stats().pack_puts, 0);
        std::process::exit(42);
    }

    let blocks = store();
    let repo = Repository::init_with(&path, blocks.clone(), options())
        .await
        .unwrap();
    let source: Vec<u8> = (0..8).flat_map(|i| vec![i; 4096]).collect();
    let writer = repo.checkout("main", options()).await.unwrap();
    writer.write_file("/base", &source).await.unwrap();
    writer.shutdown().await.unwrap();
    let before = blocks.stats();
    let snapshot = repo.snapshot("main", "initial").await.unwrap();
    let worker = repo.fork("initial", "worker").await.unwrap();
    assert_eq!(worker.revision, snapshot.revision);
    assert_eq!(blocks.stats().pack_gets, before.pack_gets);
    assert_eq!(blocks.stats().pack_puts, before.pack_puts);

    let exit = tokio::task::spawn_blocking(|| {
        Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "packed_branches::real_rustfs_packed_branch_recovery",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(exit.code(), Some(42));
    let dirty = repo.writeback_status("worker").await.unwrap().unwrap();
    assert_eq!(dirty.pending_bytes, Some(EDIT.len() as u64));
    assert_eq!(repo.head("worker").await.unwrap().id, snapshot.revision);
    tokio::time::sleep(TTL + Duration::from_millis(100)).await;
    let recovered = Repository::open_with(&path, store()).await.unwrap();
    let writer = recovered
        .checkout_with_writeback("worker", options(), journal)
        .await
        .unwrap();
    assert_eq!(writer.read_file("/edit").await.unwrap(), EDIT);
    writer.shutdown().await.unwrap();
    assert!(repo.writeback_status("worker").await.unwrap().is_none());

    // The first client has a stale catalog cache after the other client
    // published a pack. A partial edit crosses a chunk boundary.
    let mut expected = source.clone();
    expected[4094..4098].copy_from_slice(b"abcd");
    repo.overwrite("main", "/base", 4094, b"abcd", Some(snapshot.revision))
        .await
        .unwrap();
    let before = blocks.stats();
    let landing = repo
        .land("main", "worker", LandMode::Merge, &MergeOptions::default())
        .await
        .unwrap();
    let merged = landing.revision.unwrap();
    assert_eq!(merged.parents.len(), 2);
    assert_eq!(blocks.stats().pack_gets, before.pack_gets);
    assert_eq!(blocks.stats().pack_puts, before.pack_puts);

    // One S3 client per branch, exactly as in separate CLI processes.
    // Start the writes together after all clients have checked the backing.
    let ready = std::sync::Arc::new(tokio::sync::Barrier::new(PUBLISHERS.into()));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..PUBLISHERS {
        let name = format!("parallel-{i}");
        repo.fork("initial", &name).await.unwrap();
        let client = store().with_publication_directory(&path).unwrap();
        let catalog = Repository::open_with(&path, client.clone()).await.unwrap();
        let writer = catalog.checkout(&name, options()).await.unwrap();
        let ready = ready.clone();
        tasks.spawn(async move {
            ready.wait().await;
            writer.write_file("/result", &[i + 1; 1024]).await.unwrap();
            writer.shutdown().await.unwrap();
            let stats = client.stats();
            assert_eq!((stats.pack_puts, stats.conflicts), (1, 0));
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }

    let receipt = repo.checkpoint().await.unwrap();
    let report = store().compact().await.unwrap();
    assert!(report.packs_removed > 0);
    drop((repo, recovered, blocks));

    // Only the receipt and the signed S3 client cross the recovery boundary.
    let rebuilt = Repository::recover_checkpoint(root.join("restored"), store(), &receipt)
        .await
        .unwrap();
    assert_eq!(rebuilt.head("main").await.unwrap(), merged);
    for i in 0..PUBLISHERS {
        let view = rebuilt.view(&format!("parallel-{i}")).await.unwrap();
        assert_eq!(view.read_file("/result").await.unwrap(), [i + 1; 1024]);
    }
    let main = rebuilt.view("main").await.unwrap();
    assert_eq!(main.read_file("/edit").await.unwrap(), EDIT);
    assert_eq!(main.read_file("/base").await.unwrap(), expected);
    let initial = rebuilt.view("initial").await.unwrap();
    assert_eq!(initial.read_file("/base").await.unwrap(), source);
    assert!(
        initial
            .stat("/edit")
            .await
            .unwrap_err()
            .is(mount_rs_core::ErrorCode::Enoent)
    );
}
