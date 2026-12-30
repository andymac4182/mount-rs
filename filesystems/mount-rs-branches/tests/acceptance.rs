//! End-to-end branch behavior, using live checkouts and persistent providers.
#![cfg(unix)]

mod support;
use mount_rs_branches::{LandMode, MergeOptions, MergePolicy, Repository};
use mount_rs_core::ErrorCode;
use mount_rs_core::driver::FsDriver;
use mount_rs_core::storage::BlockStore;
use support::{CHUNK, Counted, Traffic, fixture, landing_wave, options, write};

async fn read<B: BlockStore + Clone + 'static>(
    repo: &Repository<B>,
    reference: &str,
    path: &str,
) -> Vec<u8> {
    repo.view(reference)
        .await
        .unwrap()
        .read_file(path)
        .await
        .unwrap()
}

#[tokio::test]
async fn branch_history_keeps_old_bytes_across_restore_gc_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repo");
    let repo = Repository::init(&path, options("init")).await.unwrap();
    write(&repo, "main", "/file", b"before").await;
    let saved = repo.snapshot("main", "saved").await.unwrap();
    assert!(saved.snapshot);
    assert!(repo.checkout("saved", options("immutable")).await.is_err());
    let branch = repo.fork("saved", "worker").await.unwrap();
    assert_eq!(branch.revision, saved.revision);
    assert!(!branch.snapshot);
    let historical = repo.view(&format!("@{}", saved.revision)).await.unwrap();
    assert_eq!(
        historical
            .write_file("/file", b"overwrite")
            .await
            .unwrap_err()
            .code,
        ErrorCode::Erofs
    );

    write(&repo, "main", "/file", b"after").await;
    let replaced = repo.head("main").await.unwrap();
    assert_ne!(replaced.id, saved.revision);
    assert_eq!(read(&repo, "worker", "/file").await, b"before");
    assert_eq!(read(&repo, "main", "/file").await, b"after");
    assert_eq!(historical.read_file("/file").await.unwrap(), b"before");

    let restored = repo.restore("main", "saved").await.unwrap();
    assert_ne!(restored.id, saved.revision);
    assert_eq!(restored.origin, Some(saved.revision));
    assert_eq!(restored.parents.first(), Some(&replaced.id));
    assert_eq!(restored.root, repo.head("saved").await.unwrap().root);
    repo.delete("saved").await.unwrap();
    repo.delete("worker").await.unwrap();
    assert_eq!(repo.gc().await.unwrap_err().code, ErrorCode::Ebusy);
    drop(historical);
    repo.gc().await.unwrap();
    drop(repo);

    let reopened = Repository::open(&path).await.unwrap();
    assert_eq!(reopened.head("main").await.unwrap().id, restored.id);
    assert!(reopened.head("worker").await.is_err());
    assert!(reopened.head("saved").await.is_err());
    let history = reopened.history("main", 32).await.unwrap();
    assert!(history.iter().any(|rev| rev.id == replaced.id));
    assert_eq!(read(&reopened, "main", "/file").await, b"before");
    let after = reopened.view(&format!("@{}", replaced.id)).await.unwrap();
    assert_eq!(after.read_file("/file").await.unwrap(), b"after");
}

#[tokio::test]
async fn shared_fork_diff_and_two_divergent_landings_do_no_payload_io() {
    let dir = tempfile::tempdir().unwrap();
    let (repo, blocks) = fixture(dir.path()).await;
    let payload: Vec<_> = (0..8).flat_map(|n| vec![n + 1_u8; CHUNK]).collect();
    write(&repo, "main", "/large", &payload).await;
    assert_eq!(blocks.take().put_bytes, payload.len() as u64);
    let base = repo.snapshot("main", "baseline").await.unwrap();
    let worker = repo.fork("baseline", "worker").await.unwrap();
    assert_eq!(worker.revision, base.revision);
    assert_eq!(blocks.take(), Traffic::default());

    // Both branches allocate their first new inode from the same base.
    write(&repo, "main", "/target", b"target").await;
    let policy = MergeOptions::default();
    for version in [b"source".as_slice(), b"updated source"] {
        write(&repo, "worker", "/source", version).await;
        let source = repo.head("worker").await.unwrap().id;
        let target = repo.head("main").await.unwrap().id;
        blocks.take();
        let changes = repo.diff("baseline", "worker").await.unwrap();
        assert!(changes.iter().any(|c| c.path == "/source"));
        assert_eq!(blocks.take(), Traffic::default(), "diff read payload");
        assert!(
            repo.preview("main", "worker", &policy)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(blocks.take(), Traffic::default(), "preview read payload");
        let landed = repo
            .land("main", "worker", LandMode::Merge, &policy)
            .await
            .unwrap();
        assert!(landed.conflicts.is_empty(), "{:?}", landed.conflicts);
        let revision = landed.revision.unwrap();
        assert_eq!(revision.parents, [target, source]);
        assert_eq!(repo.head("worker").await.unwrap().id, source);
        assert_eq!(
            blocks.take(),
            Traffic::default(),
            "land read or rewrote payload"
        );
        let view = repo.view("main").await.unwrap();
        assert_ne!(
            view.stat("/source").await.unwrap().ino,
            view.stat("/target").await.unwrap().ino
        );
        assert_eq!(view.read_file("/source").await.unwrap(), version);
        assert_eq!(view.read_file("/target").await.unwrap(), b"target");
        assert_eq!(view.read_file("/large").await.unwrap(), payload);
        assert!(blocks.take().read_bytes >= payload.len() as u64);
    }

    let other = Counted::open(&dir.path().join("unrelated.sqlite"));
    let metadata = dir.path().join("repository");
    drop(repo);
    assert!(Repository::open_with(&metadata, other).await.is_err());
    let correct = Repository::open_with(&metadata, blocks).await.unwrap();
    assert_eq!(read(&correct, "baseline", "/large").await, payload);
}

#[tokio::test]
async fn conflicting_edits_require_resolution_and_cannot_fast_forward() {
    let dir = tempfile::tempdir().unwrap();
    let (repo, blocks) = fixture(dir.path()).await;
    write(&repo, "main", "/file", b"base").await;
    repo.fork("main", "worker").await.unwrap();
    write(&repo, "main", "/file", b"target").await;
    write(&repo, "worker", "/file", b"source").await;
    let target = repo.head("main").await.unwrap().id;
    let source = repo.head("worker").await.unwrap().id;
    let policy = MergeOptions::default();
    blocks.take();
    let ff = repo
        .land("main", "worker", LandMode::FastForward, &policy)
        .await;
    assert!(!matches!(ff, Ok(result) if result.revision.is_some()));
    let conflicts = repo.preview("main", "worker", &policy).await.unwrap();
    assert!(conflicts.iter().any(|c| c.path == "/file"));
    let result = repo
        .land("main", "worker", LandMode::Merge, &policy)
        .await
        .unwrap();
    assert!(result.revision.is_none());
    assert_eq!(result.conflicts, conflicts);
    assert_eq!(repo.head("main").await.unwrap().id, target);
    assert_eq!(repo.head("worker").await.unwrap().id, source);
    assert_eq!(blocks.take(), Traffic::default());

    let theirs = MergeOptions {
        policy: MergePolicy::Theirs,
        ..policy
    };
    let result = repo
        .land("main", "worker", LandMode::Squash, &theirs)
        .await
        .unwrap();
    assert_eq!(result.revision.unwrap().parents, [target]);
    assert_eq!(repo.head("worker").await.unwrap().id, source);
    assert_eq!(blocks.take(), Traffic::default());
    assert_eq!(read(&repo, "main", "/file").await, b"source");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_landings_preserve_every_independent_change() {
    let dir = tempfile::tempdir().unwrap();
    let (repo, blocks) = fixture(dir.path()).await;
    landing_wave(&repo, &blocks, 12).await;
}

#[tokio::test]
async fn disjoint_partial_overwrites_rewrite_one_chunk_each_and_share_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let (repo, blocks) = fixture(dir.path()).await;
    let original: Vec<_> = (1_u8..=5).flat_map(|n| vec![n; CHUNK]).collect();
    write(&repo, "main", "/binary", &original).await;
    repo.snapshot("main", "original").await.unwrap();
    repo.fork("original", "worker").await.unwrap();

    let mut expected = original.clone();
    for (branch, offset, fill) in [("main", CHUNK + 7, 55), ("worker", 3 * CHUNK + 11, 99)] {
        let fs = repo.checkout(branch, options(branch)).await.unwrap();
        let handle = fs.open("/binary", "r+", 0).await.unwrap();
        let patch = vec![fill; 4096];
        expected[offset..offset + patch.len()].copy_from_slice(&patch);
        blocks.take();
        assert_eq!(
            handle.write(&patch, Some(offset as u64)).await.unwrap(),
            patch.len()
        );
        handle.close().await.unwrap();
        fs.syncfs().await.unwrap();
        fs.shutdown().await.unwrap();
        let traffic = blocks.take();
        assert!(traffic.read_bytes <= CHUNK as u64, "{traffic:?}");
        assert_eq!(traffic.puts, 1);
        assert_eq!(traffic.put_bytes, CHUNK as u64);
    }

    assert!(
        !repo
            .preview("main", "worker", &MergeOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    let options = MergeOptions {
        merge_extents: true,
        ..MergeOptions::default()
    };
    let result = repo
        .land("main", "worker", LandMode::Merge, &options)
        .await
        .unwrap();
    assert!(result.revision.is_some(), "{:?}", result.conflicts);
    assert_eq!(blocks.take(), Traffic::default());
    assert_eq!(read(&repo, "main", "/binary").await, expected);
    assert_eq!(read(&repo, "original", "/binary").await, original);
}

#[tokio::test]
async fn gc_and_reusing_a_name_do_not_resurrect_a_retired_branch() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path().join("repo"), options("init"))
        .await
        .unwrap();
    write(&repo, "main", "/shared", b"shared").await;
    let scratch = repo.fork("main", "scratch").await.unwrap();
    write(&repo, "scratch", "/private", b"private").await;
    let retained = repo.snapshot("scratch", "retained").await.unwrap();
    repo.delete("scratch").await.unwrap();
    let replacement = repo.fork("main", "scratch").await.unwrap();
    assert_ne!(scratch.id, replacement.id);
    let retired = format!("scratch#{}", scratch.id);
    assert_eq!(
        repo.head(&retired).await.unwrap_err().code,
        ErrorCode::Estale
    );
    let report = repo.gc().await.unwrap();
    assert_eq!(report.live_blocks, 2);
    assert_eq!(report.local_blocks_removed, Some(0));
    assert_eq!(read(&repo, "retained", "/private").await, b"private");

    repo.delete("retained").await.unwrap();
    let report = repo.gc().await.unwrap();
    assert!(report.revisions_removed > 0 && report.pages_removed > 0);
    assert_eq!(report.local_blocks_removed, Some(1));
    assert_eq!(report.live_blocks, 1);
    assert_eq!(
        repo.head(&format!("@{}", retained.revision))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Enoent
    );
    assert_eq!(read(&repo, "scratch", "/shared").await, b"shared");
    assert_eq!(repo.gc().await.unwrap().local_blocks_removed, Some(0));
}

#[tokio::test]
async fn independent_writers_publish_only_their_own_pending_changes() {
    let dir = tempfile::tempdir().unwrap();
    let (repo, blocks) = fixture(dir.path()).await;
    let other = Repository::open_with(dir.path().join("repository"), blocks)
        .await
        .unwrap();
    let baseline = repo.fork("main", "worker").await.unwrap().revision;
    let main = repo.checkout("main", options("one")).await.unwrap();
    let worker = other.checkout("worker", options("two")).await.unwrap();
    assert!(other.checkout("main", options("competing")).await.is_err());
    assert_eq!(
        repo.delete("worker").await.unwrap_err().code,
        ErrorCode::Ebusy
    );
    assert_eq!(
        repo.restore("worker", "main").await.unwrap_err().code,
        ErrorCode::Ebusy
    );

    main.write_file("/new", b"one").await.unwrap();
    worker.write_file("/new", b"two").await.unwrap();
    assert_eq!(main.read_file("/new").await.unwrap(), b"one");
    assert_eq!(worker.read_file("/new").await.unwrap(), b"two");
    assert_eq!(other.head("main").await.unwrap().id, baseline);
    assert_eq!(repo.head("worker").await.unwrap().id, baseline);
    main.syncfs().await.unwrap();
    assert_eq!(read(&other, "main", "/new").await, b"one");
    assert_eq!(repo.head("worker").await.unwrap().id, baseline);
    worker.syncfs().await.unwrap();
    assert_eq!(read(&repo, "worker", "/new").await, b"two");
    main.shutdown().await.unwrap();
    worker.shutdown().await.unwrap();
    drop(main);
    drop(worker);
    assert_eq!(repo.gc().await.unwrap().local_blocks_removed, None);
}

#[tokio::test]
async fn application_resolver_preview_does_not_stage_payloads_in_the_store() {
    struct Combine;
    impl mount_rs_merge::content::ContentMerge for Combine {
        fn merge(
            &self,
            path: &str,
            base: &[u8],
            target: &[u8],
            source: &[u8],
        ) -> mount_rs_core::Result<Option<Vec<u8>>> {
            assert_eq!(path, "/doc");
            assert_eq!(base, b"base");
            assert_eq!(target, b"ours");
            assert_eq!(source, b"theirs");
            Ok(Some([target, b"+", source].concat()))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let (repo, blocks) = fixture(dir.path()).await;
    write(&repo, "main", "/doc", b"base").await;
    repo.fork("main", "worker").await.unwrap();
    write(&repo, "main", "/doc", b"ours").await;
    write(&repo, "worker", "/doc", b"theirs").await;
    blocks.take();
    let opts = MergeOptions::default();
    let review = repo
        .review_with_handler("main", "worker", LandMode::Merge, &opts, &Combine)
        .await
        .unwrap();
    assert!(review.conflicts.is_empty());
    let traffic = blocks.take();
    assert!(traffic.reads > 0);
    assert_eq!(traffic.puts, 0);
    assert_eq!(repo.head("main").await.unwrap().id, review.target_revision);
    let result = repo
        .land_reviewed_with_handler("main", "worker", LandMode::Merge, &opts, &Combine, &review)
        .await
        .unwrap();
    assert!(result.conflicts.is_empty());
    assert_eq!(blocks.take().puts, 1);
    assert_eq!(read(&repo, "main", "/doc").await, b"ours+theirs");
}
