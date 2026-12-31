//! Cross-connection, lineage and integration invariants.
#![cfg(unix)]

use mount_rs_branches::{LandMode, MergeOptions, Repository};
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_core::{ErrorCode, FsDriver};
use mount_rs_sqlite::SqliteBlockStore;
use std::time::Duration;

fn options(name: &str) -> ChunkedOptions {
    ChunkedOptions::fixed(name, 4096)
        .unwrap()
        .with_atime_policy(AtimePolicy::NoAtime)
        .with_writeback(true)
}

async fn put(repo: &Repository, branch: &str, path: &str, data: &[u8]) {
    let fs = repo.checkout(branch, options(branch)).await.unwrap();
    fs.write_file(path, data).await.unwrap();
    fs.shutdown().await.unwrap();
}

#[tokio::test]
async fn restore_path_detaches_links_and_rejects_an_active_writer() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    put(&repo, "main", "/file", b"original").await;
    let original = repo.snapshot("main", "before").await.unwrap();
    let fs = repo.checkout("main", options("owner")).await.unwrap();
    fs.write_file("/file", b"changed").await.unwrap();
    fs.link("/file", "/alias").await.unwrap();
    fs.symlink("/file", "/symbolic").await.unwrap();
    assert_eq!(
        repo.restore_path("main", "before", "/file", None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Ebusy,
    );
    fs.shutdown().await.unwrap();
    let source_error = repo
        .restore_path("main", "main", "/symbolic", None)
        .await
        .unwrap_err();
    assert_eq!(source_error.code, ErrorCode::Einval);

    let receipt = repo
        .restore_path("main", "before", "/file", None)
        .await
        .unwrap();
    assert_eq!(receipt.origin, Some(original.revision));
    let view = repo.view("main").await.unwrap();
    assert_eq!(view.read_file("/file").await.unwrap(), b"original");
    assert_eq!(view.read_file("/alias").await.unwrap(), b"changed");
    let file = view.stat("/file").await.unwrap();
    let alias = view.stat("/alias").await.unwrap();
    assert_ne!(file.ino, alias.ino);
    assert_eq!(file.nlink, 1);
    assert_eq!(alias.nlink, 1);

    let fs = repo.checkout("main", options("owner")).await.unwrap();
    fs.write_file("/file", b"edited again").await.unwrap();
    fs.chmod("/file", 0o640).await.unwrap();
    fs.shutdown().await.unwrap();
    repo.restore_path("main", "before", "/file", None)
        .await
        .unwrap();
    let view = repo.view("main").await.unwrap();
    assert_eq!(view.read_file("/file").await.unwrap(), b"original");
    let restored = view.stat("/file").await.unwrap();
    assert_eq!(restored.ino, file.ino);
    assert_eq!(restored.mode & 0o777, 0o640);
}

#[tokio::test]
async fn repeated_landings_replay_only_unintegrated_source_revisions() {
    for mode in [LandMode::Squash, LandMode::Rebase] {
        let dir = tempfile::tempdir().unwrap();
        let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
        repo.fork_shared("main", "source").await.unwrap();
        put(&repo, "source", "/edited", b"one").await;
        put(&repo, "source", "/edited", b"two").await;
        put(&repo, "main", "/unrelated", b"also here").await;
        let ancestor = repo.head("main").await.unwrap();
        let source = repo.head("source").await.unwrap();
        let opts = MergeOptions::default();
        let first = repo
            .land("main", "source", mode, &opts)
            .await
            .unwrap()
            .revision
            .unwrap();
        assert_eq!(first.origin, Some(source.id));
        assert_eq!(repo.head("source").await.unwrap(), source);
        let history = repo.history("main", 4).await.unwrap();
        assert_eq!(
            history[if mode == LandMode::Squash { 1 } else { 2 }],
            ancestor
        );
        assert_eq!(
            repo.land("main", "source", mode, &opts)
                .await
                .unwrap()
                .revision,
            Some(first.clone())
        );
        put(&repo, "source", "/edited", b"three").await;
        assert!(
            repo.preview_mode("main", "source", mode, &opts)
                .await
                .unwrap()
                .is_empty()
        );
        let last = repo
            .land("main", "source", mode, &opts)
            .await
            .unwrap()
            .revision
            .unwrap();
        assert_eq!(last.parents, [first.id]);
        let view = repo.view("main").await.unwrap();
        assert_eq!(view.read_file("/edited").await.unwrap(), b"three");
        assert_eq!(view.read_file("/unrelated").await.unwrap(), b"also here");
        assert_eq!(
            repo.land("main", "source", LandMode::FastForward, &opts)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eagain
        );
    }
}

#[tokio::test]
async fn criss_cross_merge_requires_explicit_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    repo.fork("main", "side").await.unwrap();
    put(&repo, "side", "/right", b"r").await;
    put(&repo, "main", "/left", b"l").await;
    repo.snapshot("main", "before").await.unwrap();
    let opts = MergeOptions::default();
    for (target, source) in [("main", "side"), ("side", "before")] {
        let result = repo
            .land(target, source, LandMode::Merge, &opts)
            .await
            .unwrap();
        assert!(result.conflicts.is_empty());
    }
    let previous = repo.head("main").await.unwrap();
    assert_eq!(
        repo.land("main", "side", LandMode::Merge, &opts)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Enotsup
    );
    assert_eq!(repo.head("main").await.unwrap(), previous);
}

#[tokio::test]
async fn repository_authority_and_incarnations_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repository");
    let original = dir.path().join("original.db");
    let repo = Repository::init_with(
        &path,
        SqliteBlockStore::open(&original).unwrap(),
        options("repo"),
    )
    .await
    .unwrap();
    let id = repo.fork("main", "old").await.unwrap().id;
    assert!(repo.checkout("old#0", options("a")).await.is_err());
    assert!(repo.fork("main", "fresh#4").await.is_err());
    let old = format!("old#{id}");
    repo.delete(&old).await.unwrap();
    let new = repo.fork("main", "old").await.unwrap();
    assert!(new.id > id);
    drop(repo);
    let wrong = SqliteBlockStore::open(dir.path().join("wrong.db")).unwrap();
    assert!(Repository::open_with(&path, wrong).await.is_err());
    let repo = Repository::open_with(&path, SqliteBlockStore::open(&original).unwrap())
        .await
        .unwrap();
    for result in [
        repo.view(&old).await.err(),
        repo.checkout(&old, options("bad")).await.err(),
        repo.fork(&old, "leak").await.err(),
        repo.snapshot(&old, "leak").await.err(),
        repo.restore(&old, "main").await.err(),
        repo.delete(&old).await.err(),
    ] {
        assert_eq!(result.unwrap().code, ErrorCode::Estale);
    }
    assert_eq!(repo.named_head("old").await.unwrap(), new);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_catalog_connections_queue_same_target() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(8));
    for index in 0..8 {
        let name = format!("branch-{index}");
        repo.fork("main", &name).await.unwrap();
        put(&repo, &name, &format!("/{name}"), name.as_bytes()).await;
        let peer = Repository::open(dir.path()).await.unwrap();
        let start = start.clone();
        tasks.spawn(async move {
            start.wait().await;
            let result = peer
                .land("main", &name, LandMode::Merge, &MergeOptions::default())
                .await
                .unwrap();
            assert!(result.revision.is_some());
        });
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
    let view = repo.view("main").await.unwrap();
    for index in 0..8 {
        let name = format!("branch-{index}");
        assert_eq!(
            view.read_file(&format!("/{name}")).await.unwrap(),
            name.as_bytes()
        );
    }
}

#[tokio::test]
async fn cancelled_maintenance_keeps_exclusion_until_work_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    put(&repo, "main", "/protected", b"v").await;
    let peer = Repository::open(dir.path()).await.unwrap();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (finish, done) = tokio::sync::oneshot::channel();
    let op = tokio::spawn(async move {
        peer.exclusive_maintenance(move |_, roots| async move {
            assert_eq!(roots.len(), 1);
            entered.send(()).unwrap();
            let _ = done.await;
            Ok(())
        })
        .await
    });
    ready.await.unwrap();
    op.abort();
    assert!(op.await.unwrap_err().is_cancelled());
    assert!(matches!(repo.view("main").await,Err(e) if e.code==ErrorCode::Ebusy));
    assert!(
        matches!(repo.checkout("main",options("writer")).await,Err(e) if e.code==ErrorCode::Ebusy)
    );
    finish.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match repo.gc().await {
                Ok(r) => {
                    assert_eq!(r.live_blocks, 1);
                    break;
                }
                Err(err) if err.code == ErrorCode::Ebusy => tokio::task::yield_now().await,
                Err(err) => panic!("{err}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn overwrite_follows_links_extends_and_preserves_immutable_history() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    let fs = repo.checkout("main", options("owner")).await.unwrap();
    fs.write_file("/note", b"abcdef").await.unwrap();
    fs.link("/note", "/alias").await.unwrap();
    fs.symlink("/alias", "/symbolic").await.unwrap();
    fs.shutdown().await.unwrap();
    drop(fs);
    let previous = repo.snapshot("main", "base").await.unwrap();
    let fork = repo.fork("base", "work").await.unwrap();
    let target = format!("work#{}", fork.id);
    let result = repo
        .overwrite(&target, "/symbolic", 1, b"12", Some(fork.revision))
        .await
        .unwrap();
    assert_eq!(result.revision.parents, vec![previous.revision]);
    assert_eq!(result.pages.changed_inodes, 1);
    assert!(result.pages.inserted > 0);
    let current = repo.view(&target).await.unwrap();
    assert_eq!(current.read_file("/note").await.unwrap(), b"a12def");
    assert_eq!(current.read_file("/alias").await.unwrap(), b"a12def");
    assert_eq!(current.stat("/note").await.unwrap().nlink, 2);
    assert_eq!(
        repo.overwrite(&target, "/note", 0, b"stale", Some(fork.revision))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eagain
    );
    let empty = repo
        .overwrite(&target, "/note", u64::MAX, b"", None)
        .await
        .unwrap();
    assert_eq!(empty.revision, result.revision);
    assert_eq!(empty.pages.inserted, 0);
    repo.overwrite(&target, "/note", 9, b"X", None)
        .await
        .unwrap();
    assert_eq!(current.read_file("/note").await.unwrap(), b"a12def");
    drop(current);
    repo.gc().await.unwrap();
    let reopened = Repository::open(dir.path()).await.unwrap();
    let view = reopened.view(&target).await.unwrap();
    assert_eq!(view.read_file("/alias").await.unwrap(), b"a12def\0\0\0X");
    assert_eq!(
        reopened
            .view("base")
            .await
            .unwrap()
            .read_file("/note")
            .await
            .unwrap(),
        b"abcdef"
    );
    // A regular checkout must be able to hydrate the edited tree and allocate
    // in the original branch's disjoint range.
    put(&reopened, &target, "/other", b"created").await;
    assert_eq!(
        reopened
            .view(&target)
            .await
            .unwrap()
            .read_file("/note")
            .await
            .unwrap(),
        b"a12def\0\0\0X"
    );
}

#[tokio::test]
async fn compact_file_preserves_sparse_bytes_links_and_a_pinned_revision() {
    let dir = tempfile::tempdir().unwrap();
    let fastcdc = ChunkedOptions::fastcdc("compaction", 64, 256, 1024)
        .unwrap()
        .with_atime_policy(AtimePolicy::NoAtime);
    let repo = Repository::init(dir.path(), fastcdc.clone()).await.unwrap();
    let fs = repo.checkout("main", fastcdc).await.unwrap();
    fs.write_file("/note", b"abcdefghijklmnop").await.unwrap();
    fs.link("/note", "/alias").await.unwrap();
    fs.shutdown().await.unwrap();
    drop(fs);
    for offset in (1..16).step_by(2) {
        repo.overwrite("main", "/note", offset, b"!", None)
            .await
            .unwrap();
    }
    let tail = repo
        .overwrite("main", "/note", 256, b"tail", None)
        .await
        .unwrap();
    let pinned = repo.view("main").await.unwrap();
    let expected = pinned.read_file("/note").await.unwrap();
    let attrs = pinned.stat("/note").await.unwrap();
    assert_eq!(&expected[..16], b"a!c!e!g!i!k!m!o!");
    assert!(expected[16..256].iter().all(|byte| *byte == 0));

    let active = repo.checkout("main", options("active")).await.unwrap();
    assert_eq!(
        repo.compact_file("main", "/note", 0, Some(tail.revision.id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Ebusy
    );
    active.shutdown().await.unwrap();
    drop(active);
    let result = repo
        .compact_file("main", "/alias", 0, Some(tail.revision.id))
        .await
        .unwrap();
    assert_eq!(result.extents_before, 16);
    assert_eq!(result.extents_after, 1);
    assert_eq!(result.bytes, 16);
    assert_eq!(result.next_offset, Some(256));
    assert_eq!(result.revision.parents, vec![tail.revision.id]);
    assert_eq!(result.pages.changed_inodes, 1);
    let current = repo.view("main").await.unwrap();
    assert_eq!(current.stat("/note").await.unwrap(), attrs);
    assert_eq!(current.read_file("/note").await.unwrap(), expected);
    assert_eq!(current.read_file("/alias").await.unwrap(), expected);
    assert_eq!(pinned.read_file("/note").await.unwrap(), expected);
    assert_eq!(
        repo.compact_file("main", "/note", 8, Some(tail.revision.id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eagain
    );

    let done = repo
        .compact_file("main", "/note", 256, Some(result.revision.id))
        .await
        .unwrap();
    assert_eq!(done.next_offset, None);
    assert_eq!(done.revision, result.revision);
    assert_eq!(done.pages.inserted, 0);

    let reopened = Repository::open(dir.path()).await.unwrap();
    assert_eq!(
        reopened
            .view("main")
            .await
            .unwrap()
            .read_file("/alias")
            .await
            .unwrap(),
        expected
    );
}

#[tokio::test]
async fn overwrite_refuses_snapshots_active_writers_and_recreated_names() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    put(&repo, "main", "/file", b"data").await;
    repo.snapshot("main", "base").await.unwrap();
    let id = repo.fork("main", "worker").await.unwrap().id;
    let fs = repo.checkout("worker", options("owner")).await.unwrap();
    for (name, path, code) in [
        ("base", "/file", ErrorCode::Erofs),
        ("worker", "/file", ErrorCode::Ebusy),
        ("main", "/missing", ErrorCode::Enoent),
        ("main", "/", ErrorCode::Eisdir),
    ] {
        assert_eq!(
            repo.overwrite(name, path, 0, b"write", None)
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    fs.shutdown().await.unwrap();
    repo.delete("worker").await.unwrap();
    repo.fork("main", "worker").await.unwrap();
    assert_eq!(
        repo.overwrite(&format!("worker#{id}"), "/file", 0, b"bad", None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    assert_eq!(
        repo.view("worker")
            .await
            .unwrap()
            .read_file("/file")
            .await
            .unwrap(),
        b"data"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_overwrites_have_one_winner_for_the_reviewed_revision() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    put(&repo, "main", "/file", b"old").await;
    let other = Repository::open(dir.path()).await.unwrap();
    let rev = repo.head("main").await.unwrap().id;
    let (a, b) = tokio::join!(
        repo.overwrite("main", "/file", 0, b"ONE", Some(rev)),
        other.overwrite("main", "/file", 0, b"TWO", Some(rev)),
    );
    let (error, bytes) = match (a, b) {
        (Ok(_), Err(error)) => (error, b"ONE"),
        (Err(error), Ok(_)) => (error, b"TWO"),
        outcome => panic!("unexpected simultaneous edit result {outcome:?}"),
    };
    assert_eq!(error.code, ErrorCode::Eagain);
    assert_eq!(repo.head("main").await.unwrap().parents, [rev]);
    assert_eq!(
        repo.view("main")
            .await
            .unwrap()
            .read_file("/file")
            .await
            .unwrap(),
        bytes
    );
}

#[tokio::test]
async fn landing_disjoint_existing_files_preserves_target_and_source_lineage() {
    for mode in [LandMode::Merge, LandMode::Squash] {
        let dir = tempfile::tempdir().unwrap();
        let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
        put(&repo, "main", "/target", b"base").await;
        put(&repo, "main", "/source", b"base").await;
        repo.fork_shared("main", "worker").await.unwrap();
        repo.overwrite("main", "/target", 0, b"ours", None)
            .await
            .unwrap();
        repo.overwrite("worker", "/source", 0, b"theirs", None)
            .await
            .unwrap();
        let options = MergeOptions::default();
        let review = repo.review("main", "worker", mode, &options).await.unwrap();
        assert!(review.conflicts.is_empty());
        let landed = repo
            .land_reviewed(
                "main",
                "worker",
                mode,
                &options,
                review.target_revision,
                review.source_revision,
            )
            .await
            .unwrap()
            .revision
            .unwrap();
        assert_eq!(landed.parents.first(), Some(&review.target_revision));
        match mode {
            LandMode::Merge => assert_eq!(
                landed.parents,
                [review.target_revision, review.source_revision]
            ),
            LandMode::Squash => assert_eq!(landed.origin, Some(review.source_revision)),
            _ => unreachable!(),
        }
        assert_eq!(
            repo.head("worker").await.unwrap().id,
            review.source_revision
        );
        let head = repo.view("main").await.unwrap();
        assert_eq!(head.read_file("/target").await.unwrap(), b"ours");
        assert_eq!(head.read_file("/source").await.unwrap(), b"theirs");
    }
}

#[tokio::test]
async fn stale_review_cannot_land_if_either_input_moved() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    let base = repo.fork("main", "worker").await.unwrap().revision;
    put(&repo, "worker", "/edited", b"first").await;
    let opts = MergeOptions::default();
    let mode = LandMode::Merge;
    let first = repo.review("main", "worker", mode, &opts).await.unwrap();
    assert_eq!(first.base_revision, base);
    assert!(first.conflicts.is_empty());
    put(&repo, "worker", "/edited", b"second").await;
    let error = repo
        .land_reviewed(
            "main",
            "worker",
            mode,
            &opts,
            first.target_revision,
            first.source_revision,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Eagain);
    assert_eq!(repo.head("main").await.unwrap().id, base);
    let second = repo.review("main", "worker", mode, &opts).await.unwrap();
    put(&repo, "main", "/another", b"checked").await;
    let error = repo
        .land_reviewed(
            "main",
            "worker",
            mode,
            &opts,
            second.target_revision,
            second.source_revision,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Eagain);
    let third = repo.review("main", "worker", mode, &opts).await.unwrap();
    let landed = repo
        .land_reviewed(
            "main",
            "worker",
            mode,
            &opts,
            third.target_revision,
            third.source_revision,
        )
        .await
        .unwrap()
        .revision
        .unwrap();
    assert_eq!(
        landed.parents,
        [third.target_revision, third.source_revision]
    );
    let view = repo.view("main").await.unwrap();
    assert_eq!(view.read_file("/edited").await.unwrap(), b"second");
    assert_eq!(view.read_file("/another").await.unwrap(), b"checked");
}

#[tokio::test]
async fn local_payload_gc_cannot_be_shared_by_another_catalog() {
    use mount_rs_core::storage::BlockStore;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("repo");
    let repo = Repository::init(&root, options("repo")).await.unwrap();
    put(&repo, "main", "/file", b"keep").await;
    let path = root.join("blocks.sqlite3");
    assert!(matches!(SqliteBlockStore::open(&path), Err(e) if e.code==ErrorCode::Exdev));
    let blocks = SqliteBlockStore::open_private(&path).unwrap();
    assert_eq!(blocks.repository_id(), Some(repo.repository_id()));
    let other = Repository::init_with(dir.path().join("other"), blocks, options("other")).await;
    assert!(matches!(other,Err(e) if e.code==ErrorCode::Exdev));
    repo.fork("main", "discard").await.unwrap();
    put(&repo, "discard", "/file", b"remove").await;
    repo.delete("discard").await.unwrap();
    let swept = repo.gc().await.unwrap();
    assert_eq!(swept.local_blocks_removed, Some(1));
    assert_eq!(
        repo.view("main")
            .await
            .unwrap()
            .read_file("/file")
            .await
            .unwrap(),
        b"keep"
    );
}

#[tokio::test]
async fn independently_writing_identical_bytes_to_private_stores_is_conflict_free() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path(), options("repo")).await.unwrap();
    put(&repo, "main", "/note", b"first").await;
    repo.fork("main", "other").await.unwrap();
    for branch in ["main", "other"] {
        put(&repo, branch, "/note", b"identical").await;
        put(&repo, branch, "/created", b"same").await;
    }
    let opts = MergeOptions::default();
    {
        let left = repo.view("main").await.unwrap();
        let right = repo.view("other").await.unwrap();
        let changes = repo.diff("main", "other").await.unwrap();
        for path in ["/note", "/created"] {
            let a = left.file_node(path).await.unwrap();
            let b = right.file_node(path).await.unwrap();
            // Independently uploaded bytes share the actual extent references.
            // A file diff still reports different modification timestamps.
            assert_eq!(a.data, b.data);
            if path == "/note" {
                assert_eq!(a.stats.ino, b.stats.ino);
                assert_eq!(
                    changes.iter().any(|change| change.path == path),
                    a.stats.mtime_ms != b.stats.mtime_ms
                );
            } else {
                assert_ne!(a.stats.ino, b.stats.ino);
            }
        }
    }
    let review = repo
        .review("main", "other", LandMode::Merge, &opts)
        .await
        .unwrap();
    assert!(review.conflicts.is_empty(), "{:?}", review.conflicts);
    let merge = repo
        .land("main", "other", LandMode::Merge, &opts)
        .await
        .unwrap();
    assert!(merge.conflicts.is_empty());
    let view = repo.view("main").await.unwrap();
    assert_eq!(view.read_file("/note").await.unwrap(), b"identical");
    assert_eq!(view.read_file("/created").await.unwrap(), b"same");
    drop(view);
    assert_eq!(repo.gc().await.unwrap().live_blocks, 3);
}
