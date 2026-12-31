#![cfg(unix)]

#[path = "../examples/branch_cache.rs"]
mod example;

#[tokio::test]
async fn verified_repository_warms_both_branches_without_exposing_the_backing() {
    example::run().await.unwrap();
}

#[tokio::test]
async fn repository_cache_retains_packed_batches_and_never_admits_a_prefix() {
    use mount_rs_block_cache::blob::{
        CacheScope, IntegrityPolicy, LocalCache, LocalCacheConfig, RepositoryCache, ScopeIdentity,
    };
    use mount_rs_core::storage::{BlockInput, BlockRead, BlockStore};
    use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
    use object_store::memory::InMemory;
    use std::sync::Arc;

    let tmp = tempfile::tempdir().unwrap();
    let local = |name: &str| {
        LocalCache::new(LocalCacheConfig {
            directory: tmp.path().join(name),
            memory_bytes: 65536,
            disk_bytes: 0,
            max_entries: 16,
            max_blob_bytes: 4096,
        })
        .unwrap()
    };
    let packs = Arc::new(
        PackedBlockStore::new(
            Arc::new(InMemory::new()),
            "repo",
            false,
            PackOptions::default(),
        )
        .unwrap(),
    );
    let scope = CacheScope {
        identity: ScopeIdentity {
            cluster: "test".into(),
            partition: "tenant".into(),
            drive: "repo".into(),
        },
        backing: packs.prepare_concurrent_backing().await.unwrap(),
    };
    let writer_local = local("owner");
    let writer = RepositoryCache::open(
        packs.clone(),
        writer_local.clone(),
        scope.clone(),
        IntegrityPolicy::Sha256Prefixed,
        None,
    )
    .await
    .unwrap();
    let bulk = writer.shared_writer().unwrap();
    assert!(bulk.accepts_batches());
    let ids = bulk
        .try_put_batch(&[
            BlockInput::Borrowed(b"aaaaaaaa"),
            BlockInput::Borrowed(b"bbbbbbbb"),
            BlockInput::Borrowed(b"cccccccc"),
            BlockInput::Borrowed(b"dddddddd"),
        ])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(packs.stats().pack_puts, 1);
    assert_eq!(writer_local.usage(), (0, 0, 0));
    writer.flush().await.unwrap();
    assert_eq!(writer.get(&ids[0]).await.unwrap(), b"aaaaaaaa");
    assert_eq!(packs.stats().pack_gets, 0);

    let reader_local = local("reader");
    let reader = RepositoryCache::open(
        packs.clone(),
        reader_local.clone(),
        scope,
        IntegrityPolicy::Sha256Prefixed,
        None,
    )
    .await
    .unwrap();
    assert!(reader.read_batch_size() >= 2);
    let mut a = [0; 8];
    let mut b = [0; 8];
    for _ in 0..2 {
        reader
            .read_batch(&mut [
                BlockRead {
                    id: &ids[0],
                    offset: 0,
                    buffer: &mut a,
                },
                BlockRead {
                    id: &ids[1],
                    offset: 0,
                    buffer: &mut b,
                },
            ])
            .await
            .unwrap();
        assert_eq!(&a, b"aaaaaaaa");
        assert_eq!(&b, b"bbbbbbbb");
        assert_eq!(packs.stats().pack_gets, 1);
    }
    let mut prefix = [0; 3];
    reader
        .read_batch(&mut [
            BlockRead {
                id: &ids[2],
                offset: 0,
                buffer: &mut prefix,
            },
            BlockRead {
                id: &ids[3],
                offset: 0,
                buffer: &mut b,
            },
        ])
        .await
        .unwrap();
    assert_eq!(&prefix, b"ccc");
    assert_eq!(&b, b"dddddddd");
    let after_prefix = packs.stats().pack_gets;
    assert_eq!(reader.get(&ids[2]).await.unwrap(), b"cccccccc");
    assert_eq!(packs.stats().pack_gets, after_prefix);
    writer_local.shutdown().await;
    reader_local.shutdown().await;
}

#[tokio::test]
async fn matching_physical_authority_cannot_substitute_another_repository() {
    use mount_rs_block_cache::blob::{
        CacheScope, CachedBlockStore, IntegrityPolicy, LocalCache, LocalCacheConfig,
        RepositoryCache, ScopeIdentity,
    };
    use mount_rs_branches::Repository;
    use mount_rs_chunked::ChunkedOptions;
    use mount_rs_core::{ErrorCode, storage::BlockStore};
    use mount_rs_sqlite::SqliteBlockStore;
    use std::sync::Arc;

    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    let backing = SqliteBlockStore::open(tmp.path().join("shared.sqlite")).unwrap();
    let options = || ChunkedOptions::fixed("init", 4096).unwrap();
    let first = Repository::init_with(&a, backing.clone(), options())
        .await
        .unwrap();
    let second = Repository::init_with(&b, backing.clone(), options())
        .await
        .unwrap();
    assert_eq!(first.authority(), second.authority());
    assert_ne!(first.repository_id(), second.repository_id());
    let scope = CacheScope {
        identity: ScopeIdentity {
            cluster: "test".into(),
            partition: "tenant".into(),
            drive: first.repository_id().into(),
        },
        backing: first.authority(),
    };
    let local = LocalCache::new(LocalCacheConfig {
        directory: tmp.path().join("cache"),
        memory_bytes: 65536,
        disk_bytes: 0,
        max_entries: 16,
        max_blob_bytes: 4096,
    })
    .unwrap();
    let cache = RepositoryCache::open(
        Arc::new(backing),
        local.clone(),
        scope.clone(),
        IntegrityPolicy::Opaque,
        None,
    )
    .await
    .unwrap();
    assert_eq!(cache.repository_id(), Some(first.repository_id()));
    Repository::open_with(&a, cache.clone()).await.unwrap();
    assert_eq!(
        Repository::open_with(&b, cache.clone())
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::Exdev
    );
    let new = tmp.path().join("new");
    assert_eq!(
        Repository::init_with(&new, cache.clone(), options())
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::Exdev
    );
    assert!(!new.exists());
    let wrapped = CachedBlockStore::new(
        Arc::new(cache.clone()),
        local.clone(),
        scope.identity.clone(),
        IntegrityPolicy::Opaque,
    );
    assert_eq!(wrapped.repository_id(), Some(first.repository_id()));
    assert!(
        RepositoryCache::open(
            Arc::new(cache),
            local.clone(),
            scope,
            IntegrityPolicy::Opaque,
            None
        )
        .await
        .is_err()
    );
    local.shutdown().await;
}

#[tokio::test]
async fn shared_clean_cache_never_publishes_another_branchs_pending_journal() {
    use mount_rs_block_cache::blob::{
        CacheScope, IntegrityPolicy, LocalCache, LocalCacheConfig, RepositoryCache, ScopeIdentity,
    };
    use mount_rs_branches::{LandMode, MergeOptions, Repository};
    use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
    use mount_rs_core::{FsDriver, storage::BlockStore};
    use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
    use mount_rs_writeback::{Durability, WritebackOptions};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repo");
    let objects = dir.path().join("objects");
    let packs = PackedBlockStore::open_local(&objects, PackOptions::default()).unwrap();
    let opts = || {
        ChunkedOptions::fixed("writer", 4096)
            .unwrap()
            .with_atime_policy(AtimePolicy::NoAtime)
    };
    let raw = Repository::init_with(&path, packs.clone(), opts())
        .await
        .unwrap();
    let seed = raw.checkout("main", opts()).await.unwrap();
    seed.write_file("/file", b"published").await.unwrap();
    seed.shutdown().await.unwrap();
    drop(seed);
    let fork = raw.fork("main", "worker").await.unwrap();
    let local = LocalCache::new(LocalCacheConfig {
        directory: dir.path().join("cache"),
        memory_bytes: 64 * 1024,
        disk_bytes: 256 * 1024,
        max_entries: 64,
        max_blob_bytes: 4096,
    })
    .unwrap();
    let scope = CacheScope {
        identity: ScopeIdentity {
            cluster: "local".into(),
            partition: "tenant".into(),
            drive: raw.repository_id().into(),
        },
        backing: raw.authority(),
    };
    let cache = RepositoryCache::open(
        Arc::new(packs.clone()),
        local.clone(),
        scope,
        IntegrityPolicy::Sha256Prefixed,
        None,
    )
    .await
    .unwrap();
    let repo = Repository::open_with(&path, cache.clone()).await.unwrap();
    let read = async |name: &str| {
        repo.view(name)
            .await
            .unwrap()
            .read_file("/file")
            .await
            .unwrap()
    };
    assert_eq!(read("main").await, b"published");
    let fs = repo
        .checkout_with_writeback(
            "worker",
            opts(),
            WritebackOptions {
                durability: Durability::LocalJournal(dir.path().join("journal")),
                publication_interval: None,
                ..WritebackOptions::default()
            },
        )
        .await
        .unwrap();
    fs.write_file("/file", b"new on worker").await.unwrap();
    assert_eq!(fs.read_file("/file").await.unwrap(), b"new on worker");
    assert!(fs.block_store().status().pending_namespace);
    // A payload can be durable and reusable in the clean cache while no
    // committed filesystem path yet points to it.
    fs.block_store().flush().await.unwrap();
    assert_eq!(fs.block_store().status().pending_bytes, 0);
    assert_eq!(repo.head("worker").await.unwrap().id, fork.revision);
    assert_eq!(read("worker").await, b"published");
    assert_eq!(read("main").await, b"published");
    let saved = repo.snapshot("worker", "before-sync").await.unwrap();
    assert_eq!(saved.revision, fork.revision);
    fs.syncfs().await.unwrap();
    assert_eq!(read("worker").await, b"new on worker");
    assert_eq!(read("main").await, b"published");
    fs.shutdown().await.unwrap();
    let traffic = packs.stats().pack_gets;
    let merged = repo
        .land("main", "worker", LandMode::Merge, &MergeOptions::default())
        .await
        .unwrap();
    assert!(merged.conflicts.is_empty());
    assert_eq!(read("main").await, b"new on worker");
    assert_eq!(read("before-sync").await, b"published");
    assert_eq!(packs.stats().pack_gets, traffic);
    assert!(cache.metrics().snapshot().local_hits > 0);
    local.shutdown().await;
    let reopened = Repository::open_with(
        &path,
        PackedBlockStore::open_local(&objects, PackOptions::default()).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened
            .view("main")
            .await
            .unwrap()
            .read_file("/file")
            .await
            .unwrap(),
        b"new on worker"
    );
}

#[tokio::test]
async fn cold_packed_fork_and_divergent_landing_only_read_the_index() {
    use mount_rs_branches::{LandMode, MergeOptions, Repository};
    use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
    use mount_rs_core::FsDriver;
    use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repo");
    let open = || {
        PackedBlockStore::open_local(dir.path().join("objects"), PackOptions::default()).unwrap()
    };
    let opts = || {
        ChunkedOptions::fixed("writer", 4096)
            .unwrap()
            .with_atime_policy(AtimePolicy::NoAtime)
    };
    // More than one index page of distinct blocks. Close each provider
    // before measuring so its RAM directory cannot serve the next step.
    let mut payload = vec![0; 1025 * 4096];
    for (i, chunk) in payload.chunks_exact_mut(4096).enumerate() {
        chunk[..8].copy_from_slice(&(i as u64 + 1).to_le_bytes());
    }
    {
        let repo = Repository::init_with(&path, open(), opts()).await.unwrap();
        let fs = repo.checkout("main", opts()).await.unwrap();
        fs.write_file("/data", &payload).await.unwrap();
        fs.shutdown().await.unwrap();
        repo.snapshot("main", "base").await.unwrap();
    }
    let assert_no_payload = |store: &PackedBlockStore| {
        let stats = store.stats();
        assert!(stats.index_gets > 0);
        assert_eq!(stats.index_puts, 0);
        assert_eq!((stats.pack_gets, stats.pack_puts), (0, 0));
        assert_eq!((stats.pack_bytes_read, stats.pack_bytes_written), (0, 0));
    };
    {
        let blocks = open();
        let repo = Repository::open_with(&path, blocks.clone()).await.unwrap();
        repo.fork("base", "worker").await.unwrap();
        assert_no_payload(&blocks);
        for (branch, name) in [("main", "/ours"), ("worker", "/theirs")] {
            let fs = repo.checkout(branch, opts()).await.unwrap();
            fs.write_file(name, branch.as_bytes()).await.unwrap();
            fs.shutdown().await.unwrap();
        }
    }
    {
        let blocks = open();
        let repo = Repository::open_with(&path, blocks.clone()).await.unwrap();
        let changes = repo.diff("base", "worker").await.unwrap();
        assert!(changes.iter().any(|c| c.path == "/theirs"));
        let options = MergeOptions::default();
        let review = repo
            .review("main", "worker", LandMode::Merge, &options)
            .await
            .unwrap();
        assert!(review.conflicts.is_empty());
        let result = repo
            .land("main", "worker", LandMode::Merge, &options)
            .await
            .unwrap();
        assert_eq!(result.revision.unwrap().parents.len(), 2);
        assert_no_payload(&blocks);
        repo.delete("worker").await.unwrap();
        assert_eq!(repo.gc().await.unwrap().live_blocks, 1027);
        blocks.compact().await.unwrap();
    }
    let repo = Repository::open_with(path, open()).await.unwrap();
    let view = repo.view("main").await.unwrap();
    assert_eq!(view.read_file("/ours").await.unwrap(), b"main");
    assert_eq!(view.read_file("/theirs").await.unwrap(), b"worker");
    assert_eq!(view.read_file("/data").await.unwrap(), payload);
    let base = repo.view("base").await.unwrap();
    assert!(base.stat("/theirs").await.is_err());
    assert_eq!(base.read_file("/data").await.unwrap(), payload);
}
