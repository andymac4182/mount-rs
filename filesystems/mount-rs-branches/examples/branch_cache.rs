//! Run with `./scripts/cargo-shared run -p mount-rs-branches --example branch_cache`.
//! A trusted coordinator opens one cache for its repository. A client gets
//! only a read-only file capability tied to the branch and pinned revision.

#[cfg(unix)]
use mount_rs_core::{ErrorCode, FsDriver, FsError, Result};
#[cfg(unix)]
use {
    mount_rs_block_cache::blob::{
        CacheScope, IntegrityPolicy, LocalCache, LocalCacheConfig, PrefetchPolicy, RepositoryCache,
        ScopeIdentity,
    },
    mount_rs_branches::Repository,
    mount_rs_chunked::{AtimePolicy, ChunkedOptions},
    mount_rs_sqlite::SqliteBlockStore,
    std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[cfg(unix)]
pub async fn run() -> Result<()> {
    const CHUNK: usize = 4096;
    let options = |name: &str| {
        ChunkedOptions::fixed(name, CHUNK).map(|opt| opt.with_atime_policy(AtimePolicy::NoAtime))
    };
    let tmp = tempfile::tempdir().map_err(mount_rs_core::backend_error)?;
    let catalog = tmp.path().join("catalog");
    let blocks = SqliteBlockStore::open(tmp.path().join("payload.sqlite"))?;
    let original = Repository::init_with(&catalog, blocks.clone(), options("init")?).await?;
    let payload: Vec<u8> = (0..4 * CHUNK).map(|i| (i / CHUNK) as u8 + 1).collect();
    let seed = original.checkout("main", options("seed")?).await?;
    seed.write_file("/input", &payload).await?;
    seed.shutdown().await?;
    drop(seed);

    // The repository ID and backing ID come from the same trusted catalog.
    // Derive the partition from the authenticated tenant, never a query string.
    let scope = CacheScope {
        identity: ScopeIdentity {
            cluster: "local".into(),
            partition: "tenant-1".into(),
            drive: original.repository_id().into(),
        },
        backing: original.authority(),
    };
    drop(original);
    let local = LocalCache::new(LocalCacheConfig {
        directory: tmp.path().join("clean-cache"),
        memory_bytes: 1024 * 1024,
        disk_bytes: 8 * 1024 * 1024,
        max_entries: 256,
        max_blob_bytes: CHUNK,
    })?;
    let cache = RepositoryCache::open(
        Arc::new(blocks),
        local.clone(),
        scope.clone(),
        IntegrityPolicy::Opaque,
        None,
    )
    .await?;
    let repo = Repository::open_with(&catalog, cache.clone()).await?;
    assert_eq!(repo.repository_id(), scope.identity.drive);
    let fork = repo.fork("main", "agent").await?;
    assert_eq!(cache.metrics().snapshot().backing_fetches, 0);

    // A real application authenticates the principal before resolving the
    // path. Here the grant is limited to one pinned file from this branch.
    let granted = Arc::new(AtomicBool::new(true));
    let pinned = repo.view("agent").await?;
    let node = pinned.file_node("/input").await?;
    let file = cache.file(&scope, "agent", node, PrefetchPolicy::default(), {
        let granted = granted.clone();
        move |scope, branch, _| {
            if scope.identity.partition == "tenant-1"
                && branch == "agent"
                && pinned.revision().id == fork.revision
                && granted.load(Ordering::Acquire)
            {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Eacces))
            }
        }
    })?;
    let report = file.prefetch(0, payload.len() as u64).await?;
    let cold = cache.metrics().snapshot();
    assert_eq!(report.blocks, 4);
    assert_eq!(cold.backing_fetches, 4);

    // An independently authorized read from main uses the normal FsDriver.
    assert_eq!(repo.view("main").await?.read_file("/input").await?, payload);
    let warm = cache.metrics().snapshot();
    assert_eq!(warm.backing_fetches, cold.backing_fetches);
    assert!(warm.local_hits >= 4);

    // Updating the branch must not change the previously granted file or main.
    let writer = repo.checkout("agent", options("agent-writer")?).await?;
    let handle = writer.open("/input", "r+", 0).await?;
    assert_eq!(handle.write(b"new", Some(CHUNK as u64)).await?, 3);
    handle.close().await?;
    writer.shutdown().await?;
    let mut expected = payload.clone();
    expected[CHUNK..CHUNK + 3].copy_from_slice(b"new");
    assert_eq!(
        repo.view("agent").await?.read_file("/input").await?,
        expected
    );
    assert_eq!(repo.view("main").await?.read_file("/input").await?, payload);
    let mut buf = [0; 3];
    assert_eq!(file.read_at(CHUNK as u64, &mut buf).await?, 3);
    assert_eq!(buf, [2; 3]);

    granted.store(false, Ordering::Release);
    let before = cache.metrics().snapshot();
    assert_eq!(
        file.read_at(0, &mut buf).await.unwrap_err().code,
        ErrorCode::Eacces
    );
    assert_eq!(
        file.prefetch(0, 1).await.unwrap_err().code,
        ErrorCode::Eacces
    );
    let after = cache.metrics().snapshot();
    assert_eq!(after.local_hits, before.local_hits);
    assert_eq!(after.backing_fetches, before.backing_fetches);
    local.shutdown().await;
    println!(
        "prefetched {} blocks ({} bytes), main needed {} additional backing reads, revoked grant denied",
        report.blocks,
        report.bytes,
        warm.backing_fetches - cold.backing_fetches
    );
    Ok(())
}

#[cfg(all(unix, not(test)))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    run().await
}

#[cfg(all(not(unix), not(test)))]
fn main() {
    eprintln!("This example needs the Unix local disk cache");
}
