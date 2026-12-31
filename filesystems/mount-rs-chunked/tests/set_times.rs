use mount_rs_chunked::{AtimePolicy, ChunkedFs, ChunkedOptions};
use mount_rs_core::{ErrorCode, FsDriver, PathGuard, PathIdentity};
use mount_rs_memory::{MemoryBlockStore, MemoryMetadataStore};

#[tokio::test]
async fn guarded_timestamp_update_preserves_omitted_times_and_rejects_replacements() {
    let fs = ChunkedFs::open(
        MemoryMetadataStore::new(),
        MemoryBlockStore::new(),
        ChunkedOptions::fixed("set-times", 4096)
            .unwrap()
            .with_atime_policy(AtimePolicy::NoAtime),
    )
    .await
    .unwrap();
    fs.write_file("/file", b"original").await.unwrap();
    fs.lutimes("/file", 1_000, 2_000).await.unwrap();
    let original = fs.lstat("/file").await.unwrap();
    let guard = PathGuard {
        path: "/file".to_owned(),
        identity: PathIdentity::from_stats(&original).unwrap(),
    };
    let updated = fs
        .try_set_times_with_stat(&guard, None, Some(3_000))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.atime_ms, 1_000);
    assert_eq!(updated.mtime_ms, 3_000);
    assert_eq!(updated, fs.lstat("/file").await.unwrap());

    fs.rename("/file", "/old").await.unwrap();
    fs.write_file("/file", b"replacement").await.unwrap();
    let replacement = fs.lstat("/file").await.unwrap();
    assert_eq!(
        fs.try_set_times_with_stat(&guard, Some(4_000), None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    assert_eq!(replacement, fs.lstat("/file").await.unwrap());
    assert_eq!(fs.lstat("/old").await.unwrap().mtime_ms, 3_000);
    fs.shutdown().await.unwrap();
}
