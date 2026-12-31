//! Exercise the public cache and filesystem together, including the compatibility export.
use async_trait::async_trait;
use mount_rs_chunked::{AtimePolicy, CachedBlockStore, ChunkedFs, ChunkedOptions};
use mount_rs_core::{
    ErrorCode, FsDriver, FsError, Result,
    storage::{BlockId, BlockInput, BlockStore, SharedBlockWriter},
};
use mount_rs_memory::{MemoryBlockStore, MemoryMetadataStore};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Default)]
struct Recorder {
    inner: MemoryBlockStore,
    groups: AtomicUsize,
    single: AtomicUsize,
    mode: AtomicUsize,
    stall: AtomicBool,
    entered: Notify,
    resume: Notify,
}

impl Recorder {
    async fn wait(&self) {
        if self.stall.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
    }
}

#[async_trait]
impl BlockStore for Recorder {
    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        Some(self)
    }
    fn durable(&self) -> bool {
        self.inner.durable()
    }
    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.wait().await;
        self.single.fetch_add(1, Ordering::Relaxed);
        self.inner.put(bytes).await
    }
    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.wait().await;
        self.inner.get(id).await
    }
    async fn flush(&self) -> Result<()> {
        self.wait().await;
        self.inner.flush().await
    }
    async fn delete(&self, id: &BlockId) -> Result<()> {
        self.wait().await;
        self.inner.delete(id).await
    }
}

#[async_trait]
impl SharedBlockWriter for Recorder {
    fn accepts_batches(&self) -> bool {
        true
    }
    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.put(bytes).await
    }
    async fn try_put_batch(&self, parts: &[BlockInput<'_>]) -> Result<Option<Vec<BlockId>>> {
        self.groups.fetch_add(1, Ordering::Relaxed);
        let mode = self.mode.load(Ordering::Relaxed);
        if mode == 1 {
            return Ok(None);
        }
        let mut ids = Vec::new();
        for part in parts {
            ids.push(self.inner.put(part.as_ref()).await?);
        }
        if mode == 2 {
            ids.pop();
        }
        if mode == 3 {
            return Err(FsError::new(ErrorCode::Eio));
        }
        Ok(Some(ids))
    }
}

#[tokio::test]
async fn dense_batches_keep_short_tails_and_never_publish_incomplete_replies() {
    let store = Arc::new(Recorder::default());
    let cache = CachedBlockStore::from_shared(store.clone(), 256, 64);
    let fs = ChunkedFs::open(
        MemoryMetadataStore::new(),
        cache.clone(),
        ChunkedOptions::fixed("dense", 4).unwrap(),
    )
    .await
    .unwrap();
    fs.write_file_owned("/file", b"abcdefg".to_vec())
        .await
        .unwrap();
    assert_eq!(fs.read_file("/file").await.unwrap(), b"abcdefg");
    fs.write_file("/file", &[8; 256]).await.unwrap();
    assert_eq!(store.groups.load(Ordering::Relaxed), 2);
    assert_eq!(store.single.load(Ordering::Relaxed), 0);
    assert_eq!(fs.read_file("/file").await.unwrap(), vec![8; 256]);

    // One hole or one part past the batch limit takes the old path.
    fs.write_file("/file", b"abcd\0\0\0\0xy").await.unwrap();
    assert_eq!(fs.read_file("/file").await.unwrap(), b"abcd\0\0\0\0xy");
    assert_eq!(store.single.load(Ordering::Relaxed), 2);
    fs.write_file("/file", &[9; 257]).await.unwrap();
    assert_eq!(store.groups.load(Ordering::Relaxed), 2);
    assert_eq!(store.single.load(Ordering::Relaxed), 67);

    store.mode.store(1, Ordering::Relaxed);
    fs.write_file("/file", b"last good").await.unwrap();
    assert_eq!(store.single.load(Ordering::Relaxed), 70);
    for mode in [2, 3] {
        cache.clear().await;
        store.mode.store(mode, Ordering::Relaxed);
        let error = fs.write_file("/file", b"truncated").await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Eio);
        assert_eq!(cache.stats().await.resident_entries, 0);
        assert_eq!(fs.read_file("/file").await.unwrap(), b"last good");
    }
    assert_eq!(store.single.load(Ordering::Relaxed), 70);
    assert_eq!(store.groups.load(Ordering::Relaxed), 5);
}

#[tokio::test]
async fn an_owned_upload_can_become_a_single_cached_block_without_copying() {
    let cache = CachedBlockStore::new(MemoryBlockStore::new(), 16384, 16);
    let fs = ChunkedFs::open(
        MemoryMetadataStore::new(),
        cache.clone(),
        ChunkedOptions::fixed("shared", 4096)
            .unwrap()
            .with_atime_policy(AtimePolicy::NoAtime)
            .with_read_lease_cache_window(Duration::from_secs(1)),
    )
    .await
    .unwrap();
    for n in [1, 111, 4096] {
        cache.clear().await;
        let data = vec![7; n];
        let ptr = data.as_ptr() as usize;
        fs.write_file_owned("/one", data).await.unwrap();
        assert_eq!(cache.stats().await.resident_entries, 1);
        {
            let snapshot = fs.try_cached_file_snapshot("/one", n).unwrap().unwrap();
            assert_eq!(snapshot.bytes.len(), 1);
            assert_eq!(snapshot.bytes[0].0.as_ptr() as usize, ptr);
            assert_eq!(snapshot.bytes[0].0.capacity(), n);
        }
        assert_eq!(fs.read_file("/one").await.unwrap(), vec![7; n]);
        // Clearing the cache must not change the authoritative bytes.
        cache.clear().await;
        assert_eq!(fs.read_file("/one").await.unwrap(), vec![7; n]);
    }
    cache.clear().await;
    let mut extra = Vec::with_capacity(1 << 18);
    extra.extend_from_slice(b"tail");
    fs.write_file_owned("/one", extra).await.unwrap();
    let snapshot = fs.try_cached_file_snapshot("/one", 4).unwrap().unwrap();
    assert_eq!(snapshot.bytes[0].0.capacity(), 4);
    drop(snapshot);
    assert_eq!(fs.read_file("/one").await.unwrap(), b"tail");

    cache.clear().await;
    for bytes in [vec![0; 4096], Vec::new()] {
        fs.write_file_owned("/one", bytes.clone()).await.unwrap();
        assert_eq!(fs.read_file("/one").await.unwrap(), bytes);
        assert_eq!(cache.stats().await.resident_entries, 0);
    }
    let mut split = vec![4; 4097];
    split[4096] = 8;
    fs.write_file_owned("/one", split.clone()).await.unwrap();
    assert_eq!(cache.stats().await.resident_entries, 2);
    assert_eq!(fs.read_file("/one").await.unwrap(), split);
    fs.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_canceled_owned_upload_does_not_enter_the_cache_or_replace_the_file() {
    let store = Arc::new(Recorder::default());
    let cache = CachedBlockStore::from_shared(store.clone(), 4096, 4);
    let fs = ChunkedFs::open(
        MemoryMetadataStore::new(),
        cache.clone(),
        ChunkedOptions::fixed("drop", 4096).unwrap(),
    )
    .await
    .unwrap();
    fs.write_file_owned("/file", b"before".to_vec())
        .await
        .unwrap();
    store.stall.store(true, Ordering::SeqCst);
    let mut canceled = fs.write_file_owned("/file", b"after".to_vec());
    assert!(
        futures_lite::future::poll_once(&mut canceled)
            .await
            .is_none()
    );
    drop(canceled);
    store.stall.store(false, Ordering::SeqCst);
    assert_eq!(cache.stats().await.resident_entries, 1);
    assert_eq!(fs.read_file("/file").await.unwrap(), b"before");
    fs.write_file_owned("/file", b"done".to_vec())
        .await
        .unwrap();
    assert_eq!(fs.read_file("/file").await.unwrap(), b"done");
    fs.shutdown().await.unwrap();
}

#[tokio::test]
async fn noatime_volume_serves_cached_handle_reads_during_blocked_sibling_write() {
    let store = Arc::new(Recorder::default());
    let cache = CachedBlockStore::from_shared(store.clone(), 8192, 2);
    let fs = ChunkedFs::open(
        MemoryMetadataStore::new(),
        cache.clone(),
        ChunkedOptions::fixed("blocked-put", 4096)
            .unwrap()
            .with_atime_policy(AtimePolicy::NoAtime),
    )
    .await
    .unwrap();
    let sample = fs.open("/sample", "w+", 0o600).await.unwrap();
    let sibling = fs.open("/writing", "w", 0o600).await.unwrap();
    let expected = [7; 4096];
    sample.write(&expected, Some(0)).await.unwrap();
    store.stall.store(true, Ordering::SeqCst);
    let task = tokio::spawn(async move {
        assert_eq!(sibling.write(&[9; 4096], Some(0)).await.unwrap(), 4096);
        sibling.close().await.unwrap();
    });
    tokio::time::timeout(Duration::from_secs(2), store.entered.notified())
        .await
        .expect("write must reach the backing store");
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(fs.stat("/sample").await.unwrap().size, 4096);
        let mut data = [0; 4096];
        assert_eq!(sample.read(&mut data, Some(0)).await.unwrap(), 4096);
        assert_eq!(data, expected);
    })
    .await
    .expect("stat and cached handle read must complete while the write is stalled");
    assert_eq!(cache.stats().await.backing_gets_completed, 0);
    assert!(!task.is_finished());
    store.stall.store(false, Ordering::SeqCst);
    store.resume.notify_one();
    task.await.unwrap();
    sample.close().await.unwrap();
    fs.shutdown().await.unwrap();
}
