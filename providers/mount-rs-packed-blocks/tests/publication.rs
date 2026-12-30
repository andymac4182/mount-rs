//! Deterministic schedules for upload, publication and physical retirement.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use mount_rs_core::ErrorCode;
use mount_rs_core::storage::BlockStore;
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::sync::Notify;

const PAUSE_COMMIT: u8 = 1;
const PAUSE_READ: u8 = 2;
const LOSE_RESPONSE: u8 = 3;

#[derive(Debug, Default)]
struct Intercept {
    objects: InMemory,
    trigger: AtomicU8,
    reached: Notify,
    resume: Notify,
}

impl Intercept {
    fn open(self: &Arc<Self>) -> PackedBlockStore {
        PackedBlockStore::new(self.clone(), "test", false, PackOptions::default()).unwrap()
    }

    fn arm(&self, trigger: u8) {
        self.trigger.store(trigger, Ordering::SeqCst);
    }

    fn take(&self, event: u8) -> bool {
        self.trigger
            .compare_exchange(event, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    async fn pause(&self, event: u8) {
        if self.take(event) {
            self.reached.notify_one();
            self.resume.notified().await;
        }
    }

    async fn wait(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.reached.notified())
            .await
            .expect("event");
    }
}

impl std::fmt::Display for Intercept {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.write_str("publication-schedule")
    }
}

#[async_trait]
impl ObjectStore for Intercept {
    async fn put_opts(
        &self,
        path: &Path,
        data: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let commit = matches!(&opts.mode, PutMode::Update(_));
        if commit {
            self.pause(PAUSE_COMMIT).await;
        }
        let result = self.objects.put_opts(path, data, opts).await?;
        if commit && self.take(LOSE_RESPONSE) {
            return Err(object_store::Error::Generic {
                store: "fixture",
                source: std::io::Error::other("simulated response loss").into(),
            });
        }
        Ok(result)
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        if path.as_ref().contains("/data/") {
            self.pause(PAUSE_READ).await;
        }
        self.objects.get_opts(path, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.objects.put_multipart_opts(path, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.objects.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.objects
            .list(prefix)
            .map_ok(|mut entry| {
                entry.last_modified = UNIX_EPOCH.into();
                entry
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.objects.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.objects.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn orphan_sweep_fences_delayed_catalog_update() {
    let backend = Arc::new(Intercept::default());
    let writer = backend.open();
    let cleaner = backend.open();
    let id = writer.put(b"slow").await.unwrap();
    let flush = writer.clone();
    backend.arm(PAUSE_COMMIT);
    let task = tokio::spawn(async move { flush.flush().await });
    backend.wait().await;
    let retired = cleaner.compact().await.unwrap();
    assert_eq!(retired.packs_removed, 1);
    backend.resume.notify_one();
    task.await.unwrap().unwrap();
    assert_eq!(writer.stats().conflicts, 1);
    assert_eq!(writer.stats().pack_puts, 2);
    assert_eq!(cleaner.get(&id).await.unwrap(), b"slow");
}

#[tokio::test]
async fn racing_different_writers_keep_both_publications() {
    let backend = Arc::new(Intercept::default());
    let first = backend.open();
    let second = backend.open();
    let a = first.put(b"first").await.unwrap();
    let b = second.put(b"second").await.unwrap();
    backend.arm(PAUSE_COMMIT);
    let task = tokio::spawn(async move { first.flush().await });
    backend.wait().await;
    second.flush().await.unwrap();
    backend.resume.notify_one();
    task.await.unwrap().unwrap();
    assert_eq!(second.get(&a).await.unwrap(), b"first");
    assert_eq!(backend.open().get(&b).await.unwrap(), b"second");
}

#[tokio::test]
async fn publication_directory_releases_on_abort_and_waiters_keep_their_bytes() {
    let backend = Arc::new(Intercept::default());
    let directory = tempfile::tempdir().unwrap();
    let open = || {
        backend
            .open()
            .with_publication_directory(directory.path())
            .unwrap()
    };
    let first = open();
    let second = open();
    let a = first.put(b"first").await.unwrap();
    let b = second.put(b"second").await.unwrap();
    backend.arm(PAUSE_COMMIT);
    let task = tokio::spawn({
        let first = first.clone();
        async move { first.flush().await }
    });
    backend.wait().await;
    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .open(directory.path().join("pack-publisher.lock"))
        .unwrap();
    assert!(matches!(
        lock.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), second.flush())
            .await
            .is_err()
    );
    assert_eq!(second.stats().pack_puts, 0);
    assert_eq!(second.get(&b).await.unwrap(), b"second");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), second.flush())
        .await
        .expect("aborted publisher released its turn")
        .unwrap();
    assert_eq!(first.get(&a).await.unwrap(), b"first");
    first.flush().await.unwrap();
    let fresh = backend.open();
    assert_eq!(fresh.get(&a).await.unwrap(), b"first");
    assert_eq!(fresh.get(&b).await.unwrap(), b"second");
}

#[tokio::test]
async fn a_writer_outside_the_publication_directory_still_fences_a_stale_update() {
    let backend = Arc::new(Intercept::default());
    let directory = tempfile::tempdir().unwrap();
    let first = backend
        .open()
        .with_publication_directory(directory.path())
        .unwrap();
    let other = backend.open();
    let a = first.put(b"one").await.unwrap();
    let b = other.put(b"two").await.unwrap();
    backend.arm(PAUSE_COMMIT);
    let task = tokio::spawn({
        let first = first.clone();
        async move { first.flush().await }
    });
    backend.wait().await;
    other.flush().await.unwrap();
    backend.resume.notify_one();
    task.await.unwrap().unwrap();
    assert_eq!(first.stats().conflicts, 1);
    let reader = backend.open();
    assert_eq!(reader.get(&a).await.unwrap(), b"one");
    assert_eq!(reader.get(&b).await.unwrap(), b"two");
}

#[tokio::test]
async fn cancelled_publication_can_be_retried_and_orphan_retired() {
    let backend = Arc::new(Intercept::default());
    let writer = backend.open();
    let id = writer.put(b"staged").await.unwrap();
    backend.arm(PAUSE_COMMIT);
    let flush = writer.clone();
    let task = tokio::spawn(async move { flush.flush().await });
    backend.wait().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(writer.stats().pending_blocks, 1);
    assert_eq!(writer.get(&id).await.unwrap(), b"staged");
    assert_eq!(
        backend.open().get(&id).await.unwrap_err().code,
        ErrorCode::Enoent
    );
    writer.flush().await.unwrap();
    assert_eq!(writer.compact().await.unwrap().packs_removed, 1);
    assert_eq!(backend.open().get(&id).await.unwrap(), b"staged");
}

#[tokio::test]
async fn ambiguous_success_reuses_verified_pack_without_another_upload() {
    let backend = Arc::new(Intercept::default());
    let writer = backend.open();
    let id = writer.put(b"commit").await.unwrap();
    backend.arm(LOSE_RESPONSE);
    assert_eq!(writer.flush().await.unwrap_err().code, ErrorCode::Eio);
    assert_eq!(writer.stats().pending_bytes, 6);
    assert_eq!(backend.open().get(&id).await.unwrap(), b"commit");
    writer.flush().await.unwrap();
    assert_eq!(writer.stats().pending_bytes, 0);
    assert_eq!(writer.stats().pack_puts, 1);
}

#[tokio::test]
async fn reader_refreshes_after_old_location_is_retired() {
    let backend = Arc::new(Intercept::default());
    let store = backend.open();
    let a = store.put(b"kept").await.unwrap();
    let b = store.put(b"disposable").await.unwrap();
    store.flush().await.unwrap();
    let reader = backend.open();
    backend.arm(PAUSE_READ);
    let task = tokio::spawn(async move { reader.get(&a).await });
    backend.wait().await;
    store.delete(&b).await.unwrap();
    let report = store.compact().await.unwrap();
    assert_eq!(report.packs_removed, 1);
    backend.resume.notify_one();
    assert_eq!(task.await.unwrap().unwrap(), b"kept");
}

#[tokio::test]
async fn logical_reclamation_rewrites_only_retained_members_and_respects_scope() {
    let backend = Arc::new(Intercept::default());
    let writer = backend.open();
    let a = writer.put(b"a").await.unwrap();
    let b = writer.put(b"b").await.unwrap();
    let c = writer.put(b"c").await.unwrap();
    writer.flush().await.unwrap();
    let binding = writer.prepare_concurrent_backing().await.unwrap();
    let outside = Path::from(format!(
        "test/_mount-rs-packs-v1/{}/data/not-a-pack",
        binding.to_hex()
    ));
    backend
        .put(&outside, b"unrelated".as_slice().into())
        .await
        .unwrap();
    let report = writer
        .reconcile(
            &BTreeSet::from([a.clone(), c.clone()]),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(
        (report.scanned, report.protected, report.deleted),
        (3, 2, 1)
    );
    let reader = backend.open();
    assert_eq!(reader.get(&a).await.unwrap(), b"a");
    assert_eq!(reader.get(&c).await.unwrap(), b"c");
    assert_eq!(reader.get(&b).await.unwrap_err().code, ErrorCode::Enoent);
    assert_eq!(backend.head(&outside).await.unwrap().size, 9);
}

#[tokio::test]
async fn stale_sweeper_does_not_retry_a_previously_supplied_root_set() {
    let backend = Arc::new(Intercept::default());
    let cleaner = backend.open();
    let old = cleaner.put(b"old").await.unwrap();
    cleaner.flush().await.unwrap();
    backend.arm(PAUSE_COMMIT);
    let task = tokio::spawn(async move {
        cleaner
            .reconcile(&BTreeSet::new(), Duration::from_secs(1))
            .await
    });
    backend.wait().await;
    let writer = backend.open();
    let new = writer.put(b"new").await.unwrap();
    writer.flush().await.unwrap();
    backend.resume.notify_one();
    assert_eq!(task.await.unwrap().unwrap_err().code, ErrorCode::Eagain);
    assert_eq!(writer.get(&old).await.unwrap(), b"old");
    assert_eq!(writer.get(&new).await.unwrap(), b"new");
}

#[tokio::test]
async fn reads_of_buffered_and_committed_data_do_not_wait_for_writers() {
    let backend = Arc::new(Intercept::default());
    let writer = backend.open();
    let committed = writer.put(b"published").await.unwrap();
    writer.flush().await.unwrap();
    let staged = writer.put(b"buffered").await.unwrap();
    backend.arm(PAUSE_COMMIT);
    let flush = writer.clone();
    let task = tokio::spawn(async move { flush.flush().await });
    backend.wait().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(writer.get(&staged).await.unwrap(), b"buffered");
        let mut range = [0; 3];
        writer.read_into(&staged, 1, &mut range).await.unwrap();
        assert_eq!(&range, b"uff");
        assert_eq!(writer.get(&committed).await.unwrap(), b"published");
    })
    .await
    .expect("local reads queued behind a remote publication");
    backend.resume.notify_one();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn dedup_verification_refreshes_after_compaction_moves_a_live_block() {
    let backend = Arc::new(Intercept::default());
    let cleaner = backend.open();
    let live = cleaner.put(b"keep").await.unwrap();
    let old = cleaner.put(b"remove").await.unwrap();
    cleaner.flush().await.unwrap();
    let writer = backend.open();
    assert_eq!(writer.put(b"keep").await.unwrap(), live);
    let extra = writer.put(b"new").await.unwrap();
    backend.arm(PAUSE_READ);
    let task = tokio::spawn(async move { writer.flush().await });
    backend.wait().await;
    cleaner.delete(&old).await.unwrap();
    cleaner.compact().await.unwrap();
    backend.resume.notify_one();
    task.await.unwrap().unwrap();
    assert_eq!(cleaner.get(&live).await.unwrap(), b"keep");
    assert_eq!(cleaner.get(&extra).await.unwrap(), b"new");
}

#[tokio::test(start_paused = true)]
async fn periodic_compaction_packs_published_blocks_and_leaves_staging_alone() {
    let backend = Arc::new(Intercept::default());
    let store = backend.open();
    let a = store.put(b"first").await.unwrap();
    store.flush().await.unwrap();
    let b = store.put(b"second").await.unwrap();
    store.flush().await.unwrap();
    let pending = store.put(b"local").await.unwrap();
    let period = Duration::from_secs(30);
    assert!(matches!(store.start_compactor(Duration::ZERO), Err(e) if e.is(ErrorCode::Einval)));
    let mut worker = store.start_compactor(period).unwrap();
    assert!(matches!(store.clone().start_compactor(period), Err(e) if e.is(ErrorCode::Ebusy)));
    assert_eq!(worker.status().attempts, 0);
    let started = tokio::time::Instant::now();
    let status = worker.changed().await.unwrap();
    assert!(started.elapsed() >= period);
    assert_eq!((status.attempts, status.failures), (1, 0));
    let report = status.last_report.unwrap();
    assert_eq!((report.packs_written, report.packs_removed), (1, 2));
    assert_eq!(store.stats().pending_blocks, 1);
    let other = backend.open();
    assert_eq!(other.get(&a).await.unwrap(), b"first");
    assert_eq!(other.get(&b).await.unwrap(), b"second");
    assert_eq!(
        other.get(&pending).await.unwrap_err().code,
        ErrorCode::Enoent
    );
    assert_eq!(worker.shutdown().await.unwrap(), status);
    let restarted = store.start_compactor(period).unwrap();
    assert_eq!(restarted.shutdown().await.unwrap().attempts, 0);
}

#[tokio::test(start_paused = true)]
async fn automatic_cleanup_reports_failed_passes_and_retries_later() {
    let backend = Arc::new(Intercept::default());
    let store = backend.open();
    let a = store.put(b"good").await.unwrap();
    store.flush().await.unwrap();
    store.put(b"also good").await.unwrap();
    store.flush().await.unwrap();
    backend.arm(LOSE_RESPONSE);
    let mut worker = store.start_compactor(Duration::from_secs(1)).unwrap();
    let first = worker.changed().await.unwrap();
    assert_eq!((first.attempts, first.failures), (1, 1));
    assert!(first.last_report.is_none());
    assert!(first.last_error.as_deref().unwrap().contains("EIO"));
    let second = worker.changed().await.unwrap();
    assert_eq!((second.attempts, second.failures), (2, 1));
    assert_eq!(second.last_error, first.last_error);
    assert_eq!(second.last_report.unwrap().packs_removed, 2);
    assert_eq!(backend.open().get(&a).await.unwrap(), b"good");
    worker.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_stalled_compaction_releases_ownership_and_preserves_data() {
    let backend = Arc::new(Intercept::default());
    let store = backend.open();
    let a = store.put(b"A").await.unwrap();
    store.flush().await.unwrap();
    let b = store.put(b"B").await.unwrap();
    store.flush().await.unwrap();
    backend.arm(PAUSE_COMMIT);
    let worker = store.start_compactor(Duration::from_secs(1)).unwrap();
    backend.wait().await;
    // The in-flight compactor has no claim on the foreground writer gate.
    let c = store.put(b"C").await.unwrap();
    store.flush().await.unwrap();
    assert_eq!(worker.cancel().await.unwrap().attempts, 0);
    let mut restarted = store.start_compactor(Duration::from_secs(1)).unwrap();
    assert_eq!(restarted.changed().await.unwrap().failures, 0);
    restarted.shutdown().await.unwrap();
    let reader = backend.open();
    assert_eq!(reader.get(&a).await.unwrap(), b"A");
    assert_eq!(reader.get(&b).await.unwrap(), b"B");
    assert_eq!(reader.get(&c).await.unwrap(), b"C");
}

#[tokio::test(start_paused = true)]
async fn worker_drop_and_final_store_drop_stop_periodic_work() {
    let backend = Arc::new(Intercept::default());
    let store = backend.open();
    let period = Duration::from_secs(1);
    let worker = store.start_compactor(period).unwrap();
    drop(worker);
    tokio::task::yield_now().await;
    tokio::time::advance(period * 2).await;
    assert_eq!(store.stats().index_gets, 0);
    let mut worker = store.start_compactor(period).unwrap();
    let first = worker.changed().await.unwrap();
    assert_eq!(first.failures, 0);
    assert_eq!(store.stats().index_puts, 0);
    drop(store);
    assert_eq!(worker.changed().await.unwrap_err().code, ErrorCode::Eio);
    worker.shutdown().await.unwrap();
}
