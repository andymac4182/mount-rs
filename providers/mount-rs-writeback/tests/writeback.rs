//! Boundary tests use a controllable SHA-256 authority and the real SQLite
//! metadata provider. The crash child exits without running Rust destructors.
use async_trait::async_trait;
use mount_rs_chunked::{AtimePolicy, ChunkedFs, ChunkedOptions};
use mount_rs_core::driver::FsDriver;
use mount_rs_core::storage::{
    BlockId, BlockRead, BlockStore, ConcurrentBackingId, MetadataStore, NamespaceWriteback,
};
use mount_rs_core::{ErrorCode, FsError, Result};
use mount_rs_sqlite::{SqliteBlockStore, SqliteMetadataStore};
use mount_rs_writeback::{Durability, WritebackOptions, WritebackStore, content_id};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout};

const SCOPE: &str = "repo-42/branch-9";
const DEADLINE: Duration = Duration::from_secs(10);

fn authority() -> ConcurrentBackingId {
    ConcurrentBackingId::from_bytes([42; 16]).unwrap()
}

#[derive(Clone)]
struct Backing {
    stored: Arc<Mutex<BTreeMap<BlockId, Vec<u8>>>>,
    gate: Arc<Semaphore>,
    paused: Arc<AtomicBool>,
    failed: Arc<AtomicBool>,
    mismatched: Arc<AtomicBool>,
    flush_failed: Arc<AtomicBool>,
    unbind_on_flush: Arc<AtomicBool>,
    unbound: Arc<AtomicBool>,
    started: Arc<AtomicUsize>,
    changed_during_upload: Arc<AtomicBool>,
}

impl Backing {
    fn new() -> Self {
        Self {
            stored: Arc::default(),
            gate: Arc::new(Semaphore::new(0)),
            paused: Arc::default(),
            failed: Arc::default(),
            mismatched: Arc::default(),
            flush_failed: Arc::default(),
            unbind_on_flush: Arc::default(),
            unbound: Arc::default(),
            started: Arc::default(),
            changed_during_upload: Arc::default(),
        }
    }
    fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }
    fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
        self.gate.add_permits(128);
    }
    fn has(&self, bytes: &[u8]) -> bool {
        self.stored.lock().unwrap().contains_key(&content_id(bytes))
    }
}

#[async_trait]
impl BlockStore for Backing {
    fn durable(&self) -> bool {
        true
    }
    fn uses_sha256_block_ids(&self) -> bool {
        true
    }
    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        if expected != authority()
            || self.unbound.load(Ordering::SeqCst)
            || (self.changed_during_upload.load(Ordering::SeqCst)
                && self.started.load(Ordering::SeqCst) > 0)
        {
            return Err(FsError::new(ErrorCode::Estale));
        }
        Ok(())
    }
    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.get(id).await
    }
    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.started.fetch_add(1, Ordering::SeqCst);
        if self.paused.load(Ordering::SeqCst) && !bytes.starts_with(b"fast") {
            self.gate.acquire().await.unwrap().forget();
        }
        if self.failed.load(Ordering::SeqCst) {
            return Err(FsError::new(ErrorCode::Eio));
        }
        if self.mismatched.load(Ordering::SeqCst) {
            return Ok(content_id(b"different"));
        }
        let id = content_id(bytes);
        self.stored
            .lock()
            .unwrap()
            .insert(id.clone(), bytes.to_vec());
        Ok(id)
    }
    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.stored
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| FsError::new(ErrorCode::Enoent))
    }
    async fn flush(&self) -> Result<()> {
        if self.unbind_on_flush.load(Ordering::SeqCst) {
            self.unbound.store(true, Ordering::SeqCst);
        }
        if self.flush_failed.load(Ordering::SeqCst) {
            return Err(FsError::new(ErrorCode::Eio));
        }
        Ok(())
    }
    async fn delete(&self, id: &BlockId) -> Result<()> {
        self.stored.lock().unwrap().remove(id);
        Ok(())
    }
}

fn options() -> WritebackOptions {
    WritebackOptions {
        publication_interval: None,
        upload_concurrency: 2,
        max_batch_blocks: 1,
        coalesce: Duration::ZERO,
        max_retries: 0,
        ..Default::default()
    }
}

fn local(path: &Path) -> WritebackOptions {
    WritebackOptions {
        durability: Durability::LocalJournal(path.join("journal")),
        ..options()
    }
}

fn chunked(owner: &str) -> ChunkedOptions {
    ChunkedOptions::fixed(owner, 64)
        .unwrap()
        .with_writeback(true)
        .with_atime_policy(AtimePolicy::NoAtime)
}

async fn open(backing: &Backing, options: WritebackOptions) -> WritebackStore<Backing> {
    WritebackStore::open(backing.clone(), authority(), SCOPE, options)
        .await
        .unwrap()
}

async fn wait_for(check: impl Fn() -> bool) {
    timeout(DEADLINE, async {
        while !check() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_clean_queue_still_checks_identity_after_the_explicit_barrier() {
    let backing = Backing::new();
    let store = open(&backing, options()).await;
    let wrong = ConcurrentBackingId::from_bytes([7; 16]).unwrap();
    assert!(matches!(store.flush_for_commit(Some(wrong)).await, Err(e) if e.is(ErrorCode::Estale)));
    assert!(store.flush_for_commit(None).await.unwrap().is_none());
    backing.unbind_on_flush.store(true, Ordering::SeqCst);
    assert!(matches!(store.flush_for_commit(None).await, Err(e) if e.is(ErrorCode::Estale)));
    assert!(backing.unbound.load(Ordering::SeqCst));
}

#[tokio::test]
async fn flush_and_full_budget_interrupt_coalescing_without_skipping_uploads() {
    let backing = Backing::new();
    let store = open(
        &backing,
        WritebackOptions {
            max_dirty_bytes: 260,
            coalesce: Duration::from_secs(600),
            upload_concurrency: 1,
            ..options()
        },
    )
    .await;
    store.put(b"abcd").await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(backing.started.load(Ordering::SeqCst), 0);
    timeout(DEADLINE, store.put(b"efgh"))
        .await
        .unwrap()
        .unwrap();
    assert!(backing.has(b"abcd"));
    assert_eq!(store.status().pending_blocks, 1);
    tokio::task::yield_now().await;
    timeout(DEADLINE, store.flush()).await.unwrap().unwrap();
    assert!(backing.has(b"efgh"));
    // This barrier arrives before the worker first sees the new block.
    // Its watermark must work even if no one was listening to the wakeup.
    store.put(b"ijkl").await.unwrap();
    timeout(DEADLINE, store.flush()).await.unwrap().unwrap();
    assert!(backing.has(b"ijkl"));
    assert_eq!(store.status().pending_blocks, 0);
    assert_eq!(store.status().uploaded_blocks, 3);
}

#[tokio::test]
async fn reads_dirty_data_and_flush_waits_for_the_entire_prefix() {
    let backing = Backing::new();
    backing.pause();
    let store = open(&backing, options()).await;
    let a = store.put(b"slow").await.unwrap();
    assert_eq!(a, store.put(b"slow").await.unwrap());
    let b = store.put(b"fast").await.unwrap();
    wait_for(|| backing.has(b"fast") && store.status().pending_blocks == 1).await;
    assert_eq!(backing.started.load(Ordering::SeqCst), 2);
    assert_eq!(store.get(&a).await.unwrap(), b"slow");
    let mut clean = [0; 2];
    let mut dirty = [0; 2];
    store
        .read_batch(&mut [
            BlockRead {
                id: &a,
                offset: 1,
                buffer: &mut dirty,
            },
            BlockRead {
                id: &b,
                offset: 1,
                buffer: &mut clean,
            },
        ])
        .await
        .unwrap();
    assert_eq!(dirty, *b"lo");
    assert_eq!(clean, *b"as");
    assert_eq!(
        store.read_into(&a, 3, &mut dirty).await.unwrap_err().code,
        ErrorCode::Eio
    );
    // Explicitly cancel a pending barrier. Its upload stays tracked.
    assert!(
        timeout(Duration::from_millis(10), store.flush())
            .await
            .is_err()
    );
    assert_eq!(store.status().pending_bytes, 4);
    backing.resume();
    timeout(DEADLINE, store.flush()).await.unwrap().unwrap();
    assert_eq!(store.status().uploaded_blocks, 2);
    assert_eq!(store.status().charged_bytes, 0);
    assert!(backing.has(b"slow"));
}

#[tokio::test]
async fn dirty_budget_backpressures_and_cancelled_admissions_release_their_turn() {
    let backing = Backing::new();
    backing.pause();
    let store = open(
        &backing,
        WritebackOptions {
            max_dirty_bytes: 260,
            ..options()
        },
    )
    .await;
    assert_eq!(
        store.put(b"12345").await.unwrap_err().code,
        ErrorCode::Efbig
    );
    store.put(b"1234").await.unwrap();
    let other = store.clone();
    let blocked = tokio::spawn(async move { other.put(b"5678").await });
    wait_for(|| store.status().backpressure_waits > 0).await;
    assert_eq!(store.status().charged_bytes, 260);
    blocked.abort();
    assert!(blocked.await.unwrap_err().is_cancelled());
    backing.resume();
    timeout(DEADLINE, store.put(b"")).await.unwrap().unwrap();
    store.flush().await.unwrap();
    assert!(backing.has(b""));
    assert!(!backing.has(b"5678"));
}

#[tokio::test]
async fn failures_keep_bytes_readable_and_retry_reuses_content_ids() {
    let backing = Backing::new();
    backing.failed.store(true, Ordering::SeqCst);
    let store = open(
        &backing,
        WritebackOptions {
            max_retries: 1,
            ..options()
        },
    )
    .await;
    let id = store.put(b"pending").await.unwrap();
    assert_eq!(store.flush().await.unwrap_err().code, ErrorCode::Eio);
    assert_eq!(store.status().retries, 1);
    assert!(store.put(b"next").await.is_err());
    assert_eq!(store.get(&id).await.unwrap(), b"pending");
    backing.failed.store(false, Ordering::SeqCst);
    backing.flush_failed.store(true, Ordering::SeqCst);
    assert_eq!(store.retry().await.unwrap_err().code, ErrorCode::Eio);
    assert_eq!(store.status().pending_blocks, 1);
    backing.flush_failed.store(false, Ordering::SeqCst);
    store.retry().await.unwrap();
    assert_eq!(store.status().pending_blocks, 0);
    assert!(store.status().last_error.is_none());
    assert_eq!(backing.stored.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn remote_put_waits_for_the_barrier_and_workers_share_one_bandwidth_limit() {
    let backing = Backing::new();
    let store = open(
        &backing,
        WritebackOptions {
            durability: Durability::Remote,
            bytes_per_second: Some(4),
            ..options()
        },
    )
    .await;
    let start = Instant::now();
    let (a, b) = tokio::join!(store.put(b"1234"), store.put(b"5678"));
    a.unwrap();
    b.unwrap();
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert!(backing.has(b"1234") && backing.has(b"5678"));
    backing.mismatched.store(true, Ordering::SeqCst);
    assert_eq!(
        store.put(b"reject").await.unwrap_err().code,
        ErrorCode::Estale
    );
    assert_eq!(store.status().pending_blocks, 1);
}

#[tokio::test]
async fn refuses_random_ids_wrong_authority_and_unjournaled_publication() {
    let sqlite = SqliteBlockStore::in_memory().unwrap();
    let error = WritebackStore::open(sqlite, authority(), SCOPE, options())
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, ErrorCode::Enotsup);
    let backing = Backing::new();
    let wrong = ConcurrentBackingId::from_bytes([1; 16]).unwrap();
    assert_eq!(
        WritebackStore::open(backing.clone(), wrong, SCOPE, options())
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::Estale
    );
    let store = open(&backing, options()).await;
    let fs = ChunkedFs::open(
        SqliteMetadataStore::in_memory().unwrap(),
        store,
        chunked("wrong-mode").with_writeback(false),
    )
    .await;
    assert_eq!(fs.err().unwrap().code, ErrorCode::Einval);
    let dir = tempfile::tempdir().unwrap();
    let store = open(&backing, local(dir.path())).await;
    let fs = ChunkedFs::open(
        mount_rs_memory::MemoryMetadataStore::new(),
        store,
        chunked("volatile-metadata"),
    )
    .await;
    assert_eq!(fs.err().unwrap().code, ErrorCode::Enotsup);
}

#[tokio::test]
async fn background_publication_waits_for_payload_and_retires_journal() {
    let dir = tempfile::tempdir().unwrap();
    let metadata = SqliteMetadataStore::open(dir.path().join("metadata")).unwrap();
    let backing = Backing::new();
    backing.pause();
    let store = open(
        &backing,
        WritebackOptions {
            publication_interval: Some(Duration::from_millis(20)),
            ..local(dir.path())
        },
    )
    .await;
    let fs = ChunkedFs::open(metadata.clone(), store.clone(), chunked("writer"))
        .await
        .unwrap();
    let base = metadata.load().await.unwrap().revision;
    fs.write_file("/queued", b"value").await.unwrap();
    wait_for(|| backing.started.load(Ordering::SeqCst) > 0).await;
    assert!(store.status().pending_namespace);
    assert_eq!(metadata.load().await.unwrap().revision, base);
    backing.resume();
    wait_for(|| !store.status().pending_namespace).await;
    assert_eq!(metadata.load().await.unwrap().revision, base + 1);
    assert!(backing.has(b"value"));
    assert_eq!(fs.read_file("/queued").await.unwrap(), b"value");
    fs.shutdown().await.unwrap();
}

#[tokio::test]
async fn recovery_never_overwrites_a_changed_namespace_and_reconciles_an_existing_commit() {
    let dir = tempfile::tempdir().unwrap();
    let metadata = SqliteMetadataStore::open(dir.path().join("metadata")).unwrap();
    let backing = Backing::new();
    let store = open(&backing, local(dir.path())).await;
    let fs = ChunkedFs::open(metadata.clone(), store.clone(), chunked("seed"))
        .await
        .unwrap();
    fs.shutdown().await.unwrap();
    let base = metadata.load().await.unwrap();
    let mut pending = base.namespace.unwrap();
    pending.umask = 0o027;
    store.stage(base.revision, &pending).await.unwrap();
    let mut lease = metadata.acquire_writer("recovery", DEADLINE).await.unwrap();
    let mut other = pending.clone();
    other.umask = 0o077;
    let revision = metadata
        .publish(base.revision, &lease, other)
        .await
        .unwrap();
    assert_eq!(
        store
            .recover(&metadata, &mut lease, DEADLINE)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eagain
    );
    assert!(store.status().pending_namespace);
    assert_eq!(
        metadata.load().await.unwrap().namespace.unwrap().umask,
        0o077
    );
    let committed = metadata.publish(revision, &lease, pending).await.unwrap();
    store
        .recover(&metadata, &mut lease, DEADLINE)
        .await
        .unwrap();
    assert!(!store.status().pending_namespace);
    assert_eq!(metadata.load().await.unwrap().revision, committed);
    metadata.release_writer(&lease).await.unwrap();
}

#[tokio::test]
async fn process_exit_before_upload_recovers_latest_acknowledged_namespace() {
    const CHILD: &str = "MOUNT_RS_TEST_WRITEBACK_CRASH_DIRECTORY";
    if let Some(path) = std::env::var_os(CHILD) {
        let dir = Path::new(&path);
        let metadata = SqliteMetadataStore::open(dir.join("metadata")).unwrap();
        let backing = Backing::new();
        backing.pause();
        let store = open(&backing, local(dir)).await;
        let fs = ChunkedFs::open(
            metadata,
            store.clone(),
            chunked("writer").with_lease_ttl(Duration::from_millis(300)),
        )
        .await
        .unwrap();
        timeout(DEADLINE, async {
            fs.write_file("/pending", b"first").await.unwrap();
            fs.write_file("/pending", b"final").await.unwrap();
        })
        .await
        .unwrap();
        assert!(store.status().pending_namespace);
        assert_eq!(store.status().pending_blocks, 2);
        assert!(backing.stored.lock().unwrap().is_empty());
        std::process::exit(23);
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "process_exit_before_upload_recovers_latest_acknowledged_namespace",
        ])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(23));
    let metadata = SqliteMetadataStore::open(dir.path().join("metadata")).unwrap();
    let backing = Backing::new();
    let store = open(&backing, local(dir.path())).await;
    assert_eq!(store.status().recovered_blocks, 2);
    let fs = timeout(DEADLINE, async {
        loop {
            match ChunkedFs::open(metadata.clone(), store.clone(), chunked("restart")).await {
                Ok(fs) => break fs,
                Err(error) if error.code == ErrorCode::Eagain => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(error) => panic!("restart: {error}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(fs.read_file("/pending").await.unwrap(), b"final");
    assert!(backing.has(b"final"));
    assert_eq!(store.status().pending_blocks, 0);
    assert!(!store.status().pending_namespace);
    fs.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_barrier_covers_the_captured_prefix_while_later_writes_continue() {
    let backing = Backing::new();
    backing.pause();
    let store = open(
        &backing,
        WritebackOptions {
            upload_concurrency: 1,
            ..options()
        },
    )
    .await;
    store.put(b"first").await.unwrap();
    let mut barrier = store.flush();
    {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(barrier.as_mut().poll(&mut context).is_pending());
    }
    store.put(b"second").await.unwrap();
    backing.gate.add_permits(1);
    timeout(DEADLINE, barrier).await.unwrap().unwrap();
    assert!(backing.has(b"first"));
    assert!(!backing.has(b"second"));
    assert_eq!(store.status().pending_blocks, 1);
    backing.resume();
    store.flush().await.unwrap();
}

#[tokio::test]
async fn an_expired_owner_cannot_publish_or_retire_a_metadata_only_change() {
    let dir = tempfile::tempdir().unwrap();
    let metadata = SqliteMetadataStore::open(dir.path().join("metadata")).unwrap();
    let backing = Backing::new();
    let store = open(&backing, local(dir.path())).await;
    let fs = ChunkedFs::open(metadata.clone(), store.clone(), chunked("seed"))
        .await
        .unwrap();
    fs.shutdown().await.unwrap();

    let base = metadata.load().await.unwrap();
    let mut pending = base.namespace.unwrap();
    pending.umask = 0o077;
    store.stage(base.revision, &pending).await.unwrap();
    assert_eq!(store.status().pending_blocks, 0);
    assert!(store.status().pending_namespace);

    let mut stale = metadata.acquire_writer("stale", DEADLINE).await.unwrap();
    metadata.release_writer(&stale).await.unwrap();
    let mut live = metadata.acquire_writer("fresh", DEADLINE).await.unwrap();
    assert_eq!(
        store
            .recover(&metadata, &mut stale, DEADLINE)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    assert!(store.status().pending_namespace);
    assert_eq!(metadata.load().await.unwrap().revision, base.revision);
    store.recover(&metadata, &mut live, DEADLINE).await.unwrap();
    assert!(!store.status().pending_namespace);
    assert_eq!(
        metadata.load().await.unwrap().namespace.unwrap().umask,
        0o077
    );
    metadata.release_writer(&live).await.unwrap();
}

#[tokio::test]
async fn recovery_verifies_authoritative_payload_even_after_local_upload_receipt() {
    use mount_rs_core::storage::NodeData;
    let dir = tempfile::tempdir().unwrap();
    let metadata = SqliteMetadataStore::open(dir.path().join("metadata")).unwrap();
    let backing = Backing::new();
    let store = open(&backing, local(dir.path())).await;
    let fs = ChunkedFs::open(metadata.clone(), store.clone(), chunked("seed"))
        .await
        .unwrap();
    fs.write_file("/file", b"old").await.unwrap();
    fs.shutdown().await.unwrap();

    let base = metadata.load().await.unwrap();
    let mut candidate = base.namespace.unwrap();
    let inode = candidate
        .nodes
        .iter()
        .find_map(|(ino, node)| matches!(node.data, NodeData::File(_)).then_some(*ino))
        .unwrap();
    let NodeData::File(layout) = &mut candidate.nodes.get_mut(&inode).unwrap().data else {
        unreachable!()
    };
    let id = content_id(b"new");
    layout.extents[0].block = id.clone();
    store.stage(base.revision, &candidate).await.unwrap();
    let mut lease = metadata.acquire_writer("recover", DEADLINE).await.unwrap();
    assert_eq!(
        store
            .recover(&metadata, &mut lease, DEADLINE)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Enoent
    );
    backing
        .stored
        .lock()
        .unwrap()
        .insert(id.clone(), b"bad".to_vec());
    assert_eq!(
        store
            .recover(&metadata, &mut lease, DEADLINE)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    assert!(store.status().pending_namespace);
    assert_eq!(metadata.load().await.unwrap().revision, base.revision);
    backing.stored.lock().unwrap().insert(id, b"new".to_vec());
    store
        .recover(&metadata, &mut lease, DEADLINE)
        .await
        .unwrap();
    assert!(!store.status().pending_namespace);
    metadata.release_writer(&lease).await.unwrap();
    let opened = ChunkedFs::open(metadata, store, chunked("reader"))
        .await
        .unwrap();
    assert_eq!(opened.read_file("/file").await.unwrap(), b"new");
    opened.shutdown().await.unwrap();
}

#[test]
fn queue_outliving_its_runtime_fails_closed_instead_of_hanging() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let backing = Backing::new();
    backing.pause();
    let first = runtime();
    let (store, id) = first.block_on(async {
        let store = open(&backing, options()).await;
        let id = store.put(b"pending").await.unwrap();
        (store, id)
    });
    drop(first);
    runtime().block_on(async {
        assert!(store.status().last_error.is_some());
        assert_eq!(store.get(&id).await.unwrap(), b"pending");
        assert_eq!(store.put(b"other").await.unwrap_err().code, ErrorCode::Eio);
        assert_eq!(
            timeout(DEADLINE, store.retry())
                .await
                .unwrap()
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
    });
}

#[tokio::test]
async fn authority_change_during_upload_preserves_local_payload_for_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let backing = Backing::new();
    backing.changed_during_upload.store(true, Ordering::SeqCst);
    let store = open(&backing, local(dir.path())).await;
    store.put(b"recover").await.unwrap();
    assert_eq!(store.flush().await.unwrap_err().code, ErrorCode::Estale);
    assert_eq!(store.status().pending_blocks, 1);
    drop(store);
    backing.stored.lock().unwrap().clear();
    backing.changed_during_upload.store(false, Ordering::SeqCst);
    let recovered = open(&backing, local(dir.path())).await;
    assert_eq!(recovered.status().recovered_blocks, 1);
    recovered.flush().await.unwrap();
    assert!(backing.has(b"recover"));
}

#[tokio::test]
async fn sync_publishes_access_times_coalesced_after_the_last_staged_edit() {
    let dir = tempfile::tempdir().unwrap();
    let metadata = SqliteMetadataStore::open(dir.path().join("metadata")).unwrap();
    let backing = Backing::new();
    let store = open(&backing, local(dir.path())).await;
    let fs = ChunkedFs::open(
        metadata.clone(),
        store.clone(),
        chunked("strict").with_atime_policy(AtimePolicy::Strict),
    )
    .await
    .unwrap();
    fs.write_file("/strict", b"value").await.unwrap();
    fs.utimes("/strict", 1, 2).await.unwrap();
    let handle = fs.open("/strict", "r", 0).await.unwrap();
    let mut bytes = [0; 5];
    assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), 5);
    fs.syncfs().await.unwrap();
    let stats = fs.stat("/strict").await.unwrap();
    assert!(stats.atime_ms > 1);
    let published = metadata.load().await.unwrap().namespace.unwrap();
    assert_eq!(
        published.nodes.get(&stats.ino).unwrap().stats.atime_ms,
        stats.atime_ms
    );
    assert!(!store.status().pending_namespace);
    handle.close().await.unwrap();
    fs.shutdown().await.unwrap();
}
