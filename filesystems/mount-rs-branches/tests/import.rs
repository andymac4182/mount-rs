//! Copy imports cross a real SQLite block authority. The target rewrites
//! every ID so accidental reuse of an ID from either source fails on read.
#![cfg(unix)]

use async_trait::async_trait;
use mount_rs_branches::{LandMode, MergeOptions, Repository};
use mount_rs_chunked::{AtimePolicy, ChunkedFs, ChunkedOptions};
use mount_rs_core::driver::FsDriver;
use mount_rs_core::storage::{BlockId, BlockStore, ConcurrentBackingId, Namespace, NodeData};
use mount_rs_core::versioning::{BlockStoreId, VersionId};
use mount_rs_core::{ErrorCode, FsError, Result};
use mount_rs_memory::{ManualClock, MemoryBlockStore, MemoryMetadataStore};
use mount_rs_sqlite::SqliteBlockStore;
use mount_rs_versioned::{VersionedCoordinator, VersionedOptions};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Default)]
struct Probe {
    puts: AtomicU64,
    clock: ManualClock,
    tick_ms: AtomicU64,
    fail_flush: AtomicBool,
    stale_backing: AtomicBool,
    pause_flush: AtomicBool,
    entered: Notify,
    resume: Notify,
}

#[derive(Clone)]
struct Destination(SqliteBlockStore, Arc<Probe>);

fn local(id: &BlockId) -> Result<BlockId> {
    id.0.strip_prefix("destination:")
        .map(|s| BlockId(s.to_owned()))
        .ok_or_else(|| FsError::new(ErrorCode::Exdev))
}

#[async_trait]
impl BlockStore for Destination {
    fn durable(&self) -> bool {
        self.0.durable()
    }

    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        self.0.prepare_concurrent_backing().await
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        self.0.verify_concurrent_backing(expected).await
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.1.puts.fetch_add(1, SeqCst);
        assert!(self.1.clock.advance_ms(self.1.tick_ms.load(SeqCst)));
        let id = self.0.put(bytes).await?;
        Ok(BlockId(format!("destination:{}", id.0)))
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.0.get(&local(id)?).await
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        if self.1.stale_backing.load(SeqCst) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        self.get(id).await
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        self.0.delete(&local(id)?).await
    }

    async fn flush(&self) -> Result<()> {
        if self.1.pause_flush.swap(false, SeqCst) {
            self.1.entered.notify_one();
            self.1.resume.notified().await;
        }
        if self.1.fail_flush.load(SeqCst) {
            return Err(FsError::new(ErrorCode::Eio));
        }
        self.0.flush().await
    }
}

fn options(owner: &str) -> ChunkedOptions {
    ChunkedOptions::fixed(owner, 4)
        .unwrap()
        .with_atime_policy(AtimePolicy::NoAtime)
}

async fn destination(dir: &Path) -> (Repository<Destination>, Arc<Probe>) {
    let probe = Arc::new(Probe::default());
    let store = Destination(
        SqliteBlockStore::open(dir.join("payload")).unwrap(),
        probe.clone(),
    );
    let target = Repository::init_with(dir.join("target"), store, options("init"))
        .await
        .unwrap();
    (target, probe)
}

type Legacy = VersionedCoordinator<MemoryMetadataStore, MemoryBlockStore>;
const PAYLOAD: &[u8] = b"abcdabcdwxyzabcd";

async fn legacy(clock: &ManualClock) -> (Legacy, VersionId, Namespace) {
    let metadata = MemoryMetadataStore::with_clock(Arc::new(clock.clone()));
    let blocks = MemoryBlockStore::new();
    let fs = ChunkedFs::open(metadata.clone(), blocks.clone(), options("legacy"))
        .await
        .unwrap();
    fs.write_file("/file", PAYLOAD).await.unwrap();
    fs.link("/file", "/alias").await.unwrap();
    fs.shutdown().await.unwrap();
    let source = VersionedCoordinator::new(
        metadata,
        blocks,
        VersionedOptions::new("owner", BlockStoreId::new("legacy").unwrap())
            .with_view_ttl(Duration::from_millis(10)),
    )
    .unwrap();
    let retained = source.snapshot().await.unwrap();
    // Move the head off the retained version so a leaked pin blocks deletion.
    source.snapshot().await.unwrap();
    (source, retained.id, retained.namespace)
}

#[tokio::test]
async fn import_renews_pins_moves_distinct_blocks_once_and_preserves_links() {
    let dir = tempfile::tempdir().unwrap();
    let (target, probe) = destination(dir.path()).await;
    let (source, version, _) = legacy(&probe.clock).await;
    // Each put is shorter than the 10 ms lease, but both together exceed it.
    probe.tick_ms.store(6, SeqCst);
    let head = target
        .import_version(&source, &version, "imported")
        .await
        .unwrap();
    assert_eq!(probe.puts.load(SeqCst), 2);
    assert!(!head.snapshot);
    source.delete(&version).await.unwrap();
    drop(source);
    let view = target.view("imported").await.unwrap();
    assert_eq!(view.read_file("/alias").await.unwrap(), PAYLOAD);
    assert_eq!(
        view.stat("/alias").await.unwrap().ino,
        view.stat("/file").await.unwrap().ino
    );
}

#[tokio::test]
async fn pin_expiry_and_flush_failure_do_not_activate_the_destination() {
    let dir = tempfile::tempdir().unwrap();
    let (target, probe) = destination(dir.path()).await;
    let (source, version, _) = legacy(&probe.clock).await;
    probe.tick_ms.store(11, SeqCst);
    assert_eq!(
        target
            .import_version(&source, &version, "new")
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    assert_eq!(
        target.head("new").await.unwrap_err().code,
        ErrorCode::Enoent
    );
    probe.tick_ms.store(0, SeqCst);
    probe.fail_flush.store(true, SeqCst);
    assert_eq!(
        target
            .import_version(&source, &version, "new")
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eio
    );
    assert_eq!(
        target.head("new").await.unwrap_err().code,
        ErrorCode::Enoent
    );
    source.delete(&version).await.unwrap();
}

#[tokio::test]
async fn rejects_truncated_repeated_block_and_rolls_back_allocator_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let (target, probe) = destination(dir.path()).await;
    let (source, retained, namespace) = legacy(&probe.clock).await;
    let mut truncated = namespace.clone();
    let file = truncated
        .nodes
        .iter()
        .find_map(|(id, node)| matches!(node.data, NodeData::File(_)).then_some(*id))
        .unwrap();
    let NodeData::File(layout) = &mut truncated.nodes.get_mut(&file).unwrap().data else {
        unreachable!()
    };
    assert_eq!(layout.extents[0].block, layout.extents[1].block);
    layout.extents[1].block_offset = 1;
    let mut oversized = namespace.clone();
    oversized.next_inode = u64::MAX;
    let mut exhausted = namespace;
    exhausted.next_inode = i64::MAX as u64;
    for (ns, expected) in [
        (truncated, ErrorCode::Eio),
        (oversized, ErrorCode::Eoverflow),
        (exhausted, ErrorCode::Eoverflow),
    ] {
        let head = source.head().await.unwrap().unwrap();
        let version = source
            .publish_namespace(head.revision, Some(head.version), ns)
            .await
            .unwrap();
        assert_eq!(
            target
                .import_version(&source, &version.id, "copy")
                .await
                .unwrap_err()
                .code,
            expected
        );
        assert_eq!(
            target.head("copy").await.unwrap_err().code,
            ErrorCode::Enoent
        );
    }
    target
        .import_version(&source, &retained, "copy")
        .await
        .unwrap();
    assert_eq!(target.list().await.unwrap().len(), 2);
}

#[tokio::test]
async fn copied_branches_allocate_above_imported_inodes_and_have_independent_history() {
    let dir = tempfile::tempdir().unwrap();
    let (target, probe) = destination(dir.path()).await;
    let source = Repository::init(dir.path().join("source"), options("init"))
        .await
        .unwrap();
    source.fork("main", "first").await.unwrap();
    source.fork("main", "later").await.unwrap();
    let fs = source.checkout("later", options("source")).await.unwrap();
    fs.write_file("/large", PAYLOAD).await.unwrap();
    let imported_ino = fs.stat("/large").await.unwrap().ino;
    fs.shutdown().await.unwrap();
    drop(fs);
    let revision = source.snapshot("later", "saved").await.unwrap().revision;
    let copy = target
        .fork_copy(&source, &format!("@{revision}"), "copy")
        .await
        .unwrap();
    // Four extents refer to two different blocks. Private SQLite stores
    // share content IDs, so only "abcd" and "wxyz" need transferring.
    assert_eq!(probe.puts.load(SeqCst), 2);
    source.delete("later").await.unwrap();
    source.delete("saved").await.unwrap();
    assert!(source.gc().await.unwrap().local_blocks_removed.unwrap() > 0);

    let root = target.head("copy").await.unwrap();
    assert_eq!(root.id, copy.revision);
    assert!(root.parents.is_empty() && root.origin.is_none());
    let policy = MergeOptions::default();
    assert_eq!(
        target
            .land("main", "copy", LandMode::Merge, &policy)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Exdev
    );
    assert_eq!(
        target.diff("main", "copy").await.unwrap_err().code,
        ErrorCode::Exdev
    );
    assert_eq!(
        target.restore("main", "copy").await.unwrap_err().code,
        ErrorCode::Exdev
    );

    let fs = target
        .checkout("copy", options("new-writer"))
        .await
        .unwrap();
    assert_eq!(fs.read_file("/large").await.unwrap(), PAYLOAD);
    fs.write_file("/next", b"fresh").await.unwrap();
    assert!(fs.stat("/next").await.unwrap().ino > imported_ino);
    fs.shutdown().await.unwrap();
    drop(fs);
    target.fork("copy", "worker").await.unwrap();
    let fs = target.checkout("worker", options("worker")).await.unwrap();
    fs.write_file("/change", b"child").await.unwrap();
    fs.shutdown().await.unwrap();
    let landed = target
        .land("copy", "worker", LandMode::Merge, &policy)
        .await
        .unwrap();
    assert!(landed.revision.is_some());
    assert_eq!(
        target
            .view("copy")
            .await
            .unwrap()
            .read_file("/change")
            .await
            .unwrap(),
        b"child"
    );
}

#[tokio::test]
async fn a_failed_source_recheck_cannot_fall_back_to_a_cached_value() {
    let dir = tempfile::tempdir().unwrap();
    let (source, probe) = destination(dir.path()).await;
    let target = Repository::init(dir.path().join("other"), options("init"))
        .await
        .unwrap();
    let fs = source.checkout("main", options("src")).await.unwrap();
    fs.write_file("/file", PAYLOAD).await.unwrap();
    fs.shutdown().await.unwrap();
    drop(fs);

    probe.stale_backing.store(true, SeqCst);
    let view = source.view("main").await.unwrap();
    assert_eq!(view.read_file("/file").await.unwrap(), PAYLOAD);
    let result = target.fork_copy(&source, "main", "stale").await;
    assert_eq!(result.unwrap_err().code, ErrorCode::Estale);
    assert_eq!(
        target.head("stale").await.unwrap_err().code,
        ErrorCode::Enoent
    );
}

#[tokio::test]
async fn copy_excludes_both_collectors_and_loses_a_name_race_safely() {
    let dir = tempfile::tempdir().unwrap();
    let (target, probe) = destination(dir.path()).await;
    let source = Repository::init(dir.path().join("source"), options("init"))
        .await
        .unwrap();
    let fs = source.checkout("main", options("src")).await.unwrap();
    fs.write_file("/file", PAYLOAD).await.unwrap();
    fs.shutdown().await.unwrap();
    drop(fs);
    probe.pause_flush.store(true, SeqCst);
    let copying = target.fork_copy(&source, "main", "raced");
    tokio::pin!(copying);
    tokio::select! {
        () = probe.entered.notified() => {}
        result = &mut copying => panic!("copy returned before flush: {result:?}"),
    }
    assert_eq!(source.gc().await.unwrap_err().code, ErrorCode::Ebusy);
    assert_eq!(target.gc().await.unwrap_err().code, ErrorCode::Ebusy);
    assert_eq!(
        target.head("raced").await.unwrap_err().code,
        ErrorCode::Enoent
    );
    let winner = target.fork("main", "raced").await.unwrap();
    probe.resume.notify_one();
    assert_eq!(copying.await.unwrap_err().code, ErrorCode::Eexist);
    assert_eq!(target.named_head("raced").await.unwrap(), winner);
    assert_eq!(target.gc().await.unwrap().revisions_removed, 0);
    source.gc().await.unwrap();
}
