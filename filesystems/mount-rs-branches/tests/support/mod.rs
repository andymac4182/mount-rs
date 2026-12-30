//! Real file-backed SQLite with a probe at the immutable block API boundary.
//! Both the acceptance suite and scaling example use the same workload.
use async_trait::async_trait;
use mount_rs_branches::{LandMode, MergeOptions, Repository};
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_core::Result;
use mount_rs_core::driver::FsDriver;
use mount_rs_core::storage::{BlockId, BlockStore, ConcurrentBackingId};
use mount_rs_sqlite::SqliteBlockStore;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

pub const CHUNK: usize = 64 * 1024;

pub fn options(owner: &str) -> ChunkedOptions {
    ChunkedOptions::fixed(owner, CHUNK)
        .unwrap()
        .with_writeback(true)
        .with_atime_policy(AtimePolicy::NoAtime)
        .with_lease_ttl(Duration::from_secs(600))
}

#[derive(Default)]
struct Counters {
    reads: AtomicU64,
    read_bytes: AtomicU64,
    puts: AtomicU64,
    put_bytes: AtomicU64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    pub reads: u64,
    pub read_bytes: u64,
    pub puts: u64,
    pub put_bytes: u64,
}

#[derive(Clone)]
pub struct Counted {
    inner: SqliteBlockStore,
    counters: Arc<Counters>,
}

impl Counted {
    pub fn open(path: &Path) -> Self {
        Self {
            inner: SqliteBlockStore::open(path).unwrap(),
            counters: Arc::default(),
        }
    }

    /// Only take measurements after all submitted operations have completed.
    pub fn take(&self) -> Traffic {
        Traffic {
            reads: self.counters.reads.swap(0, Relaxed),
            read_bytes: self.counters.read_bytes.swap(0, Relaxed),
            puts: self.counters.puts.swap(0, Relaxed),
            put_bytes: self.counters.put_bytes.swap(0, Relaxed),
        }
    }
}

// Keep shared_writer and try_share_blocks disabled so all payload traffic
// flows through put/get/read_into. Default read_batch calls read_into.
#[async_trait]
impl BlockStore for Counted {
    fn durable(&self) -> bool {
        self.inner.durable()
    }

    fn put_includes_flush_barrier(&self) -> bool {
        self.inner.put_includes_flush_barrier()
    }

    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        self.inner.prepare_concurrent_backing().await
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        self.inner.verify_concurrent_backing(expected).await
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.get(id).await
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.counters.puts.fetch_add(1, Relaxed);
        self.counters
            .put_bytes
            .fetch_add(bytes.len() as u64, Relaxed);
        self.inner.put(bytes).await
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.counters.reads.fetch_add(1, Relaxed);
        let bytes = self.inner.get(id).await?;
        self.counters
            .read_bytes
            .fetch_add(bytes.len() as u64, Relaxed);
        Ok(bytes)
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buf: &mut [u8]) -> Result<()> {
        self.counters.reads.fetch_add(1, Relaxed);
        self.inner.read_into(id, offset, buf).await?;
        self.counters
            .read_bytes
            .fetch_add(buf.len() as u64, Relaxed);
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        self.inner.flush().await
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        self.inner.delete(id).await
    }
}

pub async fn fixture(dir: &Path) -> (Repository<Counted>, Counted) {
    let blocks = Counted::open(&dir.join("payload.sqlite"));
    let repo =
        Repository::<Counted>::init_with(dir.join("repository"), blocks.clone(), options("init"))
            .await
            .unwrap();
    (repo, blocks)
}

pub async fn write<B: BlockStore + Clone + 'static>(
    repo: &Repository<B>,
    branch: &str,
    path: &str,
    bytes: &[u8],
) {
    let fs = repo.checkout(branch, options(branch)).await.unwrap();
    fs.write_file(path, bytes).await.unwrap();
    fs.syncfs().await.unwrap();
    fs.shutdown().await.unwrap();
}

/// All branches start at the same revision. Each creates a different path,
/// exercising independent inode allocation and concurrent target updates.
/// Latency includes scheduling and queueing from a common submission time.
pub async fn landing_wave(
    repo: &Repository<Counted>,
    blocks: &Counted,
    agents: usize,
) -> (Vec<Duration>, Traffic) {
    let mut tasks = tokio::task::JoinSet::new();
    let (submit, start) = tokio::sync::watch::channel(None::<Instant>);
    for i in 0..agents {
        let name = format!("agent-{i}");
        repo.fork("main", &name).await.unwrap();
        write(repo, &name, &format!("/{name}"), name.as_bytes()).await;
        let repo = repo.clone();
        let mut start = start.clone();
        tasks.spawn(async move {
            let since = (*start.wait_for(Option::is_some).await.unwrap()).unwrap();
            let result = repo
                .land("main", &name, LandMode::Merge, &MergeOptions::default())
                .await
                .unwrap();
            let elapsed = since.elapsed();
            assert!(
                result.conflicts.is_empty(),
                "{name}: {:?}",
                result.conflicts
            );
            (result.revision.unwrap().id, elapsed)
        });
    }
    blocks.take();
    submit.send(Some(Instant::now())).unwrap();
    let mut revisions = std::collections::BTreeSet::new();
    let mut elapsed = Vec::with_capacity(agents);
    while let Some(task) = tasks.join_next().await {
        let (id, time) = task.unwrap();
        assert!(revisions.insert(id), "duplicate publication {id}");
        elapsed.push(time);
    }
    assert_eq!(elapsed.len(), agents);
    let io = blocks.take();
    assert_eq!(io, Traffic::default(), "payload I/O during landing wave");
    let view = repo.view("main").await.unwrap();
    for i in 0..agents {
        let path = format!("/agent-{i}");
        assert_eq!(view.read_file(&path).await.unwrap(), &path.as_bytes()[1..]);
    }
    assert!(blocks.take().reads > 0, "readback must exercise the probe");
    (elapsed, io)
}
