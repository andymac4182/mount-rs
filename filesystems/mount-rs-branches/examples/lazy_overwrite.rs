//! Single-file overwrite scaling. See docs/benchmarks/lazy-overwrite.md.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "the shared probe also supplies concurrent landing fixtures"
)]
#[path = "../tests/support/mod.rs"]
mod support;

#[cfg(not(unix))]
fn main() {
    eprintln!("This workload needs Unix file-backed SQLite authorities.");
    std::process::exit(2);
}

#[cfg(unix)]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    workload::run().await;
}

#[cfg(unix)]
mod workload {
    use super::support::{CHUNK, Counted, Traffic, fixture, options};
    use mount_rs_branches::{
        Repository, Revision,
        pages::{PageIo, changed_inodes},
    };
    use mount_rs_chunked::ChunkedFs;
    use mount_rs_core::FsDriver;
    use mount_rs_core::versioning::BlockStoreId;
    use mount_rs_memory::{MemoryBlockStore, MemoryMetadataStore};
    use mount_rs_versioned::{VersionedCoordinator, VersionedOptions};
    use rusqlite::{Connection, OpenFlags};
    use std::time::{Duration, Instant};

    const PATCH: [u8; 4096] = [0xa5; 4096];
    const OFFSET: usize = CHUNK / 2;
    static ORIGINAL: [u8; CHUNK] = [0x5a; CHUNK];

    async fn seed(repo: &Repository<Counted>, files: usize) {
        // Distinct regular files, not hard links. The in-memory source gives
        // identical bytes the same immutable ID. Import copies it once.
        let metadata = MemoryMetadataStore::new();
        let data = MemoryBlockStore::new();
        let fs = ChunkedFs::open(metadata.clone(), data.clone(), options("seed"))
            .await
            .unwrap();
        for i in 0..files {
            fs.write_file(&format!("/file-{i}"), &ORIGINAL)
                .await
                .unwrap();
        }
        fs.syncfs().await.unwrap();
        fs.shutdown().await.unwrap();
        drop(fs);
        let versions = VersionedCoordinator::new(
            metadata,
            data,
            VersionedOptions::new("seed", BlockStoreId::new("memory").unwrap()),
        )
        .unwrap();
        let version = versions.snapshot().await.unwrap();
        repo.import_version(&versions, &version.id, "base")
            .await
            .unwrap();
    }

    #[derive(Default)]
    struct Samples {
        durations: Vec<Duration>,
        io: Traffic,
        pages_added: u64,
        lazy_reads_max: Option<u64>,
    }

    impl Samples {
        fn record(&mut self, elapsed: Duration, io: Traffic, added: u64, lazy: Option<PageIo>) {
            if let Some(pages) = lazy {
                assert!(io.reads > 0 && io.read_bytes <= CHUNK as u64, "{io:?}");
                assert_eq!((io.puts, io.put_bytes), (1, CHUNK as u64));
                assert_eq!(pages.changed_inodes, 1);
                assert_eq!(pages.inserted, added);
                // These fixtures need a single extent and at most three
                // levels of inode index. Guard against a full table walk.
                assert!(pages.reads <= 32 && pages.inserted <= 8, "{pages:?}");
                self.lazy_reads_max = Some(self.lazy_reads_max.unwrap_or(0).max(pages.reads));
            }
            self.pages_added += added;
            self.durations.push(elapsed);
            self.io.reads += io.reads;
            self.io.read_bytes += io.read_bytes;
            self.io.puts += io.puts;
            self.io.put_bytes += io.put_bytes;
        }

        fn report(mut self, label: &str, files: usize) {
            self.durations.sort_unstable();
            let n = self.durations.len();
            if n == 0 {
                return;
            }
            let percentile = |pct: usize| self.durations[(n * pct).div_ceil(100) - 1].as_micros();
            let rate = n as f64 / self.durations.iter().sum::<Duration>().as_secs_f64();
            let pages = self.pages_added as f64 / n as f64;
            let reads = self
                .lazy_reads_max
                .map(|v| v.to_string())
                .unwrap_or_default();
            println!(
                "{files},{label},{n},{},{},{rate:.2},{},{},{},{},{pages:.2},{reads}",
                percentile(50),
                percentile(99),
                self.io.reads,
                self.io.read_bytes,
                self.io.puts,
                self.io.put_bytes
            );
        }
    }

    // A separate read-only connection lets the full checkout and the lazy
    // writer report the same count of newly stored immutable metadata pages.
    fn page_count(db: &Connection) -> u64 {
        db.query_row("SELECT count(*) FROM branch_pages", [], |row| row.get(0))
            .unwrap()
    }

    async fn verify(
        repo: &Repository<Counted>,
        db: &Connection,
        name: &str,
        path: &str,
        base: &Revision,
    ) {
        let view = repo.view(name).await.unwrap();
        assert_eq!(view.revision().parents, [base.id]);
        let ino = view.stat(path).await.unwrap().ino;
        assert_eq!(
            changed_inodes(db, &base.root, &view.revision().root).unwrap(),
            [ino]
        );
        let mut expected = ORIGINAL.to_vec();
        expected[OFFSET..OFFSET + PATCH.len()].copy_from_slice(&PATCH);
        assert!(view.read_file(path).await.unwrap() == expected);
        if path != "/file-0" {
            assert!(view.read_file("/file-0").await.unwrap() == ORIGINAL);
        }
    }

    async fn checkout_edit(repo: &Repository<Counted>, name: &str, path: &str) {
        let fs = repo.checkout(name, options("checkout")).await.unwrap();
        let h = fs.open(path, "r+", 0).await.unwrap();
        assert_eq!(
            h.write(&PATCH, Some(OFFSET as u64)).await.unwrap(),
            PATCH.len()
        );
        h.close().await.unwrap();
        fs.syncfs().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    async fn measure(files: usize, trials: usize, checkout_trials: usize) {
        let dir = tempfile::tempdir().unwrap();
        let (warm, blocks) = fixture(dir.path()).await;
        seed(&warm, files).await;
        let base = warm.view("base").await.unwrap().revision().clone();
        let seeded = blocks.take();
        assert_eq!((seeded.puts, seeded.put_bytes), (1, CHUNK as u64));
        let catalog = dir.path().join("repository");
        let db = Connection::open_with_flags(
            catalog.join("revisions.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let path = format!("/file-{}", files - 1);
        let mut combined = Samples::default();
        let mut full = Samples::default();
        let mut fork = Samples::default();
        let mut overwrite = Samples::default();
        let mut count = page_count(&db);
        for i in 0..trials {
            // Rotate the order of the matched fresh-catalog paths.
            for eager in [i % 2 == 0, i % 2 != 0] {
                if eager && i >= checkout_trials {
                    continue;
                }
                let name = format!("fresh-{i}-{eager}");
                let fresh = Repository::open_with(&catalog, blocks.clone())
                    .await
                    .unwrap();
                blocks.take();
                let start = Instant::now();
                let head = fresh.fork("base", &name).await.unwrap();
                let lazy = if eager {
                    checkout_edit(&fresh, &name, &path).await;
                    None
                } else {
                    Some(
                        fresh
                            .overwrite(&name, &path, OFFSET as u64, &PATCH, Some(head.revision))
                            .await
                            .unwrap()
                            .pages,
                    )
                };
                let elapsed = start.elapsed();
                let io = blocks.take();
                assert_eq!(head.revision, base.id);
                let next = page_count(&db);
                let samples = if eager { &mut full } else { &mut combined };
                samples.record(elapsed, io, next - count, lazy);
                count = next;
                verify(&fresh, &db, &name, &path, &base).await;
            }

            // Independent measurements on a reused catalog connection.
            let name = format!("split-{i}");
            blocks.take();
            let start = Instant::now();
            let head = warm.fork("base", &name).await.unwrap();
            let elapsed = start.elapsed();
            let io = blocks.take();
            assert_eq!(head.revision, base.id);
            assert_eq!(io, Traffic::default());
            let after_fork = page_count(&db);
            assert_eq!(after_fork, count);
            fork.record(elapsed, io, after_fork - count, None);
            let start = Instant::now();
            let result = warm
                .overwrite(&name, &path, OFFSET as u64, &PATCH, Some(base.id))
                .await
                .unwrap();
            let elapsed = start.elapsed();
            let io = blocks.take();
            let next = page_count(&db);
            overwrite.record(elapsed, io, next - count, Some(result.pages));
            count = next;
            verify(&warm, &db, &name, &path, &base).await;
        }
        let unchanged = warm.view("base").await.unwrap();
        assert_eq!(unchanged.revision(), &base);
        assert!(unchanged.read_file(&path).await.unwrap() == ORIGINAL);
        combined.report("fresh_fork_overwrite", files);
        full.report("fresh_fork_checkout", files);
        fork.report("fork_only", files);
        overwrite.report("overwrite_only", files);
    }

    pub async fn run() {
        let mut args = std::env::args().skip(1);
        let trials: usize = args.next().map_or(20, |s| s.parse().unwrap());
        let checkout_trials: usize = args.next().map_or(trials.min(3), |s| s.parse().unwrap());
        assert!(
            (1..=100).contains(&trials)
                && checkout_trials <= trials.min(20)
                && args.next().is_none(),
            "usage: lazy_overwrite [1..100 trials] [0..min(trials,20) checkout trials]"
        );
        println!(
            "files,case,samples,p50_us,p99_us,ops_per_s,reads,read_bytes,puts,put_bytes,mean_pages_added,max_file_page_reads"
        );
        for files in [1, 128, 4096] {
            measure(files, trials, checkout_trials).await;
        }
    }
}
