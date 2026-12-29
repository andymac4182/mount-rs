//! Component diagnostic. Run in release mode on an otherwise idle test volume.
use async_trait::async_trait;
use mount_rs_core::{
    Result,
    storage::{BlockId, BlockStore},
};
use mount_rs_host::{DiskCacheBudget, DiskCachedBlockStore};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

struct Backing {
    data: Vec<u8>,
    gets: AtomicUsize,
    puts: AtomicUsize,
}
#[async_trait]
impl BlockStore for Backing {
    fn durable(&self) -> bool {
        false
    }
    async fn get(&self, _: &BlockId) -> Result<Vec<u8>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        tokio::task::yield_now().await;
        Ok(self.data.clone())
    }
    async fn put(&self, _: &[u8]) -> Result<BlockId> {
        Ok(BlockId(format!(
            "write-{}",
            self.puts.fetch_add(1, Ordering::Relaxed)
        )))
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    async fn delete(&self, _: &BlockId) -> Result<()> {
        unreachable!()
    }
}

#[cfg(target_os = "linux")]
fn advise_cold(root: &std::path::Path) {
    use std::os::fd::AsRawFd;
    for dir in root.read_dir().unwrap() {
        for path in dir.unwrap().path().read_dir().unwrap() {
            let file = std::fs::File::open(path.unwrap().path()).unwrap();
            file.sync_all().unwrap();
            // SAFETY: live descriptor, advisory only, entire file.
            assert_eq!(
                unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) },
                0
            );
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let backend = std::env::args().nth(1).unwrap_or_else(|| "portable".into());
    let budget = DiskCacheBudget::new(4, 4).unwrap();
    let budget = match backend.as_str() {
        "portable" => budget,
        "ring" => budget.with_io_uring().unwrap(),
        "background" => budget.with_background_read_fills(true),
        _ => panic!("expected portable, background or ring"),
    };
    println!(
        "backend,workload,bytes,clients,reads,reads_s,p50_ms,p99_ms,backing_gets,puts,evictions,admission_us,dispatch_us,file_us,checksum_us"
    );
    for (case, size, rounds) in [
        ("warm", 4096, 400),
        ("warm", 1048576, 40),
        ("mixed", 4096, 80),
        ("miss", 4096, 80),
        ("cold-advice", 1048576, 4),
    ] {
        if backend == "background" && case != "miss" {
            continue;
        }
        if case == "cold-advice" && !cfg!(target_os = "linux") {
            continue;
        }
        let clients = 25;
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing {
            data: vec![0x5a; size],
            gets: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
        });
        let capacity = if case == "cold-advice" {
            clients * rounds
        } else {
            64
        };
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "diagnostic",
            ((size + 80) * capacity) as u64,
            capacity,
            budget.clone(),
        )
        .await
        .unwrap();
        let key = |i| BlockId(format!("read-{i}"));
        let preload = match case {
            "miss" => 0,
            "cold-advice" => clients * rounds,
            _ => clients,
        };
        for i in 0..preload {
            cache.get(&key(i)).await.unwrap();
        }
        #[cfg(target_os = "linux")]
        if case == "cold-advice" {
            advise_cold(root.path())
        }
        let before = cache.stats().await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(clients));
        let mut tasks = tokio::task::JoinSet::new();
        let start = Instant::now();
        for client in 0..clients {
            let (cache, barrier, backing) = (cache.clone(), barrier.clone(), backing.clone());
            tasks.spawn(async move {
                let mut times = Vec::with_capacity(rounds);
                for round in 0..rounds {
                    let id = key(match case {
                        "miss" => round,
                        "cold-advice" => round * clients + client,
                        _ => client,
                    });
                    barrier.wait().await;
                    let read = async {
                        let now = Instant::now();
                        let bytes = cache.get(&id).await.unwrap();
                        times.push(now.elapsed().as_secs_f64() * 1000.);
                        assert_eq!(bytes, backing.data);
                    };
                    if case == "mixed" && client % 5 == 0 {
                        let ((), put) = tokio::join!(read, cache.put(&backing.data));
                        put.unwrap();
                    } else {
                        read.await
                    }
                }
                times
            });
        }
        let mut times = Vec::new();
        while let Some(t) = tasks.join_next().await {
            times.extend(t.unwrap());
        }
        let rate = times.len() as f64 / start.elapsed().as_secs_f64();
        times.sort_by(f64::total_cmp);
        let count = times.len();
        // The timed region ends at the last client response. Drain admitted
        // work outside it before dropping the temporary directory.
        if backend == "background" {
            cache.clear().await.unwrap();
        }
        let after = cache.stats().await.unwrap();
        if backend == "background" {
            eprintln!(
                "skipped={} completed={}",
                after.skipped_read_fills, after.fill_attempts
            );
        }
        let gets = backing.gets.load(Ordering::Relaxed) - preload;
        assert_eq!(count, clients * rounds);
        assert!(!after.disabled && after.io_failures == 0 && after.corruptions == 0);
        if matches!(case, "warm" | "cold-advice") {
            assert_eq!(gets, 0)
        }
        let puts = backing.puts.load(Ordering::Relaxed);
        let evictions = after.evictions - before.evictions;
        let timings = [
            after.read_admission_nanoseconds - before.read_admission_nanoseconds,
            after.read_dispatch_nanoseconds - before.read_dispatch_nanoseconds,
            after.read_file_nanoseconds - before.read_file_nanoseconds,
            after.read_checksum_nanoseconds - before.read_checksum_nanoseconds,
        ];
        let [a, d, f, h] = timings.map(|n| n as f64 / count as f64 / 1000.);
        println!(
            "{backend},{case},{size},{clients},{count},{rate:.1},{:.4},{:.4},{gets},{puts},{evictions},{a:.2},{d:.2},{f:.2},{h:.2}",
            times[count / 2],
            times[(count * 99).div_ceil(100) - 1]
        );
    }
}
