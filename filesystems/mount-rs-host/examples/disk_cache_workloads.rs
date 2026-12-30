//! Component diagnostic. Run in release mode on an otherwise idle test volume.
//! CACHE_CLIENTS and CACHE_REPEAT control concurrency and duration. Set
//! CACHE_STREAM to synchronize just the start. CACHE_SIZE filters cases,
//! CACHE_KEYS sets the wide or fill capacity and CACHE_BLOCK_BYTES overrides
//! the 4 KiB case size for threshold and compaction experiments.
//! CACHE_SEGMENT_BYTES overrides the hybrid segment target. On Linux,
//! CACHE_COLD_BYTES sets the single-pass read size after page eviction advice.
//! Select `fill` explicitly to request distinct misses including insertion
//! and eviction, or `duplicate` for mixed reads and repeated successful
//! puts of one resident ID. The default `miss` shares each key across clients.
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
    duplicate: bool,
}
#[async_trait]
impl BlockStore for Backing {
    fn durable(&self) -> bool {
        false
    }
    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        tokio::task::yield_now().await;
        let number =
            id.0.strip_prefix("read-")
                .unwrap()
                .parse::<usize>()
                .unwrap();
        let mut bytes = self.data.clone();
        bytes[..8].copy_from_slice(&(number as u64).to_le_bytes());
        Ok(bytes)
    }
    async fn put(&self, _: &[u8]) -> Result<BlockId> {
        let n = self.puts.fetch_add(1, Ordering::Relaxed);
        Ok(BlockId(format!(
            "write-{}",
            if self.duplicate { 0 } else { n }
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
    let segment_bytes =
        std::env::var("CACHE_SEGMENT_BYTES").map_or(0, |s| s.parse::<u64>().unwrap());
    let budget = match backend.as_str() {
        "portable" => budget,
        "hybrid" => budget
            .with_open_files(128)
            .with_hybrid(true)
            .with_segment_bytes(segment_bytes),
        "tiered" => budget
            .with_open_files(128)
            .with_hybrid(true)
            .with_segment_bytes(segment_bytes)
            .with_hot_bytes(8 << 20),
        "held" => budget.with_open_files(128),
        "held-ring" => budget.with_open_files(128).with_io_uring().unwrap(),
        "packed" => budget.with_open_files(128).with_segment_bytes(8 << 20),
        "packed-ring" => budget
            .with_open_files(128)
            .with_segment_bytes(8 << 20)
            .with_io_uring()
            .unwrap(),
        "ring" => budget.with_io_uring().unwrap(),
        "background" => budget.with_background_read_fills(true),
        _ => panic!(
            "expected hybrid, tiered, portable, held, packed, background, ring, held-ring or packed-ring"
        ),
    };
    println!(
        "backend,workload,bytes,clients,reads,reads_s,p50_ms,p99_ms,backing_gets,puts,evictions,admission_us,dispatch_us,file_us,checksum_us,descriptor_hits,compactions,hot_hits,compaction_bytes_written,fill_attempts"
    );
    let clients = std::env::var("CACHE_CLIENTS").map_or(25, |v| v.parse::<usize>().unwrap());
    let repeat = std::env::var("CACHE_REPEAT").map_or(1, |v| v.parse::<usize>().unwrap());
    let block_bytes =
        std::env::var("CACHE_BLOCK_BYTES").map_or(4096, |v| v.parse::<usize>().unwrap());
    let cold_bytes =
        std::env::var("CACHE_COLD_BYTES").map_or(1 << 20, |v| v.parse::<usize>().unwrap());
    assert!((8..=16 << 20).contains(&block_bytes));
    assert!((8..=16 << 20).contains(&cold_bytes));
    let barrier_rounds = std::env::var_os("CACHE_STREAM").is_none();
    assert!((1..=64).contains(&clients) && repeat > 0);
    let selected = std::env::args().nth(2);
    for (case, size, rounds) in [
        ("wide", block_bytes, 400),
        ("warm", block_bytes, 400),
        ("warm", 1048576, 40),
        ("mixed", block_bytes, 80),
        ("miss", block_bytes, 80),
        ("fill", block_bytes, 80),
        ("duplicate", block_bytes, 80),
        ("cold-advice", cold_bytes, 4),
    ] {
        if case == "warm" && block_bytes == 1048576 && rounds == 400 {
            continue;
        }
        if selected
            .as_deref()
            .map_or(matches!(case, "fill" | "duplicate"), |only| only != case)
        {
            continue;
        }
        if backend == "background" && case != "miss" {
            continue;
        }
        if case == "cold-advice" && !cfg!(target_os = "linux") {
            continue;
        }
        let rounds = rounds * repeat;
        if std::env::var("CACHE_SIZE").is_ok_and(|s| s.parse::<usize>().unwrap() != size) {
            continue;
        }

        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing {
            data: vec![0x5a; size],
            gets: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
            duplicate: case == "duplicate",
        });
        let capacity = if case == "wide" {
            std::env::var("CACHE_KEYS").map_or(1024, |v| v.parse::<usize>().unwrap())
        } else if case == "fill" {
            std::env::var("CACHE_KEYS").map_or(64, |v| v.parse::<usize>().unwrap())
        } else if case == "duplicate" {
            64.max(clients + 1)
        } else if case == "cold-advice" {
            clients * rounds
        } else {
            64
        };
        assert!(capacity > 0);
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
            "wide" => capacity,
            "miss" | "fill" => 0,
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
        if case == "duplicate" {
            cache.put(&backing.data).await.unwrap();
        }
        let preloaded_puts = backing.puts.load(Ordering::Relaxed);
        let before = cache.stats().await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(clients));
        let mut tasks = tokio::task::JoinSet::new();
        let start = Instant::now();
        for client in 0..clients {
            let (cache, barrier, backing) = (cache.clone(), barrier.clone(), backing.clone());
            tasks.spawn(async move {
                let mut times = Vec::with_capacity(rounds);
                for round in 0..rounds {
                    let number = match case {
                        "miss" => round,
                        "wide" => ((round * clients + client) * 619) % capacity,
                        "cold-advice" | "fill" => round * clients + client,
                        _ => client,
                    };
                    let id = key(number);
                    if barrier_rounds || round == 0 {
                        barrier.wait().await;
                    }
                    let read = async {
                        let now = Instant::now();
                        let bytes = cache.get(&id).await.unwrap();
                        times.push(now.elapsed().as_secs_f64() * 1000.);
                        assert_eq!(&bytes[..8], &(number as u64).to_le_bytes());
                        assert_eq!(bytes[8..], backing.data[8..]);
                    };
                    if matches!(case, "mixed" | "duplicate") && client % 5 == 0 {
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
        if matches!(case, "wide" | "warm" | "cold-advice" | "duplicate") {
            assert_eq!(gets, 0)
        } else if case == "fill" {
            assert_eq!(gets, count);
            assert_eq!(after.fill_attempts - before.fill_attempts, count as u64);
        }
        if backend.starts_with("packed") && case == "mixed" && clients == 25 && barrier_rounds {
            assert!(after.compactions > 0);
        }
        let puts = backing.puts.load(Ordering::Relaxed) - preloaded_puts;
        let evictions = after.evictions - before.evictions;
        let timings = [
            after.read_admission_nanoseconds - before.read_admission_nanoseconds,
            after.read_dispatch_nanoseconds - before.read_dispatch_nanoseconds,
            after.read_file_nanoseconds - before.read_file_nanoseconds,
            after.read_checksum_nanoseconds - before.read_checksum_nanoseconds,
        ];
        let [a, d, f, h] = timings.map(|n| n as f64 / count as f64 / 1000.);
        println!(
            "{backend},{case},{size},{clients},{count},{rate:.1},{:.4},{:.4},{gets},{puts},{evictions},{a:.2},{d:.2},{f:.2},{h:.2},{},{},{},{},{}",
            times[count / 2],
            times[(count * 99).div_ceil(100) - 1],
            after.descriptor_hits - before.descriptor_hits,
            after.compactions - before.compactions,
            after.hot_hits - before.hot_hits,
            after.compaction_bytes_written - before.compaction_bytes_written,
            after.fill_attempts - before.fill_attempts
        );
        if backend.starts_with("packed") {
            cache.clear().await.unwrap();
        }
    }
}
