//! Exercise metadata-only forks and divergent merges against real SQLite
//! blocks. See docs/benchmarks/branch-scaling.md for the measurement boundary.
#[cfg(unix)]
#[path = "../tests/support/mod.rs"]
mod support;

#[cfg(unix)]
use mount_rs_branches::{LandMode, MergeOptions};
#[cfg(unix)]
use mount_rs_core::driver::FsDriver;
#[cfg(unix)]
use std::time::{Duration, Instant};
#[cfg(unix)]
use support::{CHUNK, Traffic, fixture, landing_wave, options, write};

#[cfg(not(unix))]
fn main() {
    eprintln!("This workload needs the Unix file-backed SQLite authority.");
    std::process::exit(2);
}

#[cfg(unix)]
#[derive(Default)]
struct Samples {
    timings: Vec<Duration>,
    io: Traffic,
}

#[cfg(unix)]
impl Samples {
    fn record(&mut self, time: Duration, io: Traffic) {
        self.timings.push(time);
        self.io.reads += io.reads;
        self.io.read_bytes += io.read_bytes;
        self.io.puts += io.puts;
        self.io.put_bytes += io.put_bytes;
    }

    fn report(mut self, label: &str, files: usize, bytes: usize, concurrency: usize) {
        if label != "overwrite_and_sync" {
            assert_eq!(self.io, Traffic::default(), "payload I/O during {label}");
        }
        self.timings.sort_unstable();
        let samples = self.timings.len();
        let percentile = |pct: usize| self.timings[(samples * pct).div_ceil(100) - 1].as_micros();
        // Serial rows exclude setup between iterations. All concurrent
        // observations share the same start time.
        let total = if concurrency == 1 {
            self.timings.iter().sum::<Duration>()
        } else {
            self.timings[samples - 1]
        };
        let throughput = samples as f64 / total.as_secs_f64();
        println!(
            "{label},{files},{bytes},{samples},{concurrency},{},{},{},{throughput:.2},{},{},{},{}",
            percentile(50),
            percentile(95),
            percentile(99),
            self.io.reads,
            self.io.read_bytes,
            self.io.puts,
            self.io.put_bytes
        );
    }
}

#[cfg(unix)]
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let mut param = |default: usize| {
        args.next().map_or(default, |s| {
            s.parse::<usize>().expect("expected a positive integer")
        })
    };
    let files = param(128);
    let kib = param(4);
    let trials = param(10);
    let agents = param(100);
    assert!(
        files > 0 && kib >= 4 && trials > 0 && agents > 0 && args.next().is_none(),
        "usage: branch_scaling [FILES>=1] [KiB_PER_FILE>=4] [TRIALS>=1] [AGENTS>=1]"
    );
    let size = kib.checked_mul(1024).unwrap();
    let bytes = size.checked_mul(files).unwrap();
    let chunks = size.div_ceil(CHUNK);
    let dir = tempfile::tempdir().unwrap();
    let (repo, blocks) = fixture(dir.path()).await;
    let fs = repo.checkout("main", options("populate")).await.unwrap();
    let mut payload = vec![0x5a; size];
    for i in 0..files {
        // Distinct nonzero content for every fixed chunk, including tails.
        for (j, chunk) in payload.chunks_mut(CHUNK).enumerate() {
            let id = (i * chunks + j + 1) as u64;
            chunk[..8].copy_from_slice(&id.to_le_bytes());
        }
        fs.write_file(&format!("/seed-{i}"), &payload)
            .await
            .unwrap();
    }
    fs.syncfs().await.unwrap();
    fs.shutdown().await.unwrap();
    drop(fs);
    drop(payload);
    let baseline = repo.snapshot("main", "baseline").await.unwrap();
    let seeded = blocks.take();
    assert_eq!(seeded.puts, (files * chunks) as u64);
    assert_eq!(seeded.put_bytes, bytes as u64);

    let mut fork = Samples::default();
    let mut overwrite = Samples::default();
    let mut diff = Samples::default();
    let mut preview = Samples::default();
    let mut merge = Samples::default();
    let policy = MergeOptions::default();
    for i in 0..trials {
        let source = format!("source-{i}");
        let target = format!("target-{i}");
        for branch in [&source, &target] {
            let start = Instant::now();
            let head = repo.fork("baseline", branch).await.unwrap();
            fork.record(start.elapsed(), blocks.take());
            assert_eq!(head.revision, baseline.revision);
        }

        // Time an aligned 4 KiB overwrite on an existing file. Opening the
        // checkout/handle and closing them are deliberately outside the timer.
        let fs = repo.checkout(&source, options(&source)).await.unwrap();
        let file = fs.open("/seed-0", "r+", 0).await.unwrap();
        let patch = [0xa5; 4096];
        blocks.take();
        let start = Instant::now();
        assert_eq!(file.write(&patch, Some(0)).await.unwrap(), patch.len());
        fs.syncfs().await.unwrap();
        overwrite.record(start.elapsed(), blocks.take());
        file.close().await.unwrap();
        fs.shutdown().await.unwrap();
        drop(file);
        drop(fs);

        // Force a real divergent merge even when the provider can fast-forward.
        write(&repo, &target, "/independent", target.as_bytes()).await;
        blocks.take();
        let start = Instant::now();
        let changes = repo.diff("baseline", &source).await.unwrap();
        diff.record(start.elapsed(), blocks.take());
        assert!(changes.iter().any(|c| c.path == "/seed-0"));
        let start = Instant::now();
        let conflicts = repo.preview(&target, &source, &policy).await.unwrap();
        preview.record(start.elapsed(), blocks.take());
        assert!(conflicts.is_empty(), "{conflicts:?}");
        let start = Instant::now();
        let landed = repo
            .land(&target, &source, LandMode::Merge, &policy)
            .await
            .unwrap();
        merge.record(start.elapsed(), blocks.take());
        assert!(landed.conflicts.is_empty(), "{:?}", landed.conflicts);
        assert_eq!(landed.revision.unwrap().parents.len(), 2);

        let view = repo.view(&target).await.unwrap();
        assert_eq!(
            view.read_file("/independent").await.unwrap(),
            target.as_bytes()
        );
        let file = view.open("/seed-0", "r", 0).await.unwrap();
        let mut check = [0; 4096];
        assert_eq!(file.read(&mut check, Some(0)).await.unwrap(), check.len());
        file.close().await.unwrap();
        assert_eq!(check, patch);
        assert!(blocks.take().reads > 0);
    }
    let (timings, io) = landing_wave(&repo, &blocks, agents).await;
    println!(
        "operation,files,seed_bytes,samples,concurrency,p50_us,p95_us,p99_us,ops_per_s,reads,read_bytes,puts,put_bytes"
    );
    fork.report("fork", files, bytes, 1);
    overwrite.report("overwrite_and_sync", files, bytes, 1);
    diff.report("diff", files, bytes, 1);
    preview.report("preview", files, bytes, 1);
    merge.report("merge", files, bytes, 1);
    Samples { timings, io }.report("landing_wave", files, bytes, agents);
}
