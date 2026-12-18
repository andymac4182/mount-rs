//! Run the regular CLI with a Rust allocation counter. Only the benchmark
//! example links this allocator. The load generator brackets the timed
//! interval on a private local socket, after setup and before verification.
//! See scripts/bench-http-drives.py --profile-allocations.

#[cfg(unix)]
mod driver {
    include!("../src/main.rs");

    pub(super) fn serve() {
        main();
    }
}

#[cfg(unix)]
fn main() -> std::io::Result<()> {
    if let Some(path) = std::env::var_os("MOUNT_RS_BENCH_ALLOCATIONS") {
        let listener = std::os::unix::net::UnixListener::bind(path)?;
        std::thread::Builder::new()
            .name("allocation-counter".into())
            .spawn(move || {
                // Each interval has a separate connection. The load
                // driver samples traffic and idle time, while the upload
                // driver samples each pause in the same server process.
                for stream in listener.incoming() {
                    if let Err(error) = stream.and_then(profile::measure) {
                        eprintln!("allocation measurement failed: {error}");
                        break;
                    }
                }
            })?;
    }
    driver::serve();
    Ok(())
}

#[cfg(not(unix))]
fn main() {
    eprintln!("The HTTP allocation benchmark requires Unix sockets.");
    std::process::exit(1);
}

#[cfg(unix)]
mod profile {
    use serde_json::{Value, json};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::io::{self, Read, Write};
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{
        AtomicU64, AtomicUsize,
        Ordering::{Acquire, Relaxed, Release},
    };
    use std::time::Duration;

    // Keep exact power-of-two sizes distinct from requests just below
    // them, e.g. a payload buffer vs. async state. The last bin combines
    // all requests above 1 MiB. Sizes are always in requested bytes.
    const BINS: usize = 35;
    const LANES: usize = 64;
    const ALLOC: usize = 0;
    const ZEROED: usize = 1;
    const REALLOC: usize = 2;
    const BYTES: usize = 3;
    const RELEASED: usize = 4;
    type Counts = [u64; 5];
    type Sample = [Counts; BINS];

    fn bucket(bytes: usize) -> usize {
        let power = (usize::BITS - bytes.saturating_sub(1).leading_zeros()) as usize;
        if power > 20 {
            return BINS - 1;
        }
        let n = power.saturating_sub(4);
        2 * n + usize::from(bytes == 16 << n)
    }

    fn upper_bound(bin: usize) -> Option<usize> {
        if bin == BINS - 1 {
            return None;
        }
        Some((16 << (bin / 2)) - usize::from(bin.is_multiple_of(2)))
    }

    // Shard hot counters by thread. More threads may share the same
    // lane. No formatting, memory allocation or locking in callbacks.
    struct Bin {
        begun: AtomicU64,
        fields: [AtomicU64; 5],
        finished: AtomicU64,
    }
    impl Bin {
        const fn new() -> Self {
            Self {
                begun: AtomicU64::new(0),
                fields: [const { AtomicU64::new(0) }; 5],
                finished: AtomicU64::new(0),
            }
        }

        fn record(&self, size: usize, field: usize) {
            if field == RELEASED {
                // A free changes just one counter.
                self.fields[RELEASED].fetch_add(size as u64, Relaxed);
                return;
            }
            self.begun.fetch_add(1, Relaxed);
            self.fields[field].fetch_add(1, Release);
            self.fields[BYTES].fetch_add(size as u64, Release);
            self.finished.fetch_add(1, Release);
        }

        fn read(&self) -> Option<Counts> {
            // Multiple writers may share this bin. Include the fields of
            // every completed update. Seeing either field of a newer one
            // also makes its start visible. Retry only in the sampler.
            let finished = self.finished.load(Acquire);
            let row = std::array::from_fn(|i| self.fields[i].load(Acquire));
            (self.begun.load(Acquire) == finished).then_some(row)
        }
    }

    #[repr(align(128))]
    struct Lane([Bin; BINS]);
    static TABLE: [Lane; LANES] = [const { Lane([const { Bin::new() }; BINS]) }; LANES];
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {static INDEX:Cell<Option<usize>>=const{Cell::new(None)};}

    fn record(size: usize, field: usize) {
        let lane = INDEX
            .try_with(|slot| {
                if let Some(index) = slot.get() {
                    return index;
                }
                let index = NEXT.fetch_add(1, Relaxed) % LANES;
                slot.set(Some(index));
                index
            })
            .unwrap_or(0);
        TABLE[lane].0[bucket(size)].record(size, field);
    }

    struct Meter;
    #[global_allocator]
    static METER: Meter = Meter;

    // SAFETY: Every operation forwards the original arguments to System.
    // A failed realloc leaves the original allocation and counters intact.
    unsafe impl GlobalAlloc for Meter {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { System.alloc(layout) };
            if !ptr.is_null() {
                record(layout.size(), ALLOC);
            }
            ptr
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { System.alloc_zeroed(layout) };
            if !ptr.is_null() {
                record(layout.size(), ZEROED);
            }
            ptr
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            let new = unsafe { System.realloc(ptr, layout, size) };
            if !new.is_null() {
                record(layout.size(), RELEASED);
                record(size, REALLOC);
            }
            new
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) };
            record(layout.size(), RELEASED);
        }
    }

    fn snapshot() -> io::Result<Sample> {
        let start = std::time::Instant::now();
        let mut out = [[0; 5]; BINS];
        for lane in &TABLE {
            for (row, bin) in out.iter_mut().zip(&lane.0) {
                let counts = loop {
                    if let Some(counts) = bin.read() {
                        break counts;
                    }
                    if start.elapsed() >= Duration::from_secs(2) {
                        return Err(io::Error::other("allocation counters remained busy"));
                    }
                    std::thread::yield_now();
                };
                for (value, count) in row.iter_mut().zip(counts) {
                    *value += count;
                }
            }
        }
        Ok(out)
    }

    fn sum(snapshot: &Sample) -> Counts {
        let mut total = [0; 5];
        for row in snapshot {
            for (value, num) in total.iter_mut().zip(row) {
                *value += num;
            }
        }
        total
    }

    fn live(counts: Counts) -> i128 {
        // Counters are sampled independently. A new free can be seen
        // before the allocation reaches a sample from another thread.
        i128::from(counts[BYTES]) - i128::from(counts[RELEASED])
    }

    fn window(start: Counts, end: Counts) -> Value {
        let delta = std::array::from_fn::<_, 5, _>(|i| end[i] - start[i]);
        json!({
            "calls":delta[ALLOC]+delta[ZEROED]+delta[REALLOC],
            "zeroed":delta[ZEROED], "reallocations":delta[REALLOC],
            "requested_bytes":delta[BYTES], "released_bytes":delta[RELEASED],
            "initial_live_bytes":live(start), "final_live_bytes":live(end),
        })
    }

    pub(super) fn measure(mut io: UnixStream) -> io::Result<()> {
        let mut mark = [0];
        io.read_exact(&mut mark)?;
        if mark != *b"S" {
            return Err(io::Error::other("missing start marker"));
        }
        io.set_read_timeout(Some(Duration::from_millis(10)))?;
        io.set_write_timeout(Some(Duration::from_secs(15)))?;
        let before = snapshot()?;
        // Keep every size class from one sample. Adding the maximum
        // of each class would combine buffers that never coexisted.
        let mut peak = before;
        let mut peak_us = 0;
        let start = std::time::Instant::now();
        let mut samples = 1u64;
        io.write_all(b"G")?;
        let after = loop {
            match io.read_exact(&mut mark) {
                Ok(()) if mark == *b"F" => break snapshot()?,
                Ok(()) => return Err(io::Error::other("missing finish marker")),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    let value = snapshot()?;
                    if live(sum(&value)) > live(sum(&peak)) {
                        peak = value;
                        peak_us = start.elapsed().as_micros();
                    }
                    samples += 1;
                }
                Err(e) => return Err(e),
            }
        };
        let observed_us = start.elapsed().as_micros();
        // Allocate and encode the report only after the final snapshot.
        let mut result = window(sum(&before), sum(&after));
        if live(sum(&after)) > live(sum(&peak)) {
            peak = after;
            peak_us = observed_us;
        }
        result["peak_live_bytes"] = json!(live(sum(&peak)));
        result["samples"] = json!(samples + 1);
        result["peak_elapsed_us"] = json!(peak_us);
        result["observed_us"] = json!(observed_us);
        result["sizes"] = Value::Array(
            (0..BINS)
                .map(|i| {
                    let mut row = window(before[i], after[i]);
                    row["max_bytes"] = json!(upper_bound(i));
                    row["live_at_peak_bytes"] = json!(live(peak[i]));
                    row
                })
                .collect(),
        );
        serde_json::to_writer(&mut io, &result)?;
        Ok(())
    }

    #[test]
    fn an_interrupted_update_does_not_split_bytes_from_calls() {
        let bin = Bin::new();
        bin.record(32, ALLOC);
        assert_eq!(bin.read(), Some([1, 0, 0, 32, 0]));
        // Pause one writer between its call count and byte updates.
        bin.begun.fetch_add(1, Relaxed);
        bin.fields[REALLOC].fetch_add(1, Release);
        assert!(bin.read().is_none());
        // A second allocation can finish on the very same lane.
        bin.record(32, ZEROED);
        assert!(bin.read().is_none());
        bin.fields[BYTES].fetch_add(32, Release);
        bin.finished.fetch_add(1, Release);
        bin.record(32, RELEASED);
        assert_eq!(bin.read(), Some([1, 1, 1, 96, 32]));
    }

    #[test]
    fn multiple_writers_can_share_a_size_bin() {
        let bin = Bin::new();
        std::thread::scope(|scope| {
            for kind in [ALLOC, ZEROED, REALLOC, ALLOC] {
                let bin = &bin;
                scope.spawn(move || {
                    for _ in 0..4096 {
                        bin.record(16, kind);
                    }
                });
            }
            for _ in 0..4096 {
                if let Some(row) = bin.read() {
                    assert_eq!(row[BYTES], 16 * (row[ALLOC] + row[ZEROED] + row[REALLOC]));
                }
            }
        });
        assert_eq!(bin.read(), Some([8192, 4096, 4096, 262144, 0]));
    }

    #[test]
    fn histogram_bounds_round_trip_including_the_catch_all() {
        let mut first = 1;
        for bin in 0..BINS {
            let last = upper_bound(bin).unwrap_or(usize::MAX);
            assert_eq!(bucket(first), bin);
            assert_eq!(bucket(last), bin);
            first = last.saturating_add(1);
        }
    }

    #[test]
    fn moving_between_buckets_counts_the_full_reallocation() {
        let mut before = [[0; 5]; BINS];
        before[bucket(16)] = [0, 1, 0, 16, 0];
        let mut after = before;
        after[bucket(16)][RELEASED] += 16;
        after[bucket(100)] = [0, 0, 1, 100, 0];
        let reported = window(sum(&before), sum(&after));
        assert_eq!(reported["calls"], 1);
        assert_eq!(reported["reallocations"], 1);
        assert_eq!(reported["requested_bytes"], 100);
        assert_eq!(reported["released_bytes"], 16);
        assert_eq!(reported["initial_live_bytes"], 16);
        assert_eq!(reported["final_live_bytes"], 100);
    }

    #[test]
    fn a_missing_marker_cannot_produce_a_partial_report() {
        for markers in [b"x".as_slice(), b"S", b"SS"] {
            let (mut peer, probe) = UnixStream::pair().unwrap();
            peer.write_all(markers).unwrap();
            peer.shutdown(std::net::Shutdown::Write).unwrap();
            assert!(measure(probe).is_err());
            let mut result = String::new();
            peer.read_to_string(&mut result).unwrap();
            assert_eq!(result, if markers.starts_with(b"S") { "G" } else { "" });
        }
    }

    #[test]
    fn measured_total_agrees_with_the_buckets() {
        let (mut peer, probe) = UnixStream::pair().unwrap();
        let thread = std::thread::spawn(move || measure(probe));
        peer.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        peer.write_all(b"S").unwrap();
        let mut marker = [0];
        peer.read_exact(&mut marker).unwrap();
        assert_eq!(marker, *b"G");
        let data = std::hint::black_box(vec![0u8; 4096]);
        peer.write_all(b"F").unwrap();
        let result: Value = serde_json::from_reader(peer).unwrap();
        thread.join().unwrap().unwrap();
        let bins = result["sizes"].as_array().unwrap();
        assert_eq!(bins.len(), BINS);
        assert!(
            bins[bucket(data.len())]["requested_bytes"]
                .as_u64()
                .unwrap()
                >= data.len() as u64
        );
        for key in [
            "calls",
            "requested_bytes",
            "released_bytes",
            "initial_live_bytes",
            "final_live_bytes",
        ] {
            let total = bins
                .iter()
                .map(|bin| bin[key].as_i64().unwrap())
                .sum::<i64>();
            assert_eq!(result[key], total);
        }
        let peak_sum = bins
            .iter()
            .map(|bin| bin["live_at_peak_bytes"].as_i64().unwrap())
            .sum::<i64>();
        assert_eq!(result["peak_live_bytes"], peak_sum);
        assert!(result["samples"].as_u64().unwrap() >= 2);
        assert!(
            result["peak_elapsed_us"].as_u64().unwrap() <= result["observed_us"].as_u64().unwrap()
        );
    }
}
