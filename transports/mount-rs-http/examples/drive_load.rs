//! Loopback verifier and timed client for scripts/bench-http-drives.py.
//! One persistent HTTP/1 connection per drive plus optional concurrent
//! writers on drive zero. No redirects or retries.

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::{self, SendRequest};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::error::Error;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::sync::{Barrier, Semaphore};
use tokio::task::JoinSet;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
const HOT_WRITE_BYTES: usize = 128 * 1024;

// The empty slot, oldest generation and usual GET participate in the
// rotated three-operation sequence. All other files stay live throughout
// this cycle, regardless of the order of those operations.
fn extra_reads(step: usize, files: usize, reads: usize) -> impl Iterator<Item = usize> {
    (step + 2..step + files)
        .filter(move |&generation| generation != step + files.div_ceil(2))
        .take(reads - 1)
}

// Start at a different drive for each client, even in the exhaustive
// check. Each round visits every drive once without using its own token.
fn other_drives(index: usize, count: usize, all_pairs: bool) -> impl Iterator<Item = usize> {
    let end = if all_pairs { count } else { count.min(2) };
    (1..end).map(move |offset| (index + offset) % count)
}

#[derive(Default)]
struct Timings {
    elapsed: [Vec<u64>; 3],
    cutoff: Option<Instant>,
    completed: [u64; 3],
}

impl Timings {
    fn record(&mut self, op: usize, start: Instant, end: Instant) {
        self.elapsed[op].push((end - start).as_micros() as u64);
        if self.cutoff.is_some_and(|cutoff| end <= cutoff) {
            self.completed[op] += 1;
        }
    }
}

struct Drive {
    client: SendRequest<Full<Bytes>>,
    token: String,
    index: usize,
    size: usize,
    files: usize,
}

impl Drive {
    async fn connect(port: u16, index: usize, size: usize, files: usize) -> Result<Self> {
        let token = std::env::var(format!("LOAD_TOKEN_{index}"))?;
        let socket = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await?;
        socket.set_nodelay(true)?;
        let (client, connection) = http1::handshake(TokioIo::new(socket)).await?;
        tokio::spawn(connection);
        Ok(Self {
            client,
            token: format!("Bearer {token}"),
            index,
            size,
            files,
        })
    }

    fn payload(&self, generation: usize) -> Bytes {
        // Vary all bytes by drive *and* generation, including after a restart.
        let mut seed = ((self.index as u64 + 1) << 32) ^ generation as u64;
        let mut data = vec![0; self.size];
        for chunk in data.chunks_mut(8) {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            chunk.copy_from_slice(&seed.to_le_bytes()[..chunk.len()]);
        }
        data.into()
    }

    async fn request(
        &mut self,
        method: Method,
        index: usize,
        file: &str,
        payload: &Bytes,
        expected: StatusCode,
    ) -> Result<()> {
        self.send(method, index, file, payload, expected, None)
            .await
    }

    async fn send(
        &mut self,
        method: Method,
        index: usize,
        file: &str,
        payload: &Bytes,
        expected: StatusCode,
        range: Option<std::ops::Range<usize>>,
    ) -> Result<()> {
        let url = format!("/v1/drives/d{index}/fs/{file}");
        let mut request = Request::builder()
            .method(method.clone())
            .uri(&url)
            .header("host", "127.0.0.1")
            .header("authorization", &self.token);
        if let Some(r) = &range {
            request = request.header("range", format!("bytes={}-{}", r.start, r.end - 1));
        }
        let request = request.body(Full::new(if method == Method::PUT {
            payload.clone()
        } else {
            Bytes::new()
        }))?;
        let (status, content_range, body) = tokio::time::timeout(Duration::from_secs(60), async {
            self.client.ready().await?;
            let response = self.client.send_request(request).await?;
            let status = response.status();
            let content_range = response.headers().get("content-range").cloned();
            let body = response.into_body().collect().await?.to_bytes();
            Ok::<_, hyper::Error>((status, content_range, body))
        })
        .await
        .map_err(|_| format!("{method} {url} timed out"))?
        .map_err(|e| format!("{method} {url} failed: {e:?}"))?;
        if status != expected {
            return Err(format!("{method} {url} returned {status}, expected {expected}").into());
        }
        if let Some(r) = range {
            let header = format!("bytes {}-{}/{}", r.start, r.end - 1, payload.len());
            if content_range.as_ref().map(|value| value.as_bytes()) != Some(header.as_bytes())
                || body[..] != payload[r]
            {
                return Err(format!("incorrect byte range on {url}").into());
            }
        } else if status == StatusCode::OK {
            if method == Method::GET && body != *payload {
                return Err(format!("incorrect bytes on {url}").into());
            }
            if method == Method::PUT
                && serde_json::from_slice::<Value>(&body)?["bytes"] != payload.len()
            {
                return Err(format!("incorrect write count on {url}").into());
            }
        }
        Ok(())
    }

    async fn hot_file(&mut self, writer: usize, step: usize, method: Method) -> Result<u64> {
        // Each writer has a separate name and changes its bytes on every
        // overwrite. The same calculation verifies the last PUT after restart.
        let payload = self.payload((writer + 1).wrapping_mul(0x9e37_79b1) ^ step);
        let name = format!("writer-{writer}");
        let start = Instant::now();
        self.request(method, 0, &name, &payload, StatusCode::OK)
            .await?;
        Ok(start.elapsed().as_micros() as u64)
    }

    fn file(&self, generation: usize) -> String {
        format!("work-{}", generation % self.files)
    }

    async fn check_marker(&mut self) -> Result<()> {
        self.request(
            Method::GET,
            self.index,
            "marker",
            &self.payload(0),
            StatusCode::OK,
        )
        .await
    }

    async fn cycle(
        &mut self,
        step: usize,
        times: &mut Timings,
        read_bytes: Option<usize>,
        reads: usize,
    ) -> Result<()> {
        // At the start of each step, slot step % files is empty. With
        // multiple files, read an older generation and delete the oldest
        // one. The three names differ so each client can vary the order.
        let put = step + self.files;
        let get = step + self.files.div_ceil(2);
        let delete = step + 1;
        let data = self.payload(put);
        let mut ops = [
            (0, Method::PUT, put, StatusCode::OK),
            (1, Method::GET, get, StatusCode::OK),
            (2, Method::DELETE, delete, StatusCode::NO_CONTENT),
        ];
        if self.files > 1 {
            ops.rotate_left((self.index + step) % 3);
        }
        let extra = extra_reads(step, self.files, reads)
            .map(|generation| (1, Method::GET, generation, StatusCode::OK));
        for (index, method, generation, expected) in ops.into_iter().chain(extra) {
            let prior = (method == Method::GET && self.files > 1).then(|| self.payload(generation));
            let bytes = prior.as_ref().unwrap_or(&data);
            let file = self.file(generation);
            let start = Instant::now();
            if method == Method::GET
                && let Some(len) = read_bytes
            {
                let offset = (self.index + step) % 3 * (self.size - len) / 2;
                self.send(
                    method,
                    self.index,
                    &file,
                    bytes,
                    StatusCode::PARTIAL_CONTENT,
                    Some(offset..offset + len),
                )
                .await?;
            } else {
                self.request(method, self.index, &file, bytes, expected)
                    .await?;
            }
            times.record(index, start, Instant::now());
        }
        Ok(())
    }

    async fn check_files(&mut self, step: usize) -> Result<()> {
        self.request(
            Method::GET,
            self.index,
            &self.file(step),
            &Bytes::new(),
            StatusCode::NOT_FOUND,
        )
        .await?;
        for generation in step + 1..step + self.files {
            self.request(
                Method::GET,
                self.index,
                &self.file(generation),
                &self.payload(generation),
                StatusCode::OK,
            )
            .await?;
        }
        Ok(())
    }
}

async fn verify_writers(port: u16, writers: usize, cycles: usize) -> Result<()> {
    if writers > 0 {
        let mut drive = Drive::connect(port, 0, HOT_WRITE_BYTES, 1).await?;
        for writer in 0..writers {
            drive.hot_file(writer, cycles, Method::GET).await?;
        }
    }
    Ok(())
}

fn summary(mut samples: Vec<u64>) -> Value {
    samples.sort_unstable();
    let at = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    json!({"count": samples.len(), "min_us": samples[0], "p50_us": at(50), "p95_us": at(95),
           "p99_us": at(99), "max_us": at(100)})
}

#[cfg(unix)]
struct AllocationProbe(std::os::unix::net::UnixStream);

#[cfg(unix)]
impl AllocationProbe {
    fn start(path: &str) -> Result<Self> {
        use std::io::{Read, Write};
        let mut io = std::os::unix::net::UnixStream::connect(path)?;
        io.set_read_timeout(Some(Duration::from_secs(15)))?;
        io.set_write_timeout(Some(Duration::from_secs(15)))?;
        io.write_all(b"S")?;
        let mut reply = [0];
        io.read_exact(&mut reply)?;
        if reply != *b"G" {
            return Err("allocation counter did not start".into());
        }
        Ok(Self(io))
    }

    fn finish(mut self) -> Result<Value> {
        use std::io::{Read, Write};
        self.0.write_all(b"F")?;
        let mut bytes = Vec::new();
        self.0.take(64 * 1024).read_to_end(&mut bytes)?;
        if bytes.len() >= 64 * 1024 {
            return Err("allocation report too large".into());
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let port: u16 = args.next().ok_or("missing port")?.parse()?;
    let count: usize = args.next().ok_or("missing client count")?.parse()?;
    let cycles: usize = args.next().ok_or("missing cycle count")?.parse()?;
    // Assign sizes by drive index. The same drive keeps its size across
    // generations, untimed verification connections and server restarts.
    let sizes = args
        .next()
        .ok_or("missing payload size")?
        .split(',')
        .map(str::parse::<usize>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let files: usize = args.next().ok_or("missing file count")?.parse()?;
    let mut option = args.next();
    let writers: usize = if option.as_deref() == Some("--hot-writers") {
        let writers = args.next().ok_or("missing writer count")?.parse()?;
        option = args.next();
        writers
    } else {
        0
    };
    let setup = if option.as_deref() == Some("--setup") {
        let width = args.next().ok_or("missing setup concurrency")?.parse()?;
        option = args.next();
        width
    } else {
        count.min(32)
    };
    let read_bytes: Option<usize> = if option.as_deref() == Some("--range-bytes") {
        let bytes = args.next().ok_or("missing range length")?.parse()?;
        option = args.next();
        Some(bytes)
    } else {
        None
    };
    let reads: usize = if option.as_deref() == Some("--reads-per-cycle") {
        let reads = args.next().ok_or("missing read count")?.parse()?;
        option = args.next();
        reads
    } else {
        1
    };
    let active_seconds: Option<u64> = if option.as_deref() == Some("--active-seconds") {
        let seconds = args.next().ok_or("missing window length")?.parse()?;
        option = args.next();
        Some(seconds)
    } else {
        None
    };
    #[cfg(unix)]
    let allocation_socket = if option.as_deref() == Some("--allocation-socket") {
        let path = args.next().ok_or("missing allocation socket")?;
        option = args.next();
        Some(path)
    } else {
        None
    };
    let all_pairs = option.as_deref() == Some("--all-pairs");
    if all_pairs {
        option = args.next();
    }
    let verify = option.as_deref() == Some("--verify");
    if verify {
        option = args.next();
    }
    let fresh_checks = match option.as_deref() {
        None => false,
        Some("--fresh-checks") => true,
        _ => return Err("unexpected option".into()),
    };
    if !(1..=count).contains(&setup)
        || (all_pairs && count < 2)
        || cycles == 0
        || sizes.is_empty()
        || sizes.contains(&0)
        || read_bytes.is_some_and(|len| len == 0 || sizes.iter().any(|&size| size < len))
        || active_seconds == Some(0)
        || (verify && active_seconds.is_some())
        || matches!(files, 0 | 2)
        || !(1..=files.saturating_sub(2).max(1)).contains(&reads)
        || args.next().is_some()
    {
        return Err("incorrect arguments".into());
    }
    let setup_start = Instant::now();
    let mut connecting = JoinSet::new();
    let ramp = Arc::new(Semaphore::new(setup));
    for index in 0..count {
        let size = sizes[index % sizes.len()];
        let ramp = ramp.clone();
        connecting.spawn(async move {
            let _permit = ramp.acquire().await?;
            let mut drive = Drive::connect(port, index, size, files).await?;
            if !verify {
                drive
                    .request(
                        Method::PUT,
                        index,
                        "marker",
                        &drive.payload(0),
                        StatusCode::OK,
                    )
                    .await?;
                for generation in 1..files {
                    drive
                        .request(
                            Method::PUT,
                            index,
                            &drive.file(generation),
                            &drive.payload(generation),
                            StatusCode::OK,
                        )
                        .await?;
                }
                drive.cycle(0, &mut Default::default(), None, reads).await?;
            }
            if !fresh_checks {
                drive.check_marker().await?;
            }
            drive
                .check_files(if verify { cycles + 1 } else { 1 })
                .await?;
            // A slow seed can take longer than the idle timeout of the
            // earliest socket. Release it as soon as its checks finish.
            Ok::<_, Box<dyn Error + Send + Sync>>((!fresh_checks).then_some(drive))
        });
    }
    let mut drives = Vec::with_capacity(count);
    let mut first_error = None;
    let mut failed = 0;
    while let Some(result) = connecting.join_next().await {
        match result? {
            Ok(Some(drive)) => drives.push(drive),
            Ok(None) => {}
            Err(error) => {
                failed += 1;
                first_error.get_or_insert(error);
            }
        }
    }
    if let Some(error) = first_error {
        return Err(
            format!("{failed} of {count} clients failed setup, first error: {error}").into(),
        );
    }
    let setup_seconds = setup_start.elapsed().as_secs_f64();
    if fresh_checks {
        // Start all clients on new sockets before checking authorization.
        // Every measured request uses that same connection, with no retry.
        let mut sockets = JoinSet::new();
        for index in 0..count {
            let size = sizes[index % sizes.len()];
            let ramp = ramp.clone();
            sockets.spawn(async move {
                let _permit = ramp.acquire().await?;
                let mut drive = Drive::connect(port, index, size, files).await?;
                // Limit outstanding handshakes through the first reply.
                drive.check_marker().await?;
                Ok::<_, Box<dyn Error + Send + Sync>>(drive)
            });
        }
        while let Some(result) = sockets.join_next().await {
            drives.push(result??);
        }
    }
    // Every marker exists by this point. A missing file cannot
    // accidentally satisfy the negative authorization check.
    let mut denials = 0_u64;
    if count > 1 {
        let mut checks = JoinSet::new();
        for mut drive in drives.drain(..) {
            checks.spawn(async move {
                let mut denied = 0;
                for other in other_drives(drive.index, count, all_pairs) {
                    for method in [Method::GET, Method::PUT, Method::DELETE] {
                        drive
                            .request(
                                method,
                                other,
                                "marker",
                                &Bytes::from_static(b"wrong drive"),
                                StatusCode::UNAUTHORIZED,
                            )
                            .await?;
                        denied += 1;
                    }
                }
                Ok::<_, Box<dyn Error + Send + Sync>>((drive, denied))
            });
        }
        while let Some(result) = checks.join_next().await {
            let (drive, denied) = result??;
            denials += denied;
            drives.push(drive);
        }
    }
    if all_pairs {
        // Wait for every negative check before verifying that none of
        // those writes or deletes changed another client's marker.
        let mut checks = JoinSet::new();
        for mut drive in drives.drain(..) {
            checks.spawn(async move {
                drive.check_marker().await?;
                Ok::<_, Box<dyn Error + Send + Sync>>(drive)
            });
        }
        while let Some(result) = checks.join_next().await {
            drives.push(result??);
        }
    }
    if verify {
        verify_writers(port, writers, cycles).await?;
        println!(
            "{}",
            json!({"reopened": count, "writers_verified": writers, "cross_drive_denials": denials})
        );
        return Ok(());
    }
    let mut tasks = JoinSet::new();
    let barrier = Arc::new(Barrier::new(count + writers + 1));
    let mut load = JoinSet::<Result<(Instant, Vec<u64>)>>::new();
    for writer in 0..writers {
        let mut drive = Drive::connect(port, 0, HOT_WRITE_BYTES, 1).await?;
        let barrier = barrier.clone();
        load.spawn(async move {
            let mut samples = Vec::with_capacity(cycles);
            barrier.wait().await;
            for step in 1..=cycles {
                samples.push(drive.hot_file(writer, step, Method::PUT).await?);
            }
            Ok((Instant::now(), samples))
        });
    }
    // All clients count verified replies through the same instant. The
    // full run still has exactly the same amount of work for every drive.
    let cutoff = Arc::new(OnceLock::new());
    for mut drive in drives.drain(..) {
        let barrier = barrier.clone();
        let cutoff = cutoff.clone();
        tasks.spawn(async move {
            let mut samples = Timings {
                elapsed: [cycles, cycles * reads, cycles].map(Vec::with_capacity),
                ..Timings::default()
            };
            barrier.wait().await;
            samples.cutoff = cutoff.get().copied();
            for step in 1..=cycles {
                drive
                    .cycle(step, &mut samples, read_bytes, reads)
                    .await
                    .map_err(|e| format!("client {} timed cycle {step}: {e}", drive.index))?;
            }
            Ok::<_, Box<dyn Error + Send + Sync>>((Instant::now(), drive, samples))
        });
    }
    // Start after all setup and isolation checks. The extra socket
    // exists only with the allocation-counter example server.
    #[cfg(unix)]
    let probe = allocation_socket
        .as_deref()
        .map(AllocationProbe::start)
        .transpose()?;
    let begin = Instant::now();
    if let Some(seconds) = active_seconds {
        let until = begin
            .checked_add(Duration::from_secs(seconds))
            .ok_or("window too long")?;
        cutoff
            .set(until)
            .expect("only the coordinator sets the cutoff");
    }
    barrier.wait().await;
    let mut end = begin;
    let mut completions = vec![0; count];
    let mut client_ops = vec![0_u64; count];
    let mut completed = [0_u64; 3];
    let mut times: [Vec<u64>; 3] = [1, reads, 1].map(|n| Vec::with_capacity(count * cycles * n));
    while let Some(result) = tasks.join_next().await {
        let (finished, drive, samples) = result??;
        end = end.max(finished);
        // Each client has the same amount of work. A few starved drives
        // can be invisible even at the 99th percentile of all requests.
        completions[drive.index] = (finished - begin).as_micros() as u64;
        client_ops[drive.index] = samples.completed.iter().sum();
        for (total, ops) in completed.iter_mut().zip(samples.completed) {
            *total += ops;
        }
        drives.push(drive);
        for (dest, src) in times.iter_mut().zip(samples.elapsed) {
            dest.extend(src);
        }
    }
    // Keep the original mixed workload's denominator. Count the writers
    // separately and wait for both groups before doing any readback.
    let mut hot_end = begin;
    let mut hot_times = Vec::with_capacity(writers * cycles);
    while let Some(result) = load.join_next().await {
        let (finished, samples) = result??;
        hot_end = hot_end.max(finished);
        hot_times.extend(samples);
    }
    #[cfg(unix)]
    let allocations = probe.map(AllocationProbe::finish).transpose()?;
    verify_writers(port, writers, cycles).await?;
    let mut checks = JoinSet::<Result<()>>::new();
    if fresh_checks {
        // A fast client may have waited beyond the idle timeout for the last
        // writer. Start a separate verification phase for *all* clients.
        // Never reconnect on a failed request or during measurement.
        drop(drives);
        for index in 0..count {
            let size = sizes[index % sizes.len()];
            let ramp = ramp.clone();
            checks.spawn(async move {
                let _permit = ramp.acquire().await?;
                let mut drive = Drive::connect(port, index, size, files).await?;
                drive.check_files(cycles + 1).await
            });
        }
    } else {
        for mut drive in drives {
            let finished = completions[drive.index];
            checks.spawn(async move {
                let idle = begin.elapsed().as_micros().saturating_sub(finished.into());
                drive.check_files(cycles + 1).await.map_err(|e| {
                    format!(
                        "client {} final check after {idle} µs idle: {e}",
                        drive.index
                    )
                    .into()
                })
            });
        }
    }
    while let Some(result) = checks.join_next().await {
        result??;
    }
    let seconds = (end - begin).as_secs_f64();
    let ops = count * cycles * (reads + 2);
    let combined = summary(times.iter().flatten().copied().collect());
    let [put, get, delete] = times.map(summary);
    let mut report = json!({"operations": ops, "seconds": seconds, "iops": ops as f64 / seconds,
        "setup_s": setup_seconds,
        "pre_measurement_s": (begin - setup_start).as_secs_f64(),
        "cross_drive_denials": denials,
        "all": combined, "put": put, "get": get, "delete": delete,
        "client_completion": summary(completions.clone()), "client_elapsed_us": completions,
        "fresh_checks": fresh_checks});
    if let Some(seconds) = active_seconds {
        let [put, get, delete] = completed;
        let operations = put + get + delete;
        report["active_window"] = json!({
            "seconds": seconds, "operations": operations,
            "iops": operations as f64 / seconds as f64,
            "put": put, "get": get, "delete": delete, "client_ops": client_ops,
        });
    }
    if let Some(len) = read_bytes {
        report["range_bytes"] = json!(len);
    }
    if writers > 0 {
        let hot_seconds = (hot_end - begin).as_secs_f64();
        report["hot_drive"] = json!({
            "writers": writers, "size": HOT_WRITE_BYTES, "seconds": hot_seconds,
            "puts_per_second": hot_times.len() as f64 / hot_seconds, "put": summary(hot_times),
            "mixed_client_us": completions[0],
        });
    }
    #[cfg(unix)]
    if let Some(profile) = allocations {
        report["server_allocations"] = profile;
    }
    println!("{report}");
    Ok(())
}

#[test]
fn isolation_checks_exclude_only_the_callers_own_drive() {
    for count in [1, 2, 17, 1000] {
        for index in 0..count {
            let mut peers: Vec<_> = other_drives(index, count, true).collect();
            let neighbour = other_drives(index, count, false);
            assert!(neighbour.eq(peers.iter().copied().take(1)));
            peers.sort_unstable();
            assert!(peers.into_iter().eq((0..count).filter(|&i| i != index)));
        }
    }
}

#[test]
fn read_heavy_cycles_cover_distinct_surviving_generations() {
    assert_eq!(extra_reads(1, 1, 1).count(), 0);
    for files in 3_usize..=20 {
        for step in 1..=2 * files {
            let mut generations = vec![step + files.div_ceil(2)];
            for reads in 1..=files - 2 {
                assert_eq!(extra_reads(step, files, reads).count(), reads - 1);
            }
            generations.extend(extra_reads(step, files, files - 2));
            generations.sort_unstable();
            assert_eq!(generations, (step + 2..step + files).collect::<Vec<_>>());
        }
    }
}

#[test]
fn window_counts_completed_requests_even_in_a_partially_finished_cycle() {
    let t = Instant::now();
    let us = Duration::from_micros(1);
    let mut samples = Timings {
        cutoff: Some(t + us),
        ..Timings::default()
    };
    samples.record(2, t, t);
    samples.record(1, t, t + us);
    samples.record(0, t + us, t + us * 3);
    assert_eq!(samples.completed, [0, 1, 1]);
    assert_eq!(samples.elapsed, [vec![2], vec![1], vec![0]]);
}
