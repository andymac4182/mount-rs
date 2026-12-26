//! Closed-loop NFSv3 over loopback TCP. See the crate README for the matrix.
//! The clients run on their own runtime, independent of the server worker count.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use mount_rs_core::FsDriver;
use mount_rs_memfs::MemoryFs;
use mount_rs_nfs::rpc::RPC_SUCCESS;
use mount_rs_nfs::xdr::encode_xdr;
use mount_rs_nfs::{
    DirOpArgs, NF3REG, NFS_PROGRAM, NFS_V3, NFS3_OK, NFSPROC3_GETATTR, NFSPROC3_LOOKUP,
    NFSPROC3_READ, Nfs3Session, NfsServer, NfsServerOptions, Read3args, decode_reply, encode_call,
    frame_record, procedure_name, read_getattr_res, read_lookup_res, read_read_res, write_dir_op,
    write_read_args,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::oneshot;

const PAGE: usize = 4096;
const LARGE: usize = 1024 * 1024;

#[derive(Clone, Copy)]
struct Pipeline {
    depth: usize,
    window: bool,
}

impl Pipeline {
    fn threshold(self) -> usize {
        if self.window {
            (self.depth / 2).max(1)
        } else {
            1
        }
    }

    fn refill(self, free: usize, remaining: usize) -> usize {
        // Keep the first write immediate. Drain a short final group
        // without waiting for slots the client no longer needs.
        if free < self.threshold().min(remaining) {
            0
        } else {
            free.min(remaining)
        }
    }
}

#[derive(Clone)]
struct Probe {
    request: Vec<u8>,
    expected: Vec<u8>,
    read: bool,
}

impl Probe {
    // Use the public session and codecs outside the timed TCP loop. One
    // decoded reference lets us check every byte without allocating per RPC.
    async fn new(session: &Nfs3Session, op: u32, data: &[u8]) -> Self {
        let call = |proc, args: &[u8]| encode_call(1, NFS_PROGRAM, NFS_V3, proc, None, None, args);
        let lookup = call(
            NFSPROC3_LOOKUP,
            &encode_xdr(|w| {
                write_dir_op(
                    w,
                    &DirOpArgs {
                        dir: session.handles.encode(&session.handles.root()),
                        name: "data".into(),
                    },
                );
            }),
        );
        let answer = session
            .handle_call(&lookup, Default::default())
            .await
            .unwrap();
        let (_, mut body) = decode_reply(&answer).unwrap();
        let file = read_lookup_res(&mut body).unwrap().object.unwrap();
        let read = op == NFSPROC3_READ;
        let offset = if data.len() == LARGE { PAGE } else { 0 };
        let request = call(
            op,
            &encode_xdr(|w| {
                if read {
                    write_read_args(
                        w,
                        &Read3args {
                            file,
                            offset: offset as u64,
                            count: PAGE as u32,
                        },
                    );
                } else {
                    w.var_opaque(&file);
                }
            }),
        );
        let reply = session
            .handle_call(&request, Default::default())
            .await
            .unwrap();
        let (rpc, mut body) = decode_reply(&reply).unwrap();
        assert_eq!(rpc.accept_stat, Some(RPC_SUCCESS));
        let attrs = if read {
            let result = read_read_res(&mut body, PAGE).unwrap();
            assert_eq!(result.status, NFS3_OK);
            assert_eq!(result.eof, offset + PAGE == data.len());
            assert_eq!(result.count as usize, PAGE);
            assert_eq!(result.data, &data[offset..offset + PAGE]);
            result.attributes.unwrap()
        } else {
            let result = read_getattr_res(&mut body).unwrap();
            assert_eq!(result.status, NFS3_OK);
            result.attributes.unwrap()
        };
        body.end("reference").unwrap();
        assert_eq!((attrs.r#type, attrs.size), (NF3REG, data.len() as u64));
        Self {
            request: frame_record(&request).unwrap(),
            expected: frame_record(&reply).unwrap(),
            read,
        }
    }

    fn verify(&self, frame: &[u8]) -> u32 {
        assert_eq!(frame[..4], self.expected[..4], "wrong record marker");
        if self.read {
            // In the framed READ reply only XID and fattr3.atime can vary.
            assert!(frame[8..96] == self.expected[8..96]);
            assert!(u32::from_be_bytes(frame[100..104].try_into().unwrap()) < 1_000_000_000);
            assert!(frame[104..] == self.expected[104..], "wrong READ reply");
        } else {
            assert!(frame[8..] == self.expected[8..], "wrong GETATTR reply");
        }
        u32::from_be_bytes(frame[4..8].try_into().unwrap())
    }

    async fn client(
        self,
        addr: SocketAddr,
        first: usize,
        count: usize,
        pipeline: Pipeline,
        ready: oneshot::Sender<oneshot::Sender<()>>,
    ) -> (TcpStream, Instant, Vec<Duration>, Vec<Duration>) {
        let depth = pipeline.depth;
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        tcp.set_nodelay(true).unwrap();
        let mut pending = self.request.repeat(depth);
        let size = self.expected.len();
        let mut input = vec![0; depth * size];
        let warm = depth.max(64);
        let mut stamps = vec![None; count.max(warm)];
        let mut samples = Vec::with_capacity(stamps.len());
        let mut residence = if pipeline.window {
            vec![Duration::ZERO; stamps.len()]
        } else {
            Vec::new()
        };
        let mut run = async |base: usize, total: usize| {
            if pipeline.window {
                residence[..depth.min(total)].fill(Duration::ZERO);
            }
            let epoch = Instant::now();
            samples.clear();
            let (mut sent, mut held) = (0, 0);
            while samples.len() < total {
                let slots = depth - (sent - samples.len());
                let batch = pipeline.refill(slots, total - sent);
                if batch > 0 {
                    let output = &mut pending[..batch * self.request.len()];
                    for (i, frame) in output.chunks_exact_mut(self.request.len()).enumerate() {
                        let xid = u32::try_from(base + sent + i).unwrap();
                        frame[4..8].copy_from_slice(&xid.to_be_bytes());
                    }
                    stamps[sent..sent + batch].fill(Some(Instant::now()));
                    tcp.write_all(output).await.unwrap();
                    sent += batch;
                }
                let n = tcp.read(&mut input[held..]).await.unwrap();
                assert_ne!(n, 0, "server closed early");
                held += n;
                let used = held / size * size;
                for frame in input[..used].chunks_exact(size) {
                    let xid = self.verify(frame) as usize;
                    let idx = xid.checked_sub(base).expect("stale XID");
                    let start = stamps
                        .get_mut(idx)
                        .and_then(Option::take)
                        .expect("duplicate or unsent XID");
                    let finished = Instant::now();
                    if pipeline.window {
                        // Before completion k, only ordinals below k + depth
                        // could have been sent. This completion releases
                        // ordinal k + depth, regardless of reply ordering.
                        let elapsed = finished.duration_since(epoch);
                        let released = samples.len() + depth;
                        assert!(idx < released);
                        residence[idx] = elapsed - residence[idx];
                        if released < total {
                            residence[released] = elapsed;
                        }
                    }
                    samples.push(finished.duration_since(start));
                }
                input.copy_within(used..held, 0);
                held -= used;
            }
            assert_eq!((sent, held), (total, 0));
            Instant::now()
        };
        run(first, warm).await;
        let (go, gate) = oneshot::channel();
        ready.send(go).unwrap();
        gate.await.unwrap();
        let end = run(first + warm, count).await;
        residence.truncate(count);
        (tcp, end, samples, residence)
    }
}

async fn measure(
    clients: &Runtime,
    mode: &str,
    op: u32,
    sockets: usize,
    pipeline: Pipeline,
    total: usize,
    file_bytes: usize,
) {
    let depth = pipeline.depth;
    let fs = MemoryFs::empty();
    // A page-specific pattern catches a wrong offset even for full reads.
    let data: Vec<_> = (0..file_bytes).map(|i| (i + i / PAGE) as u8).collect();
    fs.write_file("/data", &data).await.unwrap();
    let server = NfsServer::new(
        fs,
        NfsServerOptions {
            bind: ([127, 0, 0, 1], 0).into(),
            max_in_flight: depth,
            ..Default::default()
        },
    );
    let addr = server.listen().await.unwrap();
    let probe = Probe::new(server.session(), op, &data).await;
    let count = total / sockets;
    let mut gates = Vec::new();
    let mut tasks = Vec::new();
    for lane in 0..sockets {
        let (ready, gate) = oneshot::channel();
        let first = 2 + lane * (depth.max(64) + count);
        tasks.push(clients.spawn(probe.clone().client(addr, first, count, pipeline, ready)));
        gates.push(gate.await.unwrap());
    }
    assert_eq!(server.connections(), sockets);
    let mut peers = Vec::with_capacity(sockets);
    let mut samples = Vec::with_capacity(total);
    let mut residence = if pipeline.window {
        Vec::with_capacity(total)
    } else {
        Vec::new()
    };
    let before = server.session().stats();
    let start = Instant::now();
    for gate in gates {
        gate.send(()).unwrap();
    }
    let mut end = start;
    for task in tasks {
        let (peer, finished, latencies, credit) = task.await.unwrap();
        peers.push(peer);
        end = end.max(finished);
        samples.extend(latencies);
        residence.extend(credit);
    }
    let after = server.session().stats();
    let name = procedure_name(NFS_PROGRAM, op);
    let key = format!("NFS:{name}");
    assert_eq!(samples.len(), total);
    assert_eq!(after.requests - before.requests, total as u64);
    assert_eq!(after.replies - before.replies, total as u64);
    assert_eq!(
        after.procedures[&key] - before.procedures[&key],
        total as u64
    );
    assert_eq!((after.errors, after.dropped), (0, 0));
    server.close().await.unwrap();
    assert_eq!(server.connections(), 0);
    for mut peer in peers {
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0, "extra reply");
    }
    samples.sort_unstable();
    let percentile = |p: usize| samples[(total * p).div_ceil(100) - 1].as_nanos();
    let extra = if pipeline.window {
        assert_eq!(residence.len(), total);
        residence.sort_unstable();
        let inclusive = |p: usize| residence[(total * p).div_ceil(100) - 1].as_nanos();
        assert!(inclusive(50) >= percentile(50) && inclusive(99) >= percentile(99));
        format!(
            ",window,{},{},{}",
            pipeline.threshold(),
            inclusive(50),
            inclusive(99)
        )
    } else {
        String::new()
    };
    let elapsed = end - start;
    println!(
        "{mode},{name},{file_bytes},{sockets},{depth},{total},{},{:.1},{},{},{},{}{extra}",
        elapsed.as_nanos(),
        total as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(99),
        total * probe.request.len(),
        total * probe.expected.len()
    );
}

fn runtime(workers: usize) -> Runtime {
    let mut builder = if workers == 0 {
        Builder::new_current_thread()
    } else {
        let mut builder = Builder::new_multi_thread();
        builder.worker_threads(workers);
        builder
    };
    builder.enable_all().build().unwrap()
}

fn run(full: bool, large: bool, window: bool) {
    let clients = runtime(4);
    let file_bytes = if large { LARGE } else { PAGE };
    let total = if full { 65_536 } else { 512 };
    let extra = if window {
        ",refill,refill_threshold,credit_p50_ns,credit_p99_ns"
    } else {
        ""
    };
    println!(
        "server,op,file_bytes,connections,depth,requests,elapsed_ns,rps,p50_ns,p99_ns,wire_in_bytes,wire_out_bytes{extra}"
    );
    for workers in [0, 1, 2, 4, 8] {
        if !full && matches!(workers, 2 | 8) {
            continue;
        }
        let server = runtime(workers);
        let mode = if workers == 0 {
            "current_thread".to_owned()
        } else {
            format!("multi_{workers}")
        };
        for sockets in [1, 4] {
            for depth in [1, 8, 32, 64, 128] {
                if !full && !matches!((sockets, depth), (1, 1) | (4, 8)) {
                    continue;
                }
                for op in [NFSPROC3_GETATTR, NFSPROC3_READ] {
                    let pipeline = Pipeline { depth, window };
                    let row = measure(&clients, &mode, op, sockets, pipeline, total, file_bytes);
                    server
                        .block_on(async {
                            tokio::time::timeout(Duration::from_secs(60), row).await
                        })
                        .expect("NFS TCP benchmark timed out");
                }
            }
        }
    }
}

fn main() {
    let mut full = None;
    let mut large = false;
    let mut window = false;
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "--full" | "--smoke" if full.is_none() => full = Some(arg == "--full"),
            "--large" if !large => large = true,
            "--window" if !window => window = true,
            _ => panic!("expected [--smoke | --full] [--large] [--window]"),
        }
    }
    run(full.unwrap_or(false), large, window);
}

#[test]
fn loopback_smoke() {
    run(false, false, false);
    run(false, true, false);
    run(false, true, true);
}

#[test]
fn refill_preserves_slots_and_progress_through_short_tails() {
    for depth in [1, 2, 3, 8, 31, 64, 128] {
        let immediate = Pipeline {
            depth,
            window: false,
        };
        let grouped = Pipeline {
            depth,
            window: true,
        };
        assert_eq!(immediate.refill(1, 125), 1);
        assert_eq!(grouped.refill(depth, 500), depth);
        assert_eq!(grouped.refill(1, 1), 1);
        for total in [1, 7, 63, 129, 257] {
            let mut sent = 0;
            for completed in 0..total {
                let free = depth - (sent - completed);
                sent += grouped.refill(free, total - sent);
                assert!(sent > completed && sent <= completed + depth && sent <= total);
            }
            assert_eq!(sent, total);
        }
    }
    let grouped = Pipeline {
        depth: 128,
        window: true,
    };
    assert_eq!(grouped.refill(63, 999), 0);
    assert_eq!(grouped.refill(64, 999), 64);
}
