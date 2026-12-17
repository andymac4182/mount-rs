//! Loopback NFS benchmarks. Use the release profile and select a test.
//! `bench_reply_writer_loopback` measures calls/s and p50 and p99
//! reply latency on one connection. `bench_live_clients` times admission,
//! checked RPCs and cleanup with 1,000 concurrent clients. For example,
//!
//! `./scripts/cargo-shared test --release --locked -p mount-rs-nfs --test bench_reply_writer -- --ignored --exact bench_live_clients --nocapture`

use std::time::{Duration, Instant};

use mount_rs_core::FsDriver;
use mount_rs_memfs::MemoryFs;
use mount_rs_nfs::constants::{
    MOUNT_PROGRAM, MOUNT_V3, MOUNTPROC3_MNT, MOUNTPROC3_NULL, NFS_PROGRAM, NFS_V3, NFS3_OK,
    NFSPROC3_LOOKUP, NFSPROC3_READ,
};
use mount_rs_nfs::protocol::{
    DirOpArgs, Read3args, read_lookup_res, read_mount_res, write_dir_op, write_read_args,
};
use mount_rs_nfs::xdr::encode_xdr;
use mount_rs_nfs::{
    NfsServer, NfsServerOptions, RecordAssembler, decode_reply, encode_call, frame_record,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn exchange(stream: &mut TcpStream, call: Vec<u8>) -> Vec<u8> {
    stream
        .write_all(&frame_record(&call).unwrap())
        .await
        .unwrap();
    let mut marker = [0_u8; 4];
    stream.read_exact(&mut marker).await.unwrap();
    let mut record = vec![0_u8; (u32::from_be_bytes(marker) & 0x7fff_ffff) as usize];
    stream.read_exact(&mut record).await.unwrap();
    record
}

/// Keep `depth` calls in flight until `total` replies have arrived. `frame`
/// is one framed call whose xid (bytes 4..8) is rewritten per call.
async fn closed_loop(
    stream: &mut TcpStream,
    name: &str,
    frame: &[u8],
    reply_bytes: usize,
    depth: usize,
    total: usize,
) {
    let mut sent_at = vec![Instant::now(); total];
    let mut latencies = Vec::with_capacity(total);
    let mut assembler = RecordAssembler::default();
    let mut buffer = vec![0_u8; 256 * 1024];
    let mut out = Vec::new();
    let mut sent = 0_usize;
    let started = Instant::now();
    let push = |out: &mut Vec<u8>, sent: &mut usize, sent_at: &mut Vec<Instant>| {
        let at = out.len();
        out.extend_from_slice(frame);
        out[at + 4..at + 8].copy_from_slice(&(*sent as u32).to_be_bytes());
        sent_at[*sent] = Instant::now();
        *sent += 1;
    };
    for _ in 0..depth.min(total) {
        push(&mut out, &mut sent, &mut sent_at);
    }
    stream.write_all(&out).await.unwrap();
    while latencies.len() < total {
        let count = stream.read(&mut buffer).await.unwrap();
        assert!(count > 0, "server closed the benchmark connection");
        out.clear();
        for record in assembler.push(&buffer[..count]).unwrap() {
            assert_eq!(record.len(), reply_bytes, "unexpected reply size");
            let xid = u32::from_be_bytes(record[..4].try_into().unwrap()) as usize;
            latencies.push(sent_at[xid].elapsed());
            if sent < total {
                push(&mut out, &mut sent, &mut sent_at);
            }
        }
        if !out.is_empty() {
            stream.write_all(&out).await.unwrap();
        }
    }
    let wall = started.elapsed();
    latencies.sort_unstable();
    println!(
        "writerbench call={name} depth={depth} calls/s={:.0} p50={:?} p99={:?}",
        total as f64 / wall.as_secs_f64(),
        latencies[total / 2],
        latencies[total * 99 / 100],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark"]
async fn bench_reply_writer_loopback() {
    const READ_BYTES: u32 = 32 * 1024;
    let fs = MemoryFs::empty();
    fs.write_file("/data", &vec![7_u8; READ_BYTES as usize])
        .await
        .unwrap();
    let server = NfsServer::new(fs, NfsServerOptions::default());
    let address = server.listen().await.unwrap();
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();

    let record = exchange(
        &mut stream,
        encode_call(
            1,
            MOUNT_PROGRAM,
            MOUNT_V3,
            MOUNTPROC3_MNT,
            None,
            None,
            &encode_xdr(|writer| writer.string("/")),
        ),
    )
    .await;
    let (_, mut body) = decode_reply(&record).unwrap();
    let root = read_mount_res(&mut body).unwrap().fh.unwrap();
    let record = exchange(
        &mut stream,
        encode_call(
            2,
            NFS_PROGRAM,
            NFS_V3,
            NFSPROC3_LOOKUP,
            None,
            None,
            &encode_xdr(|writer| {
                write_dir_op(
                    writer,
                    &DirOpArgs {
                        dir: root.clone(),
                        name: "data".to_owned(),
                    },
                )
            }),
        ),
    )
    .await;
    let (_, mut body) = decode_reply(&record).unwrap();
    let found = read_lookup_res(&mut body).unwrap();
    assert_eq!(found.status, NFS3_OK);
    let file = found.object.unwrap();

    let null = frame_record(&encode_call(
        0,
        MOUNT_PROGRAM,
        MOUNT_V3,
        MOUNTPROC3_NULL,
        None,
        None,
        &[],
    ))
    .unwrap();
    let read = frame_record(&encode_call(
        0,
        NFS_PROGRAM,
        NFS_V3,
        NFSPROC3_READ,
        None,
        None,
        &encode_xdr(|writer| {
            write_read_args(
                writer,
                &Read3args {
                    file: file.clone(),
                    offset: 0,
                    count: READ_BYTES,
                },
            )
        }),
    ))
    .unwrap();
    let null_reply = exchange(&mut stream, null[4..].to_vec()).await.len();
    let read_reply = exchange(&mut stream, read[4..].to_vec()).await.len();
    assert!(read_reply > READ_BYTES as usize);

    // Warm up the connection, the runtime and the allocator.
    closed_loop(&mut stream, "warmup", &null, null_reply, 16, 20_000).await;
    // `NFS_BENCH_DEPTHS=1,16` and `NFS_BENCH_ROUNDS=1` narrow a run, so that
    // two builds can be alternated quickly on a busy machine.
    let depths = match std::env::var("NFS_BENCH_DEPTHS") {
        Ok(list) => list
            .split(',')
            .map(|depth| depth.parse().unwrap())
            .collect(),
        Err(_) => vec![1_usize, 16, 64],
    };
    let rounds = std::env::var("NFS_BENCH_ROUNDS").map_or(3, |rounds| rounds.parse().unwrap());
    for round in 0..rounds {
        println!("writerbench round={round}");
        for &depth in &depths {
            let scale = if depth == 1 { 1 } else { 4 };
            closed_loop(
                &mut stream,
                "null",
                &null,
                null_reply,
                depth,
                30_000 * scale,
            )
            .await;
            closed_loop(
                &mut stream,
                "read32k",
                &read,
                read_reply,
                depth,
                15_000 * scale,
            )
            .await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Keep the whole set live and limit simultaneous connects so the
/// operating system's listen backlog does not determine the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "1,000 loopback clients need at least 2,048 free file descriptors"]
async fn bench_live_clients() {
    tokio::time::timeout(Duration::from_secs(90), live_clients())
        .await
        .expect("NFS clients failed to connect, complete RPC calls or close");
}

async fn live_clients() {
    const CLIENTS: usize = 1_000;
    const WAVE: usize = 32;
    const ROUNDS: usize = 4;

    let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
    let address = server.listen().await.unwrap();
    let mut sockets = Vec::with_capacity(CLIENTS);
    let start = Instant::now();
    while sockets.len() < CLIENTS {
        let count = WAVE.min(CLIENTS - sockets.len());
        let connections = (0..count)
            .map(|_| tokio::spawn(TcpStream::connect(address)))
            .collect::<Vec<_>>();
        for connection in connections {
            sockets.push(Some(connection.await.unwrap().unwrap()));
        }
        while server.connections() != sockets.len() {
            tokio::task::yield_now().await;
        }
    }
    let open = start.elapsed();
    let listed = server.clients().unwrap();
    assert_eq!(listed.len(), CLIENTS);
    for (index, client) in listed.iter().enumerate() {
        assert_eq!(client.id(), index as u64 + 1);
        assert!(!client.is_closed());
    }
    drop(listed);

    let mut xid = 0_u32;
    let service = Instant::now();
    for _ in 0..ROUNDS {
        for wave in sockets.chunks_mut(WAVE) {
            let mut calls = tokio::task::JoinSet::new();
            for (index, socket) in wave.iter_mut().enumerate() {
                let mut stream = socket.take().unwrap();
                xid += 1;
                calls.spawn(async move {
                    check_null_reply(&mut stream, xid).await;
                    (index, stream)
                });
            }
            while let Some(result) = calls.join_next().await {
                let (index, stream) = result.unwrap();
                wave[index] = Some(stream);
            }
        }
    }
    let service = service.elapsed();
    assert_eq!(xid as usize, CLIENTS * ROUNDS);
    assert_eq!(server.connections(), CLIENTS);
    let listed = server.clients().unwrap();
    assert_eq!(listed.len(), CLIENTS);
    let closing = Instant::now();
    drop(sockets);
    while server.connections() != 0 || !server.clients().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    let close = closing.elapsed();
    server.close().await.unwrap();
    assert!(listed.iter().all(|client| client.is_closed()));
    println!(
        "clients={CLIENTS} calls={xid} open_us={} service_us={} close_us={}",
        open.as_micros(),
        service.as_micros(),
        close.as_micros()
    );
}

async fn check_null_reply(stream: &mut TcpStream, xid: u32) {
    let call = encode_call(
        xid,
        MOUNT_PROGRAM,
        MOUNT_V3,
        MOUNTPROC3_NULL,
        None,
        None,
        &[],
    );
    let wire = if xid.is_multiple_of(3) {
        mount_rs_nfs::rpc::frame_fragments(&call, 7).unwrap()
    } else {
        frame_record(&call).unwrap()
    };
    stream.write_all(&wire).await.unwrap();
    let mut assembler = RecordAssembler::default();
    let mut buffer = [0_u8; 256];
    loop {
        let count = stream.read(&mut buffer).await.unwrap();
        assert_ne!(count, 0, "connection closed before NULL reply");
        let records = assembler.push(&buffer[..count]).unwrap();
        if !records.is_empty() {
            assert_eq!(records.len(), 1);
            assert_eq!(assembler.pending(), 0);
            let (reply, results) = decode_reply(&records[0]).unwrap();
            assert_eq!(reply.xid, xid);
            assert_eq!(reply.accept_stat, Some(0));
            results.end("NULL reply").unwrap();
            return;
        }
    }
}
