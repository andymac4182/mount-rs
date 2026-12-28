//! Synthetic timing of the actual v3 writer path. The observations and
//! pending handshake exist only in the unit test binary.
use super::*;
use crate::rpc::{RPC_SUCCESS, decode_reply, encode_call};
use mount_rs_core::drain_gate::{DrainGate, OwnedDrainShared};
use mount_rs_memfs::MemoryFs;
use std::cell::RefCell;
use std::sync::mpsc;
use tokio::sync::oneshot;

#[derive(Default)]
struct Trace {
    parked: Option<oneshot::Sender<()>>,
    waiting: Option<Instant>,
    admitted: Option<Instant>,
    clear_start: Option<Instant>,
    clear_end: Option<Instant>,
}

tokio::task_local! {
    static TRACE: RefCell<Trace>;
}

// Signal only after the real gate registered the writer's waker and
// returned Pending. Trying another read can itself wake a striped writer.
pub(super) async fn observe<F: Future>(write: F) -> F::Output {
    if TRACE
        .try_with(|t| t.borrow_mut().waiting = Some(Instant::now()))
        .is_err()
    {
        return write.await;
    }
    let mut write = std::pin::pin!(write);
    std::future::poll_fn(|cx| {
        let result = write.as_mut().poll(cx);
        if result.is_ready() {
            let now = Instant::now();
            TRACE.with(|t| t.borrow_mut().admitted = Some(now));
        } else if let Some(signal) = TRACE.with(|t| t.borrow_mut().parked.take()) {
            signal.send(()).expect("reader owner left");
        }
        result
    })
    .await
}

pub(super) fn clearing() {
    let _ = TRACE.try_with(|t| t.borrow_mut().clear_start = Some(Instant::now()));
}

pub(super) fn cleared() {
    let _ = TRACE.try_with(|t| t.borrow_mut().clear_end = Some(Instant::now()));
}

type Gate = Arc<DrainGate<8>>;
type Reader = (mpsc::SyncSender<Gate>, mpsc::Receiver<OwnedDrainShared<8>>);
const WORKERS: usize = 4;
const LIMIT: Duration = Duration::from_secs(5);

fn hold(gate: &Gate, readers: &[Reader; WORKERS]) -> [OwnedDrainShared<8>; WORKERS] {
    for (tx, _) in readers {
        tx.send(Arc::clone(gate)).unwrap();
    }
    std::array::from_fn(|i| readers[i].1.recv_timeout(LIMIT).unwrap())
}

struct Sample {
    submit_ns: u128,
    wait_ns: u128,
    resume_ns: u128,
    service_ns: u128,
    clear_ns: u128,
    join_ns: u128,
    total_ns: u128,
}

async fn sample(destroy: bool, readers: Option<&[Reader; WORKERS]>) -> Sample {
    let fs = MemoryFs::empty();
    fs.write_file("/victim", b"ready").await.unwrap();
    let session = Nfs3Session::new(fs.clone(), NfsSessionOptions::default());
    let args = crate::xdr::encode_xdr(|w| {
        write_dir_op(
            w,
            &DirOpArgs {
                dir: session.handles.encode(&session.handles.root()),
                name: "victim".to_owned(),
            },
        );
    });
    let lookup = encode_call(1, NFS_PROGRAM, NFS_V3, NFSPROC3_LOOKUP, None, None, &args);
    let remove = encode_call(2, NFS_PROGRAM, NFS_V3, NFSPROC3_REMOVE, None, None, &args);
    let reply = session
        .handle_call(&lookup, NfsRequestContext::default())
        .await
        .unwrap();
    let (rpc, mut body) = decode_reply(&reply).unwrap();
    assert_eq!((rpc.xid, rpc.accept_stat), (1, Some(RPC_SUCCESS)));
    let entry = read_lookup_res(&mut body).unwrap();
    assert_eq!(entry.status, NFS3_OK);
    let wire = entry.object.unwrap();
    body.end("LOOKUP").unwrap();

    let guards = readers.map(|pool| hold(&session.path_lock, pool));
    let (parked, waiting) = guards.is_some().then(oneshot::channel).unzip();
    let writer = session.clone();
    let trace = RefCell::new(Trace {
        parked,
        ..Trace::default()
    });
    let job = TRACE.scope(trace, async move {
        let result = if destroy {
            assert!(writer.destroy().await);
            None
        } else {
            Some(
                writer
                    .handle_call(&remove, NfsRequestContext::default())
                    .await
                    .unwrap(),
            )
        };
        let done = Instant::now();
        let trace = TRACE.with(RefCell::take);
        assert!(trace.parked.is_none(), "writer bypassed the held readers");
        (result, done, trace)
    });

    // Both cases spawn and join the same way. The single-thread runtime
    // cannot re-poll the writer between dropping guards and this timestamp.
    let submitted = Instant::now();
    let task = tokio::spawn(job);
    let released = if let Some(waiting) = waiting {
        waiting.await.expect("writer did not park");
        drop(guards);
        Some(Instant::now())
    } else {
        None
    };
    let (reply, done, trace) = task.await.unwrap();
    let joined = Instant::now();
    let queued = trace.waiting.unwrap();
    let granted = trace.admitted.unwrap();
    assert!(submitted <= queued && queued <= granted && granted <= done && done <= joined);
    let resume_ns = released.map_or(0, |stamp| {
        assert!(queued <= stamp && stamp <= granted);
        (granted - stamp).as_nanos()
    });

    let clear_ns = if destroy {
        let start = trace.clear_start.unwrap();
        let end = trace.clear_end.unwrap();
        assert!(granted <= start && start <= end && end <= done);
        assert!(reply.is_none() && session.destroyed());
        assert_eq!(fs.lstat("/victim").await.unwrap().size, 5);
        assert!(session.handles.decode(&wire).is_err());
        (end - start).as_nanos()
    } else {
        assert!(trace.clear_start.is_none() && trace.clear_end.is_none());
        let reply = reply.unwrap();
        let (rpc, mut body) = decode_reply(&reply).unwrap();
        assert_eq!((rpc.xid, rpc.accept_stat), (2, Some(RPC_SUCCESS)));
        assert_eq!(read_wcc_res(&mut body).unwrap().status, NFS3_OK);
        body.end("REMOVE").unwrap();
        assert_eq!(
            fs.lstat("/victim").await.unwrap_err().code,
            ErrorCode::Enoent
        );
        assert!(session.destroy().await);
        0
    };
    Sample {
        submit_ns: (queued - submitted).as_nanos(),
        wait_ns: (granted - queued).as_nanos(),
        resume_ns,
        service_ns: (done - granted).as_nanos(),
        clear_ns,
        join_ns: (joined - done).as_nanos(),
        total_ns: (joined - submitted).as_nanos(),
    }
}

// Reuse a fixed set of reader threads so their stripe choices stay stable.
// The test task owns every release, as in the earlier four-reader probe.
fn run_cases(measure: bool) {
    use std::task::{Context, Poll, Waker};

    std::thread::scope(|scope| {
        let workers: [Reader; WORKERS] = std::array::from_fn(|_| {
            let (ask, inbox) = mpsc::sync_channel::<Gate>(1);
            let (send, receive) = mpsc::sync_channel(1);
            scope.spawn(move || {
                while let Ok(gate) = inbox.recv() {
                    // No writer has been submitted yet. Require immediate
                    // reader admission rather than parking a helper thread.
                    let mut read = std::pin::pin!(gate.read_owned());
                    let Poll::Ready(guard) =
                        read.as_mut().poll(&mut Context::from_waker(Waker::noop()))
                    else {
                        panic!("unexpected contention on a fresh session");
                    };
                    send.send(guard).unwrap();
                }
            });
            (ask, receive)
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let (warm, count) = if measure { (128, 4096) } else { (0, 1) };
            if measure {
                println!(concat!(
                    "\nNFS_WRITER,arm,action,readers,index,submit_ns,wait_ns,",
                    "resume_ns,service_ns,clear_ns,join_ns,total_ns"
                ));
            }
            for destroy in [false, true] {
                for readers in [None, Some(&workers)] {
                    let mut rows = Vec::with_capacity(count);
                    for index in 0..warm + count {
                        let row = tokio::time::timeout(LIMIT, sample(destroy, readers))
                            .await
                            .expect("stalled NFS writer");
                        if index >= warm {
                            rows.push(row);
                        }
                    }
                    assert_eq!(rows.len(), count);
                    if measure {
                        let arm = if cfg!(feature = "sparse-handle-clear") {
                            "sparse"
                        } else {
                            "base"
                        };
                        let action = if destroy { "destroy" } else { "remove" };
                        let n = if readers.is_some() { WORKERS } else { 0 };
                        for (i, r) in rows.iter().enumerate() {
                            println!(
                                "NFS_WRITER,{arm},{action},{n},{i},{},{},{},{},{},{},{}",
                                r.submit_ns,
                                r.wait_ns,
                                r.resume_ns,
                                r.service_ns,
                                r.clear_ns,
                                r.join_ns,
                                r.total_ns
                            );
                        }
                    }
                }
            }
        });
    });
}

#[test]
fn writer_phase_boundaries() {
    run_cases(false);
}

#[test]
#[ignore = "local synthetic NFS writer timing"]
fn bench_writer_phases() {
    run_cases(true);
}
