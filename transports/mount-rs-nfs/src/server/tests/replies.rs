use super::*;

async fn ready_getattr_arguments() -> (NfsServer, Vec<u8>) {
    ready_file_arguments(b"abc").await
}

async fn ready_file_arguments(data: &[u8]) -> (NfsServer, Vec<u8>) {
    use crate::constants::{
        MOUNTPROC3_MNT, NFS_PROGRAM, NFS_V3, NFSPROC3_GETATTR, NFSPROC3_LOOKUP,
    };
    use crate::protocol::{DirOpArgs, read_lookup_res, read_mount_res, write_dir_op};
    use crate::xdr::encode_xdr;

    let fs = MemoryFs::empty();
    fs.write_file("/data", data).await.unwrap();
    let server = NfsServer::new(fs, NfsServerOptions::default());
    let session = server.session();
    let mount = encode_call(
        90,
        MOUNT_PROGRAM,
        MOUNT_V3,
        MOUNTPROC3_MNT,
        None,
        None,
        &encode_xdr(|writer| writer.string("/")),
    );
    let mounted = session
        .handle_call(&mount, NfsRequestContext::default())
        .await
        .unwrap();
    let root = read_mount_res(&mut decode_reply(&mounted).unwrap().1)
        .unwrap()
        .fh
        .unwrap();
    let lookup = encode_call(
        91,
        NFS_PROGRAM,
        NFS_V3,
        NFSPROC3_LOOKUP,
        None,
        None,
        &encode_xdr(|writer| {
            write_dir_op(
                writer,
                &DirOpArgs {
                    dir: root,
                    name: "data".into(),
                },
            )
        }),
    );
    let looked_up = session
        .handle_call(&lookup, NfsRequestContext::default())
        .await
        .unwrap();
    let file = read_lookup_res(&mut decode_reply(&looked_up).unwrap().1)
        .unwrap()
        .object
        .unwrap();
    let args = encode_xdr(|writer| writer.var_opaque(&file));
    let getattr = |id| encode_call(id, NFS_PROGRAM, NFS_V3, NFSPROC3_GETATTR, None, None, &args);
    // Bind and verify the retained provider before exercising the connection.
    session
        .handle_call(&getattr(92), NfsRequestContext::default())
        .await
        .unwrap();
    assert!(session.has_local_reads());
    assert!(session.try_local_read(&getattr(93)).is_some());

    (server, args)
}

#[derive(Default)]
struct ImmediateReplies(Arc<AtomicUsize>);

impl AsyncWrite for ImmediateReplies {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, _: &[u8]) -> Poll<io::Result<usize>> {
        panic!("cached GETATTR uses vectored replies")
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        // Model the cooperative check in Tokio's TCP poll_write_ready.
        std::task::ready!(tokio::task::coop::poll_proceed(cx)).made_progress();
        let len = bufs.iter().map(|b| b.len()).sum::<usize>();
        assert_eq!(len % 116, 0);
        self.0.fetch_add(len / 116, Ordering::Release);
        Poll::Ready(Ok(len))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn grouped_replies_publish_ready_work_before_another_task_gets_the_worker() {
    use crate::constants::{NFS_PROGRAM, NFS_V3, NFSPROC3_GETATTR};
    use tokio::task::coop::{consume_budget, has_budget_remaining};
    if RequestTrace::configured() {
        // Request tracing intentionally disables synchronous reads.
        return;
    }

    let (server, args) = ready_getattr_arguments().await;
    let mut input = Vec::new();
    for xid in 1..=8 {
        let call = encode_call(
            xid,
            NFS_PROGRAM,
            NFS_V3,
            NFSPROC3_GETATTR,
            None,
            None,
            &args,
        );
        input.extend(frame_record(&call).unwrap());
    }
    let before = server.session().stats().replies;
    let control = Arc::new(NfsConnectionControl::new());
    let writer = ImmediateReplies::default();
    let sent = Arc::clone(&writer.0);
    let mut connection = Box::pin(serve_connection(NfsConnectionRuntime {
        reader: FaultStream::new(input, None, None, None),
        writer,
        peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
        session: server.session.clone(),
        v4_session: server.v4_session.clone(),
        record_limit: DEFAULT_RECORD_LIMIT,
        max_in_flight: 16,
        hooks: NfsServerHooks::default(),
        reported: Arc::new(AtomicBool::new(false)),
        control: Arc::clone(&control),
    }));
    let sent_at_yield = Arc::clone(&sent);
    let (inspect, inspect_rx) = oneshot::channel();
    let (resume, resume_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        // Measure a fresh turn instead of assuming a Tokio budget size.
        let mut budget = 0;
        while has_budget_remaining() {
            assert!(budget < 4096);
            consume_budget().await;
            budget += 1;
        }
        assert!(budget >= 8);
        tokio::task::yield_now().await;
        // Leave just enough for a strict subset of the eight calls.
        for _ in 0..budget - 3 {
            consume_budget().await;
        }
        std::future::poll_fn(|cx| {
            assert!(connection.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(!has_budget_remaining());
        inspect.send(sent_at_yield.load(Ordering::Acquire)).unwrap();
        resume_rx.await.unwrap();
        connection.await;
    });
    let wait = Duration::from_secs(2);
    let immediately = timeout(wait, inspect_rx).await.unwrap().unwrap();
    // This task now owns the same thread. Keep the connection parked
    // until every reply ready at the yield point has been accounted for.
    let ready = (server.session().stats().replies - before) as usize;
    assert!(
        (1..8).contains(&ready),
        "test must interrupt the first group"
    );
    assert_eq!(immediately, ready, "a ready reply waited for the next turn");
    resume.send(()).unwrap();
    timeout(wait, async {
        while sent.load(Ordering::Acquire) < 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(sent.load(Ordering::Acquire), 8);
    control.stop();
    timeout(wait, task).await.unwrap().unwrap();
}

/// Limit each vectored write to one slice and each socket buffer to one
/// byte. The first group must occupy all slots while a marker is blocked.
struct MarkerWriter {
    output: tokio::io::DuplexStream,
    widest: Arc<AtomicUsize>,
}

impl AsyncWrite for MarkerWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().output).poll_write(cx, bytes)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.widest.fetch_max(buffers.len(), Ordering::Relaxed);
        self.poll_write(cx, &buffers[0])
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().output).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().output).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn grouped_replies_fill_slots_before_a_slow_marker_and_flush_before_a_fallback() {
    use crate::constants::{NFS_PROGRAM, NFS_V3, NFSPROC3_GETATTR};
    use crate::protocol::read_getattr_res;
    const SLOTS: usize = 3;
    let (server, args) = ready_getattr_arguments().await;
    let session = server.session();
    let getattr = |id| encode_call(id, NFS_PROGRAM, NFS_V3, NFSPROC3_GETATTR, None, None, &args);

    for cancel in [false, true] {
        let before = session.stats().requests;
        let mut input = Vec::new();
        for xid in 1..=4 {
            input.extend(frame_record(&getattr(xid)).unwrap());
        }
        // The last read-ready call must flush even though a spawned call
        // ends this socket read. There is no subsequent input to wake it.
        input.extend(null_call(5));
        let (output, mut peer) = tokio::io::duplex(1);
        let widest = Arc::new(AtomicUsize::new(0));
        let control = Arc::new(NfsConnectionControl::new());
        let task = tokio::spawn(serve_connection(NfsConnectionRuntime {
            reader: FaultStream::new(input, None, None, None),
            writer: MarkerWriter {
                output,
                widest: Arc::clone(&widest),
            },
            peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
            session: session.clone(),
            v4_session: server.v4_session.clone(),
            record_limit: DEFAULT_RECORD_LIMIT,
            max_in_flight: SLOTS,
            hooks: NfsServerHooks::default(),
            reported: Arc::new(AtomicBool::new(false)),
            control: Arc::clone(&control),
        }));
        let wait = Duration::from_secs(3);
        timeout(wait, async {
            while widest.load(Ordering::Relaxed) == 0
                || session.stats().requests < before + SLOTS as u64
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all permits must flush before the next reservation");
        if !RequestTrace::configured() {
            assert_eq!(widest.load(Ordering::Relaxed), SLOTS);
        }
        assert_eq!(session.stats().requests, before + SLOTS as u64);
        if !cancel {
            timeout(wait, async {
                let mut seen = [false; 5];
                for _ in 0..5 {
                    let mark = peer.read_u32().await.unwrap();
                    assert_ne!(mark & 0x8000_0000, 0);
                    let length = (mark & 0x7fff_ffff) as usize;
                    assert!(matches!(length, 24 | 112));
                    let mut payload = vec![0; length];
                    peer.read_exact(&mut payload).await.unwrap();
                    let (reply, mut body) = decode_reply(&payload).unwrap();
                    assert_eq!(reply.accept_stat, Some(0));
                    assert!((1..=5).contains(&reply.xid));
                    assert!(!std::mem::replace(&mut seen[reply.xid as usize - 1], true));
                    if reply.xid == 5 {
                        assert_eq!(length, 24);
                    } else {
                        assert_eq!(
                            read_getattr_res(&mut body)
                                .unwrap()
                                .attributes
                                .unwrap()
                                .size,
                            3
                        );
                    }
                }
                assert!(seen.into_iter().all(|present| present));
            })
            .await
            .expect("every reply must drain without more input");
        }
        control.stop();
        timeout(wait, task)
            .await
            .expect("blocked group must terminate")
            .unwrap();
        let mut remainder = Vec::new();
        timeout(wait, peer.read_to_end(&mut remainder))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(remainder.len(), usize::from(cancel));
        assert_eq!(
            session.stats().requests - before,
            if cancel { SLOTS as u64 } else { 5 }
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn grouped_replies_allow_only_the_first_write_at_the_budget_boundary() {
    use tokio::task::coop::{consume_budget, has_budget_remaining};
    tokio::spawn(async move {
        let (output, mut peer) = tokio::io::duplex(64);
        let mut writer = MarkerWriter {
            output,
            widest: Arc::new(AtomicUsize::new(0)),
        };
        let mut sent = 0;
        let mut steps = 0;
        while has_budget_remaining() {
            assert!(steps < 4096);
            consume_budget().await;
            steps += 1;
        }
        let mut write = |cx: &mut Context<'_>, sent: &mut usize| {
            let mut slices = [io::IoSlice::new(b"mark"), io::IoSlice::new(b"payload")];
            poll_slices(cx, &mut writer, &mut slices, sent)
        };
        std::future::poll_fn(|cx| {
            assert!(write(cx, &mut sent).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(sent, 4, "only the first slice may precede the yield");
        assert!(!has_budget_remaining());
        tokio::task::yield_now().await;
        std::future::poll_fn(|cx| write(cx, &mut sent))
            .await
            .unwrap();
        assert_eq!(sent, 11);
        let mut wire = [0; 11];
        peer.read_exact(&mut wire).await.unwrap();
        assert_eq!(&wire, b"markpayload");
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn exhausted_owner_yields_before_the_queued_group_and_recycles_the_first_buffer() {
    use tokio::task::coop::{consume_budget, has_budget_remaining};
    struct PauseOnce(bool, ImmediateReplies);
    impl AsyncWrite for PauseOnce {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            panic!("expected a vectored reply")
        }
        fn is_write_vectored(&self) -> bool {
            true
        }
        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            if !self.0 {
                self.0 = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Pin::new(&mut self.1).poll_write_vectored(cx, bufs)
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    for cancel in [true, false] {
        tokio::spawn(async move {
            let seen = Arc::new(AtomicUsize::new(0));
            let replies = Arc::new(ReplyWriter::new(
                PauseOnce(false, ImmediateReplies(seen.clone())),
                5,
                NfsServerHooks::default(),
                Arc::new(AtomicBool::new(false)),
                "127.0.0.1".to_owned(),
                Arc::new(Notify::new()),
            ));
            let mut first = Vec::with_capacity(2);
            let mut next = Vec::with_capacity(3);
            for index in 0..5 {
                let reply = replies
                    .reserve()
                    .await
                    .unwrap()
                    .prepare(
                        ReplyBytes::Inline([7; 116]),
                        RequestTrace::new("nfs", "rpc"),
                        String::new(),
                    )
                    .unwrap();
                if index < 2 {
                    first.push(reply);
                } else {
                    next.push(reply);
                }
            }
            let storage = first.as_ptr() as usize;
            let mut owner = Box::pin(replies.enqueue(Submission::Batch(&mut first)));
            std::future::poll_fn(|cx| {
                assert!(owner.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            replies.enqueue(Submission::Batch(&mut next)).await;
            assert!(next.is_empty());
            assert_eq!(seen.load(Ordering::Acquire), 0);
            assert_eq!(replies.permits.available_permits(), 0);
            let channel = replies.queue.upgrade().unwrap().channel();

            // The first group gets its bounded write. Receiving the
            // second group has to wait for a fresh cooperative turn.
            let mut steps = 0;
            while has_budget_remaining() {
                assert!(steps < 4096);
                consume_budget().await;
                steps += 1;
            }
            std::future::poll_fn(|cx| {
                assert!(owner.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(!has_budget_remaining());
            assert_eq!(seen.load(Ordering::Acquire), 2);
            assert_eq!(replies.pending.load(Ordering::Acquire), 3);
            assert_eq!(replies.permits.available_permits(), 2);
            if cancel {
                drop(owner);
                assert!(channel.sender.is_closed());
                assert!(replies.idle.load().is_none());
                assert_eq!(seen.load(Ordering::Acquire), 2);
            } else {
                tokio::task::yield_now().await;
                timeout(Duration::from_secs(2), owner).await.unwrap();
                assert_eq!(replies.pending.load(Ordering::Acquire), 0);
                assert_eq!(seen.load(Ordering::Acquire), 5);
                assert!(replies.idle.load().is_some());
            }
            assert_eq!(replies.permits.available_permits(), 5);
            assert!(first.is_empty());
            assert_eq!(first.as_ptr() as usize, storage);
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn grouped_replies_recycle_one_vector_without_parking_a_second_on_the_socket() {
    let replies = Arc::new(ReplyWriter::new(
        ReplyProbe {
            width: usize::MAX,
            ..ReplyProbe::default()
        },
        REPLY_BATCH,
        NfsServerHooks::default(),
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1".to_owned(),
        Arc::new(Notify::new()),
    ));
    let mut batch = Vec::with_capacity(REPLY_BATCH);
    let storage = batch.as_ptr() as usize;
    for _ in 0..3 {
        for _ in 0..REPLY_BATCH {
            let permit = replies.reserve().await.unwrap();
            let reply = permit
                .prepare(
                    ReplyBytes::Inline([7; 116]),
                    RequestTrace::new("nfs", "rpc"),
                    String::new(),
                )
                .unwrap();
            batch.push(reply);
        }
        replies.enqueue(Submission::Batch(&mut batch)).await;
        assert!(batch.is_empty());
        assert_eq!(batch.as_ptr() as usize, storage);
        assert_eq!(replies.permits.available_permits(), REPLY_BATCH);
        assert_eq!(replies.idle.load().as_ref().unwrap().batch.capacity(), 0);
    }
}

#[tokio::test]
async fn grouped_replies_join_a_writer_paused_inside_a_marker_and_cancel_together() {
    use std::task::Waker;

    for cancel in [false, true] {
        let writer = ReplyProbe {
            width: 2,
            wait: true,
            ..ReplyProbe::default()
        };
        let replies = Arc::new(ReplyWriter::new(
            writer,
            5,
            NfsServerHooks::default(),
            Arc::new(AtomicBool::new(false)),
            "127.0.0.1".to_owned(),
            Arc::new(Notify::new()),
        ));
        let mut expected = Vec::new();
        let mut batch = Vec::new();
        for id in 0..5u32 {
            let bytes = id.to_be_bytes().to_vec();
            expected.extend(frame_record(&bytes).unwrap());
            batch.push(
                replies
                    .reserve()
                    .await
                    .unwrap()
                    .prepare(bytes, RequestTrace::new("nfs", "rpc"), String::new())
                    .unwrap(),
            );
        }
        let last = batch.pop().unwrap();
        let mut second = batch.split_off(2);

        let mut owner = Box::pin(replies.enqueue(Submission::Batch(&mut batch)));
        assert!(
            owner
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(replies.idle.load().is_none());
        replies.enqueue(Submission::Batch(&mut second)).await;
        replies.enqueue(Submission::One(last)).await;
        assert!(second.is_empty());
        assert_eq!(replies.pending.load(Ordering::Acquire), 5);
        assert_eq!(replies.permits.available_permits(), 0);

        if cancel {
            drop(owner);
            assert!(replies.queue.upgrade().is_none());
        } else {
            timeout(Duration::from_secs(2), owner).await.unwrap();
            assert_eq!(replies.pending.load(Ordering::Acquire), 0);
            let socket = replies.idle.load();
            assert_eq!(socket.as_ref().unwrap().writer.bytes, expected);
        }
        assert_eq!(replies.permits.available_permits(), 5);
    }
}

#[test]
fn vectored_reply_keeps_getattr_inline_and_matches_scalar_wire() {
    let (mark, body) = prepare_reply(ReplyBytes::Inline([5; 116]), true).unwrap();
    assert_eq!(mark, crate::rpc::record_mark(112).unwrap());
    assert!(matches!(body, ReplyBytes::Inline(_)));
    let expected = frame_record(&[5; 112]).unwrap();
    assert_eq!(body.parts().0, &expected[4..]);
    assert_eq!(body.vectored_parts(&mark), (expected.as_slice(), &[][..]));
    let (mark, contiguous) = prepare_reply(ReplyBytes::Inline([5; 116]), false).unwrap();
    assert!(matches!(contiguous, ReplyBytes::Inline(_)));
    assert_eq!(scalar_frame(&contiguous, &mark), expected.as_slice());
}

#[test]
fn scalar_page_keeps_the_queued_allocation_and_exact_wire_length() {
    let attr = crate::protocol::read_fattr(&mut crate::xdr::XdrReader::new(&[0; 84])).unwrap();
    for n in [0, 1, 27, 33, 257, 512, 513, 4032, 4033, 4095, 4096] {
        let data = vec![0xa7; n];
        let body = ReplyBytes::read_slice(19, &data, &attr, true);
        let expected = body.framed().unwrap();
        let original = body.parts().0.as_ptr();
        let (mark, scalar) = prepare_reply(body, false).unwrap();
        let frame = scalar_frame(&scalar, &mark);
        assert_eq!(frame, expected.as_slice());
        if n == 4096 {
            assert!(matches!(scalar, ReplyBytes::Page(_)));
            assert_eq!(frame[4..].as_ptr(), original);
        } else if n >= 33 {
            assert!(matches!(scalar, ReplyBytes::Tail(_)));
            assert_eq!(frame[4..].as_ptr(), original);
        }
    }
}

#[test]
fn reply_parts_keep_the_original_allocation_and_the_scalar_wire_image() {
    let body = vec![7; 4096];
    let original = body.as_ptr();
    let expected = frame_record(&body).unwrap();
    let (mark, bytes) = prepare_reply(body, true).unwrap();
    assert_eq!(bytes.parts().0.as_ptr(), original);
    assert_eq!(mark, expected[..4]);
    assert_eq!(bytes.parts(), (&expected[4..], &[][..]));
    assert_eq!(
        bytes.vectored_parts(&mark),
        (&expected[..4], &expected[4..])
    );
    assert_eq!(bytes.vectored_parts(&mark).1.as_ptr(), original);
    let (mark, contiguous) = prepare_reply(bytes, false).unwrap();
    assert_eq!(contiguous.parts(), (&expected[..], &[][..]));
    assert_eq!(scalar_frame(&contiguous, &mark), expected.as_slice());
}

#[derive(Default)]
struct ReplyProbe {
    bytes: Vec<u8>,
    width: usize,
    wait: bool,
    blocked_flush: bool,
}

impl AsyncWrite for ReplyProbe {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        panic!("expected a vectored write")
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let probe = self.get_mut();
        probe.wait = !probe.wait;
        if probe.wait {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let mut left = probe.width;
        for bytes in buffers {
            let n = left.min(bytes.len());
            probe.bytes.extend_from_slice(&bytes[..n]);
            left -= n;
            if left == 0 {
                break;
            }
        }
        Poll::Ready(Ok(probe.width - left))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.blocked_flush {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn reply_parts_keep_exact_shared_ranges_through_short_writes_and_flush() {
    use std::task::Waker;
    let bytes = Arc::new((0..4104).map(|n| (n % 251) as u8).collect::<Vec<_>>());
    let shared = || ReplyBytes::Shared {
        header: [4; 132],
        data: mount_rs_core::ReadRange::new(Arc::clone(&bytes), 4, 4096).unwrap(),
    };
    let mut reference = vec![4; 128];
    reference.extend_from_slice(&bytes[4..4100]);
    let expected = frame_record(&reference).unwrap();
    let (mark, scalar) = prepare_reply(shared(), false).unwrap();
    assert_eq!(scalar.parts(), (&expected[..], &[][..]));
    assert_eq!(scalar_frame(&scalar, &mark), expected.as_slice());
    assert_eq!(Arc::strong_count(&bytes), 1);

    let permits = Arc::new(Semaphore::new(3));
    let mut batch = Vec::new();
    let mut all = Vec::new();
    for reply in [shared(), ReplyBytes::Inline([9; 116]), shared()] {
        if matches!(&reply, ReplyBytes::Shared { .. }) {
            all.extend_from_slice(&expected);
        } else {
            all.extend(frame_record(&[9; 112]).unwrap());
        }
        let (mark, bytes) = prepare_reply(reply, true).unwrap();
        batch.push(QueuedReply {
            mark,
            bytes,
            diagnostic: None,
            _permit: permits.clone().try_acquire_owned().unwrap(),
        });
    }
    let (head, tail) = batch[0].bytes.vectored_parts(&batch[0].mark);
    assert_eq!(head, &expected[..132]);
    assert_eq!(tail.as_ptr(), bytes[4..].as_ptr());
    assert_eq!(batch[0].bytes.parts().1.as_ptr(), bytes[4..].as_ptr());
    for width in [
        1,
        3,
        4,
        5,
        115,
        116,
        117,
        128,
        131,
        132,
        133,
        4096,
        4227,
        4228,
        4229,
        usize::MAX,
    ] {
        let mut probe = ReplyProbe {
            width,
            ..ReplyProbe::default()
        };
        write_frames(&mut probe, &batch, true).await.unwrap();
        assert_eq!(probe.bytes, all, "width {width}");
        probe.bytes.clear();
        write_frames(&mut probe, &batch[..1], true).await.unwrap();
        assert_eq!(probe.bytes, expected);
    }
    drop(batch);
    assert_eq!(Arc::strong_count(&bytes), 1);

    let replies = Arc::new(ReplyWriter::new(
        ReplyProbe {
            width: usize::MAX,
            wait: true,
            blocked_flush: true,
            ..ReplyProbe::default()
        },
        1,
        NfsServerHooks::default(),
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1".to_owned(),
        Arc::new(Notify::new()),
    ));
    let queued = replies
        .reserve()
        .await
        .unwrap()
        .prepare(shared(), RequestTrace::new("nfs", "rpc"), String::new())
        .unwrap();
    let mut task = Box::pin(replies.enqueue(Submission::One(queued)));
    assert!(
        task.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(Arc::strong_count(&bytes), 2);
    assert_eq!(replies.permits.available_permits(), 0);
    drop(task);
    assert_eq!(Arc::strong_count(&bytes), 1);
    assert_eq!(replies.permits.available_permits(), 1);
}

#[tokio::test]
async fn grouped_replies_resume_mixed_widths_and_release_a_cancelled_full_group() {
    use std::task::Waker;

    let n = READY_BATCH;
    let data = Arc::new(vec![0x5a; 12]);
    let shared = || ReplyBytes::Shared {
        header: [0x15; 132],
        data: mount_rs_core::ReadRange::new(Arc::clone(&data), 0, 12).unwrap(),
    };
    let replies = Arc::new(ReplyWriter::new(
        ReplyProbe {
            width: usize::MAX,
            wait: true,
            blocked_flush: true,
            ..ReplyProbe::default()
        },
        n * 2,
        NfsServerHooks::default(),
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1".to_owned(),
        Arc::new(Notify::new()),
    ));
    let mut main = Vec::new();
    let mut queued = Vec::new();
    let mut expected = Vec::new();
    for i in 0..n {
        let body = if i % 3 == 0 {
            shared()
        } else if i % 3 == 1 {
            ReplyBytes::Inline([i as u8; 116])
        } else {
            vec![i as u8; i % 17].into()
        };
        expected.extend(body.framed().unwrap());
        main.push(
            replies
                .reserve()
                .await
                .unwrap()
                .prepare(body, RequestTrace::new("nfs", "rpc"), String::new())
                .unwrap(),
        );
        queued.push(
            replies
                .reserve()
                .await
                .unwrap()
                .prepare(shared(), RequestTrace::new("nfs", "rpc"), String::new())
                .unwrap(),
        );
        if matches!(
            i + 1,
            1 | 2 | 8 | 9 | 16 | 17 | 32 | 33 | 64 | 65 | 96 | 97 | 128
        ) {
            let mut writer = ReplyProbe {
                width: 23,
                ..ReplyProbe::default()
            };
            write_frames(&mut writer, &main, true).await.unwrap();
            assert_eq!(writer.bytes, expected);
        }
    }
    assert_eq!(replies.permits.available_permits(), 0);
    let mut owner = Box::pin(replies.enqueue(Submission::Batch(&mut main)));
    assert!(
        owner
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    replies.enqueue(Submission::Batch(&mut queued)).await;
    assert!(queued.is_empty());
    assert_eq!(replies.pending.load(Ordering::Acquire), n * 2);
    assert_eq!(replies.permits.available_permits(), 0);
    drop(owner);
    assert_eq!(replies.permits.available_permits(), n * 2);
    assert_eq!(Arc::strong_count(&data), 1);
}

#[tokio::test]
async fn queued_group_keeps_worker_limit_after_a_full_ready_group() {
    use std::task::Waker;

    #[derive(Default)]
    struct BatchProbe {
        bytes: Vec<u8>,
        groups: Vec<usize>,
        blocked_once: bool,
    }
    impl AsyncWrite for BatchProbe {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            panic!("expected a vectored socket")
        }
        fn is_write_vectored(&self) -> bool {
            true
        }
        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            parts: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            if !self.blocked_once {
                self.blocked_once = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let before = self.bytes.len();
            self.groups.push(parts.len());
            for part in parts {
                // Each inline GETATTR is sent as a single slice.
                assert_eq!(part.len(), 116);
                self.bytes.extend_from_slice(part);
            }
            Poll::Ready(Ok(self.bytes.len() - before))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    let n = READY_BATCH;
    let replies = Arc::new(ReplyWriter::new(
        BatchProbe::default(),
        2 * n,
        NfsServerHooks::default(),
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1".to_owned(),
        Arc::new(Notify::new()),
    ));
    let mut expected = Vec::new();
    let mut owner_group = Vec::with_capacity(n);
    let mut queued_group = Vec::with_capacity(n);
    for i in 0..2 * n {
        let reply = ReplyBytes::Inline([i as u8; 116]);
        expected.extend(reply.framed().unwrap());
        let slot = replies
            .reserve()
            .await
            .unwrap()
            .prepare(reply, RequestTrace::new("nfs", "rpc"), String::new())
            .unwrap();
        if i < n {
            owner_group.push(slot);
        } else {
            queued_group.push(slot);
        }
    }
    let mut owner = Box::pin(replies.enqueue(Submission::Batch(&mut owner_group)));
    assert!(
        owner
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    replies.enqueue(Submission::Batch(&mut queued_group)).await;
    assert_eq!(replies.pending.load(Ordering::Acquire), 2 * n);
    assert_eq!(replies.permits.available_permits(), 0);
    owner.await;
    let socket = replies.idle.load();
    let probe = &socket.as_ref().unwrap().writer;
    assert_eq!(probe.bytes, expected);
    assert_eq!(probe.groups[0], n);
    assert!(
        probe.groups[1..]
            .iter()
            .all(|w| (1..=REPLY_BATCH).contains(w))
    );
    assert_eq!(probe.groups[1..].iter().sum::<usize>(), n);
    assert_eq!(replies.pending.load(Ordering::Acquire), 0);
    assert_eq!(replies.permits.available_permits(), 2 * n);
}

#[tokio::test]
async fn reply_parts_resume_inside_markers_payloads_and_across_empty_frames() {
    let permits = Arc::new(Semaphore::new(REPLY_BATCH));
    let mut batch = Vec::new();
    let mut expected = Vec::new();
    for i in 0..REPLY_BATCH {
        let body = vec![i as u8; (i * 11) % 17];
        expected.extend(frame_record(&body).unwrap());
        let (mark, bytes) = prepare_reply(body, true).unwrap();
        batch.push(QueuedReply {
            mark,
            bytes,
            diagnostic: None,
            _permit: permits.clone().try_acquire_owned().unwrap(),
        });
    }
    for width in [1, 2, 3, 4, 5, 7, 11, 31, 64, usize::MAX] {
        let mut writer = ReplyProbe {
            width,
            ..ReplyProbe::default()
        };
        write_frames(&mut writer, &batch, true).await.unwrap();
        assert_eq!(writer.bytes, expected, "width {width}");
        writer.bytes.clear();
        write_frames(&mut writer, &batch[..1], true).await.unwrap();
        assert_eq!(writer.bytes, expected[..4]);
    }
    let mut writer = ReplyProbe::default();
    assert_eq!(
        write_frames(&mut writer, &batch, true)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::WriteZero
    );
}

#[tokio::test]
async fn reply_parts_create_the_mailbox_channel_only_on_competing_sends() {
    use std::task::Waker;
    let make = |blocked_flush| {
        Arc::new(ReplyWriter::new(
            ReplyProbe {
                width: usize::MAX,
                blocked_flush,
                ..ReplyProbe::default()
            },
            3,
            NfsServerHooks::default(),
            Arc::new(AtomicBool::new(false)),
            "127.0.0.1".to_owned(),
            Arc::new(Notify::new()),
        ))
    };
    let submit = |permit: ReplyPermit<ReplyProbe>| {
        permit.send(vec![7; 12], RequestTrace::new("nfs", "rpc"), String::new())
    };

    let ready = make(false);
    for _ in 0..64 {
        submit(ready.reserve().await.unwrap()).await;
    }
    assert!(ready.queue.upgrade().unwrap().0.load().is_none());
    assert_eq!(ready.permits.available_permits(), 3);

    for contested in [false, true] {
        let waiting = make(true);
        let mut owner = Box::pin(submit(waiting.reserve().await.unwrap()));
        assert!(
            owner
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(waiting.queue.upgrade().unwrap().0.load().is_none());
        if contested {
            submit(waiting.reserve().await.unwrap()).await;
            assert!(waiting.queue.upgrade().unwrap().0.load().is_some());
            assert_eq!(waiting.permits.available_permits(), 1);
        }
        drop(owner);
        assert!(waiting.queue.upgrade().is_none());
        assert_eq!(waiting.permits.available_permits(), 3);
        submit(waiting.reserve().await.unwrap()).await;
        assert_eq!(waiting.permits.available_permits(), 3);
        assert!(waiting.queue.upgrade().is_none());
    }
}

#[test]
fn reply_parts_concurrent_first_senders_install_one_receiver() {
    let queue = ReplyMailbox::default();
    let barrier = std::sync::Barrier::new(5);
    let channels = std::thread::scope(|scope| {
        let callers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    queue.channel()
                })
            })
            .collect();
        barrier.wait();
        callers
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });
    let receiver = queue.receiver();
    for channel in &channels {
        assert!(Arc::ptr_eq(channel, &channels[0]));
        assert!(!channel.sender.is_closed());
    }
    drop(receiver);
    assert!(channels.iter().all(|channel| channel.sender.is_closed()));
}

#[tokio::test]
async fn reply_parts_keep_every_permit_through_a_stalled_flush_or_abort() {
    use std::task::Waker;
    let writer = ReplyProbe {
        width: usize::MAX,
        wait: true,
        blocked_flush: true,
        ..ReplyProbe::default()
    };
    let replies = Arc::new(ReplyWriter::new(
        writer,
        2,
        NfsServerHooks::default(),
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1".to_owned(),
        Arc::new(Notify::new()),
    ));
    let make = |permit: ReplyPermit<ReplyProbe>| {
        permit.send(
            vec![3; 4096],
            RequestTrace::new("nfs", "rpc"),
            String::new(),
        )
    };
    let mut first = Box::pin(make(replies.reserve().await.unwrap()));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    make(replies.reserve().await.unwrap()).await;
    assert_eq!(replies.pending.load(Ordering::Acquire), 2);
    assert_eq!(replies.permits.available_permits(), 0);
    drop(first);
    assert!(replies.queue.upgrade().is_none());
    assert_eq!(replies.permits.available_permits(), 2);
}

#[tokio::test]
async fn cancelling_before_the_first_dequeue_releases_other_producers_slots() {
    use std::task::Waker;
    for interrupted in [1usize, 2, 0] {
        let replies = Arc::new(ReplyWriter::new(
            ReplyProbe {
                width: usize::MAX,
                blocked_flush: true,
                ..ReplyProbe::default()
            },
            4,
            NfsServerHooks::default(),
            Arc::new(AtomicBool::new(false)),
            "127.0.0.1".to_owned(),
            Arc::new(Notify::new()),
        ));
        let prepare = |slot: ReplyPermit<ReplyProbe>| {
            slot.prepare(vec![7; 12], RequestTrace::new("nfs", "rpc"), String::new())
                .unwrap()
        };
        let mut owner =
            Box::pin(replies.enqueue(Submission::One(prepare(replies.reserve().await.unwrap()))));
        assert!(
            owner
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        // Split a competing enqueue at three scheduling points. The
        // producer can be preempted after upgrading the mailbox, after
        // resolving a channel, or halfway through a grouped publication.
        let delayed = prepare(replies.reserve().await.unwrap());
        let count = 1 + usize::from(interrupted == 2);
        assert_eq!(replies.pending.fetch_add(count, Ordering::AcqRel), 1);
        let mut mailbox = Some(replies.queue.upgrade().unwrap());
        let channel = (interrupted > 0).then(|| mailbox.take().unwrap().channel());
        if interrupted == 2 {
            replies.post(
                channel.as_deref(),
                prepare(replies.reserve().await.unwrap()),
            );
        }
        if interrupted > 0 {
            // A different producer has fully published and returned.
            replies
                .enqueue(Submission::One(prepare(replies.reserve().await.unwrap())))
                .await;
            assert_eq!(replies.permits.available_permits(), 2 - interrupted);
        }
        drop(owner);
        // The interrupted producer still owns its own reply. Its local
        // channel reference must not retain any previously posted frame.
        assert_eq!(
            replies.permits.available_permits(),
            3,
            "paused at {interrupted}"
        );
        let channel = channel.unwrap_or_else(|| mailbox.take().unwrap().channel());
        assert!(channel.sender.is_closed(), "paused at {interrupted}");
        replies.post(Some(&channel), delayed);
        assert_eq!(replies.permits.available_permits(), 4);
        assert!(replies.pending.load(Ordering::Acquire) > 0);
        assert!(replies.idle.load().is_none());
    }
}

#[tokio::test]
async fn cancelling_a_writer_waiting_for_publication_keeps_late_senders_off_the_lost_socket() {
    use std::task::Waker;

    let (writer, mut peer) = tokio::io::duplex(1);
    let replies = Arc::new(ReplyWriter::new(
        writer,
        3,
        NfsServerHooks::default(),
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1".to_owned(),
        Arc::new(Notify::new()),
    ));
    let send = |permit: ReplyPermit<tokio::io::DuplexStream>| {
        permit.send(vec![1; 2], RequestTrace::new("nfs", "rpc"), String::new())
    };
    let mut owner = Box::pin(send(replies.reserve().await.unwrap()));
    let delayed = replies.reserve().await.unwrap();
    let late = replies.reserve().await.unwrap();
    let wait = Duration::from_secs(2);
    assert!(
        owner
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );

    // A producer on another worker has counted its frame but has
    // not published it yet. Finish the owner's frame so the socket
    // is now suspended in recv_many with only the producer counted.
    let delayed = delayed
        .prepare(vec![2; 2], RequestTrace::new("nfs", "rpc"), String::new())
        .unwrap();
    assert_eq!(replies.pending.fetch_add(1, Ordering::AcqRel), 1);
    for _ in 0..8 {
        if replies.pending.load(Ordering::Acquire) == 1 {
            break;
        }
        timeout(wait, peer.read_u8()).await.unwrap().unwrap();
        assert!(
            owner
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    assert_eq!(replies.pending.load(Ordering::Acquire), 1);
    assert_eq!(replies.permits.available_permits(), 1);
    drop(owner);
    assert!(replies.queue.upgrade().is_none());

    // The interrupted send fails. One more admitted call completes
    // after shutdown. It must release its slot without taking a socket.
    replies.post(None, delayed);
    assert_eq!(replies.permits.available_permits(), 2);
    timeout(wait, send(late)).await.unwrap();
    assert_eq!(replies.permits.available_permits(), 3);
    assert_eq!(replies.pending.load(Ordering::Acquire), 1);
    assert!(replies.idle.load().is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn paused_pages_cannot_reenter_the_recycler_before_flush_or_cancel() {
    paused_recycling::<4096>(4229, 64).await;
}

#[tokio::test(flavor = "current_thread")]
async fn paused_tails_cannot_reenter_the_recycler_before_flush_or_cancel() {
    paused_recycling::<257>(393, 64).await;
}

async fn paused_recycling<const LEN: usize>(second_marker: usize, recycled: usize) {
    use std::task::Waker;

    let attr = crate::protocol::read_fattr(&mut crate::xdr::XdrReader::new(&[0; 84])).unwrap();
    let page = |i: usize| ReplyBytes::read_slice(i as u32, &[i as u8; LEN], &attr, true);
    let address = |body: &ReplyBytes| body.parts().0.as_ptr() as usize;
    let n = 64;
    assert!(n <= READY_BATCH);
    for stopped_in_flush in [false, true] {
        let replies = Arc::new(ReplyWriter::new(
            ReplyProbe {
                width: if stopped_in_flush {
                    usize::MAX
                } else {
                    second_marker
                },
                wait: true,
                blocked_flush: true,
                ..ReplyProbe::default()
            },
            n * 2,
            NfsServerHooks::default(),
            Arc::new(AtomicBool::new(false)),
            "127.0.0.1".to_owned(),
            Arc::new(Notify::new()),
        ));
        let mut owner_group = Vec::with_capacity(n);
        let mut second = Vec::with_capacity(n);
        let mut queued_addresses = Vec::with_capacity(n * 2);
        for i in 0..n * 2 {
            let body = page(i);
            queued_addresses.push(address(&body));
            let reply = replies
                .reserve()
                .await
                .unwrap()
                .prepare(body, RequestTrace::new("nfs", "rpc"), String::new())
                .unwrap();
            if i < n {
                owner_group.push(reply)
            } else {
                second.push(reply)
            }
        }
        queued_addresses.sort_unstable();
        queued_addresses.dedup();
        assert_eq!(queued_addresses.len(), n * 2);
        tokio::task::yield_now().await;

        let mut owner = Box::pin(replies.enqueue(Submission::Batch(&mut owner_group)));
        assert!(
            owner
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        replies.enqueue(Submission::Batch(&mut second)).await;
        assert!(second.is_empty());
        assert_eq!(replies.permits.available_permits(), 0);
        // The same worker can service another connection while this
        // socket is paused in partial output or in the final flush.
        let independent = (0..n).map(|i| page(i + 2 * n)).collect::<Vec<_>>();
        assert!(
            independent
                .iter()
                .all(|p| queued_addresses.binary_search(&address(p)).is_err())
        );
        drop(owner);
        assert_eq!(replies.permits.available_permits(), 2 * n);
        // Cancellation releases the frames whichever group drops first.
        let fresh = (0..recycled).map(page).collect::<Vec<_>>();
        assert!(
            fresh
                .iter()
                .all(|p| queued_addresses.binary_search(&address(p)).is_ok())
        );
        for (index, reply) in independent.iter().enumerate() {
            assert_eq!(
                &reply.parts().0[128..128 + LEN],
                &[(index + 2 * n) as u8; LEN]
            );
            assert!(reply.parts().0[128 + LEN..].iter().all(|b| *b == 0));
        }
    }
}

#[tokio::test]
async fn wide_reads_bound_the_ready_batch_and_hold_permits_to_flush_or_cancel() {
    use crate::constants::{NFS_PROGRAM, NFS_V3, NFSPROC3_READ};
    use crate::protocol::read_read_res;
    if RequestTrace::configured() {
        return;
    }
    const WIDTH: usize = 32 * 1024;
    const SLOTS: usize = 33;
    let data = (0..1024 * 1024)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    let (server, mut args) = ready_file_arguments(&data).await;
    args.extend_from_slice(&13_u64.to_be_bytes());
    args.extend_from_slice(&(WIDTH as u32).to_be_bytes());
    let read = |id| encode_call(id, NFS_PROGRAM, NFS_V3, NFSPROC3_READ, None, None, &args);
    let session = server.session();
    let probe = session
        .try_local_read(&read(20))
        .expect("synchronous wide fill");
    let original = probe.parts().0.as_ptr();
    let (mark, scalar) = prepare_reply(probe, false).unwrap();
    assert_eq!(scalar_frame(&scalar, &mark)[4..].as_ptr(), original);
    drop(scalar);
    for cancel in [false, true] {
        let before = session.stats().requests;
        let mut input = Vec::new();
        for xid in 1..=SLOTS + 1 {
            input.extend(frame_record(&read(xid as u32)).unwrap());
        }
        assert!(input.len() <= 4096);
        let (output, mut peer) = tokio::io::duplex(4096);
        let widest = Arc::new(AtomicUsize::new(0));
        let control = Arc::new(NfsConnectionControl::new());
        let task = tokio::spawn(serve_connection(NfsConnectionRuntime {
            reader: FaultStream::new(input, None, None, None),
            writer: MarkerWriter {
                output,
                widest: Arc::clone(&widest),
            },
            peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
            session: session.clone(),
            v4_session: server.v4_session.clone(),
            record_limit: DEFAULT_RECORD_LIMIT,
            max_in_flight: SLOTS,
            hooks: NfsServerHooks::default(),
            reported: Arc::new(AtomicBool::new(false)),
            control: Arc::clone(&control),
        }));
        let wait = Duration::from_secs(5);
        timeout(wait, async {
            while widest.load(Ordering::Relaxed) == 0
                || session.stats().requests < before + SLOTS as u64
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Thirty-two wide records carry a MiB. The next sits behind
        // the owner. An unread socket cannot admit the next request.
        assert_eq!(widest.load(Ordering::Relaxed), 32);
        assert_eq!(session.stats().requests, before + SLOTS as u64);
        if !cancel {
            timeout(wait, async {
                let mut seen = [false; SLOTS + 1];
                for _ in 0..seen.len() {
                    let len = peer.read_u32().await.unwrap();
                    assert_eq!(len, 0x8000_0000 | (128 + WIDTH) as u32);
                    let mut frame = vec![0; 128 + WIDTH];
                    peer.read_exact(&mut frame).await.unwrap();
                    let (header, mut body) = decode_reply(&frame).unwrap();
                    let index = header.xid as usize - 1;
                    assert!(!std::mem::replace(&mut seen[index], true));
                    let reply = read_read_res(&mut body, WIDTH).unwrap();
                    assert_eq!(reply.data, &data[13..13 + WIDTH]);
                    assert!(!reply.eof);
                    assert_eq!(reply.attributes.unwrap().size, data.len() as u64);
                    body.end("wide read").unwrap();
                }
                assert!(seen.into_iter().all(|v| v));
            })
            .await
            .unwrap();
        }
        control.stop();
        timeout(wait, task).await.unwrap().unwrap();
        assert_eq!(
            session.stats().requests - before,
            (SLOTS + usize::from(!cancel)) as u64
        );
    }
}

#[tokio::test]
async fn ready_group_returns_all_slots_to_a_waiter_on_flush_or_cancellation() {
    use std::task::Waker;

    const N: usize = 8;
    for blocked_flush in [false, true] {
        let replies = Arc::new(ReplyWriter::new(
            ReplyProbe {
                width: usize::MAX,
                wait: true,
                blocked_flush,
                ..ReplyProbe::default()
            },
            N,
            NfsServerHooks::default(),
            Arc::new(AtomicBool::new(false)),
            "127.0.0.1".to_owned(),
            Arc::new(Notify::new()),
        ));
        let mut batch = Vec::with_capacity(N);
        for i in 0..N {
            let slot = replies.reserve().await.unwrap();
            batch.push(
                slot.prepare(
                    ReplyBytes::Inline([i as u8; 116]),
                    RequestTrace::new("nfs", "rpc"),
                    String::new(),
                )
                .unwrap(),
            );
        }
        let mut waiter = Box::pin(replies.reserve());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(waiter.as_mut().poll(&mut cx).is_pending());
        {
            let mut send = std::pin::pin!(replies.enqueue(Submission::Batch(&mut batch)));
            assert_eq!(send.as_mut().poll(&mut cx).is_pending(), blocked_flush);
            if blocked_flush {
                assert_eq!(replies.permits.available_permits(), 0);
                assert!(waiter.as_mut().poll(&mut cx).is_pending());
            }
        }
        assert!(batch.is_empty());
        let Poll::Ready(Ok(slot)) = waiter.as_mut().poll(&mut cx) else {
            panic!("completed or cancelled group stranded a waiter");
        };
        assert_eq!(replies.permits.available_permits(), N - 1);
        drop(slot);
        assert_eq!(replies.permits.available_permits(), N);
    }
}
