use super::*;

#[tokio::test]
async fn removing_an_unseen_file_on_an_unlink_error_does_not_open_it() {
    // CountingOpenDriver supports open but intentionally leaves unlink
    // unsupported. A failed request must not acquire a descriptor either.
    let driver = CountingOpenDriver::new(None);
    driver
        .backing
        .write_file("/untouched", b"data")
        .await
        .unwrap();
    let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
    let args = crate::xdr::encode_xdr(|w| {
        write_dir_op(
            w,
            &DirOpArgs {
                dir: session.handles.encode(&session.handles.root()),
                name: "untouched".to_owned(),
            },
        )
    });
    let call = crate::rpc::encode_call(42, NFS_PROGRAM, NFS_V3, NFSPROC3_REMOVE, None, None, &args);
    let reply = session
        .handle_call(&call, NfsRequestContext::default())
        .await
        .unwrap();
    let (_, mut body) = crate::rpc::decode_reply(&reply).unwrap();
    let response = read_wcc_res(&mut body).unwrap();
    body.end("REMOVE").unwrap();
    assert_eq!(response.status, NFS3ERR_NOTSUPP);
    assert!(response.wcc.before.is_some() && response.wcc.after.is_some());
    assert_eq!(driver.backing.stat("/untouched").await.unwrap().size, 4);
    assert_eq!(driver.opens.load(Ordering::SeqCst), 0);
    assert_eq!(session.handles.size(), 1);
    assert!(session.retained_handles.all_closed());
    assert!(session.destroy().await);
}

#[tokio::test]
async fn delayed_lookup_rechecks_before_replacing_a_newer_binding() {
    for (max_handles, use_driver_ino) in [(None, true), (Some(4), true), (None, false)] {
        let pause = Arc::new(PausedStat::default());
        let mut driver = CountingOpenDriver::new(None);
        driver.observation = Some(Arc::clone(&pause));
        let fs = driver.backing.clone();
        fs.write_file("/file", b"old").await.unwrap();
        fs.write_file("/next", b"replacement").await.unwrap();
        let session = Nfs3Session::new(
            driver.clone(),
            NfsSessionOptions {
                max_handles,
                use_driver_ino,
                ..NfsSessionOptions::default()
            },
        );
        let original = session.attr_of("/file").await.unwrap().0;
        pause.armed.store(true, Ordering::SeqCst);
        let replace = async {
            pause.observed.notified().await;
            fs.rename("/next", "/file").await.unwrap();
            let new = session.attr_of("/file").await.unwrap().0;
            pause.resume.notify_one();
            new
        };
        let (earlier, later) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(session.attr_of("/file"), replace)
        })
        .await
        .expect("both name observations completed");
        assert_ne!(original.id, later.id);
        assert_eq!(
            session.handles.ids_at("/file"),
            Some((later.id, later.fileid))
        );
        let (entry, attr, _) = earlier.unwrap();
        assert_eq!(
            (entry.id, attr.fileid, attr.size),
            (later.id, later.fileid, 11)
        );
        assert_eq!(driver.open_now(), 2);
        assert!(session.destroy().await);
        assert_eq!(driver.open_now(), 0);
    }
}

#[tokio::test]
async fn delayed_getattr_does_not_restore_a_replaced_alias() {
    for (max_handles, use_driver_ino, retained) in [
        (None, true, false),
        (Some(4), true, false),
        (Some(4), true, true),
        (None, false, false),
    ] {
        let pause = Arc::new(PausedStat::default());
        let mut driver = CountingOpenDriver::new(None);
        driver.observation = Some(Arc::clone(&pause));
        let fs = driver.backing.clone();
        fs.write_file("/file", b"old").await.unwrap();
        fs.write_file("/next", b"replacement").await.unwrap();
        let session = Nfs3Session::new(
            driver.clone(),
            NfsSessionOptions {
                max_handles,
                use_driver_ino,
                ..NfsSessionOptions::default()
            },
        );
        let old = if retained {
            session.attr_of("/file").await.unwrap().0
        } else {
            session
                .handles
                .bind("/file", &fs.stat("/file").await.unwrap())
        };
        let file = session.handles.encode(&old);
        pause.armed.store(true, Ordering::SeqCst);
        let replace = async {
            pause.observed.notified().await;
            fs.rename("/next", "/file").await.unwrap();
            // Another LOOKUP has already installed the new binding
            // while the earlier GETATTR still owns the old observation.
            let new = session.attr_of("/file").await.unwrap().0;
            pause.resume.notify_one();
            new
        };
        let (attr, new) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(session.getattr_attributes(&file), replace)
        })
        .await
        .expect("paused GETATTR and replacement both completed");
        assert_ne!(new.id, old.id);
        assert_eq!(session.handles.ids_at("/file"), Some((new.id, new.fileid)));
        if retained {
            let attr = attr.unwrap();
            assert_eq!((attr.fileid, attr.size, attr.nlink), (old.fileid, 3, 0));
        } else {
            assert_eq!(attr.unwrap_err().code, ErrorCode::Estale);
        }
        let current = session
            .getattr_attributes(&session.handles.encode(&new))
            .await
            .unwrap();
        assert_eq!((current.fileid, current.size), (new.fileid, 11));
        assert!(session.destroy().await);
        assert_eq!(driver.open_now(), 0);
    }
}

#[tokio::test]
async fn cancelling_write_validation_releases_the_open_exactly_once() {
    cancel_write_at(WriteStep::Validate).await;
}

#[tokio::test]
async fn cancelling_write_releases_the_open_exactly_once() {
    cancel_write_at(WriteStep::Write).await;
}

#[tokio::test]
async fn cancelling_write_sync_releases_the_open_exactly_once() {
    cancel_write_at(WriteStep::Sync).await;
}

#[tokio::test]
async fn cancelling_write_close_does_not_abandon_a_descriptor() {
    cancel_write_at(WriteStep::Close).await;
}

#[tokio::test]
async fn destroy_waits_for_a_pending_write_to_register_its_close() {
    interrupt_write(WriteStep::Write, true).await;
}

async fn cancel_write_at(step: WriteStep) {
    interrupt_write(step, false).await;
}

async fn interrupt_write(step: WriteStep, destroy_first: bool) {
    let mut driver = CountingOpenDriver::new(None);
    let checking = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    if step == WriteStep::Validate {
        driver.validating = Some(checking.clone());
    } else {
        driver.pause_write = Some(Arc::new(PausedWrite {
            step,
            reached: checking.clone(),
            resume: resume.clone(),
        }));
    }
    driver.backing.write_file("/file", b"abc").await.unwrap();
    let session = Nfs3Session::new(
        driver.clone(),
        NfsSessionOptions {
            omit_wcc_attributes: true,
            ..Default::default()
        },
    );
    // No retained descriptor. Cancel after the selected backend operation starts.
    let stats = driver.backing.stat("/file").await.unwrap();
    let entry = session.handles.bind("/file", &stats);
    let bytes = crate::xdr::encode_xdr(|writer| {
        write_write_args(
            writer,
            &Write3args {
                file: session.handles.encode(&entry),
                offset: 0,
                count: 1,
                stable: FILE_SYNC,
                data: vec![b'!'],
            },
        )
    });
    let mut args = XdrReader::new(&bytes);
    let mut writer = XdrWriter::new();
    let mut request = Box::pin(session.write_file(&mut args, &mut writer));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = checking.notified() => {},
            _ = &mut request => panic!("WRITE completed before {step:?}"),
        }
    })
    .await
    .expect("pending WRITE step");
    assert_eq!(driver.open_now(), 1);
    let mut drain = std::pin::pin!(session.destroy());
    if destroy_first {
        tokio::select! {
            biased;
            result = &mut drain => panic!("destroy finished during {step:?}: {result}"),
            () = tokio::task::yield_now() => {}
        }
        assert!(session.destroyed());
    }
    drop(request);
    resume.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .expect("drain cancelled WRITE")
    );
    assert_eq!(driver.open_now(), 0);
    assert_eq!(driver.closes.load(Ordering::SeqCst), 1);
    assert!(session.retained_handles.all_closed());
}

#[tokio::test]
async fn cancelling_cold_validation_releases_the_open_and_its_pin() {
    let mut driver = CountingOpenDriver::new(None);
    let checking = Arc::new(tokio::sync::Notify::new());
    driver.validating = Some(checking.clone());
    driver.backing.write_file("/file", b"abc").await.unwrap();
    let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
    let stats = driver.backing.stat("/file").await.unwrap();
    let entry = session.handles.bind("/file", &stats);
    let mut lookup = Box::pin(session.ensure_retained_handle(&entry, "/file"));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = checking.notified() => {},
            _ = &mut lookup => panic!("opened without waiting for validation"),
        }
    })
    .await
    .expect("pending identity validation");
    assert_eq!(driver.open_now(), 1);
    assert!(session.retained_handle(entry.id).is_none());
    session.handles.orphan("/file").unwrap();
    drop(lookup);
    assert!(session.handles.entry(entry.id).is_none(), "dangling pin");
    assert!(
        tokio::time::timeout(Duration::from_secs(5), session.destroy())
            .await
            .expect("destroy drained provisional close")
    );
    assert_eq!(driver.open_now(), 0);
    assert_eq!(driver.closes.load(Ordering::SeqCst), 1);
    assert!(session.retained_handles.all_closed());
}

#[tokio::test]
async fn retired_descriptor_waits_for_a_borrowed_registry_snapshot() {
    let driver = CountingOpenDriver::new(None);
    driver.backing.write_file("/file", b"abc").await.unwrap();
    let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
    let entry = session.attr_of("/file").await.unwrap().0;
    // Simulate a synchronous observation paused between lookup and return.
    // The only remaining owner of this lease will be an old map guard.
    let observer = session.retained_handles.by_id.load();
    assert!(observer.contains_key(&entry.id));
    driver.backing.unlink("/file").await.unwrap();
    {
        let _guard = session.path_lock.write().await;
        assert!(session.handles.unlink_file("/file", entry.id));
        session.shared_state().retire_v3.removed(entry.id);
        session.shared_state().retire_v3.removed(entry.id);
    }
    assert!(session.retained_handle(entry.id).is_none());
    assert!(!session.destroy().await);
    assert_eq!(driver.open_now(), 1);
    assert_eq!(observer[&entry.id].handle.stat().await.unwrap().size, 3);
    drop(observer);
    assert!(session.destroy().await);
    assert_eq!(driver.open_now(), 0);
    assert_eq!(driver.closes.load(Ordering::SeqCst), 1);
}

#[test]
fn retired_descriptor_can_be_retried_when_its_final_lease_outlives_the_runtime() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let driver = CountingOpenDriver::new(None);
    let old_runtime = runtime();
    let (session, lease) = old_runtime.block_on(async {
        driver.backing.write_file("/file", b"abc").await.unwrap();
        let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
        let entry = session.attr_of("/file").await.unwrap().0;
        let lease = session.retained_handle(entry.id).unwrap();
        driver.backing.unlink("/file").await.unwrap();
        {
            let _guard = session.path_lock.write().await;
            assert!(session.handles.unlink_file("/file", entry.id));
            session.shared_state().retire_v3.removed(entry.id);
        }
        (session, lease)
    });
    drop(old_runtime);
    drop(lease);
    assert_eq!(driver.open_now(), 1);
    assert!(runtime().block_on(async {
        tokio::time::timeout(Duration::from_secs(2), session.destroy())
            .await
            .unwrap()
    }));
    assert_eq!(driver.open_now(), 0);
    assert_eq!(driver.closes.load(Ordering::SeqCst), 1);
}

// Waiting inside a backend close is different from dropping its caller
// before close starts. Count entries to close, not only successful exits.
fn close_probe(
    session: &Nfs3Session,
    permits: usize,
    fail: bool,
) -> (ProvisionalOpenedHandle, Arc<CountingCloseHandle>) {
    let handle = Arc::new(CountingCloseHandle {
        started: AtomicU64::new(0),
        fail_next: AtomicBool::new(fail),
        release: tokio::sync::Semaphore::new(permits),
    });
    let opened =
        ProvisionalOpenedHandle::new(handle.clone(), Arc::clone(&session.retained_handles));
    (opened, handle)
}

fn poll_direct(f: impl Future<Output = bool>) -> std::task::Poll<bool> {
    use std::task::{Context, Waker};
    assert!(tokio::runtime::Handle::try_current().is_err());
    std::pin::pin!(f).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn close_window_direct_grace_does_not_create_a_timer_outside_tokio() {
    let s = Nfs3Session::new(MemoryFs::empty(), NfsSessionOptions::default());
    let old = s.retained_handles.by_id.load_full();
    let grace = Some(Duration::from_secs(1));
    assert_eq!(
        poll_direct(s.destroy_with_reader_grace(grace)),
        std::task::Poll::Ready(false)
    );
    drop(old);
    assert_eq!(poll_direct(s.destroy()), std::task::Poll::Ready(true));
}

fn dormant_runtime(occupied: usize) {
    let old = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let s = old.block_on(session());
    let mut probes = old.block_on(async {
        (0..occupied)
            .map(|_| {
                let (opened, handle) = close_probe(&s, 1, false);
                drop(opened);
                handle
            })
            .collect::<Vec<_>>()
    });
    // Every backend is ready, but no task owned by old can run between
    // block_on calls. A new current-thread runtime cannot drive those tasks.
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let other = s.clone();
    let direct = std::thread::spawn(move || {
        let extra = if occupied == CLOSE_WINDOW {
            let _active = other.begin_retention().unwrap();
            let (opened, h) = close_probe(&other, 1, false);
            drop(opened);
            Some(h)
        } else {
            assert_eq!(
                poll_direct(other.destroy_with_reader_grace(Some(Duration::from_secs(1)))),
                std::task::Poll::Ready(false)
            );
            None
        };
        tx.send(()).unwrap();
        extra
    });
    // Always let a regressed implementation unwind, even on timeout.
    let early = rx.recv_timeout(Duration::from_secs(2));
    drop(old);
    probes.extend(direct.join().unwrap());
    early.expect("synchronous fallback blocked on the dormant runtime");
    assert_eq!(poll_direct(s.destroy()), std::task::Poll::Ready(true));
    assert!(s.retained_handles.all_closed());
    for handle in probes {
        assert_eq!(handle.started.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn close_window_direct_drop_cannot_wait_for_a_foreign_slot() {
    dormant_runtime(CLOSE_WINDOW);
}

#[test]
fn close_window_direct_destroy_cannot_drive_a_foreign_attempt() {
    dormant_runtime(1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_window_many_publishers_drain_through_one_permit() {
    const PRODUCERS: usize = 8;
    const FIRST: usize = 8;
    const EXTRA: usize = 16;
    let s = session().await;
    let mut held = Vec::new();
    for _ in 0..CLOSE_WINDOW {
        let (opened, handle) = close_probe(&s, 0, false);
        drop(opened);
        held.push(handle);
    }
    let budget = &s.retained_handles.closes;
    let ready = Arc::new(tokio::sync::Barrier::new(PRODUCERS + 1));
    let go = Arc::new(tokio::sync::Barrier::new(PRODUCERS + 1));
    let mut producers = Vec::new();
    for _ in 0..PRODUCERS {
        let s = s.clone();
        let ready = Arc::clone(&ready);
        let go = Arc::clone(&go);
        producers.push(tokio::spawn(async move {
            let mut handles = Vec::new();
            for i in 0..FIRST + EXTRA {
                if i == FIRST {
                    ready.wait().await;
                    go.wait().await;
                }
                let (mut opened, handle) = close_probe(&s, 1, false);
                if i % 2 == 0 {
                    // Drop the caller's watch immediately after publication.
                    drop(opened.schedule_close(None));
                }
                drop(opened);
                handles.push(handle);
            }
            handles
        }));
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        ready.wait().await;
        assert_eq!(budget.active.load(Ordering::SeqCst), CLOSE_WINDOW);
        assert_eq!(budget.queued.load(Ordering::SeqCst), FIRST * PRODUCERS);
        held[0].release.add_permits(1);
        go.wait().await;
        let mut handles = Vec::new();
        for producer in producers {
            handles.extend(producer.await.unwrap());
        }
        // No destroy to repair a lost wake. Keep every other slot occupied.
        while budget.queued.load(Ordering::SeqCst) != 0
            || budget.active.load(Ordering::SeqCst) != CLOSE_WINDOW - 1
            || budget.pump.load(Ordering::Acquire) != 0
        {
            tokio::task::yield_now().await;
        }
        assert!(budget.ready.get().unwrap().is_empty());
        assert_eq!(
            s.retained_handles.provisional.by_id.load().len(),
            CLOSE_WINDOW - 1
        );
        for h in handles {
            assert_eq!(h.started.load(Ordering::SeqCst), 1);
            assert_eq!(h.release.available_permits(), 0);
        }
        for h in &held[1..] {
            h.release.add_permits(1);
        }
        assert!(s.destroy().await);
        for h in held {
            assert_eq!(h.started.load(Ordering::SeqCst), 1);
        }
    })
    .await
    .expect("a published job did not get the next free permit");
}

#[tokio::test]
async fn close_window_releases_finished_descriptors_before_last_waiter() {
    for count in [4, 3 * CLOSE_WINDOW + 1] {
        let s = session().await;
        let owner = &s.retained_handles;
        let (opened, stalled) = close_probe(&s, 0, false);
        owner.register_provisional(opened.transfer());
        let mut probes = Vec::new();
        for i in 1..count {
            let (opened, h) = close_probe(&s, 1, false);
            let raw = opened.transfer();
            if i % 3 == 0 {
                owner.register_provisional(raw);
            } else {
                let _active = s.begin_retention().unwrap();
                let id = i as u64 + 100;
                assert!(matches!(
                    owner.retain(id, &raw, &s.destroyed),
                    RetainOutcome::Inserted(_)
                ));
                if i % 3 == 2 {
                    owner.retire(id);
                }
            }
            probes.push(h);
        }
        // Poll on the current thread before the pre-scheduled retired
        // attempts can finish. All three snapshots contain live descriptors.
        let mut drain = Box::pin(s.destroy());
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut drain => panic!("destroy returned with a blocked descriptor"),
                    _ = tokio::task::yield_now() => {}
                }
                if owner.by_id.load().is_empty()
                    && owner.retired.load().is_empty()
                    && owner.provisional.by_id.load().len() == 1
                    && stalled.started.load(Ordering::SeqCst) == 1
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        for h in &probes {
            assert_eq!(h.started.load(Ordering::SeqCst), 1);
            assert_eq!(Arc::strong_count(h), 1, "completed object pinned by drain");
        }
        drop(drain);
        stalled.release.add_permits(1);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), s.destroy())
                .await
                .unwrap()
        );
        assert_eq!(stalled.started.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn close_window_releases_finished_descriptors_before_cursor_exhaustion() {
    let s = session().await;
    let owner = &s.retained_handles;
    let mut probes = std::collections::HashMap::new();
    for _ in 0..2 * CLOSE_WINDOW {
        let (opened, h) = close_probe(&s, 0, false);
        let id = owner.register_provisional(opened.transfer());
        probes.insert(id, h);
    }
    // Select the first four using the same unmodified registry order as
    // destroy. Leave a full window waiting and more rows still unscheduled.
    let first = owner
        .provisional
        .by_id
        .load()
        .iter()
        .take(4)
        .map(|(id, _)| id)
        .collect::<Vec<_>>();
    for id in &first {
        probes[id].release.add_permits(1);
    }
    let mut drain = Box::pin(s.destroy());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                biased;
                _ = &mut drain => panic!("early drain"),
                _ = tokio::task::yield_now() => {}
            }
            let started: u64 = probes
                .values()
                .map(|h| h.started.load(Ordering::SeqCst))
                .sum();
            if started == (CLOSE_WINDOW + first.len()) as u64 {
                break;
            }
        }
    })
    .await
    .unwrap();
    for id in &first {
        assert_eq!(
            Arc::strong_count(&probes[id]),
            1,
            "cursor retained a closed descriptor"
        );
    }
    drop(drain);
    // An overlapping retry must join all previously admitted attempts.
    let mut retry = Box::pin(s.destroy());
    std::future::poll_fn(|cx| {
        assert!(retry.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    for h in probes.values() {
        h.release.add_permits(1);
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(5), retry)
            .await
            .unwrap()
    );
    for h in probes.values() {
        assert_eq!(h.started.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn close_window_releases_unpolled_slots_and_queued_waiters_on_runtime_stop() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let old = runtime();
    let (session, probes) = old.block_on(async {
        let s = session().await;
        let mut probes = Vec::new();
        for _ in 0..(3 * CLOSE_WINDOW + 1) {
            let (opened, h) = close_probe(&s, 0, false);
            drop(opened);
            probes.push(h);
        }
        let window = &s.retained_handles.closes;
        assert_eq!(window.active.load(Ordering::SeqCst), CLOSE_WINDOW);
        assert_eq!(
            window.queued.load(Ordering::SeqCst),
            probes.len() - CLOSE_WINDOW
        );
        assert_eq!(
            window.ready.get().unwrap().len(),
            probes.len() - CLOSE_WINDOW
        );
        (s, probes)
    });
    // No spawned task can have been polled by the current-thread runtime.
    drop(old);
    let window = &session.retained_handles.closes;
    assert_eq!(window.active.load(Ordering::SeqCst), 0);
    assert_eq!(window.queued.load(Ordering::SeqCst), 0);
    for h in &probes {
        assert_eq!(h.started.load(Ordering::SeqCst), 0);
        h.release.add_permits(1);
    }
    // Cancellation must drop the watch senders of queued jobs too.
    assert!(window.ready.get().unwrap().is_empty());
    runtime().block_on(async {
        assert!(
            tokio::time::timeout(Duration::from_secs(3), session.destroy())
                .await
                .unwrap()
        );
    });
    for h in probes {
        assert_eq!(h.started.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn close_window_queues_unstarted_write_and_retries_failure_only_at_destroy() {
    let s = session().await;
    let mut held = Vec::new();
    for _ in 0..CLOSE_WINDOW {
        let (opened, h) = close_probe(&s, 0, false);
        drop(opened);
        held.push(h);
    }
    let (mut write, h) = close_probe(&s, 2, true);
    let mut close = Box::pin(write.close_after_write(s.begin_retention().unwrap()));
    std::future::poll_fn(|cx| {
        assert!(close.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(h.started.load(Ordering::SeqCst), 0);
    drop(close);
    drop(write);
    let (mut tail, last) = close_probe(&s, 1, false);
    let wait = tail.schedule_close(None).unwrap();
    held[0].release.add_permits(1);
    tokio::time::timeout(
        Duration::from_secs(3),
        RetainedHandles::await_attempts([wait]),
    )
    .await
    .unwrap();
    assert_eq!(last.started.load(Ordering::SeqCst), 1);
    assert_eq!(h.started.load(Ordering::SeqCst), 1);
    for handle in &held[1..] {
        handle.release.add_permits(1);
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(3), s.destroy())
            .await
            .unwrap()
    );
    assert_eq!(h.started.load(Ordering::SeqCst), 2);
    for handle in held {
        assert_eq!(handle.started.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provisional_close_burst_survives_cancelled_writes_and_repeated_failures() {
    const PRODUCERS: usize = 4;
    const EACH: usize = 2 * CLOSE_WINDOW;
    const TOTAL: usize = PRODUCERS * EACH;
    let s = session().await;
    let retained = &s.retained_handles;
    let registry = &retained.provisional.by_id;
    let barrier = Arc::new(tokio::sync::Barrier::new(PRODUCERS));
    let mut callers = tokio::task::JoinSet::new();
    for _ in 0..PRODUCERS {
        let s = s.clone();
        let barrier = Arc::clone(&barrier);
        callers.spawn(async move {
            barrier.wait().await;
            let mut probes = Vec::new();
            for i in 0..EACH {
                let (mut opened, handle) = close_probe(&s, 0, i % 4 == 0);
                let mut close = Box::pin(opened.close_after_write(s.begin_retention().unwrap()));
                std::future::poll_fn(|cx| {
                    assert!(close.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                // Cancel both the first suspended attempts and queued WRITEs.
                drop(close);
                drop(opened);
                probes.push((i, handle));
            }
            probes
        });
    }
    let mut probes = Vec::new();
    while let Some(result) = callers.join_next().await {
        probes.extend(result.unwrap());
    }
    let old = registry.load_full();
    assert_eq!(old.len(), TOTAL);
    assert_eq!(retained.closes.active.load(Ordering::SeqCst), CLOSE_WINDOW);
    assert_eq!(
        retained.closes.queued.load(Ordering::SeqCst),
        TOTAL - CLOSE_WINDOW
    );
    let waits = retained.schedule_all_provisional(&tokio::runtime::Handle::current());
    assert_eq!(waits.len(), TOTAL);
    for (_, h) in &probes {
        h.release.add_permits(1);
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        RetainedHandles::await_attempts(waits),
    )
    .await
    .unwrap();
    // The old snapshot remains intact. Only failed IDs survive, with the
    // original watch state. Releasing a slot never retries an error.
    let failed = registry.load_full();
    assert_eq!(old.len(), TOTAL);
    assert_eq!(failed.len(), TOTAL / 4);
    for (id, entry) in failed.iter() {
        assert!(Arc::ptr_eq(entry, old.get(&id).unwrap()));
        assert!(*entry.closing.load_full().unwrap().borrow() == CloseOutcome::Failed);
    }
    for (i, h) in &probes {
        assert_eq!(h.started.load(Ordering::SeqCst), 1);
        if i % 4 == 0 {
            h.fail_next.store(*i == 0, Ordering::SeqCst);
            h.release.add_permits(1);
        }
    }
    assert!(
        !tokio::time::timeout(Duration::from_secs(5), s.destroy())
            .await
            .unwrap()
    );
    assert_eq!(registry.load().len(), PRODUCERS);
    for (i, h) in &probes {
        assert_eq!(
            h.started.load(Ordering::SeqCst),
            if i % 4 == 0 { 2 } else { 1 }
        );
        if *i == 0 {
            h.release.add_permits(1);
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(5), s.destroy())
            .await
            .unwrap()
    );
    for (i, h) in probes {
        assert_eq!(
            h.started.load(Ordering::SeqCst),
            if i == 0 {
                3
            } else if i % 4 == 0 {
                2
            } else {
                1
            }
        );
    }
    assert!(retained.all_closed());
    assert_eq!(failed.len(), TOTAL / 4);
}

#[test]
fn provisional_pages_preserve_sparse_out_of_order_ids_and_release_empty_pages() {
    fn add(table: &mut ProvisionalEntries, id: u64) -> std::sync::Weak<CloseEntry> {
        let entry = Arc::new(CloseEntry::new(Arc::new(CountingCloseHandle {
            started: AtomicU64::new(0),
            fail_next: AtomicBool::new(false),
            release: tokio::sync::Semaphore::new(0),
        })));
        *table = table.with(id, &entry);
        Arc::downgrade(&entry)
    }
    fn check(table: &ProvisionalEntries, ids: &std::collections::BTreeSet<u64>) {
        assert_eq!(table.len(), ids.len());
        assert_eq!(table.iter().count(), ids.len());
        for (id, entry) in table.iter() {
            assert!(ids.contains(&id));
            assert!(Arc::ptr_eq(entry, table.get(&id).unwrap()));
        }
        if let ProvisionalEntries::Shared(pages) = table {
            let groups = ids
                .iter()
                .map(|id| id / PROVISIONAL_PAGE as u64)
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                pages.others.len()
                    + usize::from(pages.current.is_some())
                    + usize::from(pages.previous.is_some()),
                groups.len()
            );
            for page in pages
                .current
                .iter()
                .chain(pages.previous.iter())
                .chain(pages.others.values())
            {
                assert!(groups.contains(&page.index));
                assert_ne!(page.live, 0);
                assert_eq!(page.live, page.slots.iter().flatten().count());
            }
        }
    }

    let mut table = ProvisionalEntries::Flat(Vec::new());
    let mut ids = std::collections::BTreeSet::new();
    // Delay the boundary ID while the next two pages fill, then publish
    // high and low IDs which share the same offset in different pages.
    let boundary = PROVISIONAL_PAGE as u64;
    for id in (1..=(boundary * 3).max(3 * CLOSE_WINDOW as u64)).filter(|&id| id != boundary) {
        ids.insert(id);
        add(&mut table, id);
    }
    let upper = u64::MAX - 1;
    let old = add(&mut table, upper);
    ids.insert(upper);
    let delayed = add(&mut table, boundary);
    ids.insert(boundary);
    check(&table, &ids);
    let before = table;
    let mut table = before.without(boundary);
    ids.remove(&boundary);
    assert!(table.get(&boundary).is_none());
    assert!(delayed.upgrade().is_some());
    assert!(Arc::ptr_eq(
        before.get(&upper).unwrap(),
        table.get(&upper).unwrap()
    ));
    drop(before);
    assert!(delayed.upgrade().is_none());
    table = table.without(upper);
    ids.remove(&upper);
    assert!(old.upgrade().is_none());
    check(&table, &ids);
    // Leave an old failed set in place through repeated, very sparse churn.
    for i in 1..=128u64 {
        let id = (i << 52) + 1;
        let row = add(&mut table, id);
        table = table.without(id);
        table = table.without(id);
        assert!(row.upgrade().is_none());
        check(&table, &ids);
    }
    // Keep the directory untouched while new registrations alternate
    // with completions in a different page.
    let newest = boundary * 20;
    table = table.without(1);
    ids.remove(&1);
    add(&mut table, newest);
    ids.insert(newest);
    let ProvisionalEntries::Shared(ref pages) = table else {
        panic!("expected pages");
    };
    let sealed = pages.others.clone();
    for id in 2..boundary {
        table = table.without(id);
        ids.remove(&id);
        add(&mut table, newest + id - 1);
        ids.insert(newest + id - 1);
        let ProvisionalEntries::Shared(ref pages) = table else {
            panic!("expected pages");
        };
        assert!(sealed.ptr_eq(&pages.others));
        check(&table, &ids);
    }
    drop(sealed);
    for id in ids.clone().into_iter().rev() {
        table = table.without(id);
        ids.remove(&id);
        check(&table, &ids);
    }
    assert!(matches!(table,ProvisionalEntries::Flat(v) if v.capacity()==0));
}

#[tokio::test]
async fn provisional_close_burst_rejoins_partial_retry_after_cancelled_destroy() {
    let s = session().await;
    let retained = &s.retained_handles;
    let mut probes = Vec::new();
    for _ in 0..(3 * CLOSE_WINDOW + 1) {
        let (mut opened, h) = close_probe(&s, 1, true);
        // A synchronous error registers an entry without a running task.
        tokio::task::unconstrained(opened.close_after_write(s.begin_retention().unwrap())).await;
        assert_eq!(h.started.load(Ordering::SeqCst), 1);
        probes.push(h);
    }
    let before = retained.provisional.by_id.load_full();
    assert_eq!(before.len(), probes.len());
    assert!(before.iter().all(|(_, e)| e.closing.load().is_none()));
    let mut drain = Box::pin(tokio::task::unconstrained(s.destroy()));
    std::future::poll_fn(|cx| {
        assert!(drain.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(drain);
    assert_eq!(retained.closes.active.load(Ordering::SeqCst), CLOSE_WINDOW);
    assert_eq!(
        before
            .iter()
            .filter(|(_, e)| e.closing.load().is_some())
            .count(),
        CLOSE_WINDOW
    );
    for h in &probes {
        h.release.add_permits(1);
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(5), s.destroy())
            .await
            .unwrap()
    );
    for h in probes {
        assert_eq!(h.started.load(Ordering::SeqCst), 2);
    }
    assert!(retained.all_closed());
}

#[tokio::test]
async fn write_close_skips_the_registry_only_for_immediate_success() {
    let session = session().await;
    let active = session.begin_retention().unwrap();
    let registry = &session.retained_handles.provisional;
    let before = registry.next_id.load(Ordering::Relaxed);
    let (mut opened, handle) = close_probe(&session, 1, false);
    opened.close_after_write(active).await;
    drop(opened);
    assert_eq!(handle.started.load(Ordering::SeqCst), 1);
    assert!(registry.by_id.load().is_empty());
    assert_eq!(registry.next_id.load(Ordering::Relaxed), before);
    assert!(session.destroy().await);
}

#[tokio::test]
async fn write_close_continues_while_caller_stops_polling() {
    let session = session().await;
    let active = session.begin_retention().unwrap();
    let registry = &session.retained_handles.provisional;
    let (mut opened, handle) = close_probe(&session, 0, false);
    let mut close = Box::pin(opened.close_after_write(active));
    std::future::poll_fn(|cx| {
        assert!(close.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(handle.started.load(Ordering::SeqCst), 1);
    let waiter = registry
        .by_id
        .load()
        .iter()
        .next()
        .unwrap()
        .1
        .closing
        .load_full()
        .unwrap()
        .as_ref()
        .clone();
    handle.release.add_permits(1);
    // No poll of the suspended RPC and no destroy to force a close.
    tokio::time::timeout(
        Duration::from_secs(5),
        RetainedHandles::await_attempts([waiter]),
    )
    .await
    .unwrap();
    assert!(registry.by_id.load().is_empty());
    assert_eq!(handle.started.load(Ordering::SeqCst), 1);
    close.await;
    drop(opened);
    assert!(session.destroy().await);
}

#[tokio::test]
async fn write_close_cancellation_resumes_the_same_attempt() {
    let session = session().await;
    let active = session.begin_retention().unwrap();
    let (mut opened, handle) = close_probe(&session, 0, false);
    let mut close = Box::pin(opened.close_after_write(active));
    std::future::poll_fn(|cx| {
        assert!(close.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(handle.started.load(Ordering::SeqCst), 1);
    drop(close);
    drop(opened);
    assert!(!session.retained_handles.all_closed());
    let mut drain = Box::pin(session.destroy());
    std::future::poll_fn(|cx| {
        assert!(drain.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    handle.release.add_permits(1);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .unwrap()
    );
    assert_eq!(
        handle.started.load(Ordering::SeqCst),
        1,
        "close was restarted"
    );
    assert_eq!(handle.release.available_permits(), 0);
}

#[tokio::test]
async fn write_close_error_stays_registered_for_one_destroy_retry() {
    let session = session().await;
    let active = session.begin_retention().unwrap();
    let (mut opened, handle) = close_probe(&session, 2, true);
    opened.close_after_write(active).await;
    drop(opened);
    assert_eq!(handle.started.load(Ordering::SeqCst), 1);
    assert!(!session.retained_handles.all_closed());
    assert!(session.destroy().await);
    assert_eq!(handle.started.load(Ordering::SeqCst), 2);
    assert!(session.retained_handles.all_closed());
}

#[tokio::test]
async fn reader_epoch_spans_replaced_maps_and_cancelled_drain_waits() {
    let driver = CountingOpenDriver::new(None);
    driver.backing.write_file("/one", b"abc").await.unwrap();
    driver.backing.write_file("/two", b"xyz").await.unwrap();
    let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
    let first = session.attr_of("/one").await.unwrap().0;
    let old = session.retained_handles.by_id.load();
    let second = session.attr_of("/two").await.unwrap().0;
    assert!(old.contains_key(&first.id));
    assert!(!old.contains_key(&second.id));
    assert_eq!(driver.open_now(), 2);

    // Only an earlier registry version is borrowed. The newest version
    // can be replaced immediately, but neither descriptor may close yet.
    assert!(!session.destroy().await);
    assert!(session.destroyed());
    assert_eq!(driver.closes.load(Ordering::SeqCst), 0);
    let grace = Some(Duration::from_secs(5));
    let mut cancelled = Box::pin(session.destroy_with_reader_grace(grace));
    std::future::poll_fn(|cx| {
        assert!(cancelled.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(cancelled);
    assert!(
        !session
            .destroy_with_reader_grace(Some(Duration::ZERO))
            .await
    );
    assert_eq!(old[&first.id].handle.stat().await.unwrap().size, 3);
    // A failed or cancelled destroy never reopens admission. A guard
    // acquired after the seal cannot keep the retry waiting.
    let sealed = session.retained_handles.by_id.load();
    assert!(sealed.contains_key(&second.id));
    let mut retry = Box::pin(session.destroy_with_reader_grace(grace));
    std::future::poll_fn(|cx| {
        assert!(retry.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(old);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), retry)
            .await
            .unwrap()
    );
    assert_eq!(driver.open_now(), 0);
    assert_eq!(driver.closes.load(Ordering::SeqCst), 2);
    assert!(sealed.contains_key(&first.id));
    assert!(session.destroy().await);
}

#[tokio::test]
async fn reader_epoch_protects_a_live_visit_and_rejects_post_seal_reads() {
    use std::task::{Context, Poll, Waker};
    let fs = MemoryFs::empty();
    fs.write_file("/file", b"original").await.unwrap();
    fs.write_file("/next", b"other").await.unwrap();
    let session = Nfs3Session::new(fs.clone(), NfsSessionOptions::default());
    let file = session.attr_of("/file").await.unwrap().0;
    let next = session
        .handles
        .bind_pinned("/next", &fs.lstat("/next").await.unwrap());
    let extra = fs
        .open_flags("/next", OpenFlags::READ_ONLY, 0)
        .await
        .unwrap();
    let entry = session.read_entry(&session.handles.encode(&file)).unwrap();
    fs.lstat("/file").await.unwrap();
    fs.lstat("/file").await.unwrap();
    let ReadEntry::Bound(view) = &entry else {
        panic!("expected a live binding")
    };
    let reply = session
        .visit_live_read(view, 0, 8, 91, |_, bytes, attr, eof| {
            // Publish a different root while the real synchronous callback
            // still holds the map it used to reach the backend.
            {
                let _active = session.begin_retention().unwrap();
                assert!(matches!(
                    session
                        .retained_handles
                        .retain(next.id, &extra, &session.destroyed),
                    RetainOutcome::Inserted(_)
                ));
            }
            let destroy = std::pin::pin!(session.destroy());
            assert_eq!(
                destroy.poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(false)
            );
            assert_eq!(attr.size, 8);
            assert!(eof);
            bytes.to_vec()
        })
        .expect("resident read");
    assert_eq!(reply, b"original");
    assert!(session.live_attributes(view).is_none());
    assert!(session.local_range_reply(view, 0, 8, 92).is_none());
    assert!(session.live_reply(&entry, 0, 8, 93).is_none());
    assert!(session.destroy().await);
}

#[tokio::test]
async fn reader_epoch_survives_removing_an_unrelated_retained_entry() {
    let driver = CountingOpenDriver::new(None);
    driver.backing.write_file("/stay", b"x").await.unwrap();
    driver.backing.write_file("/gone", b"y").await.unwrap();
    let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
    let stay = session.attr_of("/stay").await.unwrap().0;
    let gone = session.attr_of("/gone").await.unwrap().0;
    driver.backing.unlink("/gone").await.unwrap();
    {
        let _guard = session.path_lock.write().await;
        assert!(session.handles.unlink_file("/gone", gone.id));
        session.shared_state().retire_v3.removed(gone.id);
    }
    // The active map here was published by retire, not by insertion.
    let after_remove = session.retained_handles.by_id.load();
    assert!(after_remove.contains_key(&stay.id));
    assert!(!after_remove.contains_key(&gone.id));
    tokio::time::timeout(Duration::from_secs(2), async {
        while driver.closes.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!session.destroy().await);
    assert_eq!(driver.closes.load(Ordering::SeqCst), 1);
    drop(after_remove);
    assert!(session.destroy().await);
    assert_eq!(driver.closes.load(Ordering::SeqCst), 2);
}
