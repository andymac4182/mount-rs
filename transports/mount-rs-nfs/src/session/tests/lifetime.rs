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
