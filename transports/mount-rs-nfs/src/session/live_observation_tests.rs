use super::*;
use mount_rs_core::{Capabilities, DirEntry, Stats};
use mount_rs_memfs::MemoryFs;

// A wrapper may return the underlying handles while transforming path
// metadata. Such a wrapper must stay on its own lstat path by default.
struct ObservedDriver {
    fs: MemoryFs,
    lookups: Arc<AtomicU64>,
    transparent: bool,
}

#[async_trait::async_trait]
impl FsDriver for ObservedDriver {
    fn capabilities(&self) -> Capabilities {
        self.fs.capabilities()
    }

    fn supports_live_handle_attributes(&self) -> bool {
        self.transparent
    }

    fn supports_detached_handle_attributes(&self) -> bool {
        self.transparent
    }

    async fn lstat(&self, path: &str) -> FsResult<Stats> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let mut stats = self.fs.lstat(path).await?;
        if !self.transparent {
            stats.uid = 42;
            stats.dev = stats.dev.wrapping_add(1);
        }
        Ok(stats)
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        self.fs.stat(path).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        self.fs.open(path, flags, mode).await
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.fs.readdir(path).await
    }
}

async fn request(session: &Nfs3Session, procedure: u32, args: &[u8]) -> Vec<u8> {
    let call = crate::rpc::encode_call(21, NFS_PROGRAM, NFS_V3, procedure, None, None, args);
    session
        .handle_call(&call, NfsRequestContext::default())
        .await
        .unwrap()
}

async fn attributes(session: &Nfs3Session, file: &[u8]) -> Fattr3 {
    let args = crate::xdr::encode_xdr(|writer| writer.var_opaque(file));
    let result = request(session, NFSPROC3_GETATTR, &args).await;
    let (_, mut body) = crate::rpc::decode_reply(&result).unwrap();
    let reply = read_getattr_res(&mut body).unwrap();
    body.end("GETATTR").unwrap();
    assert_eq!(reply.status, NFS3_OK);
    reply.attributes.unwrap()
}

async fn read(session: &Nfs3Session, file: &[u8], offset: u64, count: u32) -> Read3res {
    let args = crate::xdr::encode_xdr(|writer| {
        write_read_args(
            writer,
            &Read3args {
                file: file.to_vec(),
                offset,
                count,
            },
        );
    });
    let result = request(session, NFSPROC3_READ, &args).await;
    let (_, mut body) = crate::rpc::decode_reply(&result).unwrap();
    let reply = read_read_res(&mut body, 4096).unwrap();
    body.end("READ").unwrap();
    assert_eq!(reply.status, NFS3_OK);
    reply
}

async fn remove_name(session: &Nfs3Session, name: &str) -> WccRes {
    let args = crate::xdr::encode_xdr(|w| {
        write_dir_op(
            w,
            &DirOpArgs {
                dir: session.handles.encode(&session.handles.root()),
                name: name.to_owned(),
            },
        )
    });
    let result = request(session, NFSPROC3_REMOVE, &args).await;
    let (_, mut body) = crate::rpc::decode_reply(&result).unwrap();
    let response = read_wcc_res(&mut body).unwrap();
    body.end("REMOVE").unwrap();
    response
}

#[tokio::test]
async fn removing_unseen_files_never_opens_or_pins_them() {
    for (max_handles, use_driver_ino, shared_concurrent_view) in [
        (None, true, false),
        (Some(2), true, false),
        (Some(2), false, false),
        (Some(2), true, true),
    ] {
        let fs = MemoryFs::empty();
        let session = Nfs3Session::new(
            fs.clone(),
            NfsSessionOptions {
                max_handles,
                use_driver_ino,
                shared_concurrent_view,
                ..NfsSessionOptions::default()
            },
        );
        for i in 0..8 {
            let name = format!("unknown-{i}");
            let path = format!("/{name}");
            fs.write_file(&path, b"unseen").await.unwrap();
            let response = remove_name(&session, &name).await;
            assert_eq!(response.status, NFS3_OK);
            assert_eq!(response.wcc.before.is_some(), !shared_concurrent_view);
            assert_eq!(response.wcc.after.is_some(), !shared_concurrent_view);
            assert_eq!(fs.lstat(&path).await.unwrap_err().code, ErrorCode::Enoent);
            assert!(session.retained_handles.all_closed());
            assert_eq!(session.handles.size(), 1, "only the root should remain");
        }
        assert!(session.destroy().await);
    }
}

#[tokio::test]
async fn removing_a_previously_unknown_hard_link_can_still_retain_an_issued_inode() {
    let fs = MemoryFs::empty();
    fs.write_file("/known", b"original").await.unwrap();
    let session = Nfs3Session::new(fs.clone(), NfsSessionOptions::default());
    // A best-effort open can fail during LOOKUP. Recreate the resulting
    // issued handle without a descriptor. Only the inode index still
    // identifies the file after another client moves its last link.
    let entry = session
        .handles
        .bind("/known", &fs.lstat("/known").await.unwrap());
    let handle = session.handles.encode(&entry);
    fs.link("/known", "/other").await.unwrap();
    fs.unlink("/known").await.unwrap();
    assert!(session.handles.at("/other").is_none());
    assert!(session.retained_handle(entry.id).is_none());
    assert_eq!(remove_name(&session, "other").await.status, NFS3_OK);
    assert!(session.retained_handle(entry.id).is_some());
    assert_eq!(read(&session, &handle, 0, 8).await.data, b"original");
    assert!(session.destroy().await);
}

#[tokio::test]
async fn removing_an_unseen_replacement_does_not_retain_it_for_the_old_handle() {
    for use_driver_ino in [true, false] {
        let fs = MemoryFs::empty();
        fs.write_file("/old", b"original").await.unwrap();
        let session = Nfs3Session::new(
            fs.clone(),
            NfsSessionOptions {
                use_driver_ino,
                ..NfsSessionOptions::default()
            },
        );
        let (entry, _, _) = session.attr_of("/old").await.unwrap();
        let handle = session.handles.encode(&entry);
        fs.write_file("/next", b"different").await.unwrap();
        fs.rename("/next", "/old").await.unwrap();
        assert_eq!(remove_name(&session, "old").await.status, NFS3_OK);
        assert_eq!(session.retained_handles.by_id.load().len(), 1);
        assert_eq!(session.handles.size(), 2);
        assert_eq!(read(&session, &handle, 0, 8).await.data, b"original");
        assert!(session.destroy().await);
    }
}

#[tokio::test]
async fn pathless_read_keeps_exact_eof_without_unverified_wrapper_attributes() {
    for transparent in [false, true] {
        for use_driver_ino in [false, true] {
            let fs = MemoryFs::empty();
            fs.write_file("/file", b"abc").await.unwrap();
            let session = Nfs3Session::new(
                ObservedDriver {
                    fs: fs.clone(),
                    lookups: Arc::new(AtomicU64::new(0)),
                    transparent,
                },
                NfsSessionOptions {
                    use_driver_ino,
                    ..NfsSessionOptions::default()
                },
            );
            let (entry, _, _) = session.attr_of("/file").await.unwrap();
            let file = session.handles.encode(&entry);
            fs.unlink("/file").await.unwrap();
            session.handles.orphan("/file").unwrap();
            let args = crate::xdr::encode_xdr(|writer| writer.var_opaque(&file));
            let result = request(&session, NFSPROC3_GETATTR, &args).await;
            let (_, mut body) = crate::rpc::decode_reply(&result).unwrap();
            let reply = read_getattr_res(&mut body).unwrap();
            body.end("GETATTR").unwrap();
            if transparent {
                assert_eq!(reply.status, NFS3_OK);
                let attr = reply.attributes.unwrap();
                assert_eq!((attr.fileid, attr.size, attr.nlink), (entry.fileid, 3, 0));
            } else {
                assert_eq!(reply.status, NFS3ERR_STALE);
                assert!(reply.attributes.is_none());
            }
            for count in [1, 3] {
                let reply = read(&session, &file, 0, count).await;
                assert_eq!(reply.data, &b"abc"[..count as usize]);
                assert_eq!(reply.eof, count == 3);
                if transparent {
                    let attr = reply.attributes.unwrap();
                    assert_eq!((attr.fileid, attr.size, attr.nlink), (entry.fileid, 3, 0));
                } else {
                    assert!(reply.attributes.is_none());
                }
            }
            assert!(session.destroy().await);
        }
    }
}

#[tokio::test]
async fn renamed_file_keeps_exact_eof_with_mapped_path_device() {
    for max_handles in [None, Some(4)] {
        let fs = MemoryFs::empty();
        fs.write_file("/old", b"abcdef").await.unwrap();
        fs.write_file("/next", b"x").await.unwrap();
        let session = Nfs3Session::new(
            ObservedDriver {
                fs: fs.clone(),
                lookups: Arc::new(AtomicU64::new(0)),
                transparent: false,
            },
            NfsSessionOptions {
                max_handles,
                ..NfsSessionOptions::default()
            },
        );
        let (entry, _, path_stat) = session.attr_of("/old").await.unwrap();
        let file = session.handles.encode(&entry);
        let handle = session.retained_handle(entry.id).unwrap();
        assert_ne!(handle.stat().await.unwrap().dev, path_stat.dev);
        fs.rename("/next", "/old").await.unwrap();
        for count in [1, 6] {
            let reply = read(&session, &file, 0, count).await;
            assert_eq!(reply.data, &b"abcdef"[..count as usize]);
            assert_eq!(reply.eof, count == 6);
            assert!(reply.attributes.is_none());
        }
        assert_eq!(session.handles.at("/old").unwrap().id, entry.id);
        assert!(session.destroy().await);
    }
}

#[tokio::test]
async fn cold_read_cannot_retain_a_replacement_under_the_original_handle() {
    for max_handles in [None, Some(4)] {
        for transparent in [false, true] {
            let fs = MemoryFs::empty();
            fs.write_file("/name", b"old").await.unwrap();
            fs.write_file("/next", b"replacement").await.unwrap();
            let session = Nfs3Session::new(
                ObservedDriver {
                    fs: fs.clone(),
                    lookups: Arc::new(AtomicU64::new(0)),
                    transparent,
                },
                NfsSessionOptions {
                    max_handles,
                    ..NfsSessionOptions::default()
                },
            );
            // A previous best-effort open failed. We have the name and
            // opaque handle but no retained descriptor for this inode.
            let entry = session
                .handles
                .bind("/name", &session.stat_of("/name").await.unwrap());
            let old = session.handles.encode(&entry);
            let _view = session.read_entry(&old).unwrap();
            fs.rename("/next", "/name").await.unwrap();
            let args = crate::xdr::encode_xdr(|writer| {
                write_read_args(
                    writer,
                    &Read3args {
                        file: old,
                        offset: 0,
                        count: 16,
                    },
                );
            });
            let result = request(&session, NFSPROC3_READ, &args).await;
            let (_, mut body) = crate::rpc::decode_reply(&result).unwrap();
            let reply = read_read_res(&mut body, 16).unwrap();
            body.end("READ").unwrap();
            assert_eq!(reply.status, NFS3ERR_STALE);
            assert!(reply.data.is_empty() && reply.attributes.is_none());
            assert!(session.retained_handles.all_closed());
            assert_eq!(session.handles.at("/name").unwrap().id, entry.id);
            let (new, _, _) = session.attr_of("/name").await.unwrap();
            assert_ne!(new.id, entry.id);
            assert!(
                session.handles.entry(entry.id).is_none(),
                "leaked provisional pin"
            );
            let data = read(&session, &session.handles.encode(&new), 0, 16).await;
            assert_eq!(data.data, b"replacement");
            assert!(data.eof);
            assert!(session.destroy().await);
        }
    }
}

#[tokio::test]
async fn unframed_large_file_reads_require_a_live_binding_and_driver_opt_in() {
    for (transparent, max_handles) in [(true, None), (false, None), (true, Some(8))] {
        let fs = MemoryFs::empty();
        let size = 128 * 1024;
        let mut source = vec![5; size];
        source[4096..8192].fill(7);
        fs.write_file_owned("/file", source).await.unwrap();
        let lookups = Arc::new(AtomicU64::new(0));
        let session = Nfs3Session::new(
            ObservedDriver {
                fs: fs.clone(),
                lookups: Arc::clone(&lookups),
                transparent,
            },
            NfsSessionOptions {
                max_handles,
                ..NfsSessionOptions::default()
            },
        );
        let (entry, _, _) = session.attr_of("/file").await.unwrap();
        let file = session.handles.encode(&entry);
        fs.lstat("/file").await.unwrap();
        fs.lstat("/file").await.unwrap();
        lookups.store(0, Ordering::Relaxed);
        let page = read(&session, &file, 4096, 4096).await;
        assert_eq!(page.data, [7; 4096]);
        assert!(!page.eof);
        let attr = page.attributes.unwrap();
        assert_eq!(attr.uid, if transparent { 0 } else { 42 });
        assert_eq!(attr.size, size as u64);
        assert_eq!(
            lookups.load(Ordering::Relaxed) == 0,
            transparent && max_handles.is_none()
        );

        fs.truncate("/file", size as u64 - 7).await.unwrap();
        fs.chmod("/file", 0o600).await.unwrap();
        fs.lstat("/file").await.unwrap();
        let tail = read(&session, &file, size as u64 - 12, 4096).await;
        assert!(tail.eof);
        assert_eq!(tail.data, [5; 5]);
        assert_eq!(tail.attributes.unwrap(), attributes(&session, &file).await);
        assert!(session.destroy().await);
    }
}

#[tokio::test]
async fn named_observations_require_driver_opt_in_and_preserve_post_op_metadata() {
    for transparent in [false, true] {
        let fs = MemoryFs::empty();
        fs.write_file("/file", b"original").await.unwrap();
        let lookups = Arc::new(AtomicU64::new(0));
        let session = Nfs3Session::new(
            ObservedDriver {
                fs: fs.clone(),
                lookups: Arc::clone(&lookups),
                transparent,
            },
            NfsSessionOptions::default(),
        );
        let (entry, _, _) = session.attr_of("/file").await.unwrap();
        let file = session.handles.encode(&entry);
        fs.lstat("/file").await.unwrap();
        fs.lstat("/file").await.unwrap();
        lookups.store(0, Ordering::Relaxed);
        let before = attributes(&session, &file).await;
        assert_eq!(before.uid, if transparent { 0 } else { 42 });
        let first = read(&session, &file, 2, 3).await;
        assert_eq!(first.data, b"igi");
        assert!(!first.eof);
        assert_eq!(first.attributes.unwrap().uid, before.uid);
        assert_eq!(
            lookups.load(Ordering::Relaxed),
            if transparent { 0 } else { 2 }
        );

        fs.truncate("/file", 3).await.unwrap();
        fs.chmod("/file", 0o600).await.unwrap();
        let changed = attributes(&session, &file).await;
        assert_eq!((changed.size, changed.mode), (3, 0o600));
        let tail = read(&session, &file, 2, 4096).await;
        assert_eq!(tail.data, b"i");
        assert!(tail.eof);
        assert_eq!(tail.attributes.unwrap(), attributes(&session, &file).await);
        let past = read(&session, &file, 9, 0).await;
        assert!(past.eof && past.data.is_empty());
        assert!(session.destroy().await);
    }
}

#[tokio::test]
async fn getattr_does_not_bind_an_external_replacement_to_an_old_handle() {
    for max_handles in [None, Some(4)] {
        for retained in [false, true] {
            let fs = MemoryFs::empty();
            fs.write_file("/name", b"old").await.unwrap();
            fs.write_file("/new", b"replacement").await.unwrap();
            let session = Nfs3Session::new(
                fs.clone(),
                NfsSessionOptions {
                    max_handles,
                    ..NfsSessionOptions::default()
                },
            );
            let entry = if retained {
                session.attr_of("/name").await.unwrap().0
            } else {
                session
                    .handles
                    .bind("/name", &fs.lstat("/name").await.unwrap())
            };
            let old = session.handles.encode(&entry);
            let _bound = session.read_entry(&old).unwrap();
            // The backend changed without a session rename or LOOKUP.
            fs.rename("/new", "/name").await.unwrap();
            let args = crate::xdr::encode_xdr(|writer| writer.var_opaque(&old));
            let result = request(&session, NFSPROC3_GETATTR, &args).await;
            let (_, mut body) = crate::rpc::decode_reply(&result).unwrap();
            let reply = read_getattr_res(&mut body).unwrap();
            body.end("GETATTR").unwrap();
            if retained {
                assert_eq!(reply.status, NFS3_OK);
                let attr = reply.attributes.unwrap();
                assert_eq!((attr.fileid, attr.size, attr.nlink), (entry.fileid, 3, 0));
                let data = read(&session, &old, 0, 3).await;
                assert_eq!(data.data, b"old");
                assert!(data.eof);
                let observed = data.attributes.unwrap();
                assert_eq!(
                    (observed.fileid, observed.size, observed.nlink),
                    (entry.fileid, 3, 0)
                );
            } else {
                assert_eq!(reply.status, NFS3ERR_STALE);
                assert!(reply.attributes.is_none());
            }
            assert_eq!(session.handles.at("/name").unwrap().id, entry.id);
            let (new, attr, _) = session.attr_of("/name").await.unwrap();
            assert_ne!(new.id, entry.id);
            assert_eq!(attr.size, 11);
            assert!(session.destroy().await);
        }
    }
}

#[tokio::test]
async fn keyless_getattr_and_relookup_keep_a_replacement_separate() {
    for max_handles in [None, Some(4)] {
        for retained in [false, true] {
            let fs = MemoryFs::empty();
            fs.write_file("/file", b"old").await.unwrap();
            fs.write_file("/next", b"replacement").await.unwrap();
            let session = Nfs3Session::new(
                fs.clone(),
                NfsSessionOptions {
                    max_handles,
                    use_driver_ino: false,
                    ..NfsSessionOptions::default()
                },
            );
            let original = if retained {
                session.attr_of("/file").await.unwrap().0
            } else {
                session
                    .handles
                    .bind("/file", &fs.lstat("/file").await.unwrap())
            };
            let old = session.handles.encode(&original);
            assert!(original.key.is_none());
            fs.rename("/next", "/file").await.unwrap();
            let result = session.getattr_attributes(&old).await;
            if retained {
                let attr = result.unwrap();
                assert_eq!(
                    (attr.fileid, attr.size, attr.nlink),
                    (original.fileid, 3, 0)
                );
                let data = read(&session, &old, 0, 1).await;
                assert_eq!(data.data, b"o");
                assert!(!data.eof);
                let observed = data.attributes.unwrap();
                assert_eq!(
                    (observed.fileid, observed.size, observed.nlink),
                    (original.fileid, 3, 0)
                );
            } else {
                assert_eq!(result.unwrap_err().code, ErrorCode::Estale);
                let opened = session.ensure_retained_handle(&original, "/file").await;
                assert!(matches!(opened, Err(e) if e.code == ErrorCode::Estale));
                assert!(session.retained_handles.all_closed());
            }
            assert_eq!(
                session.handles.ids_at("/file"),
                Some((original.id, original.fileid))
            );
            let (next, _, _) = session.attr_of("/file").await.unwrap();
            assert!(next.key.is_none());
            assert_ne!(original.id, next.id);
            assert_ne!(original.fileid, next.fileid);
            let new = session.handles.encode(&next);
            assert_eq!(read(&session, &new, 0, 16).await.data, b"replacement");
            if retained {
                assert_eq!(read(&session, &old, 0, 16).await.data, b"old");
            } else {
                assert!(session.handles.decode(&old).is_err());
            }
            assert!(session.destroy().await);
        }
    }
}

#[tokio::test]
async fn detached_descriptor_keeps_its_own_size_and_bytes_after_replacement() {
    for shared_concurrent_view in [false, true] {
        let fs = MemoryFs::empty();
        fs.write_file("/name", b"old").await.unwrap();
        let session = Nfs3Session::new(
            fs.clone(),
            NfsSessionOptions {
                shared_concurrent_view,
                ..NfsSessionOptions::default()
            },
        );
        let (entry, _, _) = session.attr_of("/name").await.unwrap();
        let old = session.handles.encode(&entry);
        fs.unlink("/name").await.unwrap();
        session.handles.orphan("/name").unwrap();
        fs.write_file("/name", b"replacement").await.unwrap();
        let (next, _, _) = session.attr_of("/name").await.unwrap();
        let new = session.handles.encode(&next);
        assert_ne!(entry.id, next.id);
        assert_eq!(attributes(&session, &old).await.size, 3);
        let reply = read(&session, &old, 0, 4).await;
        assert_eq!(reply.data, b"old");
        assert!(reply.eof);
        let attr = reply.attributes.unwrap();
        assert_eq!((attr.fileid, attr.size, attr.nlink), (entry.fileid, 3, 0));
        assert_eq!(read(&session, &new, 0, 4).await.data, b"repl");
        assert!(session.destroy().await);
    }
}

#[tokio::test]
async fn local_read_does_not_join_the_namespace_wait_queue() {
    let fs = MemoryFs::empty();
    fs.write_file("/read", b"contents").await.unwrap();
    let session = Nfs3Session::new(fs.clone(), NfsSessionOptions::default());
    let (entry, _, _) = session.attr_of("/read").await.unwrap();
    let file = session.handles.encode(&entry);
    fs.lstat("/read").await.unwrap();
    fs.lstat("/read").await.unwrap();
    let _ = session.read_entry(&file).unwrap();
    let attr_args = crate::xdr::encode_xdr(|w| w.var_opaque(&file));
    let read_args = crate::xdr::encode_xdr(|w| {
        w.var_opaque(&file);
        w.u64(2);
        w.u32(4);
    });
    let call = |version, procedure, args: &[u8]| {
        crate::rpc::encode_call(31, NFS_PROGRAM, version, procedure, None, None, args)
    };
    let getattr = call(NFS_V3, NFSPROC3_GETATTR, &attr_args);
    let read = call(NFS_V3, NFSPROC3_READ, &read_args);
    assert!(session.try_local_read(&getattr).is_some());
    assert!(
        session
            .try_local_read(&call(NFS_V4, NFSPROC3_READ, &read_args))
            .is_none()
    );
    assert!(
        session
            .try_local_read(&call(NFS_V3, NFSPROC3_READLINK, &attr_args))
            .is_none()
    );
    assert!(session.try_local_read(&read[..read.len() - 1]).is_none());
    let write = session.path_lock.write().await;
    // GETATTR has to fall back to the original queued namespace path.
    assert!(session.try_local_read(&getattr).is_none());
    // READ can only reply from an independently validated live handle.
    let result = session.try_local_read(&read).expect("certified live read");
    let frame = result.framed().unwrap();
    let (_, mut body) = crate::rpc::decode_reply(&frame[4..]).unwrap();
    let reply = read_read_res(&mut body, 4096).unwrap();
    body.end("READ").unwrap();
    assert_eq!(reply.status, NFS3_OK);
    assert_eq!(reply.data, b"nten");
    assert!(!reply.eof);
    drop(write);
    let stats = session.stats();
    assert_eq!((stats.requests, stats.replies), (2, 2));
    assert_eq!(stats.procedures["NFS:GETATTR"], 1);
    assert_eq!(stats.procedures["NFS:READ"], 1);
    // A miss does not count twice when the worker subsequently replies.
    assert!(
        session
            .handle_call(&getattr, NfsRequestContext::default())
            .await
            .is_some()
    );
    assert!(session.destroy().await);
    assert!(session.try_local_read(&read).is_none());
    let stats = session.stats();
    assert_eq!((stats.requests, stats.replies), (3, 3));
    assert_eq!((stats.errors, stats.dropped), (0, 0));
    assert_eq!(stats.procedures["NFS:GETATTR"], 2);
    assert_eq!(stats.procedures["NFS:READ"], 1);
}

#[test]
fn local_reply_stripes_include_each_increment_and_wrap_consistently() {
    let stats = SharedStats::default();
    stats.0.local[0].getattr.store(u64::MAX, Ordering::Relaxed);
    std::thread::scope(|scope| {
        for _ in 0..REPLY_STRIPES * 2 {
            scope.spawn(|| {
                stats.record_local_reply(NFSPROC3_GETATTR);
                stats.record_local_reply(NFSPROC3_READ);
            });
        }
    });
    let count = (REPLY_STRIPES * 2) as u64;
    let view = stats.snapshot();
    assert_eq!(view.procedures["NFS:GETATTR"], count - 1);
    assert_eq!(view.procedures["NFS:READ"], count);
    assert_eq!(
        (view.requests, view.replies),
        (count * 2 - 1, count * 2 - 1)
    );
}

#[test]
fn local_reply_counts_are_consistent_during_concurrent_snapshots() {
    let stats = SharedStats::default();
    // An ordinary dropped request and a completed v4 request stay separate.
    stats.record_request();
    stats.record_dropped();
    stats.record_request();
    stats.record_procedure(ProcedureSlot::v4(crate::v4::NFSPROC4_COMPOUND));
    stats.record_reply();
    let check = || {
        let view = stats.snapshot();
        assert_eq!(view.requests, view.replies + 1);
        assert_eq!(view.dropped, 1);
        assert_eq!(view.procedures["NFS4:COMPOUND"], 1);
        assert_eq!(view.procedures.values().sum::<u64>(), view.replies);
    };
    std::thread::scope(|scope| {
        for procedure in [NFSPROC3_GETATTR, NFSPROC3_READ] {
            let counters = stats.clone();
            scope.spawn(move || {
                for _ in 0..4096 {
                    counters.record_local_reply(procedure);
                }
            });
        }
        for _ in 0..128 {
            check();
        }
    });
    check();
    let view = stats.snapshot();
    assert_eq!(view.procedures["NFS:GETATTR"], 4096);
    assert_eq!(view.procedures["NFS:READ"], 4096);
    assert_eq!(view.replies, 8193);
}

enum InvalidObservation {
    TooLong,
    Repeated,
    OtherFile,
    FilledTooLong,
    FilledOtherFile,
}

struct Probe {
    stats: Stats,
    fault: InvalidObservation,
}

#[async_trait::async_trait]
impl FileHandle for Probe {
    fn try_visit_read_at(
        &self,
        _path: &str,
        _offset: u64,
        limit: usize,
        receive: &mut dyn FnMut(&[u8], &Stats),
    ) {
        assert_eq!(limit, 1);
        match self.fault {
            InvalidObservation::FilledTooLong | InvalidObservation::FilledOtherFile => {}
            InvalidObservation::TooLong => receive(b"ab", &self.stats),
            InvalidObservation::Repeated => {
                receive(b"a", &self.stats);
                receive(b"b", &self.stats);
            }
            InvalidObservation::OtherFile => {
                let mut other = self.stats.clone();
                other.ino += 1;
                receive(b"b", &other);
            }
        }
    }

    fn try_read_into_at_with_stat(
        &self,
        _path: &str,
        _position: u64,
        output: &mut [u8],
    ) -> Option<(usize, Stats)> {
        output.fill(17);
        match self.fault {
            InvalidObservation::FilledTooLong => Some((output.len() + 1, self.stats.clone())),
            InvalidObservation::FilledOtherFile => {
                let mut other = self.stats.clone();
                other.ino += 1;
                Some((output.len(), other))
            }
            _ => unreachable!("the visitor already completed the read"),
        }
    }

    async fn read(&self, _buf: &mut [u8], _offset: Option<u64>) -> FsResult<usize> {
        panic!("a completed observation must not repeat the read")
    }
    async fn write(&self, _buf: &[u8], _offset: Option<u64>) -> FsResult<usize> {
        unreachable!()
    }
    async fn stat(&self) -> FsResult<Stats> {
        Ok(self.stats.clone())
    }
    async fn truncate(&self, _len: u64) -> FsResult<()> {
        unreachable!()
    }
    async fn close(&self) -> FsResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn invalid_resident_observations_never_return_bytes_or_repeat_a_read() {
    for (fault, expected) in [
        (InvalidObservation::TooLong, NFS3ERR_IO),
        (InvalidObservation::Repeated, NFS3ERR_IO),
        (InvalidObservation::OtherFile, NFS3ERR_STALE),
        (InvalidObservation::FilledTooLong, NFS3ERR_IO),
        (InvalidObservation::FilledOtherFile, NFS3ERR_STALE),
    ] {
        let fs = MemoryFs::empty();
        fs.write_file("/file", b"ab").await.unwrap();
        let stats = fs.lstat("/file").await.unwrap();
        let session = Nfs3Session::new(fs, NfsSessionOptions::default());
        let entry = session.handles.bind_pinned("/file", &stats);
        let file = session.handles.encode(&entry);
        let probe: Arc<dyn FileHandle> = Arc::new(Probe { stats, fault });
        let result = session
            .retained_handles
            .retain(entry.id, &probe, &session.destroyed);
        assert!(matches!(result, RetainOutcome::Inserted(_)));
        let args = crate::xdr::encode_xdr(|writer| {
            write_read_args(
                writer,
                &Read3args {
                    file,
                    offset: 0,
                    count: 1,
                },
            )
        });
        let record = request(&session, NFSPROC3_READ, &args).await;
        let (_, mut body) = crate::rpc::decode_reply(&record).unwrap();
        let result = read_read_res(&mut body, 1).unwrap();
        body.end("invalid read observation").unwrap();
        assert_eq!(result.status, expected);
        assert!(result.attributes.is_none() && result.data.is_empty());
        assert!(session.destroy().await);
    }
}

#[tokio::test]
async fn retained_hit_never_reopens_a_destroyed_session() {
    let fs = MemoryFs::empty();
    fs.write_file("/file", b"data").await.unwrap();
    let session = Nfs3Session::new(fs, NfsSessionOptions::default());
    let (entry, _, _) = session.attr_of("/file").await.unwrap();
    let retained = session.retained_handle(entry.id).unwrap();
    let hit = session
        .ensure_retained_handle(&entry, "/file")
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&retained, &hit));
    // Pause teardown after its flag but before it removes any handles.
    session.destroyed.store(true, Ordering::SeqCst);
    let result = session.ensure_retained_handle(&entry, "/file").await;
    assert!(matches!(result, Err(error) if error.code == ErrorCode::Estale));
    assert!(session.destroy().await);
}

#[tokio::test]
async fn namespace_drains_every_reader_before_remove_and_cleanup() {
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    let fs = MemoryFs::empty();
    fs.write_file("/item", b"old").await.unwrap();
    let session = Nfs3Session::new(fs.clone(), NfsSessionOptions::default());
    let (entry, _, _) = session.attr_of("/item").await.unwrap();
    let file = session.handles.encode(&entry);
    fs.lstat("/item").await.unwrap();
    fs.lstat("/item").await.unwrap();
    let _ = session.read_entry(&file).unwrap();
    let args = crate::xdr::encode_xdr(|writer| writer.var_opaque(&file));
    let call =
        crate::rpc::encode_call(31, NFS_PROGRAM, NFS_V3, NFSPROC3_GETATTR, None, None, &args);
    assert!(session.try_local_read(&call).is_some());

    // Admit on other threads and release here, as when a task migrates.
    let admit = || {
        let gate = Arc::clone(&session.path_lock);
        std::thread::spawn(move || {
            let mut future = std::pin::pin!(gate.read_owned());
            let Poll::Ready(reader) = future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("unexpected namespace writer");
            };
            reader
        })
        .join()
        .unwrap()
    };
    let first = admit();
    let last = admit();
    {
        let mut closing = std::pin::pin!(session.destroy());
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(!session.destroyed());
        assert!(session.try_local_read(&call).is_none());
    }
    // Cancellation before exclusive admission must restore new readers.
    assert!(session.try_local_read(&call).is_some());

    let mut remove = std::pin::pin!(remove_name(&session, "item"));
    assert!(
        remove
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(session.try_local_read(&call).is_none());
    let mut following = std::pin::pin!(session.path_lock.read());
    assert!(
        following
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(first);
    assert!(
        remove
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(fs.lstat("/item").await.unwrap().size, 3);
    drop(last);
    let limit = Duration::from_secs(5);
    let removed = tokio::time::timeout(limit, remove).await.unwrap();
    assert_eq!(removed.status, NFS3_OK);
    drop(tokio::time::timeout(limit, following).await.unwrap());
    assert_eq!(fs.lstat("/item").await.unwrap_err().code, ErrorCode::Enoent);
    fs.write_file("/item", b"replacement").await.unwrap();
    let (replacement, _, _) = session.attr_of("/item").await.unwrap();
    assert_ne!(replacement.id, entry.id);
    assert!(session.try_local_read(&call).is_none());

    // Only the final reader may wake the executor. The first departure
    // can wake a writer too, so let that wake go to a no-op waker. Then
    // register the real task while one reader is still outstanding.
    let first = admit();
    let last = admit();
    let (parked, waiting) = tokio::sync::oneshot::channel();
    let closing = tokio::spawn({
        let session = session.clone();
        async move {
            let mut close = std::pin::pin!(session.destroy());
            assert!(
                close
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            drop(last);
            let mut parked = Some(parked);
            std::future::poll_fn(|cx| {
                let state = close.as_mut().poll(cx);
                if let Some(signal) = parked.take() {
                    assert!(state.is_pending());
                    signal.send(()).unwrap();
                }
                state
            })
            .await
        }
    });
    tokio::time::timeout(limit, async {
        waiting.await.expect("destroy did not re-park");
        assert!(!session.destroyed());
        // No try_read here. Even rejected admission can wake the writer.
        drop(first);
        assert!(closing.await.expect("teardown task"));
    })
    .await
    .expect("destroy must wake after the last reader leaves");
    assert!(session.destroyed());
    assert!(session.try_local_read(&call).is_none());
}
