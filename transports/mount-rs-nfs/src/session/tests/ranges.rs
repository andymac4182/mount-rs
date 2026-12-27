use super::*;

#[tokio::test]
async fn removing_an_unseen_replacement_detaches_the_old_name_even_on_unlink_error() {
    for use_driver_ino in [false, true] {
        let driver = CountingOpenDriver::new(None);
        let fs = driver.backing.clone();
        fs.write_file("/old", b"first").await.unwrap();
        let session = Nfs3Session::new(
            driver.clone(),
            NfsSessionOptions {
                use_driver_ino,
                ..NfsSessionOptions::default()
            },
        );
        let (old, _, _) = session.attr_of("/old").await.unwrap();
        assert_eq!(driver.open_now(), 1);
        fs.write_file("/new", b"second").await.unwrap();
        fs.rename("/new", "/old").await.unwrap();

        // The observed replacement invalidates the alias independently
        // of whether this session can actually unlink the replacement.
        let args = crate::xdr::encode_xdr(|w| {
            write_dir_op(
                w,
                &DirOpArgs {
                    dir: session.handles.encode(&session.handles.root()),
                    name: "old".to_owned(),
                },
            )
        });
        let call =
            crate::rpc::encode_call(42, NFS_PROGRAM, NFS_V3, NFSPROC3_REMOVE, None, None, &args);
        let reply = session
            .handle_call(&call, NfsRequestContext::default())
            .await
            .unwrap();
        let (_, mut body) = crate::rpc::decode_reply(&reply).unwrap();
        assert_eq!(read_wcc_res(&mut body).unwrap().status, NFS3ERR_NOTSUPP);
        body.end("REMOVE").unwrap();
        assert_eq!(
            session.handles.path_of(&old).unwrap_err().code,
            ErrorCode::Estale
        );
        assert_eq!(driver.opens.load(Ordering::SeqCst), 1);
        assert!(session.retained_handle(old.id).is_some());
        assert_eq!(fs.stat("/old").await.unwrap().size, 6);
        assert!(session.destroy().await);
        assert_eq!(driver.open_now(), 0);
    }
}

#[tokio::test]
async fn queued_local_range_is_immutable_across_overwrite_and_teardown() {
    let driver = MemoryFs::empty();
    let source: Vec<_> = (0..4096).map(|n| (n % 251) as u8).collect();
    driver.write_file("/data", &source).await.unwrap();
    let s = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
    assert!(s.has_local_reads());
    let stats = driver.lstat("/data").await.unwrap();
    let entry = s.handles.bind("/data", &stats);
    let file = s.handles.encode(&entry);
    s.ensure_retained_handle(&entry, "/data").await.unwrap();
    s.read_entry(&file).unwrap();
    driver.lstat("/data").await.unwrap();

    let read = |offset, count| {
        let args = crate::xdr::encode_xdr(|w| {
            w.var_opaque(&file);
            w.u64(offset);
            w.u32(count);
        });
        crate::rpc::encode_call(
            0x9080_7060,
            NFS_PROGRAM,
            NFS_V3,
            NFSPROC3_READ,
            None,
            None,
            &args,
        )
    };
    let call = read(4, 4096);
    assert!(s.try_local_read(&read(0, 32769)).is_none());
    let mut trailing = call.clone();
    trailing.push(0);
    assert!(s.try_local_read(&trailing).is_none());
    let getattr = crate::rpc::encode_call(
        0x9080_7061,
        NFS_PROGRAM,
        NFS_V3,
        NFSPROC3_GETATTR,
        None,
        None,
        &crate::xdr::encode_xdr(|w| w.var_opaque(&file)),
    );
    let held = {
        let _writer = s.path_lock.write().await;
        assert!(s.try_local_read(&getattr).is_none());
        assert_eq!(s.stats().requests, 0);
        s.try_local_read(&call).expect("certified retained range")
    };
    assert!(matches!(&held, ReplyBytes::Shared { .. }));
    assert_eq!(held.parts().1, &source[4..]);
    for (offset, count, shared) in [
        (0u64, 4096u32, true),
        (0, 16385, true),
        (0, 32768, true),
        (1, 4096, false),
        (128, 4096, true),
        (132, 4096, false),
        (0, 1024, false),
        (4096, 4096, false),
    ] {
        let result = s.try_local_read(&read(offset, count)).unwrap();
        assert_eq!(matches!(&result, ReplyBytes::Shared { .. }), shared);
        let frame = result.framed().unwrap();
        let (rpc, mut body) = crate::rpc::decode_reply(&frame[4..]).unwrap();
        assert_eq!(rpc.xid, 0x9080_7060);
        let r = read_read_res(&mut body, 4096).unwrap();
        let start = offset as usize;
        let end = (start + count as usize).min(source.len());
        assert_eq!(r.data.as_slice(), &source[start..end]);
        assert_eq!(r.eof, end == source.len());
        assert_eq!(r.attributes.unwrap().size, 4096);
        body.end("local range reply").unwrap();
    }
    assert_eq!(s.stats().requests, 9);
    assert_eq!(s.stats().replies, 9);
    driver.write_file("/data", &[9; 4096]).await.unwrap();
    let fresh = s
        .handle_call(&call, NfsRequestContext::default())
        .await
        .unwrap();
    let (_, mut reader) = crate::rpc::decode_reply(&fresh).unwrap();
    assert_eq!(read_read_res(&mut reader, 4096).unwrap().data, [9; 4092]);
    assert_eq!(held.parts().1, &source[4..]);
    assert!(s.destroy().await);
    assert!(s.try_local_read(&call).is_none());
    assert_eq!(held.parts().1, &source[4..]);
}

#[tokio::test]
async fn malformed_local_ranges_do_not_fall_through_to_a_second_read() {
    use mount_rs_core::{ReadRange, Stats};
    struct BadRange {
        count: usize,
        stats: Stats,
        len: usize,
        fill: bool,
    }
    #[async_trait::async_trait]
    impl FileHandle for BadRange {
        fn try_read_range_at_with_stat(
            &self,
            _path: &str,
            _offset: u64,
            _limit: usize,
        ) -> Option<(ReadRange, Stats)> {
            if self.fill {
                return None;
            }
            let range = ReadRange::new(Arc::new(vec![7; self.len]), 0, self.len)?;
            Some((range, self.stats.clone()))
        }
        fn try_read_into_at_with_stat(
            &self,
            _path: &str,
            _position: u64,
            output: &mut [u8],
        ) -> Option<(usize, Stats)> {
            assert!(self.fill);
            assert_eq!(output.len(), self.count);
            output.fill(17);
            Some((self.len, self.stats.clone()))
        }
        fn try_visit_read_at(
            &self,
            _path: &str,
            _offset: u64,
            _limit: usize,
            _receive: &mut dyn FnMut(&[u8], &Stats),
        ) {
            panic!("completed observation must not repeat the read")
        }
        async fn read(&self, _buf: &mut [u8], _offset: Option<u64>) -> FsResult<usize> {
            panic!("already completed a positional read")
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

    for (count, len, status, fill) in [
        (4, 5, NFS3ERR_IO, false),
        (4, 4, NFS3ERR_STALE, false),
        (0, 1, NFS3ERR_IO, true),
        (4, 5, NFS3ERR_IO, true),
        (4, 4, NFS3ERR_STALE, true),
        (257, 258, NFS3ERR_IO, true),
        (257, 257, NFS3ERR_STALE, true),
        (4096, 4097, NFS3ERR_IO, true),
        (4096, 4096, NFS3ERR_STALE, true),
        (16385, 16386, NFS3ERR_IO, true),
        (32768, 32769, NFS3ERR_IO, true),
        (32768, 32768, NFS3ERR_STALE, true),
    ] {
        let fs = MemoryFs::empty();
        fs.write_file("/data", b"xyzzy").await.unwrap();
        let mut stats = fs.lstat("/data").await.unwrap();
        let s = Nfs3Session::new(fs, NfsSessionOptions::default());
        let entry = s.handles.bind_pinned("/data", &stats);
        let file = s.handles.encode(&entry);
        s.read_entry(&file).unwrap();
        if status == NFS3ERR_STALE {
            stats.ino += 1;
        }
        let h: Arc<dyn FileHandle> = Arc::new(BadRange {
            count,
            stats,
            len,
            fill,
        });
        assert!(matches!(
            s.retained_handles.retain(entry.id, &h, &s.destroyed),
            RetainOutcome::Inserted(_)
        ));
        let args = crate::xdr::encode_xdr(|w| {
            w.var_opaque(&file);
            w.u64(0);
            w.u32(count as u32);
        });
        let call =
            crate::rpc::encode_call(7, NFS_PROGRAM, NFS_V3, NFSPROC3_READ, None, None, &args);
        let result = s.try_local_read(&call).expect("completed observation");
        let frame = result.framed().unwrap();
        let (_, mut body) = crate::rpc::decode_reply(&frame[4..]).unwrap();
        let r = read_read_res(&mut body, 4096).unwrap();
        assert_eq!(r.status, status);
        assert!(r.attributes.is_none() && r.data.is_empty());
        body.end("failed range").unwrap();
        assert_eq!(s.stats().requests, 1);
        assert_eq!(s.stats().replies, 1);
        assert_eq!(s.stats().errors, 1);
        assert!(s.destroy().await);
    }
}

#[tokio::test]
async fn repeated_getattr_and_read_use_fresh_stats_without_reopening_a_renamed_file() {
    let driver = CountingOpenDriver::new(None);
    driver.backing.write_file("/data", b"x").await.unwrap();
    let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
    let stats = driver.backing.stat("/data").await.unwrap();
    let file = session.handles.bind("/data", &stats);
    let handle = session.handles.encode(&file);
    assert_eq!(session.getattr_attributes(&handle).await.unwrap().size, 1);
    let old = session.read_entry(&handle).unwrap();
    assert!(matches!(&old, ReadEntry::Bound(_)));
    let open = driver.backing.open("/data", "r+", 0).await.unwrap();
    open.write(b"live", Some(0)).await.unwrap();
    open.close().await.unwrap();
    assert_eq!(session.getattr_attributes(&handle).await.unwrap().size, 4);
    driver.backing.rename("/data", "/moved").await.unwrap();
    session.handles.remap("/data", "/moved");
    driver
        .backing
        .write_file("/data", b"replacement")
        .await
        .unwrap();
    // A post-op observation from an earlier READ must never install
    // the replacement under the original descriptor's name.
    assert!(session.read_post_op(&old, Some("/data")).await.is_none());
    assert!(session.handles.at("/data").is_none());
    let args = crate::xdr::encode_xdr(|writer| {
        write_read_args(
            writer,
            &Read3args {
                file: handle.clone(),
                offset: 0,
                count: 4,
            },
        )
    });
    let call = crate::rpc::encode_call(7, NFS_PROGRAM, NFS_V3, NFSPROC3_READ, None, None, &args);
    for orphan in [false, true] {
        if orphan {
            driver.backing.unlink("/moved").await.unwrap();
            session.handles.orphan("/moved").unwrap();
        }
        let attr = session.getattr_attributes(&handle).await.unwrap();
        assert_eq!((attr.fileid, attr.size), (file.fileid, 4));
        let reply = session
            .handle_call(&call, NfsRequestContext::default())
            .await
            .unwrap();
        let (_, mut body) = crate::rpc::decode_reply(&reply).unwrap();
        let read = read_read_res(&mut body, 4).unwrap();
        assert_eq!(read.status, NFS3_OK);
        assert_eq!(read.data, b"live");
        assert_eq!(read.attributes.unwrap().fileid, file.fileid);
    }
    assert_eq!(driver.opens.load(Ordering::SeqCst), 1);
    assert!(session.destroy().await);
    assert_eq!(driver.open_now(), 0);
    assert!(session.handles.read_entry(&handle).is_err());
}

#[tokio::test]
async fn shared_reads_cannot_reuse_the_local_binding_front() {
    let fs = MemoryFs::new(MemoryOptions::default());
    fs.write_file("/data", b"abc").await.unwrap();
    let stats = fs.stat("/data").await.unwrap();
    let session = Nfs3Session::new(
        fs,
        NfsSessionOptions {
            shared_concurrent_view: true,
            ..NfsSessionOptions::default()
        },
    );
    let file = session.handles.bind("/data", &stats);
    let handle = session.handles.encode(&file);
    assert!(matches!(
        session.handles.read_entry(&handle),
        Ok(ReadEntry::Bound(_))
    ));
    assert!(matches!(
        session.read_entry(&handle),
        Ok(ReadEntry::Ordinary(_))
    ));
    assert!(session.destroy().await);
}

#[tokio::test]
async fn direct_small_and_wide_reads_hit_a_large_file_and_preserve_queued_bytes() {
    let fs = MemoryFs::empty();
    let data = (0..1024 * 1024)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    fs.write_file("/data", &data).await.unwrap();
    let s = Nfs3Session::new(fs.clone(), NfsSessionOptions::default());
    let stats = fs.lstat("/data").await.unwrap();
    let entry = s.handles.bind("/data", &stats);
    let file = s.handles.encode(&entry);
    s.ensure_retained_handle(&entry, "/data").await.unwrap();
    s.read_entry(&file).unwrap();
    fs.lstat("/data").await.unwrap();
    let mut held = Vec::new();
    for count in [
        0usize, 1, 7, 16, 17, 32, 33, 256, 257, 320, 512, 513, 2049, 4095, 4096, 4097, 8192, 16384,
        32768,
    ] {
        for start in [13, data.len() - count, data.len() - 3, data.len()] {
            let args = crate::xdr::encode_xdr(|w| {
                w.var_opaque(&file);
                w.u64(start as u64);
                w.u32(count as u32);
            });
            let call =
                crate::rpc::encode_call(7, NFS_PROGRAM, NFS_V3, NFSPROC3_READ, None, None, &args);
            let reply = s
                .try_local_read(&call)
                .expect("large live file must answer synchronously");
            held.push((reply, start, count));
        }
    }
    fs.write_file("/data", b"replacement").await.unwrap();
    assert!(s.destroy().await);
    for (reply, start, count) in held {
        let frame = reply.framed().unwrap();
        let (header, mut body) = crate::rpc::decode_reply(&frame[4..]).unwrap();
        assert_eq!(header.xid, 7);
        let observed = read_read_res(&mut body, count).unwrap();
        let end = (start + count).min(data.len());
        assert_eq!(observed.data.as_slice(), &data[start..end]);
        assert_eq!(observed.eof, end == data.len());
        assert_eq!(observed.attributes.unwrap().size, data.len() as u64);
        body.end("direct positional read").unwrap();
    }
}
