//! NFSv3 READ runs concurrently with namespace updates. A retained open
//! descriptor can already be pathless before the handle table is remapped.
use std::sync::Arc;
use std::time::Duration;

use mount_rs_core::{Capabilities, DirEntry, FileHandle, FsDriver, Result, Stats};
use mount_rs_memfs::MemoryFs;
use mount_rs_nfs::{
    DirOpArgs, NFS_PROGRAM, NFS_V3, NFS3_OK, NFS3ERR_INVAL, NFSPROC3_LOOKUP, NFSPROC3_READ,
    NFSPROC3_RENAME, Nfs3Session, NfsRequestContext, NfsSessionOptions, Read3args, Read3res,
    Rename3args, decode_reply, encode_call, read_lookup_res, read_read_res, read_rename_res,
    write_dir_op, write_read_args, write_rename_args, xdr::encode_xdr,
};
use tokio::sync::Notify;

#[derive(Default)]
struct Pause {
    replaced: Notify,
    resume: Notify,
}

struct DelayedRename {
    fs: MemoryFs,
    pause: Arc<Pause>,
    mapped_uid: bool,
    hide_ino: bool,
    mapped_dev: bool,
}

#[async_trait::async_trait]
impl FsDriver for DelayedRename {
    fn capabilities(&self) -> Capabilities {
        self.fs.capabilities()
    }
    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        self.fs.open(path, flags, mode).await
    }
    async fn stat(&self, path: &str) -> Result<Stats> {
        let mut stats = self.fs.stat(path).await?;
        if self.mapped_dev {
            stats.dev = 42;
        }
        Ok(stats)
    }
    async fn lstat(&self, path: &str) -> Result<Stats> {
        let mut stats = self.fs.lstat(path).await?;
        if self.mapped_dev {
            stats.dev = 42;
        }
        if self.mapped_uid {
            stats.uid = 42;
        }
        if self.hide_ino {
            stats.ino = 0;
        }
        Ok(stats)
    }
    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.fs.readdir(path).await
    }
    async fn unlink(&self, path: &str) -> Result<()> {
        self.fs.unlink(path).await
    }
    async fn rename(&self, old: &str, new: &str) -> Result<()> {
        self.fs.rename(old, new).await?;
        // The backend has committed. The session cannot remap its handles
        // until we return, but READ is independent of the path-map lock.
        self.pause.replaced.notify_one();
        self.pause.resume.notified().await;
        Ok(())
    }
}

async fn rpc(session: &Nfs3Session, xid: u32, procedure: u32, args: Vec<u8>) -> Vec<u8> {
    let call = encode_call(xid, NFS_PROGRAM, NFS_V3, procedure, None, None, &args);
    let reply = session
        .handle_call(&call, NfsRequestContext::default())
        .await
        .unwrap();
    let (header, _) = decode_reply(&reply).unwrap();
    assert_eq!(header.xid, xid);
    assert_eq!(header.accept_stat, Some(0));
    reply
}

async fn lookup(session: &Nfs3Session, xid: u32, name: &DirOpArgs) -> Vec<u8> {
    let reply = rpc(
        session,
        xid,
        NFSPROC3_LOOKUP,
        encode_xdr(|w| write_dir_op(w, name)),
    )
    .await;
    let (_, mut body) = decode_reply(&reply).unwrap();
    let found = read_lookup_res(&mut body).unwrap();
    body.end("LOOKUP").unwrap();
    assert_eq!(found.status, NFS3_OK);
    found.object.unwrap()
}

mod writes {
    use super::*;
    use mount_rs_core::OpenFlags;
    use mount_rs_nfs::{
        FILE_SYNC, NFS3ERR_STALE, NFSPROC3_WRITE, Write3args, Write3res, read_write_res,
        write_write_args,
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Clone, Copy, PartialEq)]
    enum Point {
        BeforeOpen,
        AfterOpen,
        ColdRead,
        AfterRename,
        WithoutRetained,
        AfterWriteStat,
        None,
    }

    // Reuse the READ fixture's signal pair. Only one call stops, so that
    // a RENAME can inspect the same name while WRITE is suspended.
    struct Driver {
        fs: MemoryFs,
        pause: Arc<Pause>,
        point: Point,
        skip_first_read: AtomicBool,
        armed: AtomicBool,
        mapped: bool,
        hide_ino: bool,
    }

    impl Driver {
        async fn stop(&self, point: Point) {
            if self.point == point && self.armed.swap(false, Ordering::Relaxed) {
                self.pause.replaced.notify_one();
                self.pause.resume.notified().await;
            }
        }
    }

    #[async_trait::async_trait]
    impl FsDriver for Driver {
        fn capabilities(&self) -> Capabilities {
            self.fs.capabilities()
        }
        async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
            self.fs.open(path, flags, mode).await
        }
        async fn open_flags(
            &self,
            path: &str,
            flags: OpenFlags,
            mode: u32,
        ) -> Result<Arc<dyn FileHandle>> {
            if flags.read
                && path == "/dst"
                && (self.point == Point::WithoutRetained
                    || self.skip_first_read.swap(false, Ordering::Relaxed))
            {
                return Err(mount_rs_core::FsError::new(
                    mount_rs_core::ErrorCode::Enosys,
                ));
            }
            if flags.write {
                self.stop(Point::BeforeOpen).await;
            }
            let opened = self.fs.open_flags(path, flags, mode).await?;
            if flags.write {
                self.stop(Point::AfterOpen).await;
            }
            Ok(opened)
        }
        async fn stat(&self, path: &str) -> Result<Stats> {
            self.lstat(path).await
        }
        async fn lstat(&self, path: &str) -> Result<Stats> {
            let mut stats = self.fs.lstat(path).await?;
            if self.mapped {
                stats.dev = 42;
                stats.uid = 42;
            }
            if self.hide_ino {
                stats.ino = 0;
            }
            if path == "/dst" && stats.size == 7 {
                self.stop(Point::AfterWriteStat).await;
            }
            Ok(stats)
        }
        async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
            self.fs.readdir(path).await
        }
        async fn rename(&self, old: &str, new: &str) -> Result<()> {
            self.fs.rename(old, new).await?;
            self.stop(Point::WithoutRetained).await;
            self.stop(Point::ColdRead).await;
            self.stop(Point::AfterRename).await;
            Ok(())
        }
    }

    struct Case {
        session: Nfs3Session,
        pause: Arc<Pause>,
        src: Vec<u8>,
        dst: Vec<u8>,
    }

    impl Case {
        async fn new(
            point: Point,
            mapped: bool,
            hide_ino: bool,
            options: NfsSessionOptions,
        ) -> Self {
            let fs = MemoryFs::empty();
            fs.write_file("/src", b"x").await.unwrap();
            fs.write_file("/dst", b"abcdef").await.unwrap();
            let pause = Arc::new(Pause::default());
            let session = Nfs3Session::new(
                Driver {
                    fs,
                    pause: Arc::clone(&pause),
                    point,
                    skip_first_read: AtomicBool::new(point == Point::ColdRead),
                    armed: AtomicBool::new(true),
                    mapped,
                    hide_ino,
                },
                options,
            );
            let name = |name: &str| DirOpArgs {
                dir: session.handles.encode(&session.handles.root()),
                name: name.into(),
            };
            let src = lookup(&session, 1, &name("src")).await;
            let dst = lookup(&session, 2, &name("dst")).await;
            Self {
                session,
                pause,
                src,
                dst,
            }
        }

        async fn rename(&self, from: &str, to: &str) {
            let name = |name: &str| DirOpArgs {
                dir: self.session.handles.encode(&self.session.handles.root()),
                name: name.into(),
            };
            let args = Rename3args {
                from: name(from),
                to: name(to),
            };
            let reply = rpc(
                &self.session,
                3,
                NFSPROC3_RENAME,
                encode_xdr(|w| write_rename_args(w, &args)),
            )
            .await;
            let (_, mut body) = decode_reply(&reply).unwrap();
            assert_eq!(read_rename_res(&mut body).unwrap().status, NFS3_OK);
            body.end("RENAME").unwrap();
        }

        async fn write(&self, offset: u64) -> Write3res {
            let args = Write3args {
                file: self.dst.clone(),
                offset,
                count: 1,
                stable: FILE_SYNC,
                data: vec![b'!'],
            };
            let reply = rpc(
                &self.session,
                4,
                NFSPROC3_WRITE,
                encode_xdr(|w| write_write_args(w, &args)),
            )
            .await;
            let (_, mut body) = decode_reply(&reply).unwrap();
            let result = read_write_res(&mut body).unwrap();
            body.end("WRITE").unwrap();
            result
        }

        async fn check_unmodified(self) {
            let old = read(&self.session, 5, &self.dst, 0, 8).await;
            let replacement = read(&self.session, 6, &self.src, 0, 8).await;
            assert!(self.session.destroy().await);
            assert_eq!(replacement.data, b"x", "WRITE hit the replacement");
            assert_eq!(old.data, b"abcdef");
        }
    }

    async fn during_rename(offset: u64) {
        for (mapped, hide_ino) in [(false, false), (true, false), (true, true)] {
            for (use_driver_ino, omit_wcc_attributes) in
                [(true, false), (false, false), (true, true)]
            {
                let case = Case::new(
                    Point::AfterRename,
                    mapped,
                    hide_ino,
                    NfsSessionOptions {
                        use_driver_ino,
                        omit_wcc_attributes,
                        ..Default::default()
                    },
                )
                .await;
                let id = case.session.handles.decode(&case.dst).unwrap().id;
                let during = async {
                    case.pause.replaced.notified().await;
                    let res = case.write(offset).await;
                    let bound = case.session.handles.at("/dst").map(|e| e.id);
                    case.pause.resume.notify_one();
                    (res, bound)
                };
                let ((), (res, bound)) = tokio::time::timeout(Duration::from_secs(5), async {
                    tokio::join!(case.rename("src", "dst"), during)
                })
                .await
                .expect("WRITE must not wait for RENAME");
                case.check_unmodified().await;
                assert_eq!(
                    res.status,
                    if offset == u64::MAX {
                        NFS3ERR_INVAL
                    } else {
                        NFS3ERR_STALE
                    }
                );
                assert_eq!(res.count, 0);
                assert!(res.wcc.before.is_none() && res.wcc.after.is_none());
                assert_eq!(bound, Some(id), "WRITE rebound its original handle");
            }
        }
    }

    #[tokio::test]
    async fn write_overlapping_replacement_does_not_touch_the_new_inode() {
        during_rename(0).await;
    }

    #[tokio::test]
    async fn invalid_write_offset_cannot_rebind_or_report_the_replacement() {
        during_rename(u64::MAX).await;
    }

    #[tokio::test]
    async fn write_without_a_retained_descriptor_rechecks_the_wrapper() {
        for hide_ino in [false, true] {
            let case = Case::new(Point::WithoutRetained, true, hide_ino, Default::default()).await;
            let ok = case.write(0).await;
            assert_eq!((ok.status, ok.count), (NFS3_OK, 1));
            assert_eq!(ok.wcc.after.unwrap().fsid, 42);
            let during = async {
                case.pause.replaced.notified().await;
                let res = case.write(0).await;
                case.pause.resume.notify_one();
                res
            };
            let ((), res) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(case.rename("src", "dst"), during)
            })
            .await
            .expect("WRITE without a retained descriptor must not wait for RENAME");
            let replacement = read(&case.session, 6, &case.src, 0, 8).await;
            assert!(case.session.destroy().await);
            assert_eq!(replacement.data, b"x");
            assert_eq!((res.status, res.count), (NFS3ERR_STALE, 0));
            assert!(res.wcc.before.is_none() && res.wcc.after.is_none());
        }
    }

    #[tokio::test]
    async fn write_uses_the_matching_descriptor_after_a_rename() {
        rename_during_write(Point::AfterOpen).await;
    }

    #[tokio::test]
    async fn an_unrelated_rename_does_not_make_an_identifiable_write_stale() {
        for use_driver_ino in [true, false] {
            let case = Case::new(
                Point::WithoutRetained,
                true,
                false,
                NfsSessionOptions {
                    use_driver_ino,
                    ..Default::default()
                },
            )
            .await;
            let during = async {
                case.pause.replaced.notified().await;
                let res = case.write(0).await;
                case.pause.resume.notify_one();
                res
            };
            let ((), res) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(case.rename("src", "other"), during)
            })
            .await
            .expect("unrelated WRITE must not wait for RENAME");
            assert!(case.session.destroy().await);
            assert_eq!((res.status, res.count), (NFS3_OK, 1));
            assert_eq!(res.wcc.after.unwrap().fsid, 42);
        }
    }

    #[tokio::test]
    async fn cold_read_cannot_pin_the_replacement_during_an_opaque_rename() {
        for use_driver_ino in [true, false] {
            let case = Case::new(
                Point::ColdRead,
                true,
                true,
                NfsSessionOptions {
                    use_driver_ino,
                    ..Default::default()
                },
            )
            .await;
            let during = async {
                case.pause.replaced.notified().await;
                let res = read(&case.session, 5, &case.dst, 0, 8).await;
                case.pause.resume.notify_one();
                res
            };
            let ((), res) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(case.rename("src", "dst"), during)
            })
            .await
            .expect("READ must not wait for RENAME");
            let after = read(&case.session, 6, &case.dst, 0, 8).await;
            assert!(case.session.destroy().await);
            assert_eq!(res.status, NFS3ERR_STALE);
            assert!(res.data.is_empty());
            assert_eq!(after.status, NFS3ERR_STALE);
        }
    }

    #[tokio::test]
    async fn rename_can_complete_while_write_is_opening() {
        rename_during_write(Point::BeforeOpen).await;
    }

    #[tokio::test]
    async fn late_write_stat_cannot_restore_the_old_name() {
        rename_during_write(Point::AfterWriteStat).await;
    }

    async fn rename_during_write(point: Point) {
        let case = Case::new(point, true, false, Default::default()).await;
        let id = case.session.handles.decode(&case.dst).unwrap().id;
        let during = async {
            case.pause.replaced.notified().await;
            if point == Point::BeforeOpen {
                case.rename("src", "dst").await;
            } else {
                case.rename("dst", "moved").await;
            }
            case.pause.resume.notify_one();
        };
        let (res, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(case.write(6), during)
        })
        .await
        .expect("RENAME must proceed during slow WRITE I/O");
        if point == Point::BeforeOpen {
            case.check_unmodified().await;
            assert_eq!((res.status, res.count), (NFS3ERR_STALE, 0));
        } else {
            assert!(
                case.session.handles.at("/dst").is_none(),
                "late WCC restored the old name"
            );
            assert_eq!(case.session.handles.at("/moved").unwrap().id, id);
            let old = read(&case.session, 5, &case.dst, 0, 8).await;
            assert!(case.session.destroy().await);
            assert_eq!(old.data, b"abcdef!");
            assert_eq!((res.status, res.count), (NFS3_OK, 1));
            assert_eq!(res.wcc.before.unwrap().size, 6);
        }
        assert!(res.wcc.after.is_none());
    }

    #[tokio::test]
    async fn ordinary_write_preserves_wrapper_attributes_and_offset_error_wcc() {
        for hide_ino in [false, true] {
            let case = Case::new(Point::None, true, hide_ino, Default::default()).await;
            let id = case.session.handles.decode(&case.dst).unwrap().fileid;
            let ok = case.write(6).await;
            let invalid = case.write(u64::MAX).await;
            assert!(case.session.destroy().await);
            assert_eq!((ok.status, ok.count), (NFS3_OK, 1));
            assert_eq!(ok.wcc.before.unwrap().size, 6);
            assert_eq!(invalid.status, NFS3ERR_INVAL);
            assert!(invalid.wcc.before.is_none());
            for attr in [ok.wcc.after.unwrap(), invalid.wcc.after.unwrap()] {
                assert_eq!(
                    (attr.fileid, attr.size, attr.uid, attr.fsid),
                    (id, 7, 42, 42)
                );
            }
        }
    }
}

async fn read(session: &Nfs3Session, xid: u32, file: &[u8], offset: u64, count: u32) -> Read3res {
    let args = Read3args {
        file: file.to_vec(),
        offset,
        count,
    };
    let reply = rpc(
        session,
        xid,
        NFSPROC3_READ,
        encode_xdr(|w| write_read_args(w, &args)),
    )
    .await;
    let (_, mut body) = decode_reply(&reply).unwrap();
    let result = read_read_res(&mut body, 16).unwrap();
    body.end("READ").unwrap();
    result
}

async fn run_case(offset: u64, count: u32, options: NfsSessionOptions) {
    run_with_device_mapping(offset, count, options, false).await;
}

async fn run_with_device_mapping(
    offset: u64,
    count: u32,
    options: NfsSessionOptions,
    mapped_dev: bool,
) {
    let fs = MemoryFs::empty();
    fs.write_file("/src", b"x").await.unwrap();
    fs.write_file("/dst", b"abcdef").await.unwrap();
    let pause = Arc::new(Pause::default());
    let session = Nfs3Session::new(
        DelayedRename {
            fs: fs.clone(),
            pause: Arc::clone(&pause),
            mapped_uid: false,
            hide_ino: false,
            mapped_dev,
        },
        options,
    );
    let root = session.handles.encode(&session.handles.root());
    let names = Rename3args {
        from: DirOpArgs {
            dir: root.clone(),
            name: "src".into(),
        },
        to: DirOpArgs {
            dir: root,
            name: "dst".into(),
        },
    };
    let src = lookup(&session, 1, &names.from).await;
    let dst = lookup(&session, 2, &names.to).await;
    let old = session.handles.decode(&dst).unwrap();
    let new = session.handles.decode(&src).unwrap();
    assert_ne!(old.fileid, new.fileid);
    let rename = rpc(
        &session,
        3,
        NFSPROC3_RENAME,
        encode_xdr(|w| write_rename_args(w, &names)),
    );
    let while_paused = async {
        pause.replaced.notified().await;
        assert_eq!(fs.lstat("/dst").await.unwrap().ino, new.fileid);
        assert_eq!(session.handles.at("/dst").unwrap().id, old.id);
        let result = read(&session, 4, &dst, offset, count).await;
        let bound = session
            .handles
            .at("/dst")
            .map(|entry| (entry.id, entry.fileid));
        pause.resume.notify_one();
        (result, bound)
    };

    let (renamed, (result, bound)) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(rename, while_paused)
    })
    .await
    .expect("READ should finish independently of an in-progress RENAME");
    let (_, mut body) = decode_reply(&renamed).unwrap();
    assert_eq!(read_rename_res(&mut body).unwrap().status, NFS3_OK);
    body.end("RENAME").unwrap();

    // Check both descriptors once the rename has completed, then release
    // all retained handles before asserting against the overlapping read.
    let after_old = read(&session, 5, &dst, 0, 8).await;
    let after_new = read(&session, 6, &src, 0, 8).await;
    assert_eq!(session.handles.at("/dst").unwrap().id, new.id);
    assert!(session.handles.at("/src").is_none());
    assert!(session.destroy().await);
    assert_eq!(session.handles.size(), 1);
    assert_eq!(after_old.data, b"abcdef");
    assert_eq!(after_new.data, b"x");
    if offset == u64::MAX {
        assert_eq!(result.status, NFS3ERR_INVAL);
    } else {
        assert_eq!(result.status, NFS3_OK);
        assert_eq!(result.count, count);
        assert_eq!(result.data, &b"abcdef"[..count as usize]);
        assert_eq!(
            result.eof,
            count == 6,
            "EOF belongs to the original descriptor"
        );
    }
    if let Some(attr) = result.attributes {
        assert_eq!((attr.fileid, attr.size), (old.fileid, 6));
    }
    if let Some(bound) = bound {
        assert_eq!(
            bound,
            (old.id, old.fileid),
            "READ must not bind the replacement name"
        );
    }
}

async fn replace_during_read(offset: u64, count: u32) {
    run_case(offset, count, NfsSessionOptions::default()).await;
}

#[tokio::test]
async fn partial_read_keeps_old_bytes_and_does_not_report_early_eof() {
    replace_during_read(0, 1).await;
}

#[tokio::test]
async fn exact_read_recognizes_old_eof_and_never_reports_replacement_attributes() {
    replace_during_read(0, 6).await;
}

#[tokio::test]
async fn invalid_offset_cannot_rebind_a_name_through_post_op_attributes() {
    replace_during_read(u64::MAX, 1).await;
}

#[tokio::test]
async fn capped_tables_preserve_the_retained_read() {
    for (offset, count) in [(0, 1), (0, 6), (u64::MAX, 1)] {
        run_case(
            offset,
            count,
            NfsSessionOptions {
                max_handles: Some(4),
                ..Default::default()
            },
        )
        .await;
    }
}

#[tokio::test]
async fn keyless_tables_preserve_the_retained_read() {
    for (offset, count) in [(0, 1), (0, 6), (u64::MAX, 1)] {
        run_case(
            offset,
            count,
            NfsSessionOptions {
                use_driver_ino: false,
                ..Default::default()
            },
        )
        .await;
    }
}

async fn check_wrapper(hide_ino: bool) {
    let fs = MemoryFs::empty();
    fs.write_file("/dst", b"abcdef").await.unwrap();
    let session = Nfs3Session::new(
        DelayedRename {
            fs,
            pause: Arc::default(),
            mapped_uid: true,
            hide_ino,
            mapped_dev: false,
        },
        NfsSessionOptions {
            use_driver_ino: hide_ino,
            ..Default::default()
        },
    );
    let root = session.handles.encode(&session.handles.root());
    let file = lookup(
        &session,
        1,
        &DirOpArgs {
            dir: root,
            name: "dst".into(),
        },
    )
    .await;
    let part = read(&session, 2, &file, 0, 1).await;
    let full = read(&session, 3, &file, 0, 6).await;
    assert!(session.destroy().await);
    assert_eq!(part.data, b"a");
    assert!(!part.eof);
    assert_eq!(full.data, b"abcdef");
    assert!(full.eof);
    for attributes in [part.attributes, full.attributes].into_iter().flatten() {
        assert_eq!(
            attributes.uid, 42,
            "raw descriptor metadata escaped a wrapper"
        );
    }
}

#[tokio::test]
async fn detached_attributes_never_switch_from_wrapper_to_raw_descriptor() {
    use mount_rs_nfs::{
        NFS3ERR_STALE, NFSPROC3_GETATTR, NFSPROC3_REMOVE, read_getattr_res, read_wcc_res,
    };
    for (mapped_uid, mapped_dev) in [(true, false), (false, true), (true, true)] {
        for (use_driver_ino, hide_ino) in [(true, false), (false, false), (true, true)] {
            let fs = MemoryFs::empty();
            fs.write_file("/data", b"old").await.unwrap();
            let raw = fs.lstat("/data").await.unwrap();
            assert_ne!(raw.uid, 42);
            assert_ne!(raw.dev, 42);
            let session = Nfs3Session::new(
                DelayedRename {
                    fs,
                    pause: Arc::default(),
                    mapped_uid,
                    mapped_dev,
                    hide_ino,
                },
                NfsSessionOptions {
                    use_driver_ino,
                    ..Default::default()
                },
            );
            let name = DirOpArgs {
                dir: session.handles.encode(&session.handles.root()),
                name: "data".into(),
            };
            let file = lookup(&session, 1, &name).await;
            let getattr = async |xid| {
                let result = rpc(
                    &session,
                    xid,
                    NFSPROC3_GETATTR,
                    encode_xdr(|w| w.var_opaque(&file)),
                )
                .await;
                let (_, mut body) = decode_reply(&result).unwrap();
                let attrs = read_getattr_res(&mut body).unwrap();
                body.end("GETATTR").unwrap();
                attrs
            };
            let before = getattr(2).await.attributes.unwrap();
            assert_eq!(before.uid, if mapped_uid { 42 } else { raw.uid });
            assert_eq!(before.fsid, if mapped_dev { 42 } else { raw.dev });
            let reply = rpc(
                &session,
                3,
                NFSPROC3_REMOVE,
                encode_xdr(|w| write_dir_op(w, &name)),
            )
            .await;
            let (_, mut body) = decode_reply(&reply).unwrap();
            assert_eq!(read_wcc_res(&mut body).unwrap().status, NFS3_OK);
            body.end("REMOVE").unwrap();
            assert!(session.handles.at("/data").is_none());

            let detached = getattr(4).await;
            let short = read(&session, 5, &file, 0, 1).await;
            let exact = read(&session, 6, &file, 0, 3).await;
            assert!(session.destroy().await);
            assert_eq!((short.status, exact.status), (NFS3_OK, NFS3_OK));
            assert_eq!(short.data, b"o");
            assert_eq!(exact.data, b"old");
            assert!(!short.eof && exact.eof);
            // With the last alias gone, the forwarded handle only knows
            // its raw attributes. It cannot reconstruct the driver's view.
            assert_eq!(
                detached.status, NFS3ERR_STALE,
                "uid={mapped_uid} dev={mapped_dev} index={use_driver_ino} hidden={hide_ino}"
            );
            assert!(detached.attributes.is_none());
            assert!(short.attributes.is_none() && exact.attributes.is_none());
        }
    }
}
#[tokio::test]
async fn metadata_wrappers_keep_their_own_attributes_when_inode_keys_are_off() {
    check_wrapper(false).await;
}

#[tokio::test]
async fn metadata_wrappers_keep_their_own_attributes_when_lstat_has_no_ino() {
    check_wrapper(true).await;
}

#[tokio::test]
async fn exact_read_keeps_descriptor_eof_when_a_wrapper_maps_the_device() {
    // The visible namespace reports a synthetic device. Its unwrapped
    // descriptor still owns the bytes and knows the size of the old file.
    run_with_device_mapping(0, 6, NfsSessionOptions::default(), true).await;
}

// Disabling the inode index must not invalidate a real open descriptor.
#[cfg(unix)]
#[tokio::test]
async fn host_unlinked_file_keeps_descriptor_attributes_with_inode_index_off() {
    use mount_rs_host::HostFs;
    use mount_rs_nfs::{NFSPROC3_GETATTR, NFSPROC3_REMOVE, read_getattr_res, read_wcc_res};
    use std::os::unix::fs::MetadataExt;

    struct Fixture(std::path::PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(self.0.join("data"));
            let _ = std::fs::remove_dir(&self.0);
        }
    }

    let temp = std::fs::canonicalize(std::env::temp_dir()).unwrap();
    let dir = temp.join(format!("mount-rs-nfs-keyless-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let root = Fixture(dir);
    for use_driver_ino in [true, false] {
        std::fs::write(root.0.join("data"), b"original").unwrap();
        let witness = std::fs::File::open(root.0.join("data")).unwrap();
        let session = Nfs3Session::new(
            HostFs::new(&root.0),
            NfsSessionOptions {
                use_driver_ino,
                ..Default::default()
            },
        );
        let name = DirOpArgs {
            dir: session.handles.encode(&session.handles.root()),
            name: "data".into(),
        };
        let file = lookup(&session, 1, &name).await;
        let original = session.handles.decode(&file).unwrap();
        let reply = rpc(
            &session,
            2,
            NFSPROC3_REMOVE,
            encode_xdr(|w| write_dir_op(w, &name)),
        )
        .await;
        let (_, mut body) = decode_reply(&reply).unwrap();
        assert_eq!(read_wcc_res(&mut body).unwrap().status, NFS3_OK);
        body.end("REMOVE").unwrap();
        assert!(session.handles.at("/data").is_none());

        let reply = rpc(
            &session,
            3,
            NFSPROC3_GETATTR,
            encode_xdr(|w| w.var_opaque(&file)),
        )
        .await;
        let (_, mut body) = decode_reply(&reply).unwrap();
        let attrs = read_getattr_res(&mut body).unwrap();
        body.end("GETATTR").unwrap();
        let bytes = read(&session, 4, &file, 0, 8).await;
        assert!(session.destroy().await);
        assert_eq!(bytes.status, NFS3_OK);
        assert_eq!(bytes.data, b"original");
        assert!(bytes.eof);
        assert_eq!(attrs.status, NFS3_OK, "use_driver_ino={use_driver_ino}");
        // Different host filesystems can expose different link counts
        // once the last name has been removed but the file remains open.
        let links = u32::try_from(witness.metadata().unwrap().nlink()).unwrap();
        for attr in [attrs.attributes.unwrap(), bytes.attributes.unwrap()] {
            assert_eq!(
                (attr.fileid, attr.size, attr.nlink),
                (original.fileid, 8, links)
            );
        }
    }
}
