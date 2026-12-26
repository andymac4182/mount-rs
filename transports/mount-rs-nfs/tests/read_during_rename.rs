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
