//! Wire-level NFSv3 retention and NFSv4 REMOVE on one shared server.
use super::{add_race_client, add_wire_session, v3_root_name_call, v4_root_name_call};
use crate::{NFS3_OK, NFS3ERR_STALE, NFSPROC3_LOOKUP, Nfs3Session, Nfs4Session, NfsSessionOptions};
use mount_rs_core::{FileHandle, FsDriver, OpenFlags, Result, Stats};
use mount_rs_memfs::MemoryFs;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::timeout};

const LIMIT: Duration = Duration::from_secs(2);

#[derive(Default)]
struct Counts {
    opens: AtomicUsize,
    closes: AtomicUsize,
    changed: Notify,
    park: AtomicBool,
    park_open: AtomicBool,
    fail_close: AtomicBool,
    park_close: AtomicBool,
    failed: Notify,
    active: AtomicUsize,
    peak: AtomicUsize,
    entered: Notify,
    resume: Notify,
}

#[derive(Clone)]
struct Driver {
    fs: MemoryFs,
    counts: Arc<Counts>,
}

struct Handle {
    inner: Arc<dyn FileHandle>,
    counts: Arc<Counts>,
}

#[async_trait::async_trait]
impl FileHandle for Handle {
    async fn read(&self, out: &mut [u8], offset: Option<u64>) -> Result<usize> {
        if self.counts.park.swap(false, SeqCst) {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        self.inner.read(out, offset).await
    }
    async fn write(&self, bytes: &[u8], offset: Option<u64>) -> Result<usize> {
        self.inner.write(bytes, offset).await
    }
    async fn truncate(&self, len: u64) -> Result<()> {
        self.inner.truncate(len).await
    }
    async fn stat(&self) -> Result<Stats> {
        self.inner.stat().await
    }
    async fn close(&self) -> Result<()> {
        if self.counts.fail_close.load(SeqCst) {
            self.counts.failed.notify_one();
            return Err(mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Eio));
        }
        let active = self.counts.active.fetch_add(1, SeqCst) + 1;
        self.counts.peak.fetch_max(active, SeqCst);
        if self.counts.park_close.swap(false, SeqCst) {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        tokio::task::yield_now().await;
        let result = self.inner.close().await;
        self.counts.active.fetch_sub(1, SeqCst);
        result?;
        self.counts.closes.fetch_add(1, SeqCst);
        self.counts.changed.notify_one();
        Ok(())
    }
}

#[async_trait::async_trait]
impl FsDriver for Driver {
    fn capabilities(&self) -> mount_rs_core::Capabilities {
        self.fs.capabilities()
    }
    fn supports_detached_handle_attributes(&self) -> bool {
        true
    }
    async fn stat(&self, path: &str) -> Result<Stats> {
        self.fs.stat(path).await
    }
    async fn lstat(&self, path: &str) -> Result<Stats> {
        self.fs.lstat(path).await
    }
    async fn readdir(&self, path: &str) -> Result<Vec<mount_rs_core::DirEntry>> {
        self.fs.readdir(path).await
    }
    async fn unlink(&self, path: &str) -> Result<()> {
        self.fs.unlink(path).await
    }
    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        self.open_flags(path, OpenFlags::parse(flags, path)?, mode)
            .await
    }
    async fn open_flags(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        let inner = self.fs.open_flags(path, flags, mode).await?;
        self.counts.opens.fetch_add(1, SeqCst);
        if self.counts.park_open.swap(false, SeqCst) {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        Ok(Arc::new(Handle {
            inner,
            counts: Arc::clone(&self.counts),
        }))
    }
}

fn sessions(slots: usize) -> (Driver, Nfs3Session, Nfs4Session) {
    let d = Driver {
        fs: MemoryFs::empty(),
        counts: Arc::default(),
    };
    let options = NfsSessionOptions {
        max_handles: Some(2),
        ..NfsSessionOptions::default()
    };
    let v3 = Nfs3Session::new(d.clone(), options.clone());
    let v4 = Nfs4Session::from_loopback_shared(v3.driver.clone(), options, &v3.shared_state());
    add_race_client(&v4);
    add_wire_session(&v4, slots);
    (d, v3, v4)
}

async fn lookup(s: &Nfs3Session, name: &str) -> Vec<u8> {
    assert_eq!(v3_root_name_call(s, NFSPROC3_LOOKUP, name).await, NFS3_OK);
    s.handles
        .encode(&s.handles.at(&format!("/{name}")).unwrap())
}

async fn remove(s: &Nfs4Session, slot: u32, name: &str) {
    let result = timeout(
        LIMIT,
        v4_root_name_call(s, slot, super::super::OP_REMOVE, name),
    )
    .await
    .expect("REMOVE waited for an unrelated operation");
    assert_eq!(result, super::super::NFS4_OK);
}

async fn read(s: &Nfs3Session, fh: &[u8]) -> crate::protocol::Read3res {
    let args = crate::xdr::encode_xdr(|w| {
        w.var_opaque(fh);
        w.u64(0);
        w.u32(16);
    });
    let call = crate::encode_call(
        91,
        crate::NFS_PROGRAM,
        crate::NFS_V3,
        crate::NFSPROC3_READ,
        None,
        None,
        &args,
    );
    let reply = s
        .handle_call(&call, crate::NfsRequestContext::default())
        .await
        .unwrap();
    let (_, mut body) = crate::decode_reply(&reply).unwrap();
    let result = crate::read_read_res(&mut body, 16).unwrap();
    body.end("READ").unwrap();
    result
}

async fn expect_drained(d: &Driver, v3: &Nfs3Session, v4: &Nfs4Session, count: usize) {
    assert_eq!(d.counts.opens.load(SeqCst), count);
    // Give an asynchronous close a chance to finish, but record the state
    // before destroy so normal shutdown cannot hide accumulated opens.
    let _ = timeout(LIMIT, async {
        while d.counts.closes.load(SeqCst) < count {
            d.counts.changed.notified().await;
        }
    })
    .await;
    let before = d.counts.closes.load(SeqCst);
    v4.destroy().await;
    assert!(v3.destroy().await);
    assert_eq!(
        d.counts.closes.load(SeqCst),
        count,
        "duplicate or missing close after shutdown"
    );
    assert_eq!(
        before, count,
        "unreachable v3 descriptors survived v4 REMOVE until shutdown"
    );
}

#[tokio::test]
async fn repeated_v4_remove_releases_v3_opens_before_shutdown() {
    const FILES: usize = 8;
    let (d, v3, v4) = sessions(FILES);
    let mut stale = Vec::new();
    for i in 0..FILES {
        d.fs.write_file("/file", &[i as u8; 4096]).await.unwrap();
        let file = lookup(&v3, "file").await;
        assert!(!stale.contains(&file));
        remove(&v4, i as u32, "file").await;
        assert!(v3.handles.decode(&file).is_err());
        stale.push(file);
    }
    d.fs.write_file("/file", b"replacement").await.unwrap();
    for fh in stale {
        assert_eq!(read(&v3, &fh).await.status, NFS3ERR_STALE);
    }
    expect_drained(&d, &v3, &v4, FILES).await;
}

#[tokio::test]
async fn v4_remove_keeps_v3_open_through_remaining_alias() {
    let (d, v3, v4) = sessions(2);
    d.fs.write_file("/file", b"original").await.unwrap();
    d.fs.link("/file", "/other").await.unwrap();
    let fh = lookup(&v3, "file").await;
    assert_eq!(lookup(&v3, "other").await, fh);
    remove(&v4, 0, "file").await;
    let answer = read(&v3, &fh).await;
    assert_eq!(answer.status, NFS3_OK);
    assert_eq!(answer.data, b"original");
    assert_eq!(d.counts.closes.load(SeqCst), 0);
    remove(&v4, 1, "other").await;
    assert_eq!(read(&v3, &fh).await.status, NFS3ERR_STALE);
    expect_drained(&d, &v3, &v4, 1).await;
}

#[tokio::test]
async fn v4_remove_defers_close_until_v3_read_finishes_or_is_dropped() {
    for cancel in [false, true] {
        let (d, v3, v4) = sessions(1);
        d.fs.write_file("/file", b"original").await.unwrap();
        let fh = lookup(&v3, "file").await;
        d.counts.park.store(true, SeqCst);
        let reader = tokio::spawn({
            let (session, file) = (v3.clone(), fh.clone());
            async move { read(&session, &file).await }
        });
        timeout(LIMIT, d.counts.entered.notified()).await.unwrap();
        remove(&v4, 0, "file").await;
        d.fs.write_file("/file", b"replacement").await.unwrap();
        assert_eq!(read(&v3, &fh).await.status, NFS3ERR_STALE);
        assert_eq!(
            d.counts.closes.load(SeqCst),
            0,
            "REMOVE closed a borrowed descriptor"
        );
        if cancel {
            reader.abort();
            assert!(reader.await.is_err());
        } else {
            d.counts.resume.notify_one();
            let answer = timeout(LIMIT, reader).await.unwrap().unwrap();
            assert_eq!(answer.status, NFS3_OK);
            assert_eq!(answer.data, b"original");
            assert!(answer.eof);
        }
        expect_drained(&d, &v3, &v4, 1).await;
    }
}

#[tokio::test]
async fn a_cold_v3_open_published_after_remove_does_not_outlive_the_read() {
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    // Construct the wire handle without a v3 LOOKUP, so READ must open.
    let old = v3
        .handles
        .bind("/file", &d.fs.lstat("/file").await.unwrap());
    let file = v3.handles.encode(&old);
    d.counts.park_open.store(true, SeqCst);
    let reader = tokio::spawn({
        let (session, file) = (v3.clone(), file.clone());
        async move { read(&session, &file).await }
    });
    timeout(LIMIT, d.counts.entered.notified()).await.unwrap();
    remove(&v4, 0, "file").await;
    d.fs.write_file("/file", b"replacement").await.unwrap();
    assert_eq!(read(&v3, &file).await.status, NFS3ERR_STALE);
    assert_eq!(d.counts.closes.load(SeqCst), 0);
    d.counts.resume.notify_one();
    let answer = timeout(LIMIT, reader).await.unwrap().unwrap();
    assert_eq!(answer.status, NFS3_OK);
    assert_eq!(answer.data, b"original");
    assert!(answer.eof);
    assert_eq!(read(&v3, &file).await.status, NFS3ERR_STALE);
    expect_drained(&d, &v3, &v4, 1).await;
}

#[tokio::test]
async fn destroy_cannot_close_a_removed_descriptor_through_a_live_reader() {
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    let file = lookup(&v3, "file").await;
    d.counts.park.store(true, SeqCst);
    let reader = tokio::spawn({
        let session = v3.clone();
        async move { read(&session, &file).await }
    });
    timeout(LIMIT, d.counts.entered.notified()).await.unwrap();
    remove(&v4, 0, "file").await;
    assert!(
        !timeout(LIMIT, v3.destroy())
            .await
            .expect("teardown waited on a borrowed descriptor")
    );
    assert_eq!(d.counts.closes.load(SeqCst), 0);
    d.counts.resume.notify_one();
    let answer = timeout(LIMIT, reader).await.unwrap().unwrap();
    assert_eq!(answer.status, NFS3_OK);
    assert_eq!(answer.data, b"original");
    expect_drained(&d, &v3, &v4, 1).await;
}

#[tokio::test]
async fn failed_retired_close_remains_retryable_after_remove() {
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    let file = lookup(&v3, "file").await;
    d.counts.fail_close.store(true, SeqCst);
    remove(&v4, 0, "file").await;
    timeout(LIMIT, d.counts.failed.notified())
        .await
        .expect("retirement never attempted a close");
    assert_eq!(read(&v3, &file).await.status, NFS3ERR_STALE);
    assert!(!v3.destroy().await);
    assert_eq!(d.counts.closes.load(SeqCst), 0);
    d.counts.fail_close.store(false, SeqCst);
    assert!(v3.destroy().await);
    assert_eq!(d.counts.closes.load(SeqCst), 1);
    assert!(v3.destroy().await);
    assert_eq!(d.counts.closes.load(SeqCst), 1);
    v4.destroy().await;
}

#[tokio::test]
async fn shutdown_limits_simultaneous_backend_close_attempts() {
    const FILES: usize = 95;
    let d = Driver {
        fs: MemoryFs::empty(),
        counts: Arc::default(),
    };
    let v3 = Nfs3Session::new(d.clone(), NfsSessionOptions::default());
    for i in 0..FILES {
        let name = format!("file-{i}");
        d.fs.write_file(&format!("/{name}"), b"one").await.unwrap();
        lookup(&v3, &name).await;
    }
    assert_eq!(d.counts.opens.load(SeqCst), FILES);
    assert!(timeout(LIMIT, v3.destroy()).await.unwrap());
    assert_eq!(d.counts.closes.load(SeqCst), FILES);
    assert_eq!(d.counts.active.load(SeqCst), 0);
    assert!((1..=32).contains(&d.counts.peak.load(SeqCst)));
}

#[tokio::test]
async fn slow_first_close_does_not_stall_other_shutdown_work() {
    const FILES: usize = 95;
    let d = Driver {
        fs: MemoryFs::empty(),
        counts: Arc::default(),
    };
    let v3 = Nfs3Session::new(d.clone(), NfsSessionOptions::default());
    for i in 0..FILES {
        let name = format!("file-{i}");
        d.fs.write_file(&format!("/{name}"), b"one").await.unwrap();
        lookup(&v3, &name).await;
    }
    d.counts.park_close.store(true, SeqCst);
    let closing = tokio::spawn(async move { v3.destroy().await });
    timeout(LIMIT, d.counts.entered.notified()).await.unwrap();
    let completed = timeout(LIMIT, async {
        while d.counts.closes.load(SeqCst) < FILES - 1 {
            d.counts.changed.notified().await;
        }
    })
    .await;
    assert!(!closing.is_finished());
    d.counts.resume.notify_one();
    assert!(timeout(LIMIT, closing).await.unwrap().unwrap());
    completed.expect("one slow close blocked unrelated descriptors");
    assert_eq!(d.counts.closes.load(SeqCst), FILES);
    assert!((1..=32).contains(&d.counts.peak.load(SeqCst)));
}
