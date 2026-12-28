//! Wire-level NFSv3 retention and NFSv4 REMOVE on one shared server.
use super::{add_race_client, add_wire_session, v3_root_name_call, v4_root_name_call};
use crate::v4 as nfs4;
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
    attempts: AtomicUsize,
    fail_once: AtomicBool,
    park_stat: AtomicBool,
    park_sync: AtomicBool,
    changed: Notify,
    park: AtomicBool,
    park_open: AtomicBool,
    park_bind: AtomicBool,
    park_missing: AtomicBool,
    fail_close: AtomicBool,
    park_close: AtomicBool,
    spawn_save: AtomicBool,
    failed: Notify,
    active: AtomicUsize,
    peak: AtomicUsize,
    hold_closes: std::sync::OnceLock<tokio::sync::Semaphore>,
    save_gate: std::sync::OnceLock<mount_rs_core::turn_gate::TurnGate>,
    queued: Notify,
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
    closed: AtomicBool,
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
        if self.counts.park_stat.swap(false, SeqCst) {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        assert!(!self.closed.load(SeqCst), "stat after provider close");
        self.inner.stat().await
    }
    async fn sync(&self) -> Result<()> {
        if self.counts.park_sync.swap(false, SeqCst) {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        assert!(!self.closed.load(SeqCst), "sync after provider close");
        self.inner.sync().await
    }
    async fn close(&self) -> Result<()> {
        self.counts.attempts.fetch_add(1, SeqCst);
        assert!(!self.closed.load(SeqCst), "duplicate provider close");
        if self.counts.fail_close.load(SeqCst) || self.counts.fail_once.swap(false, SeqCst) {
            self.counts.failed.notify_one();
            return Err(mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Eio));
        }
        let _saving = if let Some(gate) = self.counts.save_gate.get() {
            Some(if let Some(turn) = gate.try_lock() {
                turn
            } else {
                self.counts.queued.notify_one();
                gate.lock().await
            })
        } else {
            None
        };
        let active = self.counts.active.fetch_add(1, SeqCst) + 1;
        self.counts.peak.fetch_max(active, SeqCst);
        if let Some(gate) = self.counts.hold_closes.get() {
            self.counts.entered.notify_one();
            gate.acquire().await.unwrap().forget();
        }
        if self.counts.spawn_save.swap(false, SeqCst) {
            let counts = Arc::clone(&self.counts);
            tokio::spawn(async move {
                counts.entered.notify_one();
                counts.resume.notified().await;
            })
            .await
            .expect("provider child");
        }
        if self.counts.park_close.swap(false, SeqCst) {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        tokio::task::yield_now().await;
        let result = self.inner.close().await;
        self.counts.active.fetch_sub(1, SeqCst);
        result?;
        assert!(
            !self.closed.swap(true, SeqCst),
            "concurrent provider closes"
        );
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
        if path == "/file"
            && self.counts.opens.load(SeqCst) > 0
            && self.counts.park_bind.swap(false, SeqCst)
        {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        let result = self.fs.lstat(path).await;
        if path == "/file"
            && result
                .as_ref()
                .is_err_and(|e| e.code == mount_rs_core::ErrorCode::Enoent)
            && self.counts.park_missing.swap(false, SeqCst)
        {
            self.counts.entered.notify_one();
            self.counts.resume.notified().await;
        }
        result
    }
    async fn truncate(&self, path: &str, length: u64) -> Result<()> {
        self.fs.truncate(path, length).await
    }
    async fn readdir(&self, path: &str) -> Result<Vec<mount_rs_core::DirEntry>> {
        self.fs.readdir(path).await
    }
    async fn rmdir(&self, path: &str) -> Result<()> {
        self.fs.rmdir(path).await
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
            closed: AtomicBool::new(false),
            counts: Arc::clone(&self.counts),
        }))
    }
}

fn sessions(slots: usize) -> (Driver, Nfs3Session, Nfs4Session) {
    sessions_with_cap(slots, Some(2))
}

fn sessions_with_cap(slots: usize, cap: Option<usize>) -> (Driver, Nfs3Session, Nfs4Session) {
    let d = Driver {
        fs: MemoryFs::empty(),
        counts: Arc::default(),
    };
    let options = NfsSessionOptions {
        max_handles: cap,
        ..NfsSessionOptions::default()
    };
    let v3 = Nfs3Session::new(d.clone(), options.clone());
    let v4 = Nfs4Session::from_loopback_shared(v3.driver.clone(), options, &v3.shared_state());
    add_race_client(&v4);
    add_wire_session(&v4, slots);
    (d, v3, v4)
}

async fn open_v4(s: &Nfs4Session, owner: &[u8], access: u32) -> nfs4::Cursor {
    let (status, cursor) = super::open_file(s, owner, access, nfs4::OPEN4_SHARE_DENY_NONE).await;
    assert_eq!(status, nfs4::NFS4_OK);
    cursor
}

// Use SEQUENCE and PUTFH so competing requests hold real, separate slots.
async fn descriptor_rpc(s: &Nfs4Session, slot: u32, op: u32, cursor: &nfs4::Cursor) -> u32 {
    let args = crate::xdr::encode_xdr(|w| {
        w.string("descriptor");
        w.u32(nfs4::NFS4_MINOR_VERSION_1);
        w.u32(3);
        w.u32(nfs4::OP_SEQUENCE);
        w.fixed_opaque(&super::WIRE_SESSION, nfs4::NFS4_SESSIONID_SIZE);
        w.u32(1);
        w.u32(slot);
        w.u32(slot);
        w.bool(true);
        w.u32(nfs4::OP_PUTFH);
        w.var_opaque(cursor.current.as_ref().unwrap());
        w.u32(op);
        match op {
            nfs4::OP_CLOSE => {
                w.u32(0);
                nfs4::write_stateid(w, &cursor.stateid);
            }
            nfs4::OP_READ => {
                nfs4::write_stateid(w, &cursor.stateid);
                w.u64(0);
                w.u32(8);
            }
            nfs4::OP_WRITE => {
                nfs4::write_stateid(w, &cursor.stateid);
                w.u64(0);
                w.u32(nfs4::FILE_SYNC4);
                w.var_opaque(b"!");
            }
            nfs4::OP_GETATTR => nfs4::write_bitmap(w, &nfs4::bitmap_of([nfs4::FATTR4_SIZE])),
            _ => panic!("unsupported test operation"),
        }
    });
    let call = crate::encode_call(
        slot + 1,
        nfs4::NFS4_PROGRAM,
        nfs4::NFS_V4,
        nfs4::NFSPROC4_COMPOUND,
        None,
        None,
        &args,
    );
    let reply = s
        .handle_call(&call, crate::NfsRequestContext::default())
        .await
        .unwrap();
    let (rpc, mut body) = crate::decode_reply(&reply).unwrap();
    assert_eq!(
        (rpc.xid, rpc.accept_stat),
        (slot + 1, Some(crate::rpc::RPC_SUCCESS))
    );
    body.u32("COMPOUND status").unwrap()
}

#[tokio::test]
async fn v4_close_waits_for_final_descriptor_access_without_blocking_other_slots() {
    for op in [nfs4::OP_READ, nfs4::OP_WRITE, nfs4::OP_GETATTR] {
        timeout(LIMIT, async {
            let (d, v3, v4) = sessions(5);
            d.fs.write_file("/file", b"original").await.unwrap();
            d.fs.write_file("/other", b"other").await.unwrap();
            let cursor = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_BOTH).await;
            if op == nfs4::OP_GETATTR {
                // GETATTR can only reach the open descriptor when detached.
                remove(&v4, 4, "file").await;
            }
            if op == nfs4::OP_WRITE {
                d.counts.park_sync.store(true, SeqCst);
            } else {
                d.counts.park_stat.store(true, SeqCst);
            }
            let io = tokio::spawn({
                let s = v4.clone();
                let c = cursor.clone();
                async move { descriptor_rpc(&s, 0, op, &c).await }
            });
            d.counts.entered.notified().await;
            let closing = tokio::spawn({
                let s = v4.clone();
                let c = cursor.clone();
                async move { descriptor_rpc(&s, 1, nfs4::OP_CLOSE, &c).await }
            });
            while !v4.state.lock().unwrap().opens.is_empty() {
                assert!(!closing.is_finished(), "CLOSE did not retire the stateid");
                tokio::task::yield_now().await;
            }
            assert_eq!(d.counts.attempts.load(SeqCst), 0);
            assert!(!closing.is_finished());
            assert_eq!(
                v4_root_name_call(&v4, 2, nfs4::OP_LOOKUP, "other").await,
                nfs4::NFS4_OK
            );
            assert_eq!(
                descriptor_rpc(&v4, 3, nfs4::OP_READ, &cursor).await,
                nfs4::NFS4ERR_BAD_STATEID
            );
            assert_eq!(d.counts.attempts.load(SeqCst), 0);
            d.counts.resume.notify_one();
            assert_eq!(io.await.unwrap(), nfs4::NFS4_OK);
            assert_eq!(closing.await.unwrap(), nfs4::NFS4_OK);
            if op == nfs4::OP_WRITE {
                assert_eq!(d.fs.read_file("/file").await.unwrap(), b"!riginal");
            }
            assert!(v4.try_destroy().await);
            assert!(v3.destroy().await);
            assert_eq!(d.counts.attempts.load(SeqCst), 1);
            assert_eq!(d.counts.closes.load(SeqCst), 1);
        })
        .await
        .unwrap_or_else(|_| panic!("stalled descriptor operation {op}"));
    }
}

#[tokio::test]
async fn v4_destroy_recovers_close_cancelled_while_waiting_for_readers() {
    timeout(LIMIT, async {
        let (d, v3, v4) = sessions(4);
        d.fs.write_file("/file", b"original").await.unwrap();
        let file = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        let id = v4.handles.at("/file").unwrap().id;
        remove(&v4, 3, "file").await;
        let request = |slot, op| {
            let s = v4.clone();
            let c = file.clone();
            tokio::spawn(async move { descriptor_rpc(&s, slot, op, &c).await })
        };
        d.counts.park.store(true, SeqCst);
        let first = request(0, nfs4::OP_READ);
        d.counts.entered.notified().await;
        d.counts.park_stat.store(true, SeqCst);
        let last = request(1, nfs4::OP_READ);
        d.counts.entered.notified().await;
        let closing = request(2, nfs4::OP_CLOSE);
        while !v4.state.lock().unwrap().opens.is_empty() {
            assert!(!closing.is_finished());
            tokio::task::yield_now().await;
        }
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        tokio::task::yield_now().await;
        assert_eq!(d.counts.attempts.load(SeqCst), 0);
        assert!(!closing.is_finished());
        closing.abort();
        assert!(closing.await.unwrap_err().is_cancelled());
        assert!(v4.handles.entry(id).is_some());
        last.abort();
        assert!(last.await.unwrap_err().is_cancelled());
        assert!(v4.try_destroy().await);
        assert!(v4.handles.entry(id).is_none());
        assert_eq!(d.counts.attempts.load(SeqCst), 1);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        assert!(v3.destroy().await);
    })
    .await
    .expect("teardown resumes the pending last-user notification");
}

async fn cancel_during_provider_close(counts: &Counts, operation: impl Future) {
    // Keep the future alive through the pre-cancellation assertions. Its
    // destructor can start untouched closes on another worker immediately.
    tokio::pin!(operation);
    tokio::select! {
        _ = counts.entered.notified() => {}
        _ = &mut operation => panic!("operation finished with a parked close"),
    }
    assert_eq!(counts.attempts.load(SeqCst), 1);
    assert_eq!(counts.active.load(SeqCst), 1);
    assert_eq!(counts.closes.load(SeqCst), 0);
}

#[tokio::test]
async fn v4_destroy_resumes_interrupted_rpc_or_teardown_and_releases_both_pins() {
    for rpc in [false, true] {
        timeout(LIMIT, async {
            let (d, v3, v4) = sessions(2);
            d.fs.write_file("/file", b"original").await.unwrap();
            let first = open_v4(&v4, b"one", nfs4::OPEN4_SHARE_ACCESS_READ).await;
            let _second = open_v4(&v4, b"two", nfs4::OPEN4_SHARE_ACCESS_READ).await;
            assert_eq!(d.counts.opens.load(SeqCst), 2);
            let id = v4.handles.at("/file").unwrap().id;
            remove(&v4, 0, "file").await;
            d.counts.park_close.store(true, SeqCst);
            if rpc {
                cancel_during_provider_close(
                    &d.counts,
                    descriptor_rpc(&v4, 1, nfs4::OP_CLOSE, &first),
                )
                .await;
            } else {
                cancel_during_provider_close(&d.counts, v4.destroy()).await;
            }
            assert!(
                v4.handles.entry(id).is_some(),
                "unpin before provider completion"
            );
            d.counts.resume.notify_one();
            assert!(v4.try_destroy().await);
            assert!(v4.handles.entry(id).is_none(), "pin leaked on shared table");
            assert!(v4.try_destroy().await);
            assert_eq!(d.counts.attempts.load(SeqCst), 2);
            assert_eq!(d.counts.closes.load(SeqCst), 2);
            assert_eq!(d.counts.active.load(SeqCst), 0);
            assert!(v3.destroy().await);
        })
        .await
        .expect("resumed v4 drain");
    }
}

// Model the KV provider's save turn shared by two descriptors for one file.
// The holder cannot finish until the test releases it. Queue the other
// caller behind that exact turn before dropping either RPC.
async fn shared_save_turn(cancel_owner_first: bool, keep_waiter: bool) {
    timeout(LIMIT, async {
        let (d, v3, v4) = sessions(2);
        d.fs.write_file("/file", b"saved").await.unwrap();
        let owner = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_WRITE).await;
        let waiter = open_v4(&v4, b"waiter", nfs4::OPEN4_SHARE_ACCESS_WRITE).await;
        d.counts.save_gate.get_or_init(Default::default);
        d.counts.park_close.store(true, SeqCst);
        let request = |slot, cursor: nfs4::Cursor| {
            let session = v4.clone();
            tokio::spawn(
                async move { descriptor_rpc(&session, slot, nfs4::OP_CLOSE, &cursor).await },
            )
        };
        let owner = request(0, owner);
        d.counts.entered.notified().await;
        let waiter = request(1, waiter);
        d.counts.queued.notified().await;
        assert_eq!(d.counts.attempts.load(SeqCst), 2);
        assert_eq!(d.counts.active.load(SeqCst), 1);
        if cancel_owner_first {
            owner.abort();
            assert!(owner.await.unwrap_err().is_cancelled());
            if keep_waiter {
                d.counts.resume.notify_one();
                // The surviving RPC holds a namespace reader. It must finish
                // without destroy taking the exclusive gate to help it.
                assert_eq!(waiter.await.unwrap(), nfs4::NFS4_OK);
            } else {
                waiter.abort();
                assert!(waiter.await.unwrap_err().is_cancelled());
                d.counts.resume.notify_one();
            }
        } else {
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            owner.abort();
            assert!(owner.await.unwrap_err().is_cancelled());
            d.counts.resume.notify_one();
        }
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.closes.load(SeqCst), 2);
        assert_eq!(d.counts.attempts.load(SeqCst), 2);
        assert_eq!(d.counts.peak.load(SeqCst), 1);
        assert!(v3.destroy().await);
    })
    .await
    .expect("cancelled close stranded the provider save turn");
}

#[tokio::test]
async fn v4_interrupted_save_waiter_cancelled_first() {
    shared_save_turn(false, false).await;
}

#[tokio::test]
async fn v4_interrupted_save_owner_cancelled_first() {
    shared_save_turn(true, false).await;
}

#[tokio::test]
async fn v4_interrupted_save_owner_cannot_block_a_surviving_waiter() {
    shared_save_turn(true, true).await;
}

// A child spawned on the caller's runtime cannot be moved by transferring
// its parent's future after cancellation. Keep that runtime alive but idle.
#[test]
fn v4_interrupted_save_keeps_provider_child_running_on_idle_caller() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let caller = runtime();
    let (d, v3, v4) = caller.block_on(async {
        timeout(LIMIT, async {
            let (d, v3, v4) = sessions(1);
            d.fs.write_file("/file", b"saved").await.unwrap();
            let cursor = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_WRITE).await;
            d.counts.spawn_save.store(true, SeqCst);
            cancel_during_provider_close(
                &d.counts,
                descriptor_rpc(&v4, 0, nfs4::OP_CLOSE, &cursor),
            )
            .await;
            (d, v3, v4)
        })
        .await
        .expect("provider child entered")
    });
    runtime().block_on(async {
        d.counts.resume.notify_one();
        assert!(
            timeout(LIMIT, v4.try_destroy())
                .await
                .expect("provider child stranded on idle runtime")
        );
        assert_eq!(d.counts.attempts.load(SeqCst), 1);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        assert!(v3.destroy().await);
    });
    drop(caller);
}

#[tokio::test]
async fn v4_failed_close_bounds_different_files_until_sweep_recovers() {
    timeout(LIMIT, async {
        let (d, v3, v4) = sessions(2);
        d.counts.fail_close.store(true, SeqCst);
        for (slot, name) in ["one", "two", "three"].into_iter().enumerate() {
            d.fs.write_file(&format!("/{name}"), b"data").await.unwrap();
            let mut args = super::open_file_args(b"owner", nfs4::OPEN4_SHARE_ACCESS_WRITE, 0);
            args.name = Some(name.to_owned());
            let mut cursor = super::root_cursor(&v4);
            let status = v4.open(&args, &mut cursor).await.status;
            if slot < 2 {
                assert_eq!(status, nfs4::NFS4_OK);
                assert_eq!(
                    descriptor_rpc(&v4, slot as u32, nfs4::OP_CLOSE, &cursor).await,
                    nfs4::NFS4ERR_IO
                );
            } else {
                assert_eq!(status, nfs4::NFS4ERR_RESOURCE);
                assert_eq!(d.counts.opens.load(SeqCst), 2);
                d.counts.fail_close.store(false, SeqCst);
                assert_eq!(v4.sweep_expired().await, 0);
                assert_eq!(d.counts.closes.load(SeqCst), 2);
                assert_eq!(v4.open(&args, &mut cursor).await.status, nfs4::NFS4_OK);
            }
        }
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.opens.load(SeqCst), 3);
        assert_eq!(d.counts.closes.load(SeqCst), 3);
        assert!(v3.destroy().await);
    })
    .await
    .expect("unbounded failure across files");
}

#[tokio::test]
async fn v4_failed_close_retry_stays_charged_while_pending() {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(1);
        v4.options.nfs4.max_opens_per_file = 1;
        d.fs.write_file("/file", b"one").await.unwrap();
        let cursor = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        d.counts.fail_once.store(true, SeqCst);
        assert_eq!(
            descriptor_rpc(&v4, 0, nfs4::OP_CLOSE, &cursor).await,
            nfs4::NFS4ERR_IO
        );
        d.counts.park_close.store(true, SeqCst);
        let open = |owner| super::open_file(&v4, owner, nfs4::OPEN4_SHARE_ACCESS_READ, 0);
        let first = open(b"first");
        tokio::pin!(first);
        tokio::select! {
            _ = d.counts.entered.notified() => {}
            _ = &mut first => panic!("provider retry should be parked"),
        }
        assert_eq!(open(b"second").await.0, nfs4::NFS4ERR_RESOURCE);
        assert_eq!(d.counts.attempts.load(SeqCst), 2);
        assert_eq!(d.counts.opens.load(SeqCst), 1);
        d.counts.resume.notify_one();
        assert_eq!(first.await.0, nfs4::NFS4_OK);
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.opens.load(SeqCst), 2);
        assert_eq!(d.counts.closes.load(SeqCst), 2);
        assert!(v3.destroy().await);
    })
    .await
    .expect("pending retry lost its slot");
}

#[tokio::test]
async fn v4_admission_survives_unrelated_failures_after_exclusive_create() {
    timeout(LIMIT, async {
        let (d, v3, v4) = sessions(2);
        d.fs.write_file("/file", b"original").await.unwrap();
        let first = open_v4(&v4, b"a", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        let second = open_v4(&v4, b"b", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        let mut args = super::open_file_args(b"create", nfs4::OPEN4_SHARE_ACCESS_WRITE, 0);
        args.name = Some("new".into());
        args.open_type = nfs4::OPEN4_CREATE;
        args.create_mode = Some(nfs4::EXCLUSIVE4);
        args.create_verf = Some(*b"verifier");
        d.counts.park_open.store(true, SeqCst);
        let mut cursor = super::root_cursor(&v4);
        let status = {
            let create = v4.open(&args, &mut cursor);
            tokio::pin!(create);
            tokio::select! {
                _ = d.counts.entered.notified() => {}
                _ = &mut create => panic!("exclusive create should be parked"),
            }
            assert_eq!(d.fs.stat("/new").await.unwrap().size, 0);
            d.counts.fail_close.store(true, SeqCst);
            for (slot, old) in [(0, &first), (1, &second)] {
                assert_eq!(
                    descriptor_rpc(&v4, slot, nfs4::OP_CLOSE, old).await,
                    nfs4::NFS4ERR_IO
                );
            }
            d.counts.resume.notify_one();
            create.await.status
        };
        assert_eq!(
            status,
            nfs4::NFS4_OK,
            "admitted CREATE refused after mutation"
        );
        assert_eq!(d.counts.attempts.load(SeqCst), 2);
        d.counts.fail_close.store(false, SeqCst);
        let data = d.fs.open("/new", "r+", 0).await.unwrap();
        assert_eq!(data.write(b"keep", Some(0)).await.unwrap(), 4);
        data.close().await.unwrap();
        assert_eq!(v4.sweep_expired().await, 0);
        let mut replay = super::root_cursor(&v4);
        assert_eq!(v4.open(&args, &mut replay).await.status, nfs4::NFS4_OK);
        assert_eq!(replay.current, cursor.current);
        args.create_verf = Some(*b"otherkey");
        assert_eq!(
            v4.open(&args, &mut super::root_cursor(&v4)).await.status,
            nfs4::NFS4ERR_EXIST
        );
        assert_eq!(d.fs.read_file("/new").await.unwrap(), b"keep");
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.opens.load(SeqCst), d.counts.closes.load(SeqCst));
        assert!(v3.destroy().await);
    })
    .await
    .expect("CREATE admission and verifier replay");
}

async fn mixed_remove_after_failed_close(cap: Option<usize>) {
    timeout(LIMIT, async {
        const FILES: usize = 4;
        let (d, v3, v4) = sessions_with_cap(2 * FILES, cap);
        let mut stale = Vec::new();
        for i in 0..FILES {
            d.fs.write_file("/file", &[i as u8; 16]).await.unwrap();
            let fh = lookup(&v3, "file").await;
            assert!(!stale.contains(&fh));
            assert_eq!(read(&v3, &fh).await.data, [i as u8; 16]);
            let open = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
            assert_eq!(open.current.as_ref(), Some(&fh));
            d.counts.fail_once.store(true, SeqCst);
            assert_eq!(
                descriptor_rpc(&v4, 2 * i as u32, nfs4::OP_CLOSE, &open).await,
                nfs4::NFS4ERR_IO
            );
            remove(&v4, 2 * i as u32 + 1, "file").await;
            assert!(v4.handles.decode(&fh).is_ok(), "lost outstanding v4 pin");
            assert_eq!(v4.sweep_expired().await, 0);
            stale.push(fh);
            for old in &stale {
                assert_eq!(
                    read(&v3, old).await.status,
                    NFS3ERR_STALE,
                    "v3 reader survived v4 unlink and successful retry"
                );
            }
            while d.counts.closes.load(SeqCst) < 2 * (i + 1) {
                d.counts.changed.notified().await;
            }
            assert_eq!(d.counts.opens.load(SeqCst), 2 * (i + 1));
            assert_eq!(d.counts.closes.load(SeqCst), 2 * (i + 1));
        }
        assert!(v4.try_destroy().await);
        assert!(v3.destroy().await);
        assert_eq!(d.counts.closes.load(SeqCst), 2 * FILES);
    })
    .await
    .expect("mixed REMOVE must release both descriptors before shutdown");
}

#[tokio::test]
async fn v4_admission_mixed_remove_capped() {
    mixed_remove_after_failed_close(Some(2)).await;
}

#[tokio::test]
async fn v4_admission_mixed_remove_populated_slots() {
    mixed_remove_after_failed_close(None).await;
}

async fn replace_client(v4: &Nfs4Session) {
    let exchange = v4
        .exchange_id(&nfs4::Op::ExchangeId {
            verifier: vec![1; 8],
            owner: b"client".to_vec(),
            flags: 0,
            state_protect: nfs4::SP4_NONE,
        })
        .await;
    assert_eq!(exchange.status, nfs4::NFS4_OK);
    let clientid = u64::from_be_bytes(exchange.body[..8].try_into().unwrap());
    assert_ne!(clientid, super::RACE_CLIENT);
    let attrs = nfs4::ChannelAttrs4 {
        headerpadsize: 0,
        maxrequestsize: 65536,
        maxresponsesize: 65536,
        maxresponsesize_cached: 65536,
        maxoperations: 8,
        maxrequests: 4,
    };
    let confirm = v4
        .create_session(&nfs4::Op::CreateSession {
            clientid,
            sequence: 1,
            flags: 0,
            fore: attrs,
            back: attrs,
        })
        .await;
    assert_eq!(confirm.status, nfs4::NFS4_OK);
    assert!(
        !v4.state
            .lock()
            .unwrap()
            .clients
            .contains_key(&super::RACE_CLIENT)
    );
}

async fn replace_during_open(during_retry: bool) {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(1);
        v4.options.nfs4.max_opens_per_file = 1;
        d.fs.write_file("/file", b"old").await.unwrap();
        if during_retry {
            let old = open_v4(&v4, b"old", nfs4::OPEN4_SHARE_ACCESS_READ).await;
            d.counts.fail_once.store(true, SeqCst);
            assert_eq!(
                descriptor_rpc(&v4, 0, nfs4::OP_CLOSE, &old).await,
                nfs4::NFS4ERR_IO
            );
            d.counts.park_close.store(true, SeqCst);
        } else {
            d.counts.park_open.store(true, SeqCst);
        }
        let open = super::open_file(
            &v4,
            b"obsolete",
            nfs4::OPEN4_SHARE_ACCESS_READ,
            nfs4::OPEN4_SHARE_DENY_WRITE,
        );
        tokio::pin!(open);
        tokio::select! {
            _ = d.counts.entered.notified() => {}
            _ = &mut open => panic!("OPEN must reach the provider barrier"),
        }
        replace_client(&v4).await;
        if !during_retry {
            // Even the provisional descriptor's close can itself fail.
            d.counts.fail_once.store(true, SeqCst);
        }
        d.counts.resume.notify_one();
        assert_eq!(open.await.0, nfs4::NFS4ERR_STALE_CLIENTID);
        assert_eq!(
            d.counts.opens.load(SeqCst),
            1,
            "recheck before calling OPEN again"
        );
        assert_eq!(v4.sweep_expired().await, 0);
        {
            let state = v4.state.lock().unwrap();
            assert!(
                state.opens.is_empty() && state.unfinished.is_empty() && state.closing.is_empty()
            );
            assert_eq!(state.deferred, 0);
        }
        assert_eq!(d.counts.closes.load(SeqCst), 1, "lost provisional close");
        assert!(v4.try_destroy().await);
        assert!(v3.destroy().await);
    })
    .await
    .expect("client replacement must fence in-flight opens");
}

#[tokio::test]
async fn v4_admission_fences_replaced_client_after_retry() {
    replace_during_open(true).await;
}

#[tokio::test]
async fn v4_admission_fences_replaced_client_after_provider_open() {
    replace_during_open(false).await;
}

#[tokio::test]
async fn v4_admission_collects_finished_save_at_automatic_expiry() {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(2);
        d.fs.write_file("/file", b"old").await.unwrap();
        let open = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_WRITE).await;
        let id = v4.handles.at("/file").unwrap().id;
        remove(&v4, 0, "file").await;
        d.counts.park_close.store(true, SeqCst);
        cancel_during_provider_close(&d.counts, descriptor_rpc(&v4, 1, nfs4::OP_CLOSE, &open))
            .await;
        assert!(v4.handles.entry(id).is_some());
        d.counts.resume.notify_one();
        d.counts.changed.notified().await;
        while !v4
            .state
            .lock()
            .unwrap()
            .unfinished
            .iter()
            .all(nfs4::RetiredOpen::ready_to_retry)
        {
            tokio::task::yield_now().await;
        }
        // A fresh request, without an explicit sweep or shutdown, drives
        // the ordinary lease check even though its old session was fenced.
        let later = v4.now() + v4.lease_duration() + Duration::from_secs(1);
        v4.options.nfs4.clock = crate::Nfs4Clock::from_fn(move || later);
        assert_eq!(
            v4_root_name_call(&v4, 0, nfs4::OP_LOOKUP, "unrelated").await,
            nfs4::NFS4ERR_BADSESSION
        );
        assert!(v4.state.lock().unwrap().clients.is_empty());
        assert!(
            v4.handles.entry(id).is_none(),
            "completed worker pin survived automatic lease expiration"
        );
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        assert!(v4.try_destroy().await);
        assert!(v3.destroy().await);
    })
    .await
    .expect("ordinary compounds collect completed closes");
}

// A saw no file. B then created that name and committed a share before
// A could reserve or truncate it. The stale lookup must grant no rights.
async fn stale_create(deny: bool, linked: bool) {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(1);
        if !deny {
            v4.options.nfs4.max_opens_per_file = 1;
        }
        let mut a = super::open_file_args(b"delayed", nfs4::OPEN4_SHARE_ACCESS_WRITE, 0);
        a.open_type = nfs4::OPEN4_CREATE;
        a.create_mode = Some(nfs4::UNCHECKED4);
        a.create_attrs = Some(nfs4::Fattr4 {
            mask: nfs4::bitmap_of([nfs4::FATTR4_SIZE]),
            values: nfs4::AttrValues {
                size: Some(0),
                ..Default::default()
            },
            unsupported: false,
        });
        if linked {
            d.counts.park_open.store(true, SeqCst);
        } else {
            d.counts.park_missing.store(true, SeqCst);
        }
        let mut cursor = super::root_cursor(&v4);
        let delayed = v4.open(&a, &mut cursor);
        tokio::pin!(delayed);
        tokio::select! {
            _=d.counts.entered.notified()=>{}
            _=&mut delayed=>panic!("expected CREATE barrier"),
        }
        let mut b = super::open_file_args(
            b"winner",
            nfs4::OPEN4_SHARE_ACCESS_WRITE,
            if deny {
                nfs4::OPEN4_SHARE_DENY_WRITE
            } else {
                0
            },
        );
        if linked {
            // OPEN has created /file but has not yet received its descriptor.
            // Another name can now acquire a share on the same inode.
            d.fs.link("/file", "/alias").await.unwrap();
            b.name = Some("alias".into());
        }
        b.open_type = nfs4::OPEN4_CREATE;
        b.create_mode = Some(nfs4::UNCHECKED4);
        let mut winner = super::root_cursor(&v4);
        assert_eq!(v4.open(&b, &mut winner).await.status, nfs4::NFS4_OK);
        let handle = d.fs.open("/file", "r+", 0).await.unwrap();
        assert_eq!(handle.write(b"protected", Some(0)).await.unwrap(), 9);
        handle.close().await.unwrap();
        d.counts.resume.notify_one();
        let status = delayed.await.status;
        if deny {
            assert_eq!(status, nfs4::NFS4ERR_SHARE_DENIED);
        } else {
            assert_eq!(status, nfs4::NFS4ERR_RESOURCE);
        }
        assert_eq!(d.fs.read_file("/file").await.unwrap(), b"protected");
        let expected = if linked { 2 } else { 1 };
        assert_eq!(d.counts.opens.load(SeqCst), expected);
        assert_eq!(v4.state.lock().unwrap().opens.len(), 1);
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.closes.load(SeqCst), expected);
        assert!(v3.destroy().await);
    })
    .await
    .expect("stale CREATE");
}

#[tokio::test]
async fn v4_admission_stale_create_does_not_truncate_denied_data() {
    stale_create(true, false).await;
}

#[tokio::test]
async fn v4_admission_stale_create_does_not_bypass_file_limit() {
    stale_create(false, false).await;
}

#[tokio::test]
async fn v4_admission_new_alias_does_not_truncate_denied_data() {
    stale_create(true, true).await;
}

#[tokio::test]
async fn v4_admission_new_alias_does_not_bypass_file_limit() {
    stale_create(false, true).await;
}

#[tokio::test]
async fn v4_admission_undiscovered_alias_keeps_each_returned_handle() {
    timeout(LIMIT, async {
        let (d, v3, v4) = sessions_with_cap(5, None);
        d.fs.write_file("/file", b"contents").await.unwrap();
        d.fs.link("/file", "/alias").await.unwrap();
        let first = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        remove(&v4, 0, "file").await;
        let alias = lookup(&v3, "alias").await;
        assert_ne!(first.current.as_ref(), Some(&alias));
        let mut args = super::open_file_args(b"owner", nfs4::OPEN4_SHARE_ACCESS_BOTH, 0);
        args.name = Some("alias".into());
        let mut joined = super::root_cursor(&v4);
        assert_eq!(v4.open(&args, &mut joined).await.status, nfs4::NFS4_OK);
        assert_eq!(first.stateid.other, joined.stateid.other);
        assert_eq!(joined.current.as_ref(), Some(&alias));
        remove(&v4, 1, "alias").await;
        assert_eq!(
            descriptor_rpc(&v4, 2, nfs4::OP_READ, &joined).await,
            nfs4::NFS4_OK
        );
        let mut original = joined.clone();
        original.current = first.current;
        assert_eq!(
            descriptor_rpc(&v4, 3, nfs4::OP_READ, &original).await,
            nfs4::NFS4_OK
        );
        assert_eq!(
            descriptor_rpc(&v4, 4, nfs4::OP_CLOSE, &joined).await,
            nfs4::NFS4_OK
        );
        assert_eq!(read(&v3, &alias).await.status, NFS3ERR_STALE);
        assert!(
            v4.handles
                .decode(original.current.as_ref().unwrap())
                .is_err()
        );
        assert!(v4.state.lock().unwrap().unlinked.is_empty());
        expect_drained(&d, &v3, &v4, 3).await;
    })
    .await
    .expect("upgraded unknown hard link");
}

async fn collect_after_expiry(cancel_batch: bool) {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(2);
        d.fs.write_file("/file", b"old").await.unwrap();
        let first = open_v4(&v4, b"a", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        let id = v4.handles.at("/file").unwrap().id;
        if cancel_batch {
            let _second = open_v4(&v4, b"b", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        }
        remove(&v4, 0, "file").await;
        d.counts.park_close.store(true, SeqCst);
        if !cancel_batch {
            cancel_during_provider_close(&d.counts, descriptor_rpc(&v4, 1, nfs4::OP_CLOSE, &first))
                .await;
        }
        let later = v4.now() + v4.lease_duration() + Duration::from_secs(1);
        v4.options.nfs4.clock = crate::Nfs4Clock::from_fn(move || later);
        let expiry = v4_root_name_call(&v4, 1, nfs4::OP_LOOKUP, "unrelated");
        if cancel_batch {
            cancel_during_provider_close(&d.counts, expiry).await;
        } else {
            assert_eq!(expiry.await, nfs4::NFS4ERR_BADSESSION);
        }
        assert!(v4.state.lock().unwrap().clients.is_empty());
        assert!(v4.handles.entry(id).is_some());
        d.counts.resume.notify_one();
        d.counts.changed.notified().await;
        while !v4
            .state
            .lock()
            .unwrap()
            .unfinished
            .iter()
            .all(nfs4::RetiredOpen::ready_to_retry)
        {
            tokio::task::yield_now().await;
        }
        add_race_client(&v4);
        add_wire_session(&v4, 2);
        for slot in 0..2 {
            assert_eq!(
                v4_root_name_call(&v4, slot, nfs4::OP_LOOKUP, "unrelated").await,
                nfs4::NFS4ERR_NOENT
            );
        }
        let expected = if cancel_batch { 2 } else { 1 };
        assert_eq!(
            d.counts.closes.load(SeqCst),
            expected,
            "unstarted expired opens need a driver"
        );
        assert_eq!(d.counts.attempts.load(SeqCst), expected);
        assert!(
            v4.handles.entry(id).is_none(),
            "no new expired client should be needed"
        );
        assert!(v4.state.lock().unwrap().unfinished.is_empty());
        assert!(v4.try_destroy().await);
        assert!(v3.destroy().await);
    })
    .await
    .expect("post-expiry cleanup");
}

#[tokio::test]
async fn v4_admission_large_expiry_makes_progress_without_stalling_lookups() {
    const OPENS: usize = 10;
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions_with_cap(1, None);
        d.fs.write_file("/file", b"old").await.unwrap();
        for owner in 0..OPENS {
            let _open = open_v4(&v4, &[owner as u8], nfs4::OPEN4_SHARE_ACCESS_READ).await;
        }
        let id = v4.handles.at("/file").unwrap().id;
        remove(&v4, 0, "file").await;
        let gate = d
            .counts
            .hold_closes
            .get_or_init(|| tokio::sync::Semaphore::new(0));
        let later = v4.now() + v4.lease_duration() + Duration::from_secs(1);
        v4.options.nfs4.clock = crate::Nfs4Clock::from_fn(move || later);
        cancel_during_provider_close(
            &d.counts,
            v4_root_name_call(&v4, 0, nfs4::OP_LOOKUP, "other"),
        )
        .await;
        add_race_client(&v4);
        add_wire_session(&v4, 2 * OPENS);
        for slot in 0..OPENS as u32 {
            assert_eq!(
                v4_root_name_call(&v4, slot, nfs4::OP_LOOKUP, "unrelated").await,
                nfs4::NFS4ERR_NOENT
            );
        }
        while d.counts.active.load(SeqCst) < 4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(d.counts.active.load(SeqCst), 4);
        assert_eq!(d.counts.attempts.load(SeqCst), 4);
        gate.add_permits(OPENS);
        for slot in OPENS as u32..2 * OPENS as u32 {
            while !v4
                .state
                .lock()
                .unwrap()
                .unfinished
                .iter()
                .all(nfs4::RetiredOpen::ready_to_retry)
            {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                v4_root_name_call(&v4, slot, nfs4::OP_LOOKUP, "unrelated").await,
                nfs4::NFS4ERR_NOENT
            );
        }
        assert_eq!(d.counts.closes.load(SeqCst), OPENS);
        assert_eq!(d.counts.attempts.load(SeqCst), OPENS);
        assert_eq!(d.counts.peak.load(SeqCst), 4);
        assert!(v4.handles.entry(id).is_none());
        assert!(v4.state.lock().unwrap().unfinished.is_empty());
        assert!(v4.try_destroy().await);
        assert!(v3.destroy().await);
    })
    .await
    .expect("cancelled multi-open expiry stalled unrelated lookups");
}

#[tokio::test]
async fn v4_admission_finished_worker_after_expiry_is_reaped() {
    collect_after_expiry(false).await;
}

#[tokio::test]
async fn v4_admission_cancelled_multi_open_expiry_resumes_untouched_closes() {
    collect_after_expiry(true).await;
}

// An initialization error must neither call the provider without an
// independent executor nor prevent a later attempt from starting one.
#[test]
fn v4_admission_runtime_failure_precedes_any_provider_turn() {
    let worker = tokio::sync::OnceCell::const_new();
    super::block_on(async {
        let d = Driver {
            fs: MemoryFs::empty(),
            counts: Arc::default(),
        };
        d.fs.write_file("/file", b"saved").await.unwrap();
        let handle = d.open("/file", "r", 0).await.unwrap();
        let failed = nfs4::close_provider(handle.as_ref(), &worker, || {
            Err(std::io::Error::other("simulated startup failure"))
        })
        .await;
        assert_eq!(failed.unwrap_err().code, mount_rs_core::ErrorCode::Eio);
        assert!(worker.get().is_none());
        assert_eq!(d.counts.attempts.load(SeqCst), 0);
        nfs4::close_provider(handle.as_ref(), &worker, nfs4::start_close_runtime)
            .await
            .unwrap();
        assert!(worker.get().is_some());
        assert_eq!(d.counts.attempts.load(SeqCst), 1);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
    });
    // Drop the test-only worker outside the caller's runtime.
}

#[tokio::test]
async fn v4_admission_keeps_alias_and_waits_for_every_v4_pin() {
    timeout(LIMIT, async {
        for with_alias in [false, true] {
            let (d, v3, v4) = sessions_with_cap(5, None);
            d.fs.write_file("/file", b"contents").await.unwrap();
            let fh = lookup(&v3, "file").await;
            if with_alias {
                d.fs.link("/file", "/alias").await.unwrap();
                assert_eq!(lookup(&v3, "alias").await, fh);
            }
            let first = open_v4(&v4, b"a", nfs4::OPEN4_SHARE_ACCESS_READ).await;
            let last = open_v4(&v4, b"b", nfs4::OPEN4_SHARE_ACCESS_READ).await;
            d.counts.fail_once.store(true, SeqCst);
            assert_eq!(
                descriptor_rpc(&v4, 0, nfs4::OP_CLOSE, &first).await,
                nfs4::NFS4ERR_IO
            );
            remove(&v4, 1, "file").await;
            assert_eq!(v4.sweep_expired().await, 0);
            assert_eq!(d.counts.closes.load(SeqCst), 1);
            assert_eq!(read(&v3, &fh).await.data, b"contents");
            if with_alias {
                remove(&v4, 2, "alias").await;
            }
            assert_eq!(
                descriptor_rpc(&v4, 3, nfs4::OP_READ, &last).await,
                nfs4::NFS4_OK
            );
            assert_eq!(
                descriptor_rpc(&v4, 4, nfs4::OP_CLOSE, &last).await,
                nfs4::NFS4_OK
            );
            assert_eq!(read(&v3, &fh).await.status, NFS3ERR_STALE);
            assert!(v4.state.lock().unwrap().unlinked.is_empty());
            expect_drained(&d, &v3, &v4, 3).await;
        }
    })
    .await
    .expect("mixed final pin or alias still held");
}

#[tokio::test]
async fn v4_admission_precedes_unchecked_truncation() {
    let (d, v3, mut v4) = sessions(1);
    v4.options.nfs4.max_opens_per_file = 1;
    d.fs.write_file("/file", b"keep").await.unwrap();
    let _first = open_v4(&v4, b"a", nfs4::OPEN4_SHARE_ACCESS_READ).await;
    let mut args = super::open_file_args(b"truncate", nfs4::OPEN4_SHARE_ACCESS_WRITE, 0);
    args.open_type = nfs4::OPEN4_CREATE;
    args.create_mode = Some(nfs4::UNCHECKED4);
    args.create_attrs = Some(nfs4::Fattr4 {
        mask: nfs4::bitmap_of([nfs4::FATTR4_SIZE]),
        values: nfs4::AttrValues {
            size: Some(0),
            ..Default::default()
        },
        unsupported: false,
    });
    assert_eq!(
        v4.open(&args, &mut super::root_cursor(&v4)).await.status,
        nfs4::NFS4ERR_RESOURCE
    );
    assert_eq!(d.counts.opens.load(SeqCst), 1);
    assert_eq!(d.fs.read_file("/file").await.unwrap(), b"keep");
    assert!(v4.try_destroy().await);
    assert!(v3.destroy().await);
}

#[tokio::test]
async fn v4_admission_duplicate_owner_cannot_grow_provisional_failures() {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(1);
        v4.options.nfs4.max_opens_per_file = 1;
        d.fs.write_file("/file", b"keep").await.unwrap();
        let _original = open_v4(&v4, b"a", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        d.counts.fail_close.store(true, SeqCst);
        for _ in 0..8 {
            let (status, _) = super::open_file(&v4, b"a", nfs4::OPEN4_SHARE_ACCESS_READ, 0).await;
            assert_eq!(status, nfs4::NFS4_OK);
            assert_eq!(
                v4.state.lock().unwrap().deferred,
                0,
                "redundant provider CLOSE"
            );
        }
        assert_eq!(d.counts.opens.load(SeqCst), 1);
        assert_eq!(d.counts.attempts.load(SeqCst), 0);
        d.counts.fail_close.store(false, SeqCst);
        assert_eq!(v4.sweep_expired().await, 0);
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.opens.load(SeqCst), d.counts.closes.load(SeqCst));
        assert!(v3.destroy().await);
    })
    .await
    .expect("duplicate owner provisional cleanup");
}

#[tokio::test]
async fn v4_admission_reclaims_an_open_cancelled_before_bind() {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(1);
        v4.options.nfs4.max_opens_per_file = 1;
        d.fs.write_file("/file", b"keep").await.unwrap();
        d.counts.park_bind.store(true, SeqCst);
        {
            let open = super::open_file(
                &v4,
                b"interrupted",
                nfs4::OPEN4_SHARE_ACCESS_WRITE,
                nfs4::OPEN4_SHARE_DENY_BOTH,
            );
            tokio::pin!(open);
            tokio::select! {
                _ = d.counts.entered.notified() => {}
                _ = &mut open => panic!("expected the post-open stat barrier"),
            }
            // A pending share is charged even before publication.
            let (status, _) =
                super::open_file(&v4, b"waiter", nfs4::OPEN4_SHARE_ACCESS_READ, 0).await;
            assert_eq!(status, nfs4::NFS4ERR_SHARE_DENIED);
            assert_eq!(d.counts.opens.load(SeqCst), 1);
        }
        assert!(v4.state.lock().unwrap().opening.is_empty());
        // A pending worker may still be running. Explicit maintenance can
        // only collect it after completion, without issuing a second close.
        loop {
            assert_eq!(v4.sweep_expired().await, 0);
            if v4.state.lock().unwrap().unfinished.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(d.counts.attempts.load(SeqCst), 1);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        let _reader = open_v4(&v4, b"waiter", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.closes.load(SeqCst), 2);
        assert!(v3.destroy().await);
    })
    .await
    .expect("OPEN cancelled before binding its provider handle");
}

#[tokio::test]
async fn v4_failed_close_before_remove_retains_pin_until_retry() {
    timeout(LIMIT, async {
        let (d, v3, v4) = sessions(2);
        d.fs.write_file("/file", b"old").await.unwrap();
        let cursor = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        let id = v4.handles.at("/file").unwrap().id;
        d.counts.fail_close.store(true, SeqCst);
        assert_eq!(
            descriptor_rpc(&v4, 0, nfs4::OP_CLOSE, &cursor).await,
            nfs4::NFS4ERR_IO
        );
        remove(&v4, 1, "file").await;
        assert!(v4.handles.at("/file").is_none());
        assert!(
            v4.handles.entry(id).is_some(),
            "REMOVE dropped a failed CLOSE pin"
        );
        d.fs.write_file("/file", b"new").await.unwrap();
        let next = v4.handles.bind("/file", &d.fs.stat("/file").await.unwrap());
        assert_ne!(id, next.id);
        assert!(!v4.try_destroy().await);
        assert!(v4.handles.entry(id).is_some());
        d.counts.fail_close.store(false, SeqCst);
        assert!(v4.try_destroy().await);
        assert!(v4.handles.entry(id).is_none());
        assert_eq!(v4.handles.at("/file").unwrap().id, next.id);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        assert!(v3.destroy().await);
    })
    .await
    .expect("failed-close REMOVE and retry");
}

#[tokio::test]
async fn v4_failed_close_bounds_admission_and_recovers_before_shutdown() {
    timeout(LIMIT, async {
        let (d, v3, mut v4) = sessions(2);
        v4.options.nfs4.max_opens_per_file = 1;
        d.fs.write_file("/file", b"one").await.unwrap();
        let cursor = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        d.counts.fail_close.store(true, SeqCst);
        assert_eq!(
            descriptor_rpc(&v4, 0, nfs4::OP_CLOSE, &cursor).await,
            nfs4::NFS4ERR_IO
        );
        for _ in 0..4 {
            let (status, _) =
                super::open_file(&v4, b"other", nfs4::OPEN4_SHARE_ACCESS_READ, 0).await;
            assert_eq!(status, nfs4::NFS4ERR_RESOURCE);
            assert_eq!(
                d.counts.opens.load(SeqCst),
                1,
                "admission must precede provider OPEN"
            );
        }
        d.counts.fail_close.store(false, SeqCst);
        let _next = open_v4(&v4, b"other", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        assert_eq!(d.counts.opens.load(SeqCst), 2);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        assert!(v4.try_destroy().await);
        assert_eq!(d.counts.closes.load(SeqCst), 2);
        assert!(v3.destroy().await);
    })
    .await
    .expect("failed close remains bounded");
}

#[tokio::test]
async fn v4_failed_close_retries_only_the_failed_half_of_an_upgraded_open() {
    timeout(LIMIT, async {
        let (d, v3, v4) = sessions(2);
        d.fs.write_file("/file", b"original").await.unwrap();
        let _read = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        let both = open_v4(&v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_WRITE).await;
        assert_eq!(d.counts.opens.load(SeqCst), 2);
        let id = v4.handles.at("/file").unwrap().id;
        remove(&v4, 0, "file").await;
        d.counts.fail_once.store(true, SeqCst);
        assert_eq!(
            descriptor_rpc(&v4, 1, nfs4::OP_CLOSE, &both).await,
            nfs4::NFS4ERR_IO
        );
        assert_eq!(d.counts.attempts.load(SeqCst), 2);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        assert!(v4.handles.entry(id).is_some());
        d.counts.fail_close.store(true, SeqCst);
        assert!(!v4.try_destroy().await);
        assert_eq!(d.counts.attempts.load(SeqCst), 3);
        assert!(v4.handles.entry(id).is_some());
        d.counts.fail_close.store(false, SeqCst);
        assert!(v4.try_destroy().await);
        assert!(v4.handles.entry(id).is_none());
        assert_eq!(d.counts.attempts.load(SeqCst), 4);
        assert_eq!(d.counts.closes.load(SeqCst), 2);
        assert!(v3.destroy().await);
    })
    .await
    .expect("partial v4 close retry");
}

#[tokio::test]
async fn server_close_reports_v4_failure_before_clearing_the_shared_table() {
    timeout(LIMIT, async {
        let d = Driver {
            fs: MemoryFs::empty(),
            counts: Arc::default(),
        };
        d.fs.write_file("/file", b"original").await.unwrap();
        let server = crate::NfsServer::new(d.clone(), crate::NfsServerOptions::default());
        let v4 = server.v4_session();
        add_race_client(v4);
        let _open = open_v4(v4, b"owner", nfs4::OPEN4_SHARE_ACCESS_READ).await;
        let id = v4.handles.at("/file").unwrap().id;
        add_wire_session(v4, 1);
        remove(v4, 0, "file").await;
        assert!(v4.handles.entry(id).is_some(), "REMOVE preserved the pin");
        d.counts.fail_close.store(true, SeqCst);
        assert!(server.close().await.is_err());
        assert!(server.session().handles.entry(id).is_some());
        assert_eq!(d.counts.closes.load(SeqCst), 0);
        d.counts.fail_close.store(false, SeqCst);
        server.close().await.unwrap();
        assert!(server.session().handles.entry(id).is_none());
        assert_eq!(d.counts.attempts.load(SeqCst), 2);
        assert_eq!(d.counts.closes.load(SeqCst), 1);
    })
    .await
    .expect("server retries v4 close");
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

async fn lookup_child(s: &Nfs3Session) -> Vec<u8> {
    let dir = lookup(s, "dir").await;
    let args = crate::xdr::encode_xdr(|w| {
        crate::protocol::write_dir_op(
            w,
            &crate::protocol::DirOpArgs {
                dir,
                name: "child".to_owned(),
            },
        );
    });
    let call = crate::encode_call(
        97,
        crate::NFS_PROGRAM,
        crate::NFS_V3,
        NFSPROC3_LOOKUP,
        None,
        None,
        &args,
    );
    let reply = s
        .handle_call(&call, crate::NfsRequestContext::default())
        .await
        .unwrap();
    let (_, mut body) = crate::decode_reply(&reply).unwrap();
    let result = crate::protocol::read_lookup_res(&mut body).unwrap();
    body.end("LOOKUP").unwrap();
    assert_eq!(result.status, NFS3_OK);
    result.object.unwrap()
}

async fn remove_with_stale_child(replace_directory: bool) {
    let (d, v3, v4) = sessions(2);
    d.fs.mkdir("/dir", Default::default()).await.unwrap();
    d.fs.write_file("/dir/child", b"original").await.unwrap();
    let child = lookup_child(&v3).await;
    // Another mount removes the child without updating our handle table.
    d.fs.unlink("/dir/child").await.unwrap();
    let file = if replace_directory {
        d.fs.rmdir("/dir").await.unwrap();
        d.fs.write_file("/dir", b"file").await.unwrap();
        Some(lookup(&v3, "dir").await)
    } else {
        None
    };
    remove(&v4, 0, "dir").await;
    assert_eq!(read(&v3, &child).await.status, NFS3ERR_STALE);
    if let Some(file) = &file {
        assert_eq!(read(&v3, file).await.status, NFS3ERR_STALE);
    }

    // Recreate both names. A late close must not disturb the new binding.
    d.fs.mkdir("/dir", Default::default()).await.unwrap();
    d.fs.write_file("/dir/child", b"new").await.unwrap();
    let next = lookup_child(&v3).await;
    assert_ne!(child, next);
    assert_eq!(read(&v3, &child).await.status, NFS3ERR_STALE);
    assert_eq!(read(&v3, &next).await.data, b"new");
    d.fs.unlink("/dir/child").await.unwrap();
    remove(&v4, 1, "dir").await;
    expect_drained(&d, &v3, &v4, 2 + usize::from(file.is_some())).await;
}

#[tokio::test]
async fn v4_remove_retires_stale_children_under_a_replacement_file() {
    remove_with_stale_child(true).await;
}

#[tokio::test]
async fn v4_remove_retires_stale_children_under_an_empty_directory() {
    remove_with_stale_child(false).await;
}

#[tokio::test]
async fn v4_remove_preserves_a_stale_child_with_a_surviving_alias() {
    let (d, v3, v4) = sessions(2);
    d.fs.mkdir("/dir", Default::default()).await.unwrap();
    d.fs.write_file("/dir/child", b"kept").await.unwrap();
    d.fs.link("/dir/child", "/keep").await.unwrap();
    let child = lookup_child(&v3).await;
    assert_eq!(lookup(&v3, "keep").await, child);
    d.fs.unlink("/dir/child").await.unwrap();
    remove(&v4, 0, "dir").await;
    assert_eq!(read(&v3, &child).await.data, b"kept");
    assert_eq!(d.counts.closes.load(SeqCst), 0);
    remove(&v4, 1, "keep").await;
    assert_eq!(read(&v3, &child).await.status, NFS3ERR_STALE);
    expect_drained(&d, &v3, &v4, 1).await;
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
async fn remove_flood_shares_the_close_window_with_cancelled_destroy() {
    const FILES: usize = 79;
    for shutdown in [false, true] {
        let (d, v3, v4) = sessions(FILES);
        let gate = d
            .counts
            .hold_closes
            .get_or_init(|| tokio::sync::Semaphore::new(0));
        for i in 0..FILES {
            d.fs.write_file("/file", &[i as u8]).await.unwrap();
            let old = lookup(&v3, "file").await;
            remove(&v4, i as u32, "file").await;
            assert!(v3.handles.decode(&old).is_err());
        }
        timeout(LIMIT, async {
            while d.counts.active.load(SeqCst) < 32 {
                d.counts.entered.notified().await;
            }
        })
        .await
        .unwrap();
        if shutdown {
            // A retained descriptor also wants a slot. Starting and then
            // cancelling destroy must not grant it a second window.
            d.fs.write_file("/kept", b"live").await.unwrap();
            lookup(&v3, "kept").await;
            let mut drain = Box::pin(v3.destroy());
            std::future::poll_fn(|cx| {
                assert!(drain.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            drop(drain);
        }
        gate.add_permits(1);
        timeout(LIMIT, async {
            while d.counts.closes.load(SeqCst) < 1 {
                d.counts.changed.notified().await;
            }
            while d.counts.active.load(SeqCst) < 32 {
                d.counts.entered.notified().await;
            }
        })
        .await
        .expect("one completed slot should admit one queued close");
        assert_eq!(d.counts.closes.load(SeqCst), 1);
        assert_eq!(d.counts.active.load(SeqCst), 32);
        assert_eq!(d.counts.peak.load(SeqCst), 32);
        let expected = FILES + usize::from(shutdown);
        gate.add_permits(expected - 1);
        if shutdown {
            assert!(timeout(LIMIT, v3.destroy()).await.unwrap());
            v4.destroy().await;
        } else {
            expect_drained(&d, &v3, &v4, FILES).await;
        }
        assert_eq!(d.counts.closes.load(SeqCst), expected);
        assert_eq!(d.counts.active.load(SeqCst), 0);
        assert_eq!(d.counts.peak.load(SeqCst), 32);
    }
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

fn write_call(file: &[u8], xid: u32) -> Vec<u8> {
    let args = crate::xdr::encode_xdr(|w| {
        crate::write_write_args(
            w,
            &crate::Write3args {
                file: file.to_vec(),
                offset: 0,
                count: 1,
                stable: crate::FILE_SYNC,
                data: vec![b'!'],
            },
        );
    });
    crate::encode_call(
        xid,
        crate::NFS_PROGRAM,
        crate::NFS_V3,
        crate::NFSPROC3_WRITE,
        None,
        None,
        &args,
    )
}

#[tokio::test]
async fn v4_remove_retires_the_reader_during_a_cancelled_write_close() {
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    let file = lookup(&v3, "file").await;
    let call = write_call(&file, 97);
    d.counts.park_close.store(true, SeqCst);
    let mut writer = Box::pin(v3.handle_call(&call, crate::NfsRequestContext::default()));
    timeout(LIMIT, async {
        tokio::select! {
            _ = d.counts.entered.notified() => {},
            _ = &mut writer => panic!("WRITE returned before close"),
        }
    })
    .await
    .unwrap();
    assert_eq!(d.fs.read_file("/file").await.unwrap(), b"!riginal");
    assert_eq!(d.counts.opens.load(SeqCst), 2);
    remove(&v4, 0, "file").await;
    // The retained reader has a separate close. It must finish without
    // waiting for the write-only descriptor, which is still parked.
    timeout(LIMIT, d.counts.changed.notified()).await.unwrap();
    assert_eq!(d.counts.closes.load(SeqCst), 1);
    assert_eq!(d.counts.active.load(SeqCst), 1);
    d.fs.write_file("/file", b"replacement").await.unwrap();
    assert_eq!(read(&v3, &file).await.status, NFS3ERR_STALE);

    drop(writer);
    let mut drain = Box::pin(v3.destroy());
    std::future::poll_fn(|cx| {
        assert!(drain.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    d.counts.resume.notify_one();
    assert!(timeout(LIMIT, drain).await.unwrap());
    assert_eq!(d.counts.closes.load(SeqCst), 2);
    assert_eq!(
        d.counts.active.load(SeqCst),
        0,
        "parked attempt was restarted"
    );
    assert_eq!(d.fs.read_file("/file").await.unwrap(), b"replacement");
    v4.destroy().await;
}

#[tokio::test]
async fn failed_write_closes_and_retired_reader_share_the_rolling_retry_window() {
    const WRITES: usize = 35;
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    let file = lookup(&v3, "file").await;
    d.counts.fail_close.store(true, SeqCst);
    for i in 0..WRITES {
        let xid = 100 + i as u32;
        let reply = v3
            .handle_call(&write_call(&file, xid), crate::NfsRequestContext::default())
            .await
            .unwrap();
        let (header, mut body) = crate::decode_reply(&reply).unwrap();
        let result = crate::read_write_res(&mut body).unwrap();
        body.end("WRITE").unwrap();
        // Data and sync already succeeded. A close failure stays pending
        // for teardown and does not change the original WRITE result.
        assert_eq!(header.xid, xid);
        assert_eq!(
            (result.status, result.count, result.committed),
            (NFS3_OK, 1, crate::FILE_SYNC)
        );
    }
    remove(&v4, 0, "file").await;
    assert_eq!(d.counts.opens.load(SeqCst), WRITES + 1);
    assert!(!timeout(LIMIT, v3.destroy()).await.unwrap());
    assert_eq!(d.counts.closes.load(SeqCst), 0);
    d.counts.fail_close.store(false, SeqCst);
    assert!(timeout(LIMIT, v3.destroy()).await.unwrap());
    assert!(timeout(LIMIT, v3.destroy()).await.unwrap());
    assert_eq!(d.counts.closes.load(SeqCst), WRITES + 1);
    assert_eq!(d.counts.active.load(SeqCst), 0);
    assert!((1..=32).contains(&d.counts.peak.load(SeqCst)));
    v4.destroy().await;
}

#[tokio::test]
async fn shutdown_remove_after_cancelled_destroy_keeps_the_same_close() {
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    let _file = lookup(&v3, "file").await;
    d.counts.park_close.store(true, SeqCst);
    let mut first = Box::pin(v3.destroy());
    timeout(LIMIT, async {
        tokio::select! {
            _ = d.counts.entered.notified() => {},
            _ = &mut first => panic!("destroy did not wait for the close"),
        }
    })
    .await
    .unwrap();
    drop(first);
    remove(&v4, 0, "file").await;
    // The close task is still running. A retry must join that attempt.
    let mut retry = Box::pin(v3.destroy());
    std::future::poll_fn(|cx| {
        assert!(retry.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    d.counts.resume.notify_one();
    assert!(timeout(LIMIT, retry).await.unwrap());
    assert_eq!(d.counts.peak.load(SeqCst), 1);
    assert_eq!(d.counts.closes.load(SeqCst), 1);
    assert_eq!(d.counts.active.load(SeqCst), 0);
    v4.destroy().await;
}

#[tokio::test]
async fn shutdown_drains_a_transferred_write_without_repolling_the_caller() {
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    let file = lookup(&v3, "file").await;
    let call = write_call(&file, 99);
    d.counts.park_close.store(true, SeqCst);
    let mut writer = Box::pin(v3.handle_call(&call, crate::NfsRequestContext::default()));
    timeout(LIMIT, async {
        tokio::select! {
            _ = d.counts.entered.notified() => {},
            _ = &mut writer => panic!("WRITE did not wait for the close"),
        }
    })
    .await
    .unwrap();
    d.counts.resume.notify_one();
    timeout(LIMIT, d.counts.changed.notified()).await.unwrap();
    // No poll or cancellation of the caller. The close task already finished.
    assert!(
        timeout(LIMIT, v3.destroy())
            .await
            .expect("WRITE held the opener gate")
    );
    assert_eq!(d.counts.closes.load(SeqCst), 2);
    drop(writer);
    assert_eq!(d.counts.active.load(SeqCst), 0);
    v4.destroy().await;
}

#[tokio::test]
async fn shutdown_preserves_a_still_named_read_in_progress() {
    let (d, v3, v4) = sessions(1);
    d.fs.write_file("/file", b"original").await.unwrap();
    let file = lookup(&v3, "file").await;
    d.counts.park.store(true, SeqCst);
    let reader = tokio::spawn({
        let session = v3.clone();
        async move { read(&session, &file).await }
    });
    timeout(LIMIT, d.counts.entered.notified()).await.unwrap();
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
    assert!(timeout(LIMIT, v3.destroy()).await.unwrap());
    assert_eq!(d.counts.closes.load(SeqCst), 1);
    v4.destroy().await;
}
