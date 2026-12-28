//! One-shot faults at driver boundaries, using only an in-memory namespace.
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use async_trait::async_trait;
use mount_rs_core::{
    Capabilities, DirEntry, ErrorCode, FileHandle, FsDriver, FsError, GuardedMutation,
    GuardedMutationResult, MkdirOptions, Result, Stats,
};
use mount_rs_memfs::MemoryFs;
use mount_rs_webdav::{
    WebdavRequestHead, WebdavResponse, WebdavServer, WebdavServerError, WebdavServerOptions,
    WebdavSession, WebdavSessionHooks, WebdavSessionOptions, create_webdav_server,
};
use tokio::sync::Notify;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Open,
    Opened,
    Size,
    Create,
    Created,
    RejectedClose,
    Discard,
    Collision,
    Eof,
    Read,
    Write,
    CompletingWrite,
    CloseWriter,
    CloseReader,
    ClosedWriter,
    ClosedReader,
    ListSource,
    MissingChild,
    ListTarget,
    Mkdir,
    MkdirDone,
    Save,
    Saved,
    BeforePublish,
    Publish,
    Published,
    DispatchSave,
    DispatchPublish,
    DispatchRestore,
    GuardedCreated,
    GuardedPublish,
    GuardedDiscard,
    Cleanup,
    PersistentCleanup,
    Restore,
    ContendedRestore,
    Sync,
}

struct Probe {
    step: Step,
    fail: bool,
    fired: AtomicBool,
    entered: Notify,
    resume: Notify,
    opens: AtomicUsize,
    closes: AtomicUsize,
    barriers: AtomicUsize,
    unlinks: AtomicUsize,
    saves: AtomicUsize,
    resumed: AtomicBool,
    job_done: Notify,
}

impl Probe {
    fn claim(&self, step: Step) -> bool {
        step == self.step && !self.fired.swap(true, SeqCst)
    }

    async fn hit(&self, step: Step) -> Result<()> {
        if self.claim(step) {
            if self.fail {
                return Err(FsError::new(ErrorCode::Eio));
            }
            self.entered.notify_one();
            self.resume.notified().await;
            self.resumed.store(true, SeqCst);
        }
        Ok(())
    }
}

struct Driver {
    fs: MemoryFs,
    probe: Arc<Probe>,
    atomic: bool,
}

struct File {
    inner: Arc<dyn FileHandle>,
    probe: Arc<Probe>,
    reader: bool,
}

impl Driver {
    fn count_open(&self, inner: Arc<dyn FileHandle>, reader: bool) -> Arc<dyn FileHandle> {
        self.probe.opens.fetch_add(1, SeqCst);
        Arc::new(File {
            inner,
            probe: self.probe.clone(),
            reader,
        })
    }
}

#[async_trait]
impl FileHandle for File {
    async fn read(&self, buf: &mut [u8], offset: Option<u64>) -> Result<usize> {
        if offset == Some(2) {
            if self.probe.claim(Step::Eof)
                || matches!(self.probe.step, Step::Discard | Step::GuardedDiscard)
            {
                return Ok(0);
            }
            self.probe.hit(Step::Read).await?;
        }
        self.inner.read(buf, offset).await
    }

    async fn write(&self, buf: &[u8], offset: Option<u64>) -> Result<usize> {
        if offset == Some(2) {
            self.probe.hit(Step::Write).await?;
            self.probe.hit(Step::CompletingWrite).await?;
        }
        self.inner.write(buf, offset).await
    }

    fn write_requires_completion(&self) -> bool {
        self.probe.step == Step::CompletingWrite
    }

    async fn stat(&self) -> Result<Stats> {
        self.probe.hit(Step::Size).await?;
        self.inner.stat().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn close(&self) -> Result<()> {
        if !self.reader && self.probe.step == Step::CompletingWrite {
            assert!(self.probe.resumed.load(SeqCst), "closed during write");
        }
        self.probe
            .hit(if self.reader {
                Step::CloseReader
            } else {
                Step::CloseWriter
            })
            .await?;
        self.inner.close().await?;
        self.probe.closes.fetch_add(1, SeqCst);
        if self.reader {
            self.probe.hit(Step::RejectedClose).await?;
        }
        self.probe
            .hit(if self.reader {
                Step::ClosedReader
            } else {
                Step::ClosedWriter
            })
            .await
    }
}

#[async_trait]
impl FsDriver for Driver {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            atomic_rename: self.atomic,
            durable_writes: true,
            ..self.fs.capabilities()
        }
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        if path == "/from/new" && self.probe.claim(Step::MissingChild) {
            return Err(FsError::new(ErrorCode::Enoent));
        }
        self.fs.stat(path).await
    }

    async fn lstat(&self, path: &str) -> Result<Stats> {
        let result = self.fs.lstat(path).await;
        if path == "/to" && matches!(&result, Err(error) if error.code == ErrorCode::Enoent) {
            self.probe.hit(Step::BeforePublish).await?;
        }
        result
    }

    async fn readdir(&self, _: &str) -> Result<Vec<DirEntry>> {
        panic!("unbounded traversal")
    }

    async fn readdir_bounded(&self, path: &str, max: usize) -> Result<Vec<DirEntry>> {
        assert_eq!(max, 4096);
        match path {
            "/from" => self.probe.hit(Step::ListSource).await?,
            "/to" => self.probe.hit(Step::ListTarget).await?,
            _ => {}
        }
        self.fs.readdir_bounded(path, max).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        let reader = flags == "r";
        self.probe
            .hit(if reader { Step::Open } else { Step::Create })
            .await?;
        if !reader && self.probe.step == Step::RejectedClose {
            return Err(FsError::new(ErrorCode::Eacces));
        }
        if !reader && self.probe.claim(Step::Collision) {
            assert_eq!(flags, "wx");
            self.fs.write_file(path, b"other").await?;
        }
        let handle = self.count_open(self.fs.open(path, flags, mode).await?, reader);
        self.probe
            .hit(if reader { Step::Opened } else { Step::Created })
            .await?;
        Ok(handle)
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> Result<Option<String>> {
        self.probe.hit(Step::Mkdir).await?;
        let created = self.fs.mkdir(path, options).await?;
        self.probe.hit(Step::MkdirDone).await?;
        Ok(created)
    }

    async fn rmdir(&self, path: &str) -> Result<()> {
        self.fs.rmdir(path).await
    }

    async fn unlink(&self, path: &str) -> Result<()> {
        self.probe.unlinks.fetch_add(1, SeqCst);
        self.probe.hit(Step::Discard).await?;
        self.probe.hit(Step::Cleanup).await?;
        if self.probe.step == Step::PersistentCleanup {
            return Err(FsError::new(ErrorCode::Eio));
        }
        self.fs.unlink(path).await
    }

    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        let save = from == "/to";
        if save {
            self.probe.saves.fetch_add(1, SeqCst);
        }
        let restore = from.ends_with("/old");
        let job = if save {
            Step::DispatchSave
        } else if restore {
            Step::DispatchRestore
        } else {
            Step::DispatchPublish
        };
        if self.probe.claim(job) {
            // The provider owns the job once dispatched. Dropping the
            // receiver cannot cancel this rename or stop its side effects.
            let (reply, result) = tokio::sync::oneshot::channel();
            let (fs, probe) = (self.fs.clone(), self.probe.clone());
            let (from, to) = (from.to_owned(), to.to_owned());
            tokio::spawn(async move {
                probe.entered.notify_one();
                probe.resume.notified().await;
                let outcome = if probe.fail {
                    Err(FsError::new(ErrorCode::Eio))
                } else {
                    fs.rename(&from, &to).await
                };
                probe.resumed.store(reply.send(outcome).is_ok(), SeqCst);
                probe.job_done.notify_one();
            });
            return result.await.unwrap();
        }
        if restore {
            self.probe.hit(Step::Restore).await?;
        } else if !save && matches!(self.probe.step, Step::Restore | Step::DispatchRestore) {
            return Err(FsError::new(ErrorCode::Eio));
        } else {
            self.probe
                .hit(if save { Step::Save } else { Step::Publish })
                .await?;
        }
        self.fs.rename(from, to).await?;
        if !restore {
            self.probe
                .hit(if save { Step::Saved } else { Step::Published })
                .await?;
        }
        Ok(())
    }

    fn supports_guarded_mutations(&self) -> bool {
        matches!(
            self.probe.step,
            Step::ContendedRestore
                | Step::GuardedCreated
                | Step::GuardedPublish
                | Step::GuardedDiscard
        )
    }

    async fn guarded_mutation(&self, request: GuardedMutation) -> Result<GuardedMutationResult> {
        match &request {
            GuardedMutation::Rename {
                from_name, to_name, ..
            } if to_name == "to" => {
                if self.probe.step == Step::ContendedRestore {
                    if from_name != "old" {
                        return Err(FsError::new(ErrorCode::Eio));
                    }
                    // Another writer wins just before the restore commits.
                    self.fs.mkdir("/to", Default::default()).await?;
                } else {
                    self.probe.hit(Step::GuardedPublish).await?;
                }
            }
            GuardedMutation::Unlink { .. } | GuardedMutation::Rmdir { .. } => {
                self.probe.hit(Step::GuardedDiscard).await?;
            }
            _ => {}
        }
        let result = match self.fs.guarded_mutation(request).await? {
            GuardedMutationResult::Opened { handle, identity } => GuardedMutationResult::Opened {
                handle: self.count_open(handle, false),
                identity,
            },
            other => other,
        };
        if matches!(
            &result,
            GuardedMutationResult::Created(_) | GuardedMutationResult::Opened { .. }
        ) {
            self.probe.hit(Step::GuardedCreated).await?;
        }
        Ok(result)
    }

    async fn syncfs(&self) -> Result<()> {
        self.probe.barriers.fetch_add(1, SeqCst);
        self.probe.hit(Step::Sync).await
    }
}

fn request(method: &str) -> WebdavRequestHead {
    WebdavRequestHead {
        method: method.into(),
        target: "/from".into(),
        headers: [("destination".into(), "/to".into())].into(),
    }
}

async fn fixture(
    step: Step,
    fail: bool,
    directory: bool,
    atomic: bool,
) -> (Arc<Driver>, WebdavSession) {
    let fs = MemoryFs::empty();
    if directory {
        fs.mkdir("/from", Default::default()).await.unwrap();
        fs.mkdir("/to", Default::default()).await.unwrap();
        fs.write_file("/from/new", b"new").await.unwrap();
        fs.write_file("/to/old", b"old").await.unwrap();
    } else {
        fs.write_file("/from", b"new").await.unwrap();
        fs.write_file("/to", b"old").await.unwrap();
    }
    let probe = Arc::new(Probe {
        step,
        fail,
        fired: AtomicBool::new(false),
        entered: Notify::new(),
        resume: Notify::new(),
        opens: AtomicUsize::new(0),
        closes: AtomicUsize::new(0),
        barriers: AtomicUsize::new(0),
        unlinks: AtomicUsize::new(0),
        saves: AtomicUsize::new(0),
        resumed: AtomicBool::new(false),
        job_done: Notify::new(),
    });
    let driver = Arc::new(Driver { fs, probe, atomic });
    let session = WebdavSession::new(
        driver.clone(),
        WebdavSessionOptions {
            read_chunk_bytes: 2,
            ..Default::default()
        },
    );
    (driver, session)
}

async fn check(driver: &Driver, method: &str, directory: bool, published: bool) {
    let probe = &driver.probe;
    let moved = published && method == "MOVE";
    let expected_names = if moved { 1 } else { 2 };
    // In particular, a close interrupted after the driver consumed its
    // handle must finish the same future. Reissuing close cannot satisfy this.
    let must_resume = !probe.fail
        && matches!(
            probe.step,
            Step::Mkdir
                | Step::MkdirDone
                | Step::RejectedClose
                | Step::CloseReader
                | Step::ClosedReader
                | Step::CloseWriter
                | Step::ClosedWriter
                | Step::CompletingWrite
                | Step::Discard
                | Step::Save
                | Step::Saved
                | Step::BeforePublish
                | Step::DispatchPublish
                | Step::Publish
                | Step::Published
                | Step::Cleanup
                | Step::Restore
                | Step::Sync
        );
    let minimum_opens = match probe.step {
        Step::Open | Step::Opened if !probe.fail => 1,
        Step::Create | Step::Created if !probe.fail => 2,
        _ => 0,
    };
    let to = match (directory, published) {
        (false, _) => "/to",
        (true, false) => "/to/old",
        (true, true) => "/to/new",
    };
    // A cancelled request hands cleanup to the runtime. Wait for the
    // original names and the exact close count, never a fixed sleep.
    timeout(LIMIT, async {
        loop {
            let entries = driver.fs.readdir("/").await.unwrap();
            if entries.len() == expected_names
                && (!must_resume || probe.resumed.load(SeqCst))
                && driver.fs.stat(to).await.is_ok()
                && probe.opens.load(SeqCst) >= minimum_opens
                && probe.opens.load(SeqCst) == probe.closes.load(SeqCst)
                && (!published || probe.barriers.load(SeqCst) == 1)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("leaked stage or handle at {method} {:?}", probe.step));
    if moved {
        assert_eq!(
            driver.fs.stat("/from").await.unwrap_err().code,
            ErrorCode::Enoent
        );
    } else {
        let from = if directory { "/from/new" } else { "/from" };
        assert_eq!(driver.fs.read_file(from).await.unwrap(), b"new");
    }
    let expected = if published { b"new" } else { b"old" };
    assert_eq!(driver.fs.read_file(to).await.unwrap(), expected);
    if directory {
        assert_eq!(driver.fs.readdir("/to").await.unwrap().len(), 1);
    }
}

async fn paused(probe: &Probe, transfer: impl Future<Output = WebdavResponse>) {
    timeout(LIMIT, async {
        tokio::select! {
            response = transfer => panic!("status {} before {:?}", response.status, probe.step),
            _ = probe.entered.notified() => {}
        }
    })
    .await
    .unwrap();
}

fn tracked(driver: &Arc<Driver>, drain_timeout: Duration) -> WebdavServer {
    // Only exercise the session and drain counter. Never open a listener.
    create_webdav_server(
        driver.clone(),
        WebdavServerOptions {
            drain_timeout,
            session: WebdavSessionOptions {
                read_chunk_bytes: 2,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap()
}

async fn cancel(method: &str, directory: bool, step: Step) {
    let (driver, session) = fixture(step, false, directory, true).await;
    let probe = &driver.probe;
    {
        let transfer = session.handle_request(request(method), b"");
        tokio::pin!(transfer);
        paused(probe, &mut transfer).await;
        if !matches!(
            step,
            Step::Saved
                | Step::BeforePublish
                | Step::Publish
                | Step::Published
                | Step::Restore
                | Step::Cleanup
                | Step::Sync
        ) {
            let old = if directory { "/to/old" } else { "/to" };
            assert_eq!(driver.fs.read_file(old).await.unwrap(), b"old");
        }
    }
    probe.resume.notify_one();
    let published = matches!(
        step,
        Step::DispatchPublish | Step::Publish | Step::Published | Step::Cleanup | Step::Sync
    );
    check(&driver, method, directory, published).await;
}

#[tokio::test]
async fn cancelling_file_copy_closes_both_handles_and_only_removes_staging() {
    use Step::*;
    for step in [
        Open,
        Opened,
        Size,
        Create,
        Created,
        RejectedClose,
        Discard,
        Read,
        Write,
        CompletingWrite,
        CloseWriter,
        CloseReader,
        ClosedWriter,
        ClosedReader,
        DispatchPublish,
        Publish,
        Published,
        Sync,
    ] {
        cancel("COPY", false, step).await;
    }
}

#[tokio::test]
async fn cancelling_file_move_keeps_the_driver_outcome() {
    for step in [
        Step::DispatchPublish,
        Step::Publish,
        Step::Published,
        Step::Sync,
    ] {
        cancel("MOVE", false, step).await;
    }
}

#[tokio::test]
async fn cancelling_collection_replacement_recovers_the_right_tree() {
    use Step::*;
    for method in ["MOVE", "COPY"] {
        for step in [
            ListTarget,
            Mkdir,
            MkdirDone,
            Save,
            Saved,
            BeforePublish,
            Publish,
            Published,
            Cleanup,
            Restore,
            Sync,
        ] {
            cancel(method, true, step).await;
        }
    }
    for step in [
        ListSource,
        Opened,
        Created,
        Read,
        Write,
        CompletingWrite,
        ClosedWriter,
    ] {
        cancel("COPY", true, step).await;
    }
}

#[tokio::test]
async fn cancellation_waits_for_an_independently_dispatched_rename() {
    use Step::*;
    for method in ["COPY", "MOVE"] {
        for (step, fail) in [
            (DispatchSave, false),
            (DispatchSave, true),
            (DispatchPublish, false),
            (DispatchPublish, true),
            (DispatchRestore, false),
        ] {
            let (driver, _) = fixture(step, fail, true, true).await;
            let server = tracked(&driver, Duration::ZERO);
            let probe = &driver.probe;
            // The request is dropped with a provider job still outstanding.
            paused(probe, server.session.handle_request(request(method), b"")).await;
            for _ in 0..2 {
                assert!(
                    matches!(server.close().await, Err(WebdavServerError::Io(error))
                    if error.kind() == std::io::ErrorKind::TimedOut)
                );
            }
            assert_eq!(probe.unlinks.load(SeqCst), 0, "cleanup raced {step:?}");
            probe.resume.notify_one();
            timeout(LIMIT, probe.job_done.notified()).await.unwrap();
            assert!(probe.resumed.load(SeqCst), "{method} abandoned {step:?}");
            let published = step == DispatchPublish && !fail;
            check(&driver, method, true, published).await;
            assert_eq!(probe.barriers.load(SeqCst), usize::from(published));
            server.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn cancelled_move_still_releases_the_source_lock_and_syncs_once() {
    const LOCK: &[u8] = br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#;
    let (driver, session) = fixture(Step::Cleanup, false, true, true).await;
    let lock = session.handle_request(request("LOCK"), LOCK).await;
    let token = &lock.headers["lock-token"];
    let mut head = request("MOVE");
    head.headers.insert("if".into(), format!("({token})"));
    paused(&driver.probe, session.handle_request(head, b"")).await;
    driver.probe.resume.notify_one();
    check(&driver, "MOVE", true, true).await;
    assert_eq!(driver.probe.barriers.load(SeqCst), 1);
    assert_eq!(session.lock_count(), 0);
    let created = session.handle_request(request("MKCOL"), b"").await;
    assert_eq!(created.status, 201);
}

#[tokio::test]
async fn failed_overwrites_preserve_names_and_held_reads_then_retry() {
    use Step::*;
    for (method, directory, steps) in [
        (
            "COPY",
            false,
            &[
                Size,
                Create,
                Eof,
                Read,
                Write,
                CloseWriter,
                CloseReader,
                Publish,
            ][..],
        ),
        (
            "COPY",
            true,
            &[
                ListSource,
                MissingChild,
                Open,
                Read,
                Write,
                ListTarget,
                Save,
                Saved,
                Publish,
            ],
        ),
        ("MOVE", true, &[ListTarget, Save, Saved, Publish]),
    ] {
        for &step in steps {
            let (driver, session) = fixture(step, true, directory, true).await;
            let old = if directory { "/to/old" } else { "/to" };
            let held = driver.fs.open(old, "r", 0).await.unwrap();
            let run = || timeout(LIMIT, session.handle_request(request(method), b""));
            let status = run().await.unwrap().status;
            let expected = if method == "MOVE" && step == Publish {
                500
            } else {
                207
            };
            assert_eq!(status, expected, "{method} {step:?}");
            assert!(driver.probe.fired.load(SeqCst));
            check(&driver, method, directory, false).await;
            assert_eq!(driver.probe.barriers.load(SeqCst), 0);
            assert_eq!(run().await.unwrap().status, 204);
            check(&driver, method, directory, true).await;
            assert_eq!(driver.probe.barriers.load(SeqCst), 1);
            let mut bytes = [0; 3];
            assert_eq!(held.read(&mut bytes, Some(0)).await.unwrap(), 3);
            assert_eq!(&bytes, b"old");
            held.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn file_over_collection_rejects_linked_parents_before_saving() {
    let fs = Arc::new(MemoryFs::empty());
    assert!(fs.supports_guarded_mutations());
    fs.mkdir("/real", Default::default()).await.unwrap();
    fs.mkdir("/real/to", Default::default()).await.unwrap();
    fs.write_file("/real/to/old", b"old").await.unwrap();
    fs.write_file("/from", b"new").await.unwrap();
    fs.symlink("/real", "/alias").await.unwrap();
    let session = WebdavSession::new(fs.clone(), Default::default());
    for method in ["MOVE", "COPY"] {
        let mut head = request(method);
        head.headers
            .insert("destination".into(), "/alias/to".into());
        let response = timeout(LIMIT, session.handle_request(head, b""))
            .await
            .unwrap();
        assert_eq!(response.status, 403, "{method}");
        assert_eq!(fs.read_file("/real/to/old").await.unwrap(), b"old");
        assert_eq!(fs.read_file("/from").await.unwrap(), b"new");
        assert_eq!(fs.readdir("/real").await.unwrap().len(), 1);
        assert_eq!(fs.readlink("/alias").await.unwrap(), "/real");
    }
}

#[tokio::test]
async fn guarded_file_copy_preserves_a_linked_parent() {
    let fs = Arc::new(MemoryFs::empty());
    fs.mkdir("/real", Default::default()).await.unwrap();
    fs.symlink("real", "/alias").await.unwrap();
    fs.write_file("/real/to", b"old").await.unwrap();
    fs.write_file("/from", b"new").await.unwrap();
    let session = WebdavSession::new(fs.clone(), Default::default());
    let mut head = request("COPY");
    head.headers
        .insert("destination".into(), "/alias/to".into());
    let response = timeout(LIMIT, session.handle_request(head, b""))
        .await
        .unwrap();
    assert_eq!(response.status, 204);
    assert_eq!(fs.read_file("/real/to").await.unwrap(), b"new");
    assert_eq!(fs.readlink("/alias").await.unwrap(), "real");
    assert_eq!(fs.readdir("/real").await.unwrap().len(), 1);
}

#[tokio::test]
async fn non_atomic_move_rejection_does_not_predelete_the_destination() {
    let (driver, session) = fixture(Step::Publish, true, false, false).await;
    let response = timeout(LIMIT, session.handle_request(request("MOVE"), b""))
        .await
        .unwrap();
    assert_eq!(response.status, 500);
    check(&driver, "MOVE", false, false).await;
}

#[tokio::test]
async fn delayed_copy_uses_the_opened_source_length() {
    let (driver, session) = fixture(Step::Open, false, false, true).await;
    let transfer = session.handle_request(request("COPY"), b"");
    timeout(LIMIT, async {
        tokio::pin!(transfer);
        tokio::select! {
            _ = &mut transfer => panic!("COPY bypassed the source open"),
            _ = driver.probe.entered.notified() => {}
        }
        assert_eq!(driver.fs.read_file("/to").await.unwrap(), b"old");
        driver.fs.write_file("/from", b"newer").await.unwrap();
        driver.probe.resume.notify_one();
        assert_eq!(transfer.await.status, 204);
    })
    .await
    .unwrap();
    assert_eq!(driver.fs.read_file("/to").await.unwrap(), b"newer");
}

#[tokio::test]
async fn replaced_scratch_is_neither_published_nor_removed() {
    use Step::*;
    for directory in [false, true] {
        for (step, cancel) in [
            (Read, false),
            (Read, true),
            (GuardedCreated, false),
            (GuardedCreated, true),
            (GuardedPublish, false),
            (GuardedDiscard, false),
        ] {
            replace_scratch(step, directory, false, cancel).await;
        }
    }
    for cancel in [false, true] {
        replace_scratch(Created, false, false, cancel).await;
        replace_scratch(Read, true, true, cancel).await;
    }
}

async fn scratch(fs: &MemoryFs, backup: bool) -> String {
    let mut found = Vec::new();
    for entry in fs.readdir("/").await.unwrap() {
        let path = format!("/{}", entry.name);
        if entry.name.starts_with(".dav-")
            && fs.stat(&format!("{path}/old")).await.is_ok() == backup
        {
            found.push(path);
        }
    }
    assert_eq!(found.len(), 1);
    found.pop().unwrap()
}

async fn replace_scratch(step: Step, directory: bool, child: bool, cancel: bool) {
    let (driver, _) = fixture(step, false, directory, true).await;
    let server = tracked(&driver, LIMIT);
    let fs = &driver.fs;
    let mut transfer = Box::pin(server.session.handle_request(request("COPY"), b""));
    paused(&driver.probe, &mut transfer).await;
    let mut path = scratch(fs, false).await;
    if child {
        path.push_str("/new");
    }
    fs.rename(&path, "/detached").await.unwrap();
    if directory && !child {
        fs.mkdir(&path, Default::default()).await.unwrap();
        path.push_str("/new");
    }
    fs.write_file(&path, b"other").await.unwrap();
    if cancel {
        drop(transfer);
        driver.probe.resume.notify_one();
    } else {
        driver.probe.resume.notify_one();
        let response = timeout(LIMIT, transfer).await.unwrap();
        assert_ne!(response.status, 204, "{step:?}");
    }
    server.close().await.unwrap();
    let old = if directory { "/to/old" } else { "/to" };
    let source = if directory { "/from/new" } else { "/from" };
    assert_eq!(fs.read_file(old).await.unwrap(), b"old");
    assert_eq!(fs.read_file(source).await.unwrap(), b"new");
    assert_eq!(fs.read_file(&path).await.unwrap(), b"other", "{step:?}");
    if step == Step::Read && !child {
        assert_eq!(driver.probe.saves.load(SeqCst), 0);
    }
    assert_eq!(
        driver.probe.opens.load(SeqCst),
        driver.probe.closes.load(SeqCst)
    );
    assert_eq!(driver.probe.barriers.load(SeqCst), 0);
}

#[tokio::test]
async fn a_plain_job_that_publishes_a_replacement_keeps_the_saved_tree() {
    for cancel in [false, true] {
        let (driver, _) = fixture(Step::DispatchPublish, false, true, true).await;
        let server = tracked(&driver, LIMIT);
        let fs = &driver.fs;
        let mut transfer = Box::pin(server.session.handle_request(request("COPY"), b""));
        paused(&driver.probe, &mut transfer).await;
        let saved = scratch(fs, true).await;
        let stage = scratch(fs, false).await;
        fs.rename(&stage, "/detached").await.unwrap();
        fs.mkdir(&stage, Default::default()).await.unwrap();
        fs.write_file(&format!("{stage}/other"), b"other")
            .await
            .unwrap();
        if cancel {
            drop(transfer);
            driver.probe.resume.notify_one();
        } else {
            driver.probe.resume.notify_one();
            assert_eq!(timeout(LIMIT, transfer).await.unwrap().status, 500);
        }
        server.close().await.unwrap();
        assert_eq!(
            fs.read_file(&format!("{saved}/old/old")).await.unwrap(),
            b"old"
        );
        assert_eq!(fs.read_file("/to/other").await.unwrap(), b"other");
        assert_eq!(fs.read_file("/detached/new").await.unwrap(), b"new");
        assert_eq!(driver.probe.unlinks.load(SeqCst), 0);
        assert_eq!(driver.probe.barriers.load(SeqCst), 1);
    }
}

#[tokio::test]
async fn a_failed_exclusive_create_never_cleans_up_another_file() {
    let (driver, session) = fixture(Step::Collision, true, false, true).await;
    let response = timeout(LIMIT, session.handle_request(request("COPY"), b""))
        .await
        .unwrap();
    assert_eq!(response.status, 207);
    let entries = driver.fs.readdir("/").await.unwrap();
    assert_eq!(entries.len(), 3);
    let other = entries
        .iter()
        .find(|e| e.name.starts_with(".dav-"))
        .unwrap();
    assert_eq!(
        driver
            .fs
            .read_file(&format!("/{}", other.name))
            .await
            .unwrap(),
        b"other"
    );
    assert_eq!(driver.fs.read_file("/to").await.unwrap(), b"old");
    assert_eq!(driver.probe.closes.load(SeqCst), 1);
}

#[tokio::test]
async fn failure_after_publication_reconciles_the_committed_file_or_tree() {
    for (method, directory) in [
        ("MOVE", false),
        ("MOVE", true),
        ("COPY", false),
        ("COPY", true),
    ] {
        for step in [Step::Published, Step::Sync] {
            let (driver, session) = fixture(step, true, directory, true).await;
            let response = timeout(LIMIT, session.handle_request(request(method), b""))
                .await
                .unwrap();
            let status = if method == "COPY" && step == Step::Published {
                207
            } else {
                500
            };
            assert_eq!(response.status, status);
            assert_eq!(driver.probe.barriers.load(SeqCst), 1);
            check(&driver, method, directory, true).await;
        }
    }
}

#[tokio::test]
async fn post_commit_retry_only_retries_cleanup_and_reports_a_persistent_failure() {
    for step in [Step::Cleanup, Step::PersistentCleanup] {
        let (driver, _) = fixture(step, true, true, true).await;
        let reported = Arc::new(std::sync::OnceLock::new());
        let observed = reported.clone();
        let session = WebdavSession::new_with_hooks(
            driver.clone(),
            Default::default(),
            WebdavSessionHooks {
                on_error: Some(Arc::new(move |error, _| {
                    observed.set(error.to_string()).unwrap();
                })),
            },
        );
        let response = timeout(LIMIT, session.handle_request(request("MOVE"), b""))
            .await
            .unwrap();
        assert_eq!(driver.probe.unlinks.load(SeqCst), 2);
        assert_eq!(driver.probe.barriers.load(SeqCst), 1);
        assert_eq!(driver.fs.read_file("/to/new").await.unwrap(), b"new");
        assert_eq!(
            driver.fs.stat("/from").await.unwrap_err().code,
            ErrorCode::Enoent
        );
        if step == Step::Cleanup {
            assert_eq!(response.status, 204);
            assert_eq!(driver.fs.readdir("/").await.unwrap().len(), 1);
            assert!(reported.get().is_none());
        } else {
            assert_eq!(response.status, 500);
            assert!(reported.get().unwrap().contains("already published"));
            let name = driver
                .fs
                .readdir("/")
                .await
                .unwrap()
                .into_iter()
                .find(|entry| entry.name.starts_with(".dav-"))
                .unwrap()
                .name;
            assert_eq!(
                driver
                    .fs
                    .read_file(&format!("/{name}/old/old"))
                    .await
                    .unwrap(),
                b"old"
            );
        }
    }
}

#[tokio::test]
async fn refused_restore_retains_the_saved_directory_and_source() {
    for step in [Step::Restore, Step::ContendedRestore] {
        let (driver, session) = fixture(step, true, true, true).await;
        let response = timeout(LIMIT, session.handle_request(request("MOVE"), b""))
            .await
            .unwrap();
        assert_eq!(
            response.status,
            if step == Step::Restore { 500 } else { 404 }
        );
        let entries = driver.fs.readdir("/").await.unwrap();
        let saved = entries
            .iter()
            .find(|e| e.name.starts_with(".dav-"))
            .unwrap();
        let old = format!("/{}/old/old", saved.name);
        assert_eq!(driver.fs.read_file(&old).await.unwrap(), b"old");
        assert_eq!(driver.fs.read_file("/from/new").await.unwrap(), b"new");
        if step == Step::ContendedRestore {
            assert!(driver.fs.readdir("/to").await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn guarded_nested_copy_keeps_a_held_old_file_readable() {
    let fs = Arc::new(MemoryFs::empty());
    for path in ["/from", "/from/sub", "/to", "/to/sub"] {
        fs.mkdir(path, Default::default()).await.unwrap();
    }
    fs.write_file("/from/sub/member", b"new").await.unwrap();
    fs.write_file("/to/sub/member", b"old").await.unwrap();
    let held = fs.open("/to/sub/member", "r", 0).await.unwrap();
    let session = WebdavSession::new(fs.clone(), Default::default());
    let reply = timeout(LIMIT, session.handle_request(request("COPY"), b""))
        .await
        .unwrap();
    assert_eq!(reply.status, 204);
    assert_eq!(fs.read_file("/to/sub/member").await.unwrap(), b"new");
    assert_eq!(fs.readdir("/").await.unwrap().len(), 2);
    let mut bytes = [0; 3];
    assert_eq!(held.read(&mut bytes, Some(0)).await.unwrap(), 3);
    assert_eq!(&bytes, b"old");
    held.close().await.unwrap();
}

#[tokio::test]
async fn shallow_copy_replaces_a_file_without_reading_collection_members() {
    let (driver, session) = fixture(Step::ListSource, true, true, true).await;
    driver.fs.unlink("/to/old").await.unwrap();
    driver.fs.rmdir("/to").await.unwrap();
    driver.fs.write_file("/to", b"old").await.unwrap();
    let mut head = request("COPY");
    head.headers.insert("depth".into(), "0".into());
    let response = timeout(LIMIT, session.handle_request(head, b""))
        .await
        .unwrap();
    assert_eq!(response.status, 204);
    assert!(!driver.probe.fired.load(SeqCst));
    assert!(driver.fs.readdir("/to").await.unwrap().is_empty());
    assert_eq!(driver.fs.readdir("/").await.unwrap().len(), 2);
    assert_eq!(driver.fs.read_file("/from/new").await.unwrap(), b"new");
}
