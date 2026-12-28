//! One-shot faults at driver boundaries, using only an in-memory namespace.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use async_trait::async_trait;
use mount_rs_core::{
    Capabilities, DirEntry, ErrorCode, FileHandle, FsDriver, FsError, GuardedMutation,
    GuardedMutationResult, MkdirOptions, Result, Stats,
};
use mount_rs_memfs::MemoryFs;
use mount_rs_webdav::{WebdavRequestHead, WebdavSession, WebdavSessionOptions};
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
    Publish,
    Published,
    Cleanup,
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
    resumed: AtomicBool,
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

#[async_trait]
impl FileHandle for File {
    async fn read(&self, buf: &mut [u8], offset: Option<u64>) -> Result<usize> {
        if offset == Some(2) {
            if self.probe.claim(Step::Eof) || self.probe.step == Step::Discard {
                return Ok(0);
            }
            self.probe.hit(Step::Read).await?;
        }
        self.inner.read(buf, offset).await
    }

    async fn write(&self, buf: &[u8], offset: Option<u64>) -> Result<usize> {
        if offset == Some(2) {
            self.probe.hit(Step::Write).await?;
        }
        self.inner.write(buf, offset).await
    }

    async fn stat(&self) -> Result<Stats> {
        self.probe.hit(Step::Size).await?;
        self.inner.stat().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn close(&self) -> Result<()> {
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
        self.fs.lstat(path).await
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
        let inner = self.fs.open(path, flags, mode).await?;
        self.probe.opens.fetch_add(1, SeqCst);
        self.probe
            .hit(if reader { Step::Opened } else { Step::Created })
            .await?;
        Ok(Arc::new(File {
            inner,
            probe: self.probe.clone(),
            reader,
        }))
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
        self.probe.hit(Step::Discard).await?;
        self.probe.hit(Step::Cleanup).await?;
        self.fs.unlink(path).await
    }

    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        let save = from == "/to";
        let restore = from.ends_with("/old");
        if restore {
            self.probe.hit(Step::Restore).await?;
        } else if !save && matches!(self.probe.step, Step::Restore | Step::ContendedRestore) {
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
        self.probe.step == Step::ContendedRestore
    }

    async fn guarded_mutation(&self, request: GuardedMutation) -> Result<GuardedMutationResult> {
        // Another writer wins after the session checked for absence.
        self.fs.mkdir("/to", Default::default()).await?;
        self.fs.guarded_mutation(request).await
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
        resumed: AtomicBool::new(false),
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
                | Step::Discard
                | Step::Cleanup
                | Step::Restore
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

async fn cancel(method: &str, directory: bool, step: Step) {
    let (driver, session) = fixture(step, false, directory, true).await;
    let probe = &driver.probe;
    {
        let transfer = session.handle_request(request(method), b"");
        tokio::pin!(transfer);
        timeout(LIMIT, async {
            tokio::select! {
                response = &mut transfer => panic!("{method} completed with {} before {step:?}", response.status),
                _ = probe.entered.notified() => {}
            }
            if !matches!(step, Step::Saved | Step::Publish | Step::Published | Step::Restore | Step::Cleanup | Step::Sync) {
                let old = if directory { "/to/old" } else { "/to" };
                assert_eq!(driver.fs.read_file(old).await.unwrap(), b"old");
            }
        }).await.unwrap();
    }
    probe.resume.notify_one();
    let published = matches!(step, Step::Published | Step::Cleanup | Step::Sync);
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
        CloseWriter,
        CloseReader,
        ClosedWriter,
        ClosedReader,
        Publish,
        Published,
        Sync,
    ] {
        cancel("COPY", false, step).await;
    }
}

#[tokio::test]
async fn cancelling_file_move_keeps_the_driver_outcome() {
    for step in [Step::Publish, Step::Published, Step::Sync] {
        cancel("MOVE", false, step).await;
    }
}

#[tokio::test]
async fn cancelling_collection_replacement_recovers_the_right_tree() {
    use Step::*;
    for method in ["MOVE", "COPY"] {
        for step in [
            ListTarget, Mkdir, MkdirDone, Save, Saved, Publish, Published, Cleanup, Restore, Sync,
        ] {
            cancel(method, true, step).await;
        }
    }
    for step in [ListSource, Opened, Created, Read, Write, ClosedWriter] {
        cancel("COPY", true, step).await;
    }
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
                Publish,
            ],
        ),
        ("MOVE", true, &[ListTarget, Save, Publish]),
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
async fn failure_after_publication_does_not_restore_over_the_new_tree() {
    for method in ["MOVE", "COPY"] {
        for step in [Step::Published, Step::Sync] {
            let (driver, session) = fixture(step, true, true, true).await;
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
            check(&driver, method, true, true).await;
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
