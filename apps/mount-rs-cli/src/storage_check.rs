//! Whether the storage under a `serve-http` drive is still there.
//!
//! A split-store drive knows when it has lost its storage: its lease worker
//! talks to it all the time. A `host` drive and a `sqlite` drive talk to
//! theirs only when a request does, so an idle one whose directory or
//! database file has gone would stay ready. A small set of workers checks them
//! every [`INTERVAL`], off the request path, and `/readyz` reads what it
//! last found. A look still out after [`TIMEOUT`] (a mount that has stopped
//! answering) counts as a failure for as long as it stays out.
//!
//! The workers run outside the runtime blocking pool.
//! The runtime waits for that pool when the process ends, and a look that
//! never returns must not keep the process from exiting.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mount_rs_core::{ErrorCode, FsError};
use mount_rs_http::HealthCheck;

/// How often the storage is looked at.
pub(crate) const INTERVAL: Duration = Duration::from_secs(2);
/// How long one look may take before the storage counts as unreachable.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(5);

/// What is looked at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Storage {
    /// The root of a `host` drive: it must be a directory that can be opened.
    Directory(PathBuf),
    /// The database of a `sqlite` drive must be a readable regular file.
    File(PathBuf),
}

impl Storage {
    fn look(&self) -> std::io::Result<()> {
        match self {
            Self::Directory(path) => std::fs::read_dir(path).map(drop),
            Self::File(path) => {
                if !std::fs::metadata(path)?.is_file() {
                    return Err(std::io::Error::other("not a regular file"));
                }
                // Closing even an unrelated descriptor for this file on
                // Unix can release the process's SQLite record locks.
                #[cfg(unix)]
                {
                    use rustix::fs::{Access, AtFlags, CWD, accessat};
                    accessat(CWD, path, Access::READ_OK, AtFlags::EACCESS)?;
                    Ok(())
                }
                #[cfg(not(unix))]
                std::fs::File::open(path).map(drop)
            }
        }
    }
}

const MAX_WORKERS: usize = 8;

struct Found {
    origin: Instant,
    unreachable: AtomicBool,
    // Scheduled time of the next check, measured from origin. An overdue
    // check counts even when every worker is blocked on other mounts.
    due_ms: AtomicU64,
    timeout: Duration,
}

impl Found {
    fn health(&self) -> Result<(), FsError> {
        let due = self.origin + Duration::from_millis(self.due_ms.load(Ordering::Acquire));
        if due.elapsed() > self.timeout {
            return Err(
                FsError::new(ErrorCode::Eio).with_message("the drive's storage did not answer")
            );
        }
        if self.unreachable.load(Ordering::Acquire) {
            return Err(
                FsError::new(ErrorCode::Eio).with_message("the drive's storage is unreachable")
            );
        }
        Ok(())
    }
}

struct Probe {
    storage: Storage,
    found: Arc<Found>,
    checking: AtomicBool,
    report: Box<dyn Fn(bool, Option<String>, Duration) + Send + Sync>,
}

impl Probe {
    fn check(&self, now: u64, next: u64, look: impl FnOnce(&Storage) -> std::io::Result<()>) {
        // Workers scan the same drives. Never wait behind another worker's
        // syscall, and never send a second check while one is still out.
        if self.found.due_ms.load(Ordering::Acquire) > now
            || self.checking.swap(true, Ordering::AcqRel)
        {
            return;
        }
        if self.found.due_ms.load(Ordering::Acquire) <= now {
            let began = Instant::now();
            let looked = look(&self.storage);
            let took = began.elapsed();
            let unreachable = looked.is_err();
            let changed = self.found.unreachable.swap(unreachable, Ordering::AcqRel) != unreachable;
            // A late syscall has just supplied a fresh answer. Let the
            // next scan pick it up without reporting the old timeout.
            let finished = self.found.origin.elapsed().as_millis() as u64;
            self.found
                .due_ms
                .store(next.max(finished), Ordering::Release);
            if changed || took > self.found.timeout {
                (self.report)(
                    !unreachable,
                    looked.err().map(|error| error.kind().to_string()),
                    took,
                );
            }
        }
        self.checking.store(false, Ordering::Release);
    }
}

/// Collect checks during startup. All probes share one clock and the
/// workers wake once per interval, independent of the number of drives.
pub(crate) struct StorageChecks {
    origin: Instant,
    probes: Vec<Probe>,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::Thread>,
}

impl StorageChecks {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
            probes: Vec::new(),
            stop: Arc::default(),
            threads: Vec::new(),
        }
    }

    pub fn add(&mut self, drive: &str, storage: Storage) -> HealthCheck {
        let drive = drive.to_owned();
        self.add_with(storage, TIMEOUT, move |reachable, error, took| {
            let record = serde_json::json!({
                "event": "http_drive_storage",
                "drive": drive,
                "reachable": reachable,
                "error": error,
                "check_ms": took.as_millis() as u64,
            });
            let _ = writeln!(std::io::stderr().lock(), "{record}");
        })
    }

    fn add_with(
        &mut self,
        storage: Storage,
        timeout: Duration,
        report: impl Fn(bool, Option<String>, Duration) + Send + Sync + 'static,
    ) -> HealthCheck {
        let found = Arc::new(Found {
            origin: self.origin,
            unreachable: AtomicBool::new(false),
            due_ms: AtomicU64::new(0),
            timeout,
        });
        self.probes.push(Probe {
            storage,
            found: found.clone(),
            checking: AtomicBool::new(false),
            report: Box::new(report),
        });
        Arc::new(move || found.health())
    }

    pub fn start(&mut self) -> std::io::Result<()> {
        self.start_with(INTERVAL)
    }

    fn start_with(&mut self, interval: Duration) -> std::io::Result<()> {
        let probes = Arc::new(std::mem::take(&mut self.probes));
        let origin = self.origin;
        let start = origin.elapsed().as_millis() as u64;
        let step = (interval.as_millis() as u64).max(1);
        for probe in probes.iter() {
            probe.found.due_ms.store(start, Ordering::Release);
        }
        for _ in 0..probes.len().min(MAX_WORKERS) {
            let probes = probes.clone();
            let stop = self.stop.clone();
            let worker = std::thread::Builder::new()
                .name("http-storage-check".to_owned())
                .spawn(move || {
                    while !stop.load(Ordering::Acquire) {
                        let now = origin.elapsed().as_millis() as u64;
                        let next = now + step - (now - start) % step;
                        for probe in probes.iter() {
                            if stop.load(Ordering::Acquire) {
                                return;
                            }
                            probe.check(now, next, Storage::look);
                        }
                        let wake = origin + Duration::from_millis(next);
                        std::thread::park_timeout(wake.saturating_duration_since(Instant::now()));
                    }
                })?;
            self.threads.push(worker.thread().clone());
        }
        Ok(())
    }
}

impl Drop for StorageChecks {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for worker in &self.threads {
            worker.unpark();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    const QUICK: Duration = Duration::from_millis(10);
    const PATIENCE: Duration = Duration::from_secs(10);

    type Changes = mpsc::Receiver<(bool, Duration)>;

    fn watch(storage: Storage, timeout: Duration) -> (StorageChecks, HealthCheck, Changes) {
        let (changes, seen) = mpsc::channel();
        let mut check = StorageChecks::new();
        let health = check.add_with(storage, timeout, move |reachable, _, took| {
            let _ = changes.send((reachable, took));
        });
        check.start_with(QUICK).expect("thread");
        (check, health, seen)
    }

    fn quiet(seen: &Changes) {
        assert!(seen.recv_timeout(QUICK * 10).is_err(), "nothing changed");
    }

    #[test]
    fn a_directory_that_goes_away_is_unreachable_until_it_is_back() {
        let parent = tempfile::tempdir().expect("tempdir");
        let root = parent.path().join("root");
        std::fs::create_dir(&root).expect("root");
        let (_check, health, seen) = watch(Storage::Directory(root.clone()), TIMEOUT);
        assert!(health().is_ok(), "a drive that has just opened is ready");
        quiet(&seen);
        assert!(health().is_ok());

        std::fs::remove_dir(&root).expect("remove");
        assert!(!seen.recv_timeout(PATIENCE).expect("a change").0);
        assert_eq!(health().expect_err("gone").code, ErrorCode::Eio);

        // A file where the directory was is not the directory.
        std::fs::write(&root, b"").expect("file");
        quiet(&seen);
        assert!(health().is_err());
        std::fs::remove_file(&root).expect("remove");

        std::fs::create_dir(&root).expect("root");
        assert!(seen.recv_timeout(PATIENCE).expect("a change").0);
        assert!(health().is_ok());
        quiet(&seen);
    }

    #[test]
    fn a_database_file_that_goes_away_is_unreachable_until_it_is_back() {
        let directory = tempfile::tempdir().expect("tempdir");
        let database = directory.path().join("drive.db");
        std::fs::write(&database, b"x").expect("database");
        let (_check, health, seen) = watch(Storage::File(database.clone()), TIMEOUT);
        quiet(&seen);
        assert!(health().is_ok());

        std::fs::remove_file(&database).expect("remove");
        assert!(!seen.recv_timeout(PATIENCE).expect("a change").0);
        assert!(health().is_err());

        // A directory of that name is not a database.
        std::fs::create_dir(&database).expect("directory");
        quiet(&seen);
        assert!(health().is_err());
        std::fs::remove_dir(&database).expect("remove");

        std::fs::write(&database, b"x").expect("database");
        assert!(seen.recv_timeout(PATIENCE).expect("a change").0);
        assert!(health().is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn snapshot_probe_preserves_the_process_writer_lock() {
        // SQLite in this process remembers its own locks. Only a separate
        // process will notice if an unrelated close has released one.
        const CHILD: &str = "MOUNT_RS_TEST_SNAPSHOT_LOCK_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let db = rusqlite::Connection::open(path).unwrap();
            db.busy_timeout(Duration::ZERO).unwrap();
            let error = db.execute_batch("BEGIN IMMEDIATE").unwrap_err();
            assert_eq!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
            println!("writer still locked");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("snapshot.db");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE data(id); BEGIN IMMEDIATE")
            .unwrap();
        Storage::File(path.clone()).look().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage_check::tests::snapshot_probe_preserves_the_process_writer_lock",
                "--nocapture",
            ])
            .env(CHILD, path)
            .output()
            .unwrap();
        db.execute_batch("ROLLBACK").unwrap();
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("writer still locked"),
            "competing process: {output:?}"
        );
    }

    #[test]
    fn a_look_that_does_not_return_is_a_failure_while_it_is_out() {
        let (changes, seen) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        let (entered, started) = mpsc::channel();
        let mut checks = StorageChecks::new();
        let timeout = QUICK * 10;
        let health = checks.add_with(Storage::File("test".into()), timeout, move |up, _, took| {
            changes.send((up, took)).unwrap();
        });
        let probe = checks.probes.pop().unwrap();
        let check = std::thread::spawn(move || {
            probe.check(0, 0, |_| {
                entered.send(()).unwrap();
                stalled.recv_timeout(PATIENCE).unwrap();
                Err(std::io::Error::other("unreachable"))
            });
        });
        started.recv_timeout(PATIENCE).unwrap();
        // Not yet: the look has not been out for long enough.
        assert!(health().is_ok());
        std::thread::sleep(timeout * 3);
        let stalled = health().expect_err("stalled");
        assert!(stalled.to_string().contains("did not answer"), "{stalled}");
        assert!(seen.try_recv().is_err(), "the look has not returned");

        release.send(()).unwrap();
        check.join().unwrap();
        let (reachable, took) = seen.recv_timeout(PATIENCE).expect("the look returned");
        assert!(!reachable);
        assert!(took > timeout, "{took:?}");
        let refused = health().expect_err("not a file");
        assert!(refused.to_string().contains("unreachable"), "{refused}");
    }

    #[test]
    fn a_busy_worker_does_not_hide_a_change_on_another_of_a_thousand_drives() {
        let root = tempfile::tempdir().unwrap();
        let mut checks = StorageChecks::new();
        let (started, blocked) = mpsc::channel();
        let gate = Arc::new(std::sync::Barrier::new(2));
        let release = gate.clone();
        let _blocked_health = checks.add_with(
            Storage::File(root.path().join("missing")),
            TIMEOUT,
            move |_, _, _| {
                started.send(()).unwrap();
                release.wait();
            },
        );
        let mut healthy = Vec::new();
        for _ in 1..999 {
            healthy.push(checks.add_with(
                Storage::Directory(root.path().to_owned()),
                TIMEOUT,
                |_, _, _| {},
            ));
        }
        let last = root.path().join("last");
        let (changed, seen) = mpsc::channel();
        let health = checks.add_with(Storage::File(last.clone()), TIMEOUT, move |up, _, _| {
            let _ = changed.send(up);
        });
        checks.start_with(QUICK).unwrap();
        assert_eq!(checks.threads.len(), MAX_WORKERS);
        blocked.recv_timeout(PATIENCE).unwrap();
        assert!(!seen.recv_timeout(PATIENCE).unwrap());
        assert!(health().is_err());
        std::fs::write(last, b"ok").unwrap();
        assert!(seen.recv_timeout(PATIENCE).unwrap());
        assert!(health().is_ok());
        assert!(healthy.iter().all(|probe| probe().is_ok()));
        gate.wait();
    }

    #[test]
    fn an_overdue_check_fails_closed_until_a_worker_visits_it() {
        let root = tempfile::tempdir().unwrap();
        let mut checks = StorageChecks::new();
        let (entered, blocked) = mpsc::channel();
        let gate = Arc::new(std::sync::Barrier::new(MAX_WORKERS + 1));
        for _ in 0..MAX_WORKERS {
            let entered = entered.clone();
            let release = gate.clone();
            let _ = checks.add_with(
                Storage::File(root.path().join("missing")),
                TIMEOUT,
                move |_, _, _| {
                    entered.send(()).unwrap();
                    release.wait();
                },
            );
        }
        let health = checks.add_with(
            Storage::Directory(root.path().to_owned()),
            QUICK * 10,
            |_, _, _| {},
        );
        checks.start_with(QUICK).unwrap();
        for _ in 0..MAX_WORKERS {
            blocked.recv_timeout(PATIENCE).unwrap();
        }
        std::thread::sleep(QUICK * 12);
        let overdue = health();
        gate.wait();
        assert!(overdue.unwrap_err().to_string().contains("did not answer"));
        let deadline = Instant::now() + PATIENCE;
        while health().is_err() {
            assert!(
                Instant::now() < deadline,
                "the queued probe did not recover"
            );
            std::thread::sleep(QUICK);
        }
    }

    #[test]
    fn dropping_the_check_stops_its_thread() {
        let directory = tempfile::tempdir().expect("tempdir");
        let (changes, seen) = mpsc::channel::<()>();
        let mut check = StorageChecks::new();
        let _health = check.add_with(
            Storage::Directory(directory.path().to_owned()),
            TIMEOUT,
            move |_, _, _| {
                // Held by the thread: the channel closes when it ends.
                let _ = &changes;
            },
        );
        check.start_with(Duration::from_secs(3600)).expect("thread");
        std::thread::sleep(QUICK * 5);
        drop(check);
        assert_eq!(
            seen.recv_timeout(PATIENCE),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "the thread ended although it was an hour from its next look"
        );
    }
}
