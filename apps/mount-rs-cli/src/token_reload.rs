//! Rotates the bearer tokens of `serve-http` drives while the server runs.
//!
//! A drive whose token is a file (`"token": {"file": ...}`) accepts the
//! tokens that file lists: one per line, at most two, so that a new token
//! can be accepted beside the old one while clients move to it. The file is
//! read again on SIGHUP and, unless polling is turned off, on a timer. A
//! file that cannot be read or does not list valid tokens is reported once
//! and the tokens in force stay as they were.
//!
//! The set a file is loaded into is the one every check of the drive's
//! token reads: the file routes, the session routes of `remote_sessions`,
//! and the owner of the drive in a forwarding cluster, which is where a
//! forwarded request is authorized. A reload therefore reaches all of them
//! at once. On a server with `remote_sessions` every token of the file
//! must also be one the session routes accept, or the file is refused
//! whole.
//!
//! Nothing here writes token text anywhere: not to a log line and not into
//! an error.

use std::collections::{BTreeSet, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use mount_rs_core::park_cell::ParkCell;
use mount_rs_http::{DriveConfig, DriveTokens, MAX_DRIVE_TOKENS};
use tokio_util::sync::CancellationToken;

use crate::runtime::CliError;

/// Largest token file read. Two tokens are far smaller.
const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;

/// Read a token file, refusing one too large to be one.
fn read_file(path: &Path) -> Result<Vec<u8>, String> {
    read_file_at(path, path)
}

fn read_file_at(path: &Path, configured: &Path) -> Result<Vec<u8>, String> {
    let fail =
        |error: &dyn std::fmt::Display| format!("cannot read {}: {error}", configured.display());
    let file = std::fs::File::open(path).map_err(|error| fail(&error))?;
    let mut bytes = Vec::new();
    file.take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| fail(&error))?;
    if bytes.len() as u64 > MAX_TOKEN_FILE_BYTES {
        return Err(fail(&format_args!(
            "larger than {MAX_TOKEN_FILE_BYTES} bytes"
        )));
    }
    Ok(bytes)
}

/// A token rotation can introduce an alias after the startup checks.
/// Reject it before opening the token. Even closing a read-only handle
/// to the database or -shm can release a live SQLite writer's Unix locks.
fn read_replacement(path: &Path, reserved: &BTreeSet<PathBuf>) -> Result<Vec<u8>, String> {
    if reserved.is_empty() {
        return read_file(path);
    }
    let fail = |error| format!("cannot check token file {}: {error}", path.display());
    let conflict = || {
        "a token file cannot point into a local journal or a protected host root, or use a database or sidecar protected by require_distinct_sqlite_files"
            .to_owned()
    };
    let resolved = std::fs::canonicalize(path).map_err(fail)?;
    if resolved.ancestors().any(|part| reserved.contains(part)) {
        return Err(conflict());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let file = std::fs::metadata(&resolved).map_err(fail)?;
        // Avoid probing every database on an ordinary rotation. Check
        // identities as well if this file has multiple hard links.
        if file.nlink() > 1 {
            for name in reserved {
                match std::fs::metadata(name) {
                    Ok(other) if (other.dev(), other.ino()) == (file.dev(), file.ino()) => {
                        return Err(conflict());
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(fail(error)),
                }
            }
        }
    }
    // Use the path we checked. Diagnostics retain the configured name
    // even when a secret manager changes its symlink target.
    read_file_at(&resolved, path)
}

/// The tokens a file lists: one per line, blank lines and the white space
/// around a token ignored. The file is taken whole or not at all, and a
/// refusal says which line is wrong without quoting it.
///
/// `sessions` is whether the drive also serves the session routes, whose
/// tokens have a stricter form.
fn parse_tokens(bytes: &[u8], sessions: bool) -> Result<Vec<String>, String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "is not UTF-8 text".to_owned())?;
    let mut tokens: Vec<String> = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let token = line.trim();
        if token.is_empty() {
            continue;
        }
        DriveConfig::validate_bearer_token(token)
            .map_err(|error| format!("line {} is not a token: {error}", index + 1))?;
        if sessions && !mount_rs_cluster::SessionCredentials::valid_token(token) {
            return Err(format!(
                "line {} is not a token remote_sessions accepts: 32 to 256 characters from A-Z a-z 0-9 - . _ ~ + / =",
                index + 1
            ));
        }
        if tokens.iter().any(|seen| seen == token) {
            continue;
        }
        if tokens.len() == MAX_DRIVE_TOKENS {
            return Err(format!(
                "lists more than {MAX_DRIVE_TOKENS} tokens; keep the current one and the one before"
            ));
        }
        tokens.push(token.to_owned());
    }
    if tokens.is_empty() {
        return Err("lists no token".to_owned());
    }
    Ok(tokens)
}

/// Optional index of the tokens accepted by this HTTP server. Only startup
/// and token changes use it. Requests keep reading the drive's own set.
#[derive(Default)]
pub(crate) struct TokenIndex {
    active: ParkCell<HashSet<Arc<str>>>,
}

/// One drive's entries in the shared index. Environment tokens stay
/// registered for the server's lifetime, even after startup drops this
/// handle. Only a successful file rotation removes an entry.
#[derive(Default)]
pub(crate) struct TokenAssignment {
    index: Option<Arc<TokenIndex>>,
    current: Vec<Arc<str>>,
}

impl TokenAssignment {
    pub(crate) fn new(index: Option<Arc<TokenIndex>>) -> Self {
        Self {
            index,
            current: Vec::new(),
        }
    }

    pub(crate) fn install(&mut self, tokens: Vec<String>) -> Result<DriveTokens, String> {
        self.publish(tokens, DriveTokens::new)
    }

    fn publish<T>(
        &mut self,
        tokens: Vec<String>,
        apply: impl FnOnce(Vec<String>) -> Result<T, mount_rs_http::RegistryError>,
    ) -> Result<T, String> {
        let Some(index) = &self.index else {
            return apply(tokens).map_err(|error| error.to_string());
        };
        let next: Vec<Arc<str>> = tokens.iter().map(|s| Arc::from(s.as_str())).collect();
        // Two files can change to the same new value concurrently. Keep
        // the check and the swap together, including release of old values.
        // No file read, parse, logging or request waits inside this section.
        let mut active = index.active.lock().map_err(|_| "token index unavailable")?;
        if next
            .iter()
            .any(|key| active.contains(key) && !self.current.contains(key))
        {
            return Err("token already in use by another drive".into());
        }
        let result = apply(tokens).map_err(|error| error.to_string())?;
        for key in &self.current {
            active.remove(key);
        }
        active.extend(next.iter().cloned());
        self.current = next;
        Ok(result)
    }
}

/// A token file as read when the server starts.
pub(crate) struct LoadedTokens {
    path: PathBuf,
    bytes: Vec<u8>,
    tokens: DriveTokens,
    sessions: bool,
    assignment: TokenAssignment,
}

impl LoadedTokens {
    /// Read `path`. Unlike a reload, a file that is not valid is an error:
    /// there are no earlier tokens to keep. `sessions` is whether the
    /// server has `remote_sessions`, now and at every reload.
    pub(crate) fn load(
        path: &Path,
        sessions: bool,
        mut assignment: TokenAssignment,
    ) -> Result<Self, String> {
        let bytes = read_file(path)?;
        let tokens = parse_tokens(&bytes, sessions)
            .and_then(|tokens| assignment.install(tokens))
            .map_err(|error| format!("token file {} {error}", path.display()))?;
        Ok(Self {
            path: path.to_owned(),
            bytes,
            tokens,
            sessions,
            assignment,
        })
    }

    /// The tokens, to give to the drive.
    pub(crate) fn tokens(&self) -> DriveTokens {
        self.tokens.clone()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// The file is as it was when last looked at; nothing was done.
    Unseen,
    /// The file was read and lists the tokens already in force.
    Same,
    Reloaded,
    /// The file was refused; the tokens in force are unchanged.
    Refused(String),
}

/// Remembers one drive's file as last looked at, so that a poll does
/// nothing for a file that has not changed and reports a bad file once,
/// not every poll.
struct Watch {
    drive: String,
    path: PathBuf,
    seen: Result<Vec<u8>, String>,
    tokens: DriveTokens,
    sessions: bool,
    assignment: TokenAssignment,
}

impl Watch {
    fn new(drive: &str, loaded: LoadedTokens) -> Self {
        Self {
            drive: drive.to_owned(),
            path: loaded.path,
            seen: Ok(loaded.bytes),
            tokens: loaded.tokens,
            sessions: loaded.sessions,
            assignment: loaded.assignment,
        }
    }

    /// Apply one read. `forced` (SIGHUP) evaluates it even if it has not
    /// changed, so the operator always gets an answer.
    fn apply(&mut self, read: Result<Vec<u8>, String>, forced: bool) -> Outcome {
        // Comparing the bytes, not the modification time, also catches a
        // file replaced within the timestamp's resolution.
        if !forced && read == self.seen {
            return Outcome::Unseen;
        }
        self.seen = read;
        let bytes = match &self.seen {
            Ok(bytes) => bytes,
            Err(error) => return Outcome::Refused(error.clone()),
        };
        let replaced = parse_tokens(bytes, self.sessions).and_then(|tokens| {
            self.assignment
                .publish(tokens, |next| self.tokens.replace(next))
        });
        match replaced {
            Ok(true) => Outcome::Reloaded,
            Ok(false) => Outcome::Same,
            Err(error) => Outcome::Refused(format!("token file {} {error}", self.path.display())),
        }
    }

    /// One `http_token_reload` line on stderr. It names the drive, the
    /// outcome and how many tokens are accepted, never a token.
    fn report(&self, outcome: &Outcome) {
        let (outcome, error) = match outcome {
            Outcome::Unseen => return,
            Outcome::Same => ("unchanged", None),
            Outcome::Reloaded => ("reloaded", None),
            Outcome::Refused(reason) => ("refused", Some(reason.as_str())),
        };
        let record = serde_json::json!({
            "event": "http_token_reload",
            "drive": self.drive,
            "outcome": outcome,
            "tokens": self.tokens.len(),
            "error": error,
        });
        let _ = writeln!(std::io::stderr().lock(), "{record}");
    }
}

const MAX_READERS: usize = 8;
const POLL: u8 = 1;
const FORCE: u8 = 2;

/// A slow file takes at most one reader. Never wait for that reader or
/// apply a second read of the same file ahead of it. A new notification
/// during a read leaves a pending check and a wakeup for the next pass.
struct TokenCheck {
    pending: AtomicU8,
    watch: ParkCell<Watch>,
}

impl TokenCheck {
    fn try_reload(&self, stop: &CancellationToken, reserved: &BTreeSet<PathBuf>) {
        if self.pending.load(Ordering::Acquire) == 0 {
            return;
        }
        let Some(Ok(mut watch)) = self.watch.try_lock() else {
            return;
        };
        let request = self.pending.swap(0, Ordering::AcqRel);
        if request != 0 {
            let bytes = read_replacement(&watch.path, reserved);
            if !stop.is_cancelled() {
                let outcome = watch.apply(bytes, request == FORCE);
                watch.report(&outcome);
            }
        }
    }
}

/// The background task that reloads token files. Dropping it stops it.
pub(crate) struct TokenReloader {
    stop: CancellationToken,
}

impl TokenReloader {
    /// Watch the token file of each drive in `drives`. `poll` is how often
    /// to look for a change; `None` reloads on SIGHUP only.
    ///
    /// From here on SIGHUP reloads the files instead of ending the process,
    /// which is why a server with no token file does not start this.
    pub(crate) fn start(
        drives: Vec<(String, LoadedTokens)>,
        poll: Option<Duration>,
        reserved: BTreeSet<PathBuf>,
    ) -> Result<Self, CliError> {
        #[cfg(unix)]
        let mut hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            .map_err(|error| CliError::runtime(format!("cannot listen for SIGHUP: {error}")))?;
        let checks: Arc<[TokenCheck]> = drives
            .into_iter()
            .map(|(drive, loaded)| TokenCheck {
                pending: AtomicU8::new(0),
                watch: ParkCell::new(Watch::new(&drive, loaded)),
            })
            .collect();
        let stop = CancellationToken::new();
        // As for storage probes, do not let a filesystem call that never
        // returns hold up Tokio runtime shutdown. Dropping all senders
        // releases idle readers, including on partial startup failure.
        let reserved = Arc::new(reserved);
        let mut readers = Vec::new();
        for _ in 0..checks.len().min(MAX_READERS) {
            let (wake, requests) = mpsc::sync_channel(1);
            let checks = checks.clone();
            let reserved = reserved.clone();
            let stopped = stop.clone();
            std::thread::Builder::new()
                .name("http-token-read".into())
                .spawn(move || {
                    while requests.recv().is_ok() {
                        for check in checks.iter() {
                            if stopped.is_cancelled() {
                                return;
                            }
                            check.try_reload(&stopped, &reserved);
                        }
                    }
                })
                .map_err(|e| CliError::runtime(format!("cannot start token reader: {e}")))?;
            readers.push(wake);
        }
        let stopped = stop.clone();
        tokio::spawn(async move {
            loop {
                let tick = async {
                    match poll {
                        Some(interval) => tokio::time::sleep(interval).await,
                        None => std::future::pending().await,
                    }
                };
                #[cfg(unix)]
                let signalled = hangup.recv();
                #[cfg(not(unix))]
                let signalled = std::future::pending::<Option<()>>();
                let forced = tokio::select! {
                    _ = stopped.cancelled() => return,
                    Some(()) = signalled => true,
                    _ = tick => false,
                };
                // A later timer tick cannot mask a pending SIGHUP. One
                // queued wakeup per reader is enough for the whole set.
                for check in checks.iter() {
                    check
                        .pending
                        .fetch_max(if forced { FORCE } else { POLL }, Ordering::Release);
                }
                for reader in &readers {
                    let _ = reader.try_send(());
                }
            }
        });
        Ok(Self { stop })
    }
}

impl Drop for TokenReloader {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(text: &str) -> Result<Vec<String>, String> {
        parse_tokens(text.as_bytes(), false)
    }

    #[cfg(unix)]
    #[test]
    fn a_refused_token_rotation_preserves_the_sqlite_writer_lock() {
        const CHILD: &str = "MOUNT_RS_TEST_ROTATION_LOCK_PATH";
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
        for wal in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            let path = root.join("data.db");
            let reserved = crate::config::sqlite_file_names(&path).collect();
            let db = rusqlite::Connection::open(&path).unwrap();
            db.execute_batch(if wal {
                "PRAGMA journal_mode=WAL"
            } else {
                "PRAGMA journal_mode=DELETE"
            })
            .unwrap();
            db.execute_batch("CREATE TABLE t(id); BEGIN IMMEDIATE")
                .unwrap();
            let locked = if wal {
                root.join("data.db-shm")
            } else {
                path.clone()
            };
            let hard = root.join("hard.token");
            let soft = root.join("soft.token");
            std::fs::hard_link(&locked, &hard).unwrap();
            std::os::unix::fs::symlink(&locked, &soft).unwrap();
            for token in [soft, hard] {
                let result = read_replacement(&token, &reserved);
                // Only an independent process can tell if the OS would
                // now let another writer into our transaction.
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "token_reload::tests::a_refused_token_rotation_preserves_the_sqlite_writer_lock", "--nocapture"])
                    .env(CHILD, &path)
                    .output()
                    .unwrap();
                assert!(
                    output.status.success()
                        && String::from_utf8_lossy(&output.stdout).contains("writer still locked"),
                    "wal={wal} {token:?}: {output:?}"
                );
                assert!(
                    result
                        .unwrap_err()
                        .contains("require_distinct_sqlite_files")
                );
            }
            db.execute_batch("ROLLBACK").unwrap();
        }
    }

    #[test]
    fn concurrent_rotations_cannot_claim_the_same_token() {
        let index = Arc::new(TokenIndex::default());
        let start = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let tasks = ["first", "second"].map(|original| {
                let mut slot = TokenAssignment::new(Some(index.clone()));
                let drive = slot.install(tokens(original).unwrap()).unwrap();
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    let changed = slot.publish(tokens("replacement-secret").unwrap(), |next| {
                        drive.replace(next)
                    });
                    assert_eq!(drive.matches("replacement-secret"), changed.is_ok());
                    assert_eq!(drive.matches(original), changed.is_err());
                    changed
                })
            });
            tasks.map(|task| task.join().unwrap())
        });
        assert_eq!(results.iter().filter(|r| **r == Ok(true)).count(), 1);
        let error = results.into_iter().find_map(Result::err).unwrap();
        assert_eq!(error, "token already in use by another drive");
        assert_eq!(index.active.lock().unwrap().len(), 2);
    }

    #[test]
    fn a_failed_change_leaves_all_previous_tokens_reserved() {
        let index = Arc::new(TokenIndex::default());
        let mut drive = TokenAssignment::new(Some(index.clone()));
        let active = drive.install(tokens("current\nold").unwrap()).unwrap();
        let replace = |v| active.replace(v);
        assert!(
            drive
                .publish(vec!["invalid token".into()], replace)
                .is_err()
        );
        let mut other = TokenAssignment::new(Some(index.clone()));
        for token in ["current", "old"] {
            assert!(other.install(tokens(token).unwrap()).is_err());
            assert!(active.matches(token));
        }
        assert!(
            drive
                .publish(tokens("new\ncurrent").unwrap(), replace)
                .unwrap()
        );
        assert!(!active.matches("old"));
        assert!(active.matches("current"));
        assert!(active.matches("new"));
        assert_eq!(index.active.lock().unwrap().len(), 2);
        // Two drives can continue to share a token when the option is off.
        for _ in 0..2 {
            assert!(
                TokenAssignment::default()
                    .install(tokens("current").unwrap())
                    .is_ok()
            );
        }
    }

    #[test]
    fn a_token_file_lists_one_or_two_tokens_one_per_line() {
        assert_eq!(tokens("current"), Ok(vec!["current".to_owned()]));
        assert_eq!(tokens("current\n"), Ok(vec!["current".to_owned()]));
        assert_eq!(
            tokens("\n  current \r\n\nprevious\n\n"),
            Ok(vec!["current".to_owned(), "previous".to_owned()])
        );
        // The same token twice is one token.
        assert_eq!(
            tokens("current\ncurrent\nprevious\n"),
            Ok(vec!["current".to_owned(), "previous".to_owned()])
        );
    }

    #[test]
    fn a_token_file_that_is_not_valid_is_refused_without_quoting_it() {
        for (text, reason) in [
            ("", "lists no token"),
            ("\n \n", "lists no token"),
            ("first-secret\nsecond-secret\nthird-secret\n", "more than 2"),
            ("first-secret\nsecond secret\n", "line 2 is not a token"),
        ] {
            let error = tokens(text).expect_err(text);
            assert!(error.contains(reason), "{error}");
            assert!(!error.contains("secret"), "{error}");
        }
        assert_eq!(
            parse_tokens(&[b's', 0xff, b'\n'], false),
            Err("is not UTF-8 text".to_owned())
        );
    }

    struct Fixture {
        _root: tempfile::TempDir,
        watch: Watch,
        tokens: DriveTokens,
    }

    impl Fixture {
        fn new(text: &str) -> Self {
            Self::with_sessions(text, false)
        }

        fn with_sessions(text: &str, sessions: bool) -> Self {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("drive.token");
            std::fs::write(&path, text).unwrap();
            let loaded = LoadedTokens::load(&path, sessions, TokenAssignment::default())
                .expect("token file");
            let tokens = loaded.tokens();
            Self {
                _root: root,
                watch: Watch::new("drive", loaded),
                tokens,
            }
        }

        fn write(&self, text: &str) {
            std::fs::write(&self.watch.path, text).unwrap();
        }

        fn look(&mut self, forced: bool) -> Outcome {
            self.watch.apply(read_file(&self.watch.path), forced)
        }
    }

    #[test]
    fn a_token_file_that_is_missing_or_not_valid_stops_startup() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("drive.token");
        let missing = LoadedTokens::load(&path, false, TokenAssignment::default())
            .err()
            .expect("missing");
        assert!(missing.contains("cannot read"), "{missing}");
        std::fs::write(&path, "a-secret with-a-space\n").unwrap();
        let invalid = LoadedTokens::load(&path, false, TokenAssignment::default())
            .err()
            .expect("invalid");
        assert!(invalid.contains("line 1 is not a token"), "{invalid}");
        assert!(!invalid.contains("secret"), "{invalid}");
        std::fs::write(&path, vec![b'x'; MAX_TOKEN_FILE_BYTES as usize + 1]).unwrap();
        let large = LoadedTokens::load(&path, false, TokenAssignment::default())
            .err()
            .expect("too large");
        assert!(large.contains("larger than"), "{large}");
    }

    /// With `remote_sessions` a token must also be one the session routes
    /// accept, at startup and at every reload. A file with one that is not
    /// is refused whole, so the file routes and the session routes never
    /// disagree about which tokens the drive accepts.
    #[test]
    fn with_sessions_a_token_the_session_routes_refuse_is_not_loaded() {
        let (old, new) = ("o".repeat(32), "n".repeat(40));
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("drive.token");
        std::fs::write(&path, "a-short-secret\n").unwrap();
        // The same file is a valid token file without sessions.
        assert!(LoadedTokens::load(&path, false, TokenAssignment::default()).is_ok());
        let refused = LoadedTokens::load(&path, true, TokenAssignment::default())
            .err()
            .expect("too short");
        assert!(refused.contains("line 1 is not a token remote_sessions accepts"));
        assert!(!refused.contains("secret"), "{refused}");

        let mut fixture = Fixture::with_sessions(&format!("{old}\n"), true);
        fixture.write(&format!("{new}\n{old}\n"));
        assert_eq!(fixture.look(false), Outcome::Reloaded);
        assert_eq!(fixture.tokens.len(), 2);

        // Too short, and a character the session routes do not take.
        for bad in ["a-short-secret".to_owned(), format!("{new}!")] {
            fixture.write(&format!("{bad}\n{new}\n"));
            let Outcome::Refused(reason) = fixture.look(false) else {
                panic!("a token the session routes refuse was loaded");
            };
            assert!(reason.contains("line 1 is not a token remote_sessions accepts"));
            assert!(!reason.contains("secret") && !reason.contains(&new));
            assert_eq!(fixture.tokens.len(), 2);
        }

        fixture.write(&format!("{new}\n"));
        assert_eq!(fixture.look(false), Outcome::Reloaded);
        assert_eq!(fixture.tokens.len(), 1);
    }

    #[test]
    fn a_changed_file_replaces_the_tokens_and_an_unchanged_one_does_nothing() {
        let mut fixture = Fixture::new("old\n");
        assert_eq!(fixture.look(false), Outcome::Unseen);
        // Asked for by SIGHUP, the same file still gets an answer.
        assert_eq!(fixture.look(true), Outcome::Same);

        fixture.write("new\nold\n");
        assert_eq!(fixture.look(false), Outcome::Reloaded);
        assert_eq!(fixture.tokens.len(), 2);
        assert_eq!(fixture.look(false), Outcome::Unseen);

        // Rewritten differently but listing the same tokens.
        fixture.write("new\n\nold\n");
        assert_eq!(fixture.look(false), Outcome::Same);

        fixture.write("new\n");
        assert_eq!(fixture.look(true), Outcome::Reloaded);
        assert_eq!(fixture.tokens.len(), 1);
    }

    #[test]
    fn a_bad_file_is_refused_once_and_the_tokens_stay() {
        let mut fixture = Fixture::new("new\nold\n");

        fixture.write("new\nold\nthird\n");
        let Outcome::Refused(reason) = fixture.look(false) else {
            panic!("a file with three tokens was accepted");
        };
        assert!(reason.contains("more than 2"), "{reason}");
        assert_eq!(fixture.tokens.len(), 2);
        // Not again at the next poll, but again when asked.
        assert_eq!(fixture.look(false), Outcome::Unseen);
        assert!(matches!(fixture.look(true), Outcome::Refused(_)));

        std::fs::remove_file(&fixture.watch.path).unwrap();
        let Outcome::Refused(reason) = fixture.look(false) else {
            panic!("a missing file was accepted");
        };
        assert!(reason.contains("cannot read"), "{reason}");
        assert_eq!(fixture.look(false), Outcome::Unseen);
        assert_eq!(fixture.tokens.len(), 2);

        // The file is back as it was: accepted, and nothing to change.
        fixture.write("new\nold\n");
        assert_eq!(fixture.look(false), Outcome::Same);
    }
}
