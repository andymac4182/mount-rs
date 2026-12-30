//! Graceful restart coverage for a disk-backed local PGlite socket server.
//!
//! This harness owns the Node server and its temporary `PGLITE_DATA_DIR`, so
//! it does not use an ambient database or credentials. It explicitly shuts
//! down and drops the first split-store filesystem before sending SIGTERM to
//! the server, then starts a fresh server process against the same data
//! directory and reopens the same volume. The result is evidence of the
//! configured server's graceful-restart persistence only; it is not a
//! power-loss or fsync durability claim.

use mount_rs_chunked::{ChunkedFs, ChunkedOptions};
use mount_rs_core::{ErrorCode, Loopback};
use mount_rs_pglite::{PgliteBlockStore, PgliteMetadataStore, PgliteStorageOptions};
use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const RUN_ENV: &str = "MOUNT_RS_RUN_PGLITE_SERVER_LIFECYCLE";
// Match the cold WebAssembly startup budget in scripts/test-pglite.sh.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const SIGNAL_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const PAYLOAD: &[u8] = b"graceful-pglite-restart-payload";
const ROLLBACK_CANDIDATE_PAYLOAD: &[u8] = b"bad-release-candidate-payload";
const LIFECYCLE_ROUNDS: usize = 4;

type PgliteFilesystem = ChunkedFs<PgliteMetadataStore, PgliteBlockStore>;

struct OpenFilesystem {
    filesystem: PgliteFilesystem,
    metadata: PgliteMetadataStore,
    blocks: PgliteBlockStore,
}

struct PgliteServer {
    child: Child,
    connection_string: String,
}

impl PgliteServer {
    async fn start(data_dir: &Path) -> Result<Self, String> {
        // Both tests can enter here together on separate Tokio runtimes.
        // Concurrent cold starts exceeded 30 s on Intel macOS. Only serialize
        // startup through readiness or cleanup, leaving database operations
        // and graceful shutdown independent. Give the next child its full
        // startup budget even if the preceding child needs to be killed.
        static STARTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let queued = Instant::now();
        let _startup = tokio::time::timeout(STARTUP_TIMEOUT * 2, STARTING.lock())
            .await
            .map_err(|_| {
                format!(
                    "PGlite startup slot unavailable after {:?}",
                    queued.elapsed()
                )
            })?;
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
            .map_err(|error| format!("reserve PGlite TCP port: {error}"))?;
        let port = listener
            .local_addr()
            .map_err(|error| format!("read reserved PGlite TCP port: {error}"))?
            .port();
        drop(listener);

        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/pglite/server.mjs");
        if !script.is_file() {
            return Err(format!(
                "PGlite server helper is missing: {}",
                script.display()
            ));
        }
        let endpoint = format!("127.0.0.1:{port}");
        eprintln!(
            "Starting disk-backed PGlite on {endpoint} after {:?} in queue",
            queued.elapsed()
        );
        let started = Instant::now();
        let mut child = Command::new("node")
            .arg(&script)
            .env("PGLITE_PORT", port.to_string())
            .env("PGLITE_MAX_CONNECTIONS", "8")
            .env("PGLITE_DATA_DIR", data_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| format!("start PGlite server: {error}"))?;
        let Some(stdout) = child.stdout.take() else {
            terminate_child(&mut child).await;
            return Err("PGlite server did not expose a readiness stdout pipe".to_owned());
        };
        let mut stdout = BufReader::new(stdout);
        let ready = tokio::time::timeout(STARTUP_TIMEOUT, async {
            let mut line = String::new();
            loop {
                line.clear();
                let length = stdout
                    .read_line(&mut line)
                    .await
                    .map_err(|error| format!("read PGlite server readiness: {error}"))?;
                if length == 0 {
                    return Err("PGlite server exited before PGLITE_READY".to_owned());
                }
                if let Some(announced) = line.strip_prefix("PGLITE_READY ") {
                    if announced.trim_end() != endpoint {
                        return Err(format!("PGlite readiness did not match {endpoint}"));
                    }
                    return Ok(());
                }
            }
        })
        .await;
        drop(stdout);
        match ready {
            Ok(Ok(())) => eprintln!("PGlite ready on {endpoint} after {:?}", started.elapsed()),
            Ok(Err(error)) => {
                terminate_child(&mut child).await;
                return Err(error);
            }
            Err(_) => {
                terminate_child(&mut child).await;
                return Err(format!(
                    "PGlite server startup exceeded {STARTUP_TIMEOUT:?} waiting for PGLITE_READY {endpoint}"
                ));
            }
        }

        Ok(Self {
            child,
            connection_string: format!(
                "postgresql://postgres:postgres@{endpoint}/postgres?sslmode=disable"
            ),
        })
    }

    fn connection_string(&self) -> &str {
        &self.connection_string
    }

    async fn stop(&mut self) -> Result<(), String> {
        if let Some(status) = self
            .child
            .try_wait()
            .map_err(|error| format!("inspect PGlite server before SIGTERM: {error}"))?
        {
            return if status.success() {
                Ok(())
            } else {
                Err(format!("PGlite server exited before SIGTERM with {status}"))
            };
        };
        let Some(pid) = self.child.id() else {
            return Err("PGlite server has no process id before SIGTERM".to_owned());
        };

        let signal = tokio::time::timeout(
            SIGNAL_TIMEOUT,
            Command::new("kill")
                .arg("-TERM")
                .arg(pid.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .status(),
        )
        .await;
        match signal {
            Ok(Ok(status)) if status.success() => {}
            Ok(Ok(status)) => {
                terminate_child(&mut self.child).await;
                return Err(format!("send SIGTERM to PGlite server failed: {status}"));
            }
            Ok(Err(error)) => {
                terminate_child(&mut self.child).await;
                return Err(format!("send SIGTERM to PGlite server: {error}"));
            }
            Err(_) => {
                terminate_child(&mut self.child).await;
                return Err(format!("send SIGTERM exceeded {SIGNAL_TIMEOUT:?}"));
            }
        }

        match tokio::time::timeout(SHUTDOWN_TIMEOUT, self.child.wait()).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(status)) => Err(format!("PGlite server exited after SIGTERM with {status}")),
            Ok(Err(error)) => Err(format!("wait for PGlite server shutdown: {error}")),
            Err(_) => {
                terminate_child(&mut self.child).await;
                Err(format!(
                    "PGlite server did not shut down within {SHUTDOWN_TIMEOUT:?}"
                ))
            }
        }
    }
}

async fn terminate_child(child: &mut Child) {
    let _ = child.start_kill();
    match tokio::time::timeout(SIGNAL_TIMEOUT, child.wait()).await {
        Ok(Ok(status)) => eprintln!("PGlite cleanup reaped the server with {status}"),
        Ok(Err(error)) => eprintln!("Failed to reap PGlite server during cleanup: {error}"),
        Err(_) => eprintln!("Reaping PGlite server exceeded {SIGNAL_TIMEOUT:?}"),
    }
}

fn chunked_options(owner: &str) -> ChunkedOptions {
    ChunkedOptions::fixed(owner, 4096).expect("fixed-size chunking configuration")
}

fn pglite_options(key: &str) -> PgliteStorageOptions {
    // The server is configured with a disk data directory, but the provider
    // must not turn a wire acknowledgement into a general durability claim.
    PgliteStorageOptions::new(key).with_durable(false)
}

async fn open_filesystem(url: &str, key: &str, owner: &str) -> Result<OpenFilesystem, String> {
    let options = pglite_options(key);
    let metadata = PgliteMetadataStore::connect_with_options(url, options.clone())
        .await
        .map_err(|error| format!("connect PGlite metadata: {error}"))?;
    let blocks = match PgliteBlockStore::connect_with_options(url, options).await {
        Ok(blocks) => blocks,
        Err(error) => {
            let _ = metadata.close().await;
            return Err(format!("connect PGlite blocks: {error}"));
        }
    };
    let filesystem =
        match ChunkedFs::open(metadata.clone(), blocks.clone(), chunked_options(owner)).await {
            Ok(filesystem) => filesystem,
            Err(error) => {
                let _ = metadata.close().await;
                let _ = blocks.close().await;
                return Err(format!("open split PGlite filesystem: {error}"));
            }
        };
    Ok(OpenFilesystem {
        filesystem,
        metadata,
        blocks,
    })
}

async fn shutdown_filesystem(opened: &OpenFilesystem, phase: &str) -> Result<(), String> {
    // Dropping tokio-postgres clients is asynchronous. Explicitly close both
    // providers after the lease is released so the server cannot race its
    // own disk/database shutdown with detached connection-task teardown.
    let filesystem = opened.filesystem.shutdown().await;
    let metadata = opened.metadata.close().await;
    let blocks = opened.blocks.close().await;
    filesystem
        .err()
        .map(|error| format!("{phase} filesystem shutdown: {error}"))
        .or_else(|| {
            metadata
                .err()
                .map(|error| format!("{phase} metadata close: {error}"))
        })
        .or_else(|| {
            blocks
                .err()
                .map(|error| format!("{phase} blocks close: {error}"))
        })
        .map_or(Ok(()), Err)
}

fn finish_phase(operation: Result<(), String>, shutdown: Result<(), String>) -> Result<(), String> {
    match (operation, shutdown) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(operation), Ok(())) => Err(operation),
        (Ok(()), Err(shutdown)) => Err(shutdown),
        (Err(operation), Err(shutdown)) => Err(format!("{operation}; {shutdown}")),
    }
}

async fn write_and_close(url: &str, key: &str) -> Result<(), String> {
    write_payload_and_close(url, key, "/restart", PAYLOAD, "pglite-server-first").await
}

async fn write_payload_and_close(
    url: &str,
    key: &str,
    path: &str,
    payload: &[u8],
    owner: &str,
) -> Result<(), String> {
    let opened = open_filesystem(url, key, owner).await?;
    let operation: Result<(), String> = async {
        let loopback = Loopback::new(opened.filesystem.clone());
        loopback
            .write_file(path, payload)
            .await
            .map_err(|error| format!("write {path} payload: {error}"))?;
        opened
            .filesystem
            .syncfs()
            .await
            .map_err(|error| format!("sync {path} payload: {error}"))
    }
    .await;
    let shutdown = shutdown_filesystem(&opened, owner).await;
    drop(opened);
    finish_phase(operation, shutdown)
}

async fn reopen_and_read(url: &str, key: &str) -> Result<(), String> {
    let opened = open_filesystem(url, key, "pglite-server-reopen").await?;
    let operation: Result<(), String> = async {
        let loopback = Loopback::new(opened.filesystem.clone());
        let payload = loopback
            .read_file("/restart")
            .await
            .map_err(|error| format!("read restart payload after server restart: {error}"))?;
        if payload != PAYLOAD {
            return Err(format!(
                "PGlite restart payload mismatch: expected {} bytes, got {}",
                PAYLOAD.len(),
                payload.len()
            ));
        }
        Ok(())
    }
    .await;
    let shutdown = shutdown_filesystem(&opened, "reopened PGlite filesystem").await;
    drop(opened);
    finish_phase(operation, shutdown)
}

async fn reopen_and_verify_backup(url: &str, key: &str) -> Result<(), String> {
    let opened = open_filesystem(url, key, "pglite-server-backup-restore").await?;
    let operation: Result<(), String> = async {
        let loopback = Loopback::new(opened.filesystem.clone());
        let payload = loopback
            .read_file("/restart")
            .await
            .map_err(|error| format!("read backup restart payload: {error}"))?;
        if payload != PAYLOAD {
            return Err(format!(
                "backup restart payload mismatch: expected {} bytes, got {}",
                PAYLOAD.len(),
                payload.len()
            ));
        }
        match loopback.read_file("/rollback-candidate").await {
            Ok(payload) => Err(format!(
                "backup unexpectedly contains rollback candidate ({} bytes)",
                payload.len()
            )),
            Err(error) if error.is(ErrorCode::Enoent) => Ok(()),
            Err(error) => Err(format!(
                "backup rollback candidate should be absent with ENOENT: {error}"
            )),
        }
    }
    .await;
    let shutdown = shutdown_filesystem(&opened, "backup-restore PGlite filesystem").await;
    drop(opened);
    finish_phase(operation, shutdown)
}

fn copy_directory(source: &Path, destination: &Path) -> Result<(), String> {
    fs::create_dir_all(destination)
        .map_err(|error| format!("create backup directory {}: {error}", destination.display()))?;
    for entry in fs::read_dir(source)
        .map_err(|error| format!("read backup source {}: {error}", source.display()))?
    {
        let entry = entry.map_err(|error| format!("read backup entry: {error}"))?;
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        let file_type = entry
            .file_type()
            .map_err(|error| format!("inspect backup entry {}: {error}", source_path.display()))?;
        if file_type.is_dir() {
            copy_directory(&source_path, &destination_path)?;
        } else if file_type.is_file() {
            fs::copy(&source_path, &destination_path).map_err(|error| {
                format!(
                    "copy backup file {} to {}: {error}",
                    source_path.display(),
                    destination_path.display()
                )
            })?;
        } else {
            return Err(format!(
                "backup contains unsupported non-regular entry {}",
                source_path.display()
            ));
        }
    }
    Ok(())
}

fn restore_directory(backup: &Path, destination: &Path) -> Result<(), String> {
    if destination.exists() {
        fs::remove_dir_all(destination).map_err(|error| {
            format!(
                "remove rollback destination {}: {error}",
                destination.display()
            )
        })?;
    }
    copy_directory(backup, destination)
}

async fn run_backup_restore_rollback() -> Result<(), String> {
    let data_dir = tempfile::tempdir()
        .map_err(|error| format!("create backup/rollback PGlite data directory: {error}"))?;
    let backup_dir = tempfile::tempdir()
        .map_err(|error| format!("create isolated PGlite backup directory: {error}"))?;
    let restore_dir = tempfile::tempdir()
        .map_err(|error| format!("create isolated PGlite restore directory: {error}"))?;
    let key = format!(
        "pglite-backup-restore/{}/{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| format!("backup/rollback system clock before Unix epoch: {error}"))?
            .as_nanos()
    );

    let mut first = PgliteServer::start(data_dir.path())
        .await
        .map_err(|error| format!("start backup/rollback first server: {error}"))?;
    let write_result = write_and_close(first.connection_string(), &key).await;
    let stop_result = first.stop().await;
    write_result.map_err(|error| format!("write pre-backup state: {error}"))?;
    stop_result.map_err(|error| format!("stop pre-backup server: {error}"))?;

    copy_directory(data_dir.path(), backup_dir.path())?;
    copy_directory(backup_dir.path(), restore_dir.path())?;

    let mut candidate = PgliteServer::start(data_dir.path())
        .await
        .map_err(|error| format!("start bad-release candidate server: {error}"))?;
    let candidate_result = write_payload_and_close(
        candidate.connection_string(),
        &key,
        "/rollback-candidate",
        ROLLBACK_CANDIDATE_PAYLOAD,
        "bad-release candidate PGlite filesystem",
    )
    .await;
    let candidate_stop = candidate.stop().await;
    candidate_result.map_err(|error| format!("write bad-release candidate state: {error}"))?;
    candidate_stop.map_err(|error| format!("stop bad-release candidate server: {error}"))?;

    let mut restored = PgliteServer::start(restore_dir.path())
        .await
        .map_err(|error| format!("start isolated restore server: {error}"))?;
    let restored_result = reopen_and_verify_backup(restored.connection_string(), &key).await;
    let restored_stop = restored.stop().await;
    restored_result.map_err(|error| format!("verify isolated backup restore: {error}"))?;
    restored_stop.map_err(|error| format!("stop isolated restore server: {error}"))?;

    restore_directory(backup_dir.path(), data_dir.path())?;
    let mut rollback = PgliteServer::start(data_dir.path())
        .await
        .map_err(|error| format!("start rolled-back server: {error}"))?;
    let rollback_result = reopen_and_verify_backup(rollback.connection_string(), &key).await;
    let rollback_stop = rollback.stop().await;
    rollback_result.map_err(|error| format!("verify bad-release rollback: {error}"))?;
    rollback_stop.map_err(|error| format!("stop rolled-back server: {error}"))?;

    println!("PGLITE_BACKUP_RESTORE_ROLLBACK_PASS isolated_restore=true candidate_removed=true");
    Ok(())
}

async fn run_lifecycle() -> Result<(), String> {
    // These are independent fresh-database rounds, deliberately bounded and
    // not retries of a failed phase. Each round exercises both SIGTERM
    // shutdowns and the disk-backed reopen contract.
    for round in 0..LIFECYCLE_ROUNDS {
        let data_dir = tempfile::tempdir()
            .map_err(|error| format!("round {round}: create PGlite data directory: {error}"))?;
        let key = format!(
            "pglite-restart/{}/{}/{}",
            std::process::id(),
            round,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|error| format!("round {round}: system clock before Unix epoch: {error}"))?
                .as_nanos()
        );

        let mut first = PgliteServer::start(data_dir.path())
            .await
            .map_err(|error| format!("round {round}: start first server: {error}"))?;
        let write_result = write_and_close(first.connection_string(), &key).await;
        let stop_result = first.stop().await;
        if let Err(error) = write_result {
            return Err(format!(
                "round {round} first server phase: {error}; shutdown={stop_result:?}"
            ));
        }
        stop_result.map_err(|error| format!("round {round} first server shutdown: {error}"))?;

        let mut second = PgliteServer::start(data_dir.path())
            .await
            .map_err(|error| format!("round {round}: start reopen server: {error}"))?;
        let reopen_result = reopen_and_read(second.connection_string(), &key).await;
        let second_stop = second.stop().await;
        if let Err(error) = reopen_result {
            return Err(format!(
                "round {round} reopen server phase: {error}; shutdown={second_stop:?}"
            ));
        }
        second_stop.map_err(|error| format!("round {round} reopen server shutdown: {error}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Node PGlite dependencies and explicit disk-server opt-in"]
async fn pglite_disk_server_graceful_restart_preserves_split_store_state() {
    assert_eq!(
        std::env::var(RUN_ENV).as_deref(),
        Ok("1"),
        "set {RUN_ENV}=1 to run the local disk-backed PGlite restart harness"
    );
    if !cfg!(any(target_os = "macos", target_os = "linux")) {
        panic!("PGlite lifecycle harness supports macOS and Linux only");
    }
    if let Err(error) = run_lifecycle().await {
        panic!("PGlite graceful restart acceptance failed: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Node PGlite dependencies and explicit disk-server opt-in"]
async fn pglite_disk_server_backup_restore_and_rollback_rehearsal() {
    assert_eq!(
        std::env::var(RUN_ENV).as_deref(),
        Ok("1"),
        "set {RUN_ENV}=1 to run the local disk-backed PGlite backup/rollback harness"
    );
    if !cfg!(any(target_os = "macos", target_os = "linux")) {
        panic!("PGlite backup/rollback harness supports macOS and Linux only");
    }
    if let Err(error) = run_backup_restore_rollback().await {
        panic!("PGlite backup/restore/rollback rehearsal failed: {error}");
    }
}
