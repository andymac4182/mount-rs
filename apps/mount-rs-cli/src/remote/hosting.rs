//! Trusted listener configuration binds a catalog identity to a local
//! repository or a worker. Clients supply drive IDs, never storage paths.
use super::*;
use crate::server_cache::ServerCache;
use mount_rs_aws_s3::AwsS3Config;
use mount_rs_branches::Repository;
use mount_rs_chunked::{AtimePolicy, ChunkedFs, ChunkedOptions};
use mount_rs_core::storage::{BlockStore, ConcurrentBackingId};
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use mount_rs_remote_client::worker::RemoteWorker;
use mount_rs_service::{
    auth::{CatalogAuthenticator, PinnedIssuers},
    branches::BranchService,
    catalog::CatalogStore,
    dispatch::DriveDispatcher,
    server::Authenticator,
};
use mount_rs_writeback::{Durability, WritebackOptions, WritebackStatus, WritebackStore};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RepositoryConfig {
    partition: String,
    repository: String,
    path: PathBuf,
    /// Hold a process lock on the coordinator's exclusively attached volume.
    #[serde(default)]
    exclusive_coordinator: bool,
    #[serde(default)]
    backing: Backing,
    /// Branch declarations without a writer or view are control operands.
    #[serde(default)]
    writers: BTreeMap<String, WriterConfig>,
    #[serde(default)]
    views: BTreeSet<String>,
}

#[derive(Default, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Backing {
    #[default]
    Sqlite,
    Packed {
        path: PathBuf,
    },
    PackedS3 {
        bucket: String,
        region: String,
        prefix: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriterConfig {
    journal: Option<PathBuf>,
    writeback: Option<UploadConfig>,
    #[serde(default)]
    deferred: bool,
}

/// The local journal path belongs to the repository owner. A remote worker
/// may queue uncommitted payloads in memory, but it cannot detach a journal
/// that the authority could lose on takeover.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct UploadConfig {
    max_dirty_bytes: Option<usize>,
    upload_concurrency: Option<usize>,
    coalesce_ms: Option<u64>,
    publication_interval_ms: Option<u64>,
}

impl UploadConfig {
    fn settings(&self, durability: Durability) -> Result<WritebackOptions, CliError> {
        let mut settings = WritebackOptions {
            durability,
            ..Default::default()
        };
        if let Some(bytes) = self.max_dirty_bytes {
            settings.max_dirty_bytes = bytes;
        }
        if let Some(tasks) = self.upload_concurrency {
            settings.upload_concurrency = tasks;
        }
        if let Some(milliseconds) = self.coalesce_ms {
            settings.coalesce = Duration::from_millis(milliseconds);
        }
        if let Some(milliseconds) = self.publication_interval_ms {
            settings.publication_interval = Some(Duration::from_millis(milliseconds));
        }
        settings.validate()?;
        Ok(settings)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkerConfig {
    partition: String,
    drive: String,
    authority: String,
    source: Endpoint,
    writeback: Option<UploadConfig>,
    lease_seconds: Option<u64>,
    cache_warmup: Option<CacheWarmup>,
    #[serde(default)]
    deferred: bool,
    #[serde(default)]
    workspace: bool,
    /// Mount this workspace on the worker host without exporting a file RPC Drive.
    local_mountpoint: Option<PathBuf>,
    local_block_device: Option<PathBuf>,
    #[serde(default)]
    local_block_map: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CacheWarmup {
    /// Read this prefix of each path after taking the lease, before serving it.
    paths: Vec<String>,
    bytes_per_path: usize,
    timeout_ms: u64,
}

/// A peer-only cache binding. This verifies its backing at startup, but does
/// not register a mounted drive or take the coordinator's writer lease.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StandbyCacheConfig {
    partition: String,
    repository: String,
    name: String,
    branch_id: u64,
    authority: String,
    source: Endpoint,
}

impl CacheWarmup {
    fn validate(&self) -> Result<(), CliError> {
        const MAX_TOTAL: usize = 256 * 1024 * 1024;
        if self.paths.is_empty()
            || self.paths.len() > 64
            || self.bytes_per_path == 0
            || self.bytes_per_path > MAX_TOTAL / self.paths.len()
            || !(1..=30_000).contains(&self.timeout_ms)
            || self.paths.iter().any(|path| {
                !path.starts_with('/') || path.len() > 4096 || path.chars().any(char::is_control)
            })
        {
            return Err(CliError::usage(
                "invalid branch cache warmup limits or paths",
            ));
        }
        Ok(())
    }

    async fn read(&self, fs: &dyn mount_rs_core::driver::FsDriver) -> mount_rs_core::Result<usize> {
        let mut buf = vec![0; self.bytes_per_path.min(256 * 1024)];
        let mut total = 0;
        for path in &self.paths {
            let handle = match fs
                .open_flags(path, mount_rs_core::OpenFlags::READ_ONLY, 0)
                .await
            {
                Ok(handle) => handle,
                // A database may or may not have a WAL or rollback journal
                // at the published revision.
                Err(err) if err.code == mount_rs_core::ErrorCode::Enoent => continue,
                Err(err) => return Err(err),
            };
            let mut offset = 0;
            let read = async {
                while offset < self.bytes_per_path {
                    let size = buf.len().min(self.bytes_per_path - offset);
                    let count = handle.read(&mut buf[..size], Some(offset as u64)).await?;
                    if count == 0 {
                        break;
                    }
                    offset += count;
                }
                Ok::<_, mount_rs_core::FsError>(())
            }
            .await;
            let closed = handle.close().await;
            read.and(closed)?;
            total += offset;
        }
        Ok(total)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    endpoint: SocketAddr,
    server_name: String,
    credentials: Credentials,
    ca_certificate: Option<PathBuf>,
    partition: String,
    drive: String,
}

impl Endpoint {
    async fn dial(
        &self,
        path: &Path,
        block_workspace: bool,
    ) -> Result<Arc<mount_rs_remote_client::connection::RemoteConnection>, CliError> {
        if self.server_name.is_empty()
            || !id(&self.partition)
            || !id(&self.drive)
            || matches!(&self.credentials, Credentials::Command(v) if v.first().is_none_or(String::is_empty))
        {
            return Err(CliError::usage("invalid branch coordinator endpoint"));
        }
        connect(
            path,
            self.endpoint,
            &self.server_name,
            &self.partition,
            &self.credentials,
            &self.ca_certificate,
            block_workspace,
        )
        .await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Control {
    version: u32,
    source: Endpoint,
    #[serde(default)]
    json_lines: bool,
}

fn control_body(bytes: &[u8]) -> Result<Value, CliError> {
    let command: mount_rs_service::branches::BranchCommand = serde_json::from_slice(bytes)
        .map_err(|_| CliError::usage("invalid branch command on stdin"))?;
    serde_json::to_value(command).map_err(|_| CliError::usage("invalid command"))
}

pub(crate) async fn control(path: &Path) -> Result<(), CliError> {
    const LIMIT: u64 = 4 * 1024 * 1024;
    use mount_rs_remote_client::connection::ClientError;

    let config: Control = read(path)?;
    version(config.version)?;
    if config.json_lines {
        let channel = config.source.dial(path, false).await?;
        let mut stdin = BufReader::new(tokio::io::stdin());
        let mut stdout = tokio::io::stdout();
        let mut bytes = Vec::new();
        loop {
            bytes.clear();
            let count = (&mut stdin)
                .take(LIMIT + 1)
                .read_until(b'\n', &mut bytes)
                .await
                .map_err(|_| CliError::runtime("cannot read control command"))?;
            if count == 0 {
                channel.close();
                return Ok(());
            }
            if count as u64 > LIMIT {
                return Err(CliError::usage("control command too large"));
            }
            let (response, closed) = match channel
                .branch_command(&config.source.drive, control_body(&bytes)?)
                .await
            {
                Ok(value) => (serde_json::json!({"result": value}), false),
                Err(ClientError::Remote(code)) => (serde_json::json!({"error": code}), false),
                Err(_) => (serde_json::json!({"error": "UNKNOWN_OUTCOME"}), true),
            };
            stdout
                .write_all(format!("{response}\n").as_bytes())
                .await
                .map_err(|_| CliError::runtime("cannot write control reply"))?;
            stdout
                .flush()
                .await
                .map_err(|_| CliError::runtime("cannot write control reply"))?;
            if closed {
                channel.close();
                return Err(CliError::runtime(
                    "unknown branch command outcome, inspect the head before retrying",
                ));
            }
        }
    }

    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| CliError::runtime("cannot read control command"))?;
    if bytes.len() as u64 > LIMIT {
        return Err(CliError::usage("control command too large"));
    }
    let body = control_body(&bytes)?;
    let channel = config.source.dial(path, false).await?;
    let result = channel.branch_command(&config.source.drive, body).await;
    channel.close();
    let value = result.map_err(|e| match e {
        ClientError::Remote(code)
            if code.len() <= 32
                && code
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()) =>
        {
            CliError::runtime(format!("branch command failed ({code})"))
        }
        _ => CliError::runtime("unknown branch command outcome, inspect the head before retrying"),
    })?;
    println!("{value}");
    Ok(())
}

pub(super) fn authenticator(
    path: &Path,
    config: &ServiceConfig,
    catalog: Arc<dyn CatalogStore>,
) -> Result<Arc<dyn Authenticator>, CliError> {
    let Some(files) = &config.pinned_jwks else {
        return Ok(Arc::new(CatalogAuthenticator::new(catalog)));
    };
    use std::io::Read;
    let mut documents = BTreeMap::new();
    for (issuer, file) in files {
        let mut text = String::new();
        std::fs::File::open(relative(path, file))
            .and_then(|f| f.take(256 * 1024 + 1).read_to_string(&mut text))
            .map_err(|_| CliError::runtime("cannot read pinned issuer keys"))?;
        documents.insert(issuer.clone(), text);
    }
    let source =
        PinnedIssuers::new(documents).map_err(|_| CliError::usage("invalid pinned issuer keys"))?;
    Ok(Arc::new(CatalogAuthenticator::with_key_source(
        catalog,
        Arc::new(source),
    )))
}

fn bad() -> CliError {
    CliError::usage("invalid or unbound branch Drive definition")
}

/// The service catalog contains no repository filesystem paths, storage
/// credentials, or permission to select a different backend.
pub(super) fn is_branch(value: &Value) -> Result<bool, CliError> {
    let Some(kind @ ("branch" | "branch_worker" | "branch_control")) =
        value.get("kind").and_then(Value::as_str)
    else {
        return Ok(false);
    };
    if value
        .get("repository")
        .and_then(Value::as_str)
        .is_none_or(|r| r.is_empty() || r.len() > 256 || r.chars().any(char::is_control))
    {
        return Err(bad());
    }
    let fields = value.as_object().ok_or_else(bad)?.len();
    if kind == "branch_control" {
        if fields != 2 {
            return Err(bad());
        }
    } else {
        let name = value.get("name").and_then(Value::as_str).ok_or_else(bad)?;
        let native_view = kind == "branch"
            && value["mount_revision"]
                .as_u64()
                .is_some_and(|i| i > 0 && i <= i64::MAX as u64);
        if fields != 4 + usize::from(native_view)
            || name.len() > 128
            || !name
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || value
                .get("id")
                .and_then(Value::as_u64)
                .is_none_or(|i| i == 0 || i > i64::MAX as u64)
        {
            return Err(bad());
        }
    }
    Ok(true)
}

pub(super) struct Startup<'a> {
    pub config: &'a ServiceConfig,
    pub path: &'a Path,
    pub catalog: Arc<dyn CatalogStore>,
    pub snapshot: &'a CatalogSnapshot,
    pub cache: Option<&'a ServerCache>,
    pub authenticator: Arc<dyn Authenticator>,
    pub dispatcher: &'a mut DriveDispatcher,
}

fn options(deferred: bool) -> Result<ChunkedOptions, CliError> {
    let (uid, gid) = effective_identity();
    // Reopen uses the chunk policy persisted by the repository.
    Ok(
        ChunkedOptions::fixed(crate::config::unique_default_owner(), 16384)?
            .with_identity(uid, gid, 0o022)
            .with_atime_policy(AtimePolicy::NoAtime)
            .with_writeback(deferred)
            .with_read_lease_cache_window(Duration::from_secs(2)),
    )
}

fn validate_worker_lease(lease_seconds: Option<u64>) -> Result<(), CliError> {
    // Keep the two-second read trust window and leave at least five
    // seconds for a renewal. The protocol admits at most 120 seconds.
    if lease_seconds.is_some_and(|seconds| !(10..=120).contains(&seconds)) {
        return Err(CliError::usage(
            "branch worker lease_seconds must be between 10 and 120",
        ));
    }
    Ok(())
}

fn worker_options(deferred: bool, lease_seconds: Option<u64>) -> Result<ChunkedOptions, CliError> {
    validate_worker_lease(lease_seconds)?;
    let options = options(deferred)?;
    Ok(match lease_seconds {
        Some(seconds) => options.with_lease_ttl(Duration::from_secs(seconds)),
        None => options,
    })
}

#[async_trait::async_trait]
trait Close: Send + Sync {
    fn worker_report(&self, _cache: Option<&ServerCache>) -> Option<Value> {
        None
    }
    fn terminal_worker_error(&self, _all_workers: bool) -> Option<mount_rs_core::FsError> {
        None
    }

    async fn finish(&self) -> (Result<(), CliError>, Option<Value>);
}

#[async_trait::async_trait]
impl<B: BlockStore + Clone + 'static> Close for BranchService<B> {
    async fn finish(&self) -> (Result<(), CliError>, Option<Value>) {
        (
            self.shutdown().await.map_err(|_| {
                CliError::runtime("branch shutdown failed, check the journal before reopening")
            }),
            None,
        )
    }
}

struct WorkerCheckout<B: BlockStore + 'static> {
    fs: Arc<ChunkedFs<RemoteWorker, B>>,
    queue_status: Option<fn(&B) -> WritebackStatus>,
    worker: RemoteWorker,
    partition: String,
    drive: String,
    local: bool,
}

#[async_trait::async_trait]
impl<B: BlockStore + 'static> Close for WorkerCheckout<B> {
    fn terminal_worker_error(&self, all_workers: bool) -> Option<mount_rs_core::FsError> {
        if self.local || all_workers {
            self.fs.health().err()
        } else {
            None
        }
    }

    // Report known errors and cumulative counters. Never send an extra
    // heartbeat or treat the absence of a failure as proof of ownership.
    fn worker_report(&self, cache: Option<&ServerCache>) -> Option<Value> {
        let queue = self.queue_status.map(|status| {
            let stats = status(&self.fs.block_store());
            serde_json::json!({
                "pending_bytes": stats.pending_bytes,
                "pending_blocks": stats.pending_blocks,
                "uploading_blocks": stats.uploading_blocks,
                "charged_bytes": stats.charged_bytes,
                "uploaded_bytes": stats.uploaded_bytes,
                "uploaded_blocks": stats.uploaded_blocks,
                "backpressure_waits": stats.backpressure_waits,
                "retries": stats.retries,
                "error": stats.last_error.as_ref().map(|err| err.code.as_str()),
            })
        });
        let failure = self.fs.health().err();
        Some(serde_json::json!({
            "event": "branch_worker_report",
            "partition": self.partition, "drive": self.drive,
            "driver_error": failure.as_ref().map(|err| err.code.as_str()),
            "last_acknowledged_revision": self.worker.acknowledged_revision(),
            "pending_namespace": self.fs.pending_namespace().ok(),
            "activity": self.worker.metrics(),
            "writeback": queue,
            "cache": cache.and_then(|cache| cache.drive_counters(&self.partition, &self.drive)),
            "disk_integrity_failures": cache.map(|cache| cache.local.disk_integrity_failures()),
        }))
    }

    async fn finish(&self) -> (Result<(), CliError>, Option<Value>) {
        // A failed owner may still succeed at giving the lease back. That
        // does not turn its previous failed barrier into a clean drain.
        let health = self.fs.health();
        let shutdown = self.fs.shutdown().await;
        let result = health.and(shutdown).and_then(|()| {
            // A write can fail after the initial health sample and before
            // shutdown acquires the filesystem's lifecycle gate.
            if self.fs.pending_namespace()? {
                return Err(mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Eio)
                    .with_syscall("drain receipt"));
            }
            self.worker.released_position().ok_or_else(|| {
                mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Eio)
                    .with_syscall("drain receipt")
            })
        });
        let report = serde_json::json!({
            "partition": self.partition, "drive": self.drive,
            "drained": result.is_ok(), "activity": self.worker.metrics(),
            "receipt": result.as_ref().ok(),
            "error": result.as_ref().err().map(|err| err.code.as_str()),
            "failed_at": result.as_ref().err().and_then(|err| err.syscall.as_deref()),
        });
        eprintln!("branch_worker {report}");
        (result.map(|_| ()).map_err(Into::into), Some(report))
    }
}

struct LocalWorkspace {
    mountpoint: PathBuf,
    driver: Arc<dyn FsDriver>,
    #[cfg(target_os = "linux")]
    block_device: Option<PathBuf>,
    #[cfg(target_os = "linux")]
    block_map: bool,
}

#[derive(Default)]
pub(super) struct Hosted {
    services: Vec<Arc<dyn Close>>,
    standby_caches: Vec<mount_rs_block_cache::blob::RepositoryCache>,
    local_workspaces: Vec<LocalWorkspace>,
    workspace_mounts: Vec<mount_rs_auto::AutoMount>,
    #[cfg(target_os = "linux")]
    block_workspace_mounts: Vec<super::nbd::Mount>,
    // Released only after the listener and all repository owners shut down.
    coordinator_locks: Vec<std::fs::File>,
}

impl Hosted {
    pub(super) async fn mount_local_workspaces(&mut self) -> Result<(), CliError> {
        let paths = self
            .local_workspaces
            .iter()
            .map(|workspace| workspace.mountpoint.clone())
            .collect::<Vec<_>>();
        crate::runtime::check_distinct_mountpoints(&paths)?;
        for path in &paths {
            if crate::runtime::mountpoint_is_mounted(path).await?
                || std::fs::read_dir(path)
                    .map_err(|error| {
                        CliError::runtime(format!(
                            "cannot inspect local mountpoint {}: {error}",
                            path.display()
                        ))
                    })?
                    .next()
                    .is_some()
            {
                return Err(CliError::usage(format!(
                    "local workspace mountpoint must be an empty unmounted directory: {}",
                    path.display()
                )));
            }
        }
        for workspace in self.local_workspaces.drain(..) {
            #[cfg(target_os = "linux")]
            if let Some(device) = &workspace.block_device {
                let volume =
                    super::volume::Volume::open(workspace.driver, workspace.block_map).await?;
                let mount = super::nbd::Mount::mount(volume, device, &workspace.mountpoint).await?;
                self.block_workspace_mounts.push(mount);
                self.block_workspace_mounts
                    .last_mut()
                    .unwrap()
                    .warm()
                    .await?;
                println!("mounted local workspace {}", workspace.mountpoint.display());
                continue;
            }
            let mount = mount_rs_auto::mount_fuse(
                workspace.driver,
                &workspace.mountpoint,
                mount_rs_auto::MountOptions {
                    defer_close_flush: true,
                    workspace_cache: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| CliError::runtime(format!("local workspace mount failed: {error}")))?;
            println!("mounted local workspace {}", mount.mountpoint().display());
            self.workspace_mounts.push(mount);
        }
        Ok(())
    }

    pub(super) async fn unmount_local_workspaces(
        &mut self,
        signal: &mut CtrlCHandler,
    ) -> Result<(), CliError> {
        let mut first = None;
        #[cfg(target_os = "linux")]
        while let Some(mut mount) = self.block_workspace_mounts.pop() {
            loop {
                match mount.unmount().await {
                    Ok(()) => break,
                    Err(error) if mount.active() => {
                        eprintln!("mount-rs: {error}; press Ctrl-C to retry unmount");
                        if signal.rearm().await.is_err() || signal.wait().await.is_err() {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                    Err(error) => {
                        first.get_or_insert(error);
                        break;
                    }
                }
            }
        }
        while let Some(mount) = self.workspace_mounts.pop() {
            if let Err(error) = mount.unmount().await {
                if mount.active() {
                    eprintln!("mount-rs: local workspace unmount failed: {error}");
                    retry_unmount(&mount, signal).await;
                } else {
                    first.get_or_insert_with(|| {
                        CliError::runtime(format!("local workspace unmount failed: {error}"))
                    });
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    pub(super) async fn wait_for_stop(
        &self,
        signal: &mut CtrlCHandler,
        seconds: Option<std::num::NonZeroU16>,
        exit_on_failure: bool,
        cache: Option<&ServerCache>,
        status: Option<&super::worker_status::StatusFile>,
    ) -> Result<(), CliError> {
        use std::io::Write;
        let watch_mounts = !self.workspace_mounts.is_empty();
        #[cfg(target_os = "linux")]
        let watch_mounts = watch_mounts || !self.block_workspace_mounts.is_empty();
        if seconds.is_none() && !exit_on_failure && !watch_mounts {
            return signal.wait().await;
        }
        let mut reports = seconds.map(|seconds| {
            let interval = Duration::from_secs(u64::from(seconds.get()));
            let mut timer =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer
        });
        let health_period = Duration::from_secs(1);
        let mut health =
            tokio::time::interval_at(tokio::time::Instant::now() + health_period, health_period);
        health.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let stop = signal.wait();
        tokio::pin!(stop);
        loop {
            tokio::select! {
                biased;
                result = &mut stop => return result,
                _ = health.tick(), if exit_on_failure || watch_mounts => {
                    #[cfg(target_os = "linux")]
                    if self.block_workspace_mounts.iter().any(|mount| !mount.active()) {
                        return Err(CliError::runtime("a block workspace stopped serving"));
                    }
                    if self.workspace_mounts.iter().any(|mount| !mount.active()) {
                        return Err(CliError::runtime("a local workspace mount stopped serving"));
                    }
                    if let Some(err) = self.services.iter().find_map(|owner| owner.terminal_worker_error(exit_on_failure)) {
                        return Err(CliError::runtime(format!("branch worker failed ({})", err.code.as_str())));
                    }
                }
                () = async {
                    if let Some(timer) = &mut reports {
                        timer.tick().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    if let Err(error) = self.report_workers(cache, status, true) {
                        let _ = writeln!(std::io::stderr(), "{error}");
                    }
                }
            }
        }
    }

    pub(super) fn report_workers(
        &self,
        cache: Option<&ServerCache>,
        status: Option<&super::worker_status::StatusFile>,
        log: bool,
    ) -> Result<(), CliError> {
        let reports: Vec<_> = self
            .services
            .iter()
            .filter_map(|owner| owner.worker_report(cache))
            .collect();
        if log {
            for report in &reports {
                eprintln!("{report}");
            }
        }
        if let Some(status) = status {
            status.publish(false, &reports)?;
        }
        Ok(())
    }

    pub(super) async fn shutdown(
        &mut self,
        status: Option<&super::worker_status::StatusFile>,
    ) -> Result<(), CliError> {
        let mut first = None;
        let mut reports = Vec::new();
        while let Some(owner) = self.services.pop() {
            let (result, report) = owner.finish().await;
            reports.extend(report);
            if let Err(err) = result {
                first.get_or_insert(err);
            }
        }
        if let Some(status) = status
            && let Err(err) = status.publish(true, &reports)
        {
            first.get_or_insert(err);
        }
        first.map_or(Ok(()), Err)
    }

    pub(super) async fn register(&mut self, mut start: Startup<'_>) -> Result<(), CliError> {
        let mut standby_scopes = BTreeSet::new();
        for cfg in &start.config.branch_cache_standbys {
            if !id(&cfg.partition) || !standby_scopes.insert((&cfg.partition, &cfg.repository)) {
                return Err(CliError::usage("invalid or duplicate standby cache scope"));
            }
            let cache = start
                .cache
                .ok_or_else(|| CliError::usage("standby cache binding requires a server cache"))?;
            let authority = ConcurrentBackingId::from_hex(&cfg.authority)?;
            let worker = RemoteWorker::connect(
                cfg.source.dial(start.path, false).await?,
                cfg.source.drive.clone(),
                &cfg.repository,
                &cfg.name,
                cfg.branch_id,
                authority,
            )
            .await?;
            self.standby_caches.push(
                cache
                    .repository(
                        &cfg.partition,
                        &cfg.repository,
                        &cfg.repository,
                        authority,
                        Arc::new(worker),
                    )
                    .await?,
            );
        }
        let mut pending = BTreeSet::new();
        for (partition, definition) in &start.snapshot.partitions {
            for (drive, d) in &definition.drives {
                if is_branch(&d.driver)? && d.driver.get("mount_revision").is_none() {
                    pending.insert((partition.clone(), drive.clone()));
                }
            }
        }
        let mut seen = BTreeSet::new();
        for cfg in &start.config.branch_repositories {
            if cfg.path.as_os_str().is_empty() || !seen.insert(&cfg.repository) {
                return Err(bad());
            }
            let path = relative(start.path, &cfg.path);
            if cfg.exclusive_coordinator {
                self.coordinator_locks.push(lock_coordinator(&path)?);
            }
            let packed = match &cfg.backing {
                Backing::Sqlite => None,
                Backing::Packed { path: dir } => {
                    let dir = relative(start.path, dir);
                    if !dir.is_dir() {
                        return Err(CliError::runtime("packed backing unavailable"));
                    }
                    Some(PackedBlockStore::open_local(dir, PackOptions::default())?)
                }
                Backing::PackedS3 {
                    bucket,
                    region,
                    prefix,
                } => {
                    let s3 = AwsS3Config {
                        bucket: bucket.clone(),
                        region: region.clone(),
                    };
                    Some(
                        PackedBlockStore::new(
                            s3.build_store()?,
                            prefix.clone(),
                            true,
                            PackOptions::default(),
                        )?
                        .with_publication_directory(&path)?,
                    )
                }
            };
            if let Some(blocks) = packed {
                let repo = Repository::open_with(&path, blocks.clone()).await?;
                if let Some(cache) = start.cache {
                    if repo.repository_id() != cfg.repository {
                        return Err(bad());
                    }
                    let cached = cache
                        .repository(
                            &cfg.partition,
                            &cfg.repository,
                            &cfg.repository,
                            repo.authority(),
                            Arc::new(blocks),
                        )
                        .await?;
                    self.local(
                        &mut start,
                        cfg,
                        Repository::open_with(path, cached).await?,
                        &mut pending,
                    )
                    .await?;
                } else {
                    self.local(&mut start, cfg, repo, &mut pending).await?;
                }
            } else {
                self.local(&mut start, cfg, Repository::open(path).await?, &mut pending)
                    .await?;
            }
        }
        for cfg in &start.config.branch_workers {
            if !pending.remove(&(cfg.partition.clone(), cfg.drive.clone())) {
                return Err(bad());
            }
            self.worker(&mut start, cfg).await?;
        }
        if !pending.is_empty() {
            return Err(bad());
        }
        Ok(())
    }

    async fn local<B: BlockStore + Clone + 'static>(
        &mut self,
        start: &mut Startup<'_>,
        cfg: &RepositoryConfig,
        repo: Repository<B>,
        pending: &mut BTreeSet<(String, String)>,
    ) -> Result<(), CliError> {
        if repo.repository_id() != cfg.repository {
            return Err(bad());
        }
        let drives = &start
            .snapshot
            .partitions
            .get(&cfg.partition)
            .ok_or_else(bad)?
            .drives;
        let service = Arc::new(BranchService::new(
            repo.clone(),
            &cfg.partition,
            start.catalog.clone(),
            start.authenticator.clone(),
        ));
        self.services.push(service.clone());
        let mut bindings = cfg.writers.len() + cfg.views.len();
        let mut matched = false;
        for (drive, definition) in drives {
            let d = &definition.driver;
            if !is_branch(d)? || d["repository"] != cfg.repository {
                continue;
            }
            if d.get("mount_revision").is_some() {
                matched = true;
                continue;
            }
            if !pending.remove(&(cfg.partition.clone(), drive.clone())) {
                return Err(bad());
            }
            matched = true;
            match d["kind"].as_str() {
                Some("branch_control") => start
                    .dispatcher
                    .register_branch_control(drive, service.clone())
                    .map_err(CliError::runtime)?,
                Some("branch_worker") => {
                    let selector = format!("{}#{}", d["name"].as_str().ok_or_else(bad)?, d["id"]);
                    start
                        .dispatcher
                        .register_branch_worker(&cfg.partition, drive, repo.clone(), &selector)
                        .await
                        .map_err(|_| {
                            CliError::runtime("worker must bind a current writable branch")
                        })?;
                }
                Some("branch") => {
                    if let Some(writer) = cfg.writers.get(drive) {
                        let settings = options(writer.deferred)?;
                        let result = match (&writer.journal, &writer.writeback) {
                            (None, None) => {
                                service
                                    .register_checkout(start.dispatcher, drive, settings)
                                    .await
                            }
                            (journal, upload) => {
                                let durability = match journal {
                                    Some(path) if path.as_os_str().is_empty() => return Err(bad()),
                                    Some(path) => {
                                        Durability::LocalJournal(relative(start.path, path))
                                    }
                                    None => Durability::Memory,
                                };
                                let writeback = upload
                                    .as_ref()
                                    .unwrap_or(&UploadConfig::default())
                                    .settings(durability)?;
                                service
                                    .register_writeback(
                                        start.dispatcher,
                                        drive,
                                        settings,
                                        writeback,
                                    )
                                    .await
                            }
                        };
                        result.map_err(|err| {
                            CliError::runtime(format!("cannot open branch writer ({})", err.code))
                        })?;
                        if writer.deferred || writer.journal.is_some() || writer.writeback.is_some() {
                            start
                                .dispatcher
                                .require_exclusive_writeback(&cfg.partition, drive)
                        } else {
                            start
                                .dispatcher
                                .require_exclusive_session(&cfg.partition, drive)
                        }
                        .map_err(CliError::runtime)?;
                    } else if cfg.views.contains(drive) {
                        service
                            .register_view(start.dispatcher, drive)
                            .await
                            .map_err(|_| CliError::runtime("cannot open pinned branch view"))?;
                    } else {
                        continue;
                    }
                    bindings -= 1;
                }
                _ => return Err(bad()),
            }
        }
        if !matched || bindings != 0 {
            return Err(bad());
        }
        Ok(())
    }

    async fn worker(
        &mut self,
        start: &mut Startup<'_>,
        cfg: &WorkerConfig,
    ) -> Result<(), CliError> {
        validate_worker_lease(cfg.lease_seconds)?;
        if let Some(mountpoint) = &cfg.local_mountpoint
            && (!cfg.workspace || !cfg!(target_os = "linux") || mountpoint.as_os_str().is_empty())
        {
            return Err(CliError::usage(
                "local_mountpoint requires a Linux branch workspace",
            ));
        }
        if cfg.local_block_device.is_some()
            && (cfg.local_mountpoint.is_none() || !cfg!(target_os = "linux"))
        {
            return Err(CliError::usage(
                "local_block_device requires a Linux local_mountpoint",
            ));
        }
        if cfg.local_block_map && cfg.local_block_device.is_none() {
            return Err(CliError::usage(
                "local_block_map requires local_block_device",
            ));
        }
        if cfg.workspace && cfg.writeback.is_none() {
            return Err(CliError::usage(
                "branch workspace requires bounded writeback",
            ));
        }
        if let Some(warmup) = &cfg.cache_warmup {
            if start.cache.is_none() {
                return Err(CliError::usage(
                    "branch cache warmup requires a server cache",
                ));
            }
            warmup.validate()?;
        }
        let definition = &start
            .snapshot
            .partitions
            .get(&cfg.partition)
            .and_then(|p| p.drives.get(&cfg.drive))
            .ok_or_else(bad)?
            .driver;
        if definition["kind"] != "branch" {
            return Err(bad());
        }
        let repository = definition["repository"].as_str().ok_or_else(bad)?;
        let name = definition["name"].as_str().ok_or_else(bad)?;
        let branch_id = definition["id"].as_u64().ok_or_else(bad)?;
        let authority = ConcurrentBackingId::from_hex(&cfg.authority)?;
        let worker = RemoteWorker::connect(
            cfg.source
                .dial(start.path, cfg.local_block_device.is_some())
                .await?,
            cfg.source.drive.clone(),
            repository,
            name,
            branch_id,
            authority,
        )
        .await?;
        if let Some(cache) = start.cache {
            let blocks = cache
                .repository(
                    &cfg.partition,
                    repository,
                    &cfg.drive,
                    authority,
                    Arc::new(worker.clone()),
                )
                .await?;
            self.configure_worker(start, cfg, definition.clone(), worker, blocks)
                .await
        } else {
            self.configure_worker(start, cfg, definition.clone(), worker.clone(), worker)
                .await
        }
    }

    async fn configure_worker<B: BlockStore + 'static>(
        &mut self,
        start: &mut Startup<'_>,
        cfg: &WorkerConfig,
        definition: Value,
        worker: RemoteWorker,
        blocks: B,
    ) -> Result<(), CliError> {
        if let Some(upload) = &cfg.writeback {
            let authority = ConcurrentBackingId::from_hex(&cfg.authority)?;
            let scope = format!("{}#{}", definition["repository"], definition["id"]);
            let queue = WritebackStore::open(
                blocks,
                authority,
                scope,
                upload.settings(Durability::Memory)?,
            )
            .await?;
            self.mount_worker(
                start,
                cfg,
                definition,
                worker,
                queue,
                Some(WritebackStore::status),
            )
            .await
        } else {
            self.mount_worker(start, cfg, definition, worker, blocks, None)
                .await
        }
    }

    async fn mount_worker<B: BlockStore + 'static>(
        &mut self,
        start: &mut Startup<'_>,
        cfg: &WorkerConfig,
        definition: Value,
        worker: RemoteWorker,
        blocks: B,
        queue_status: Option<fn(&B) -> WritebackStatus>,
    ) -> Result<(), CliError> {
        let deferred = cfg.deferred || cfg.writeback.is_some();
        let settings = worker_options(deferred, cfg.lease_seconds)?;
        // A short catalog stall can outlast the local five-second renewal
        // budget. Keep awaiting the exact RPC instead of abandoning a token
        // that may already have committed. Cached read trust stays at 2 s.
        let renewal_wait = settings.lease_ttl / 2;
        let fs = Arc::new(
            ChunkedFs::open_with_backing_probe_and_renewal_wait(
                worker.clone(),
                blocks,
                settings,
                &worker,
                renewal_wait,
            )
            .await?,
        );
        self.services.push(Arc::new(WorkerCheckout {
            fs: fs.clone(),
            queue_status,
            worker,
            partition: cfg.partition.clone(),
            drive: cfg.drive.clone(),
            local: cfg.local_mountpoint.is_some(),
        }));
        if let Some(warmup) = &cfg.cache_warmup {
            let began = std::time::Instant::now();
            let result = tokio::time::timeout(
                Duration::from_millis(warmup.timeout_ms),
                warmup.read(fs.as_ref()),
            )
            .await;
            let (bytes, error) = match result {
                Ok(Ok(bytes)) => (Some(bytes), None),
                Ok(Err(error)) => (None, Some(error.code.as_str())),
                Err(_) => (None, Some("ETIMEDOUT")),
            };
            eprintln!(
                "{}",
                serde_json::json!({
                    "event": "branch_cache_warmup", "drive": cfg.drive, "partition": cfg.partition,
                    "read_bytes": bytes, "error": error, "elapsed_ms": began.elapsed().as_millis(),
                })
            );
            fs.health()?;
        }
        if let Some(mountpoint) = &cfg.local_mountpoint {
            let mountpoint =
                std::fs::canonicalize(relative(start.path, mountpoint)).map_err(|error| {
                    CliError::runtime(format!("cannot resolve local mountpoint: {error}"))
                })?;
            // The native mount is the only consumer of this mutable Drive.
            // Session-based file RPC admission must not expose it in parallel.
            self.local_workspaces.push(LocalWorkspace {
                mountpoint,
                driver: fs,
                #[cfg(target_os = "linux")]
                block_device: cfg.local_block_device.clone(),
                #[cfg(target_os = "linux")]
                block_map: cfg.local_block_map,
            });
            return Ok(());
        }
        start
            .dispatcher
            .register_definition(&cfg.partition, &cfg.drive, definition, fs)
            .map_err(CliError::runtime)?;
        if cfg.workspace {
            start
                .dispatcher
                .require_exclusive_workspace(&cfg.partition, &cfg.drive)
        } else if deferred {
            start
                .dispatcher
                .require_exclusive_writeback(&cfg.partition, &cfg.drive)
        } else {
            start
                .dispatcher
                .require_exclusive_session(&cfg.partition, &cfg.drive)
        }
        .map_err(CliError::runtime)
    }
}

/// A second listener must fail even if it would bind another address.
/// The lock file is deliberately never unlinked. Every replica must see
/// the same inode on the single attached catalog volume.
fn lock_coordinator(path: &Path) -> Result<std::fs::File, CliError> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("coordinator.lock"))
        .map_err(|err| CliError::runtime(format!("cannot open branch coordinator lock: {err}")))?;
    file.try_lock().map_err(|err| match err {
        std::fs::TryLockError::WouldBlock => {
            CliError::runtime("branch coordinator already running (EBUSY)")
        }
        std::fs::TryLockError::Error(err) => {
            CliError::runtime(format!("cannot lock branch coordinator: {err}"))
        }
    })?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::{lock_coordinator, worker_options};
    use std::time::Duration;

    #[test]
    fn worker_lease_configuration_preserves_default_and_read_trust() {
        assert_eq!(
            worker_options(false, None).unwrap().lease_ttl,
            Duration::from_secs(30)
        );
        for seconds in [10, 12, 120] {
            let options = worker_options(true, Some(seconds)).unwrap();
            assert_eq!(options.lease_ttl, Duration::from_secs(seconds));
            assert_eq!(options.read_lease_cache_window, Duration::from_secs(2));
            assert!(options.writeback);
        }
        for seconds in [0, 9, 121, u64::MAX] {
            assert!(worker_options(false, Some(seconds)).is_err());
        }
    }

    #[test]
    fn coordinator_lock_excludes_same_directory_and_survives_restart() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let first = lock_coordinator(a.path()).unwrap();
        assert!(lock_coordinator(a.path()).is_err());
        let _other_repository = lock_coordinator(b.path()).unwrap();
        drop(first);
        let _replacement = lock_coordinator(a.path()).unwrap();
        assert!(a.path().join("coordinator.lock").is_file());
    }
}
