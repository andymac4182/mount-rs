//! Runtime driver selection and native mount lifecycle for the mount-rs CLI.

use std::fmt::{self, Display, Formatter};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use mount_rs_auto::{AutoMount, AutoMountError, AutoMountOptions, AutoTransport};
use mount_rs_core::versioning::VolumeId;
use mount_rs_core::{ErrorCode, FsDriver, FsError, Loopback, Result as FsResult};
use mount_rs_http::{DriveConfig as HttpDriveConfig, DriveRegistry, HttpServerOptions};
#[cfg(feature = "observability")]
use mount_rs_observability::{Telemetry, set_global as set_global_telemetry};
use mount_rs_sdk::{
    Filesystem, FilesystemKind, HostOptions, MemoryOptions, SplitOptions, StoreConfig,
};

use crate::color::Color;
use crate::config::{
    ConfigError, DEFAULT_CHUNK_SIZE_BYTES, EnvReference, HttpServiceConfig, StorageProvider,
    load_config, redact_diagnostic, resolve_cli_options, unique_default_owner,
    validate_config_file, validate_owner,
};
use crate::parser::{
    CliOptions, Command, DriverChoice, ParseError, TransportChoice, help_text, parse_args,
    version_text,
};
use crate::stale::{stale_command_line, unmount_stale};
use crate::watch::{WatchOptions, watch_driver};

pub(crate) mod branch;

#[derive(Debug, Clone)]
pub struct CliError {
    code: u8,
    message: String,
    /// The filesystem error this was made from, for a caller that must
    /// tell a held writer lease (`EAGAIN`) from other open failures.
    filesystem: Option<ErrorCode>,
    /// Work this error gave up on is still running; see
    /// [`CliError::abandons_running_work`].
    abandoned: bool,
}

impl CliError {
    pub fn usage(message: impl Into<String>) -> Self {
        Self {
            code: 2,
            message: redact_diagnostic(&message.into()),
            filesystem: None,
            abandoned: false,
        }
    }

    pub fn runtime(message: impl Into<String>) -> Self {
        Self {
            code: 1,
            message: redact_diagnostic(&message.into()),
            filesystem: None,
            abandoned: false,
        }
    }

    /// A runtime failure that leaves work running which may never finish.
    pub(crate) fn abandoning(message: impl Into<String>) -> Self {
        Self {
            abandoned: true,
            ..Self::runtime(message)
        }
    }

    /// Whether the command gave up waiting for work that is still running,
    /// such as a drive shutdown that ran out of time. The process must then
    /// exit without waiting for its tasks or threads: one of them may be
    /// blocked on storage that will never answer.
    pub const fn abandons_running_work(&self) -> bool {
        self.abandoned
    }

    pub const fn exit_code(&self) -> i32 {
        self.code as i32
    }
}

impl Display for CliError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for CliError {}

/// A Ctrl-C (or, on Unix, SIGTERM) listener whose registration is completed before native mount
/// readiness can be reported. Tokio installs the process signal handler on the
/// first poll of `signal::ctrl_c`; merely constructing the future is not
/// sufficient for a caller that may receive SIGINT during mount startup.
pub(crate) struct CtrlCHandler {
    signal: ShutdownFuture,
    pending_signal: bool,
}

type ShutdownFuture = Pin<Box<dyn Future<Output = std::io::Result<StopRequest>> + Send>>;

/// How a stop was asked for, which decides how long the stop may take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopRequest {
    /// Ctrl-C, Ctrl-Break, SIGTERM or SIGINT: nothing ends the process
    /// while it stops, so the drain and the drive shutdown each get their
    /// configured limits.
    Unbounded,
    /// A Windows console close or system shutdown: Windows ends the process
    /// about five seconds after the event, whatever it is doing, so the
    /// whole stop must fit in this budget.
    Deadline(Duration),
}

/// The console control events Windows delivers to a console process.
#[cfg_attr(not(windows), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConsoleEvent {
    CtrlC,
    CtrlBreak,
    Close,
    /// Never constructed outside tests: `shutdown_signal` does not listen
    /// for logoff at all, because Tokio's handler would then hold the event
    /// (it never returns from a logoff) instead of letting Windows carry on.
    #[cfg_attr(windows, allow(dead_code))]
    Logoff,
    Shutdown,
}

/// What a stop after a console close or system shutdown may take. Windows
/// ends the process about five seconds after either event; the second left
/// over is for the process to exit after the drives are released.
const WINDOWS_STOP_BUDGET: Duration = Duration::from_secs(4);

/// The stop a console event asks for, if any.
///
/// Logoff is deliberately not a stop: a process running as a service
/// receives it whenever any user signs out.
///
/// Tokio's console handler, which reaches this through the listeners in
/// `shutdown_signal`, does not return to Windows after a close, logoff or
/// shutdown event: it parks its thread. Windows therefore does not end the
/// process when the handler returns, only when the process exits or the
/// five-second limit passes.
#[cfg_attr(not(windows), allow(dead_code))]
const fn console_stop(event: ConsoleEvent) -> Option<StopRequest> {
    match event {
        ConsoleEvent::CtrlC | ConsoleEvent::CtrlBreak => Some(StopRequest::Unbounded),
        ConsoleEvent::Close | ConsoleEvent::Shutdown => {
            Some(StopRequest::Deadline(WINDOWS_STOP_BUDGET))
        }
        ConsoleEvent::Logoff => None,
    }
}

/// Resolve on Ctrl-C, on SIGTERM on Unix, or on the other console stop
/// events on Windows, so supervised servers drain sessions and release
/// ownership leases before exiting.
fn shutdown_signal() -> Result<ShutdownFuture, CliError> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).map_err(io_error)?;
        Ok(Box::pin(async move {
            tokio::select! {
                result = tokio::signal::ctrl_c() => result,
                _ = terminate.recv() => Ok(()),
            }
            .map(|()| StopRequest::Unbounded)
        }))
    }
    #[cfg(windows)]
    {
        // Windows has no SIGTERM. A console process is stopped with Ctrl-C,
        // Ctrl-Break, by closing its console, or by system shutdown, which
        // is also how a Windows container is stopped. Left unhandled, each
        // of the last three ends the process at once, with no drain and the
        // writer lease still held. Windows allows about five seconds after
        // a close or shutdown event before it ends the process regardless;
        // `console_stop` turns those two into a stop with that deadline.
        use tokio::signal::windows::{ctrl_break, ctrl_close, ctrl_shutdown};
        let mut ctrl_break = ctrl_break().map_err(io_error)?;
        let mut ctrl_close = ctrl_close().map_err(io_error)?;
        let mut ctrl_shutdown = ctrl_shutdown().map_err(io_error)?;
        Ok(Box::pin(async move {
            loop {
                let event = tokio::select! {
                    result = tokio::signal::ctrl_c() => {
                        result?;
                        ConsoleEvent::CtrlC
                    }
                    _ = ctrl_break.recv() => ConsoleEvent::CtrlBreak,
                    _ = ctrl_close.recv() => ConsoleEvent::Close,
                    _ = ctrl_shutdown.recv() => ConsoleEvent::Shutdown,
                };
                if let Some(stop) = console_stop(event) {
                    return Ok(stop);
                }
            }
        }))
    }
    #[cfg(not(any(unix, windows)))]
    {
        Ok(Box::pin(async {
            tokio::signal::ctrl_c()
                .await
                .map(|()| StopRequest::Unbounded)
        }))
    }
}

impl CtrlCHandler {
    pub(crate) async fn install() -> Result<Self, CliError> {
        let mut signal = shutdown_signal()?;
        let received = poll_signal_registration(signal.as_mut()).await?;
        if received {
            return Err(CliError::runtime(
                "received SIGINT before native mount startup completed",
            ));
        }
        Ok(Self {
            signal,
            pending_signal: false,
        })
    }

    pub(crate) async fn wait(&mut self) -> Result<(), CliError> {
        self.wait_for_stop().await.map(|_| ())
    }

    /// Wait for a stop and say how it was asked for.
    pub(crate) async fn wait_for_stop(&mut self) -> Result<StopRequest, CliError> {
        if self.pending_signal {
            // Only `rearm` leaves a signal pending, and only the mount
            // commands rearm, which give every stop the same treatment.
            self.pending_signal = false;
            return Ok(StopRequest::Unbounded);
        }
        self.signal.as_mut().await.map_err(io_error)
    }

    pub(crate) async fn rearm(&mut self) -> Result<(), CliError> {
        let mut signal = shutdown_signal()?;
        // Poll once before reporting that another Ctrl-C can be received.
        // A signal during registration remains ready for the next wait.
        let received = poll_signal_registration(signal.as_mut()).await?;
        self.signal = signal;
        self.pending_signal = received;
        Ok(())
    }
}

/// Poll a signal future exactly once. `false` means the listener returned
/// `Pending`, which is the registration acknowledgement; `true` means a
/// signal arrived during the initial poll and startup should stop.
async fn poll_signal_registration<F, T>(mut signal: Pin<&mut F>) -> Result<bool, CliError>
where
    F: Future<Output = std::io::Result<T>> + ?Sized,
{
    std::future::poll_fn(|context| {
        Poll::Ready(match signal.as_mut().poll(context) {
            Poll::Pending => Ok(false),
            Poll::Ready(result) => result.map(|_| true).map_err(io_error),
        })
    })
    .await
}

impl From<ParseError> for CliError {
    fn from(error: ParseError) -> Self {
        Self::usage(format!("{}\ntry --help", error.message()))
    }
}

impl From<ConfigError> for CliError {
    fn from(error: ConfigError) -> Self {
        Self::usage(format!("{}\ntry --help", error.message()))
    }
}

impl From<FsError> for CliError {
    fn from(error: FsError) -> Self {
        Self {
            filesystem: Some(error.code),
            ..Self::runtime(error.to_string())
        }
    }
}

#[derive(Clone)]
pub(crate) struct DriverRuntime {
    backend: Backend,
    #[cfg(feature = "observability")]
    telemetry: Telemetry,
}

#[derive(Clone)]
enum Backend {
    Local(Arc<Filesystem>),
    Remote(Arc<RemoteRuntime>),
}

/// A remote HTTP session client plus the keepalive worker that holds its
/// server-side session open.
struct RemoteRuntime {
    filesystem: mount_rs_remote::RemoteFs,
    stop: tokio::sync::watch::Sender<bool>,
    worker: crate::joined::JoinedTask<FsError>,
}

impl RemoteRuntime {
    fn new(filesystem: mount_rs_remote::RemoteFs) -> Self {
        let (stop, receiver) = tokio::sync::watch::channel(false);
        let worker_fs = filesystem.clone();
        let worker = crate::joined::JoinedTask::spawn(
            async move { worker_fs.run_keepalive(receiver).await },
            || FsError::new(ErrorCode::Eio).with_syscall("keepalive"),
        );
        Self {
            filesystem,
            stop,
            worker,
        }
    }

    async fn shutdown(&self) -> FsResult<()> {
        let _ = self.stop.send(true);
        // A caller cancelled here has taken nothing: the worker stays owned
        // by `self`, so the next caller joins it and `Drop` can abort it.
        let result = self.worker.join().await;
        // Cleanup is attempted even when refreshing failed.
        let close = self.filesystem.shutdown().await;
        result.and(close)
    }
}

impl Drop for RemoteRuntime {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.worker.abort();
        // Unexpected drop cannot await session cleanup; server expiry owns it.
    }
}

/// Optional process-shared resources for served drives.
#[derive(Clone, Default)]
struct SharedResources {
    disk_budget: Option<mount_rs_sdk::DiskCacheBudget>,
    metadata_pool: Option<mount_rs_sdk::TidbStorePool>,
    block_pool: Option<mount_rs_sdk::TidbStorePool>,
    sqlite_pool: Option<mount_rs_sdk::SqliteWorkerPool>,
}

// Keep large block transfers out of the connection budget used for lease
// renewal and metadata commits, even when the connection variable is the same.
type TidbPools = std::collections::BTreeMap<String, mount_rs_sdk::TidbStorePool>;

#[derive(Default)]
struct HttpTidbPools {
    metadata: TidbPools,
    blocks: TidbPools,
}

fn http_tidb_pool(
    pools: &mut TidbPools,
    limit: Option<usize>,
    provider: Option<&StorageProvider>,
) -> Result<Option<mount_rs_sdk::TidbStorePool>, CliError> {
    let (Some(limit), Some(StorageProvider::Tidb { connection, .. })) = (limit, provider) else {
        return Ok(None);
    };
    let pool = match pools.entry(connection.name.clone()) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
            mount_rs_sdk::TidbStorePool::new(&resolve_storage_env(connection)?, limit)?,
        ),
    };
    Ok(Some(pool.clone()))
}

fn use_tidb_pool(store: &mut StoreConfig, pool: Option<mount_rs_sdk::TidbStorePool>) {
    if let (
        Some(pool),
        StoreConfig::Tidb {
            volume_key,
            durable,
            ..
        },
    ) = (pool, &mut *store)
    {
        *store = StoreConfig::TidbShared {
            pool,
            volume_key: std::mem::take(volume_key),
            durable: *durable,
        };
    }
}

pub(crate) fn drive_sqlite_pool(
    databases: usize,
    workers: usize,
    wal: bool,
) -> Result<Option<mount_rs_sdk::SqliteWorkerPool>, CliError> {
    if workers == 0 {
        return Err(CliError::usage("sqlite_workers must be positive"));
    }
    if wal && databases == 0 {
        return Err(CliError::usage(
            "sqlite_wal requires a SQLite drive provider",
        ));
    }
    // Keep the dedicated single-connection path for small deployments.
    if !wal && databases <= workers {
        return Ok(None);
    }
    Ok(Some(mount_rs_sdk::SqliteWorkerPool::for_databases(
        workers, databases, wal,
    )?))
}

// Construct the selected future in a separate frame. In unoptimized builds,
// building each alternative inline can reserve stack space for every arm
// throughout polling. Nested command and drive opens then exhaust the 1 MiB
// Windows main stack. This runs once per command or split-store open.
fn startup_future<F: Future>(build: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(build())
}

impl DriverRuntime {
    pub(crate) async fn open(options: &CliOptions, uid: u32, gid: u32) -> Result<Self, CliError> {
        Self::open_inner(options, uid, gid, None, SharedResources::default()).await
    }

    pub(crate) async fn open_with_block_decorator(
        options: &CliOptions,
        uid: u32,
        gid: u32,
        decorator: Option<&dyn mount_rs_sdk::BlockStoreDecorator>,
        sqlite_pool: Option<mount_rs_sdk::SqliteWorkerPool>,
    ) -> Result<Self, CliError> {
        Self::open_inner(
            options,
            uid,
            gid,
            decorator,
            SharedResources {
                sqlite_pool,
                ..SharedResources::default()
            },
        )
        .await
    }

    async fn open_inner(
        options: &CliOptions,
        uid: u32,
        gid: u32,
        decorator: Option<&dyn mount_rs_sdk::BlockStoreDecorator>,
        shared: SharedResources,
    ) -> Result<Self, CliError> {
        #[cfg(feature = "observability")]
        let telemetry = mount_rs_observability::global();
        if let Some(remote) = &options.remote {
            let credential = resolve_storage_env(&remote.token)?;
            let filesystem = mount_rs_remote::RemoteFs::connect(
                &remote.server,
                &remote.volume,
                &credential,
                Duration::from_millis(remote.timeout_ms),
            )
            .await?;
            return Ok(Self {
                backend: Backend::Remote(Arc::new(RemoteRuntime::new(filesystem))),
                #[cfg(feature = "observability")]
                telemetry,
            });
        }
        let filesystem = match options.driver {
            DriverChoice::Remote => {
                return Err(CliError::usage("remote driver requires configuration"));
            }
            DriverChoice::Memory => Filesystem::memory(MemoryOptions {
                uid,
                gid,
                ..MemoryOptions::default()
            }),
            DriverChoice::Host => {
                let root = options
                    .root
                    .as_deref()
                    .map(expand_path)
                    .unwrap_or(std::env::current_dir().map_err(io_error)?);
                Filesystem::host(
                    root,
                    HostOptions {
                        read_only: options.read_only,
                    },
                )
            }
            DriverChoice::Sqlite => {
                let database = options
                    .database
                    .as_deref()
                    .ok_or_else(|| CliError::usage("--driver sqlite requires --database <path>"))?;
                match &shared.sqlite_pool {
                    Some(pool) => Filesystem::sqlite_with_pool(expand_path(database), pool).await?,
                    None => Filesystem::sqlite(expand_path(database)).await?,
                }
            }
            DriverChoice::SplitStore => {
                let mut split = split_options(options, uid, gid)?;
                if let Some(pool) = &shared.sqlite_pool {
                    for store in [&mut split.metadata, &mut split.blocks] {
                        if let StoreConfig::Sqlite { path } = store {
                            *store = StoreConfig::SqliteShared {
                                path: std::mem::take(path),
                                pool: pool.clone(),
                            };
                        }
                    }
                }
                use_tidb_pool(&mut split.metadata, shared.metadata_pool);
                use_tidb_pool(&mut split.blocks, shared.block_pool);
                let storage = options.storage.as_deref();
                let runtime = storage.and_then(|storage| storage.runtime);
                match (decorator, runtime) {
                    (Some(decorator), _) => {
                        startup_future(|| Filesystem::split_with_block_decorator(split, decorator))
                            .await?
                    }
                    (None, None) => startup_future(|| Filesystem::split(split)).await?,
                    (None, Some(policies)) => {
                        let storage = storage.expect("runtime policies come from storage");
                        let mut budget = shared.disk_budget.unwrap_or_default();
                        if storage.disk_cache_layout != mount_rs_sdk::DiskCacheLayout::Auto {
                            budget = budget.with_layout(storage.disk_cache_layout);
                        }
                        if storage.verify_backing_blocks {
                            startup_future(|| {
                                Filesystem::split_with_verified_blocks(
                                    split,
                                    policies,
                                    storage.disk_cache.clone(),
                                    budget,
                                )
                            })
                            .await?
                        } else if let Some(cache) = storage.disk_cache.clone() {
                            startup_future(|| {
                                Filesystem::split_with_disk_cache_budget(
                                    split, policies, cache, budget,
                                )
                            })
                            .await?
                        } else {
                            startup_future(|| Filesystem::split_with_runtime(split, policies))
                                .await?
                        }
                    }
                }
            }
        };

        if options.driver == DriverChoice::Sqlite {
            let driver = {
                #[cfg(feature = "observability")]
                {
                    filesystem.driver_with_telemetry(telemetry.clone())
                }
                #[cfg(not(feature = "observability"))]
                {
                    filesystem.driver()
                }
            };
            configure_sqlite_root_owner(&driver, options, uid, gid).await?;
        }
        Ok(Self {
            backend: Backend::Local(Arc::new(filesystem)),
            #[cfg(feature = "observability")]
            telemetry,
        })
    }

    pub(crate) fn driver(&self) -> Arc<dyn FsDriver> {
        match &self.backend {
            Backend::Remote(remote) => Arc::new(remote.filesystem.clone()),
            Backend::Local(filesystem) => {
                #[cfg(feature = "observability")]
                {
                    filesystem.driver_with_telemetry(self.telemetry.clone())
                }
                #[cfg(not(feature = "observability"))]
                {
                    filesystem.driver()
                }
            }
        }
    }

    pub(crate) async fn shutdown(&self) -> FsResult<()> {
        match &self.backend {
            Backend::Local(filesystem) => filesystem.shutdown().await,
            Backend::Remote(remote) => remote.shutdown().await,
        }
    }

    fn local(&self) -> Option<&Arc<Filesystem>> {
        match &self.backend {
            Backend::Local(filesystem) => Some(filesystem),
            Backend::Remote(_) => None,
        }
    }

    fn is_memory(&self) -> bool {
        self.local()
            .is_some_and(|filesystem| filesystem.kind() == FilesystemKind::Memory)
    }

    #[cfg(feature = "observability")]
    fn telemetry(&self) -> Telemetry {
        self.telemetry.clone()
    }
}

fn split_options(options: &CliOptions, uid: u32, gid: u32) -> Result<SplitOptions, CliError> {
    if let Some(storage) = &options.storage {
        if let Some(owner) = &storage.owner {
            validate_owner(owner)?;
        }
        return Ok(SplitOptions {
            metadata: sdk_store_config(&storage.metadata)?,
            blocks: sdk_store_config(&storage.blocks)?,
            chunk_size_bytes: storage.chunk_size_bytes,
            owner: storage.owner.clone().unwrap_or_else(unique_default_owner),
            lease_ttl: storage
                .lease_ttl_ms
                .map(Duration::from_millis)
                .unwrap_or_else(|| Duration::from_secs(30)),
            concurrent_writes: storage.concurrent_writes,
            inode_updates: storage.inode_updates,
            delegated: storage.delegated,
            checkout_path: storage.checkout_path.clone(),
            writeback: storage.writeback,
            uid,
            gid,
            umask: 0,
        });
    }

    let (metadata, blocks) = match (&options.database, &options.blocks) {
        (None, None) => (StoreConfig::Memory, StoreConfig::Memory),
        (Some(metadata), Some(blocks)) => (
            StoreConfig::Sqlite {
                path: expand_path(metadata),
            },
            StoreConfig::Sqlite {
                path: expand_path(blocks),
            },
        ),
        _ => {
            return Err(CliError::usage(
                "splitstore needs both --database <metadata.db> and --blocks <blocks.db>, or neither for volatile storage",
            ));
        }
    };
    Ok(SplitOptions {
        metadata,
        blocks,
        chunk_size_bytes: DEFAULT_CHUNK_SIZE_BYTES,
        owner: unique_default_owner(),
        lease_ttl: Duration::from_secs(30),
        concurrent_writes: false,
        inode_updates: false,
        delegated: false,
        checkout_path: None,
        writeback: false,
        uid,
        gid,
        umask: 0,
    })
}

fn sdk_store_config(provider: &StorageProvider) -> Result<StoreConfig, CliError> {
    match provider {
        StorageProvider::Memory => Ok(StoreConfig::Memory),
        StorageProvider::Local { path } => Ok(StoreConfig::Local { path: path.clone() }),
        StorageProvider::LocalJournal {
            directory,
            block_max_bytes,
            reuse_after_bytes,
            paired_checkpoints,
            expected_volume_id,
        } => Ok(StoreConfig::LocalJournal {
            directory: directory.clone(),
            block_max_bytes: *block_max_bytes,
            reuse_after_bytes: *reuse_after_bytes,
            paired_checkpoints: *paired_checkpoints,
            expected_volume_id: *expected_volume_id,
        }),
        StorageProvider::Sqlite { path } => Ok(StoreConfig::Sqlite { path: path.clone() }),
        StorageProvider::Pglite {
            connection,
            volume_key,
            durable,
        } => Ok(StoreConfig::Pglite {
            connection: resolve_storage_env(connection)?,
            volume_key: volume_key.clone(),
            durable: *durable,
        }),
        StorageProvider::Tidb {
            connection,
            volume_key,
            durable,
        } => Ok(StoreConfig::Tidb {
            connection: resolve_storage_env(connection)?,
            volume_key: volume_key.clone(),
            durable: *durable,
        }),
        StorageProvider::FoundationDb {
            cluster_file,
            volume_key,
            durable,
            lease_authority,
        } => Ok(StoreConfig::FoundationDb {
            cluster_file: cluster_file.clone(),
            volume_key: volume_key.clone(),
            durable: *durable,
            lease_authority: lease_authority.clone(),
        }),
        StorageProvider::R2 {
            endpoint,
            bucket,
            prefix,
            access_key_id,
            secret_access_key,
            durable,
        } => Ok(StoreConfig::R2 {
            endpoint: endpoint.clone(),
            bucket: bucket.clone(),
            prefix: prefix.clone(),
            access_key_id: resolve_storage_env(access_key_id)?,
            secret_access_key: resolve_storage_env(secret_access_key)?,
            durable: *durable,
        }),
        StorageProvider::RustFs {
            endpoint,
            bucket,
            region,
            prefix,
            access_key_id,
            secret_access_key,
            durable,
        } => Ok(StoreConfig::RustFs {
            endpoint: endpoint.clone(),
            bucket: bucket.clone(),
            region: region.clone(),
            prefix: prefix.clone(),
            access_key_id: resolve_storage_env(access_key_id)?,
            secret_access_key: resolve_storage_env(secret_access_key)?,
            durable: *durable,
        }),
        StorageProvider::AwsS3 {
            bucket,
            region,
            prefix,
            durable,
        } => Ok(StoreConfig::AwsS3 {
            bucket: bucket.clone(),
            region: region.clone(),
            prefix: prefix.clone(),
            durable: *durable,
        }),
    }
}

fn resolve_storage_env(reference: &EnvReference) -> Result<String, CliError> {
    std::env::var(&reference.name)
        .map_err(|_| CliError::runtime(format!("missing environment variable {}", reference.name)))
}

/// Configure the ownership metadata of the virtual SQLite root before a
/// native mount is created. This intentionally goes through FsDriver only:
/// the provider remains responsible for persistence, and the host SQLite
/// database file is never chmod/chowned by the CLI.
async fn configure_sqlite_root_owner(
    driver: &Arc<dyn FsDriver>,
    options: &CliOptions,
    uid: u32,
    gid: u32,
) -> Result<(), CliError> {
    let configured = match (options.root_uid, options.root_gid) {
        (Some(uid), Some(gid)) => Some((uid, gid)),
        (None, None) => None,
        _ => {
            return Err(CliError::usage(
                "sqlite root ownership requires both uid and gid",
            ));
        }
    };
    let stats = driver.stat("/").await?;
    let desired = configured.unwrap_or((uid, gid));
    if stats.uid == desired.0 && stats.gid == desired.1 {
        return Ok(());
    }

    if options.read_only {
        return Err(CliError::runtime(format!(
            "read-only SQLite mount would need virtual root ownership {}:{} -> {}:{}, refusing to mutate persisted metadata; use matching driver.uid and driver.gid or a writable explicit migration",
            stats.uid, stats.gid, desired.0, desired.1
        )));
    }
    if configured.is_none() {
        return Err(CliError::runtime(format!(
            "SQLite virtual root is owned by {}:{}, but this process requests {}:{}; set driver.uid and driver.gid for an explicit writable ownership migration",
            stats.uid, stats.gid, uid, gid
        )));
    }

    driver.chown("/", desired.0, desired.1).await?;
    Ok(())
}

/// Parse and execute the CLI. Only the mount command reaches native
/// transport code; help, version, and probe remain safe in ordinary tests.
pub async fn run<I, S>(args: I) -> Result<(), CliError>
where
    I: IntoIterator<Item = S>,
    S: Into<std::ffi::OsString>,
{
    #[cfg(feature = "observability")]
    initialize_telemetry();

    match parse_args(args)? {
        Command::Branch(command) => startup_future(|| branch::run(*command)).await,
        Command::Help => {
            println!("{}", help_text(Color::from_env()));
            Ok(())
        }
        Command::Version => {
            println!("{}", version_text());
            Ok(())
        }
        Command::Probe => {
            println!(
                "{}",
                render_probe(&mount_rs_auto::probe_transports(), Color::from_env())
            );
            Ok(())
        }
        Command::ValidateConfig(path) => {
            if crate::remote::is_remote(&path)? {
                crate::remote::validate(&path)?;
            } else {
                validate_config_file(&path)?;
            }
            println!("valid config: {}", path.display());
            Ok(())
        }
        Command::EnrollDirectoryOwnership {
            config,
            expected_revision,
        } => {
            let split = directory_ownership_options(&config)?;
            let backing =
                startup_future(|| Filesystem::enroll_directory_ownership(split, expected_revision))
                    .await?;
            println!(
                "enrolled MRC3 directory ownership at revision {expected_revision} with backing ID {}",
                backing.to_hex()
            );
            Ok(())
        }
        Command::DirectoryOwnershipStatus { config } => {
            let split = directory_ownership_options(&config)?;
            let state = startup_future(|| Filesystem::directory_ownership_state(split)).await?;
            println!("{}", render_directory_ownership_state(&state)?);
            Ok(())
        }
        Command::RecoverDirectoryOwnership {
            config,
            root,
            expected_fence,
        } => {
            let split = directory_ownership_options(&config)?;
            startup_future(|| Filesystem::recover_directory_ownership(split, root, expected_fence))
                .await?;
            println!("recovered directory {root} at expected fence {expected_fence}");
            Ok(())
        }
        Command::MigrateConcurrentBacking {
            config,
            expected_revision,
        } => {
            startup_future(|| migrate_concurrent_backing_command(&config, expected_revision)).await
        }
        Command::ReenrollSqliteConcurrentBacking {
            config,
            expected_revision,
            expected_volume_id,
        } => {
            startup_future(|| {
                reenroll_sqlite_concurrent_backing_command(
                    &config,
                    expected_revision,
                    &expected_volume_id,
                )
            })
            .await
        }
        Command::SdkSelfTest { config, reopen } => {
            startup_future(|| sdk_self_test_command(config.as_deref(), reopen)).await
        }
        Command::ServeHttp(path) => startup_future(|| serve_http_command(&path)).await,
        Command::BranchRemote(path) => startup_future(|| crate::remote::control(&path)).await,
        Command::BranchWorkerStatus(path) => crate::remote::branch_worker_status(&path),
        Command::ServeRemote(path) => startup_future(|| crate::remote::serve(&path)).await,
        Command::MountRemote(path) => startup_future(|| crate::remote::mount(&path)).await,
        Command::CatalogApply(path) => startup_future(|| crate::remote::apply(&path)).await,
        Command::Mount(options) => {
            if let Some(path) = &options.config
                && crate::remote::is_remote(path)?
            {
                if options.overrides != crate::parser::CliOverrides::default()
                    || !options.also_mountpoints.is_empty()
                {
                    return Err(CliError::usage(
                        "remote mounts configure mount options and Drives in the config file",
                    ));
                }
                return startup_future(|| crate::remote::mount(path)).await;
            }
            let options = resolve_cli_options(options)?;
            startup_future(|| mount_command(options)).await
        }
    }
}

#[cfg(feature = "observability")]
fn initialize_telemetry() {
    if mount_rs_observability::global().is_enabled() {
        return;
    }
    let telemetry = Telemetry::from_env("mount-rs-cli");
    if telemetry.is_enabled() {
        set_global_telemetry(telemetry);
    }
}

fn render_directory_ownership_state(
    state: &Option<mount_rs_core::delegation::DelegationState>,
) -> Result<String, CliError> {
    serde_json::to_string_pretty(state).map_err(|error| {
        CliError::runtime(format!("cannot render directory ownership status: {error}"))
    })
}

fn directory_ownership_options(config_path: &Path) -> Result<SplitOptions, CliError> {
    let options = resolve_cli_options(CliOptions {
        config: Some(config_path.to_path_buf()),
        ..CliOptions::default()
    })?;
    if options.driver != DriverChoice::SplitStore
        || !options
            .storage
            .as_ref()
            .is_some_and(|storage| storage.delegated)
    {
        return Err(CliError::usage(
            "directory ownership commands require explicit ownership_mode 'shared'",
        ));
    }
    let (uid, gid) = effective_identity();
    split_options(&options, uid, gid)
}

/// Perform the offline protocol migration using the SDK's storage path. This
/// command prepares SQLite view directories for physical path checks, without
/// constructing a filesystem driver or starting a native transport.
async fn migrate_concurrent_backing_command(
    config_path: &Path,
    expected_revision: u64,
) -> Result<(), CliError> {
    let raw = CliOptions {
        config: Some(config_path.to_path_buf()),
        ..CliOptions::default()
    };
    let options = resolve_cli_options(raw)?;
    if options.driver != DriverChoice::SplitStore
        || !options
            .storage
            .as_ref()
            .is_some_and(|storage| storage.concurrent_writes && !storage.delegated)
    {
        return Err(CliError::usage(
            "migrate-concurrent-backing requires a splitstore config with concurrent_writes=true",
        ));
    }
    let mountpoints = requested_mountpoints(&options)?;
    if concurrent_sqlite_backing_requested(&options) {
        prepare_mountpoints_before_driver(&options, &mountpoints, true).await?;
    }
    let (uid, gid) = effective_identity();
    let split = split_options(&options, uid, gid)?;
    let backing = Filesystem::migrate_concurrent_backing(split, expected_revision).await?;
    println!(
        "migrated MRC1 to MRC2 at revision {expected_revision} with backing ID {}",
        backing.to_hex()
    );
    Ok(())
}

async fn reenroll_sqlite_concurrent_backing_command(
    config_path: &Path,
    expected_revision: u64,
    expected_volume_id: &str,
) -> Result<(), CliError> {
    let raw = CliOptions {
        config: Some(config_path.to_path_buf()),
        ..CliOptions::default()
    };
    let options = resolve_cli_options(raw)?;
    if options.driver != DriverChoice::SplitStore
        || !options
            .storage
            .as_ref()
            .is_some_and(|storage| storage.concurrent_writes && !storage.delegated)
    {
        return Err(CliError::usage(
            "reenroll-sqlite-concurrent-backing requires a splitstore config with concurrent_writes=true",
        ));
    }
    let mountpoints = requested_mountpoints(&options)?;
    prepare_mountpoints_before_driver(&options, &mountpoints, true).await?;
    let (uid, gid) = effective_identity();
    let split = split_options(&options, uid, gid)?;
    let expected_volume = VolumeId::new(expected_volume_id.to_owned())?;
    let backing = Filesystem::reenroll_trusted_unstamped_sqlite_mrc1(
        split,
        expected_revision,
        expected_volume,
    )
    .await?;
    println!(
        "reenrolled old SQLite MRC1 metadata as MRC2 at revision {expected_revision} with backing ID {}",
        backing.to_hex()
    );
    Ok(())
}

/// Exercise the public Rust SDK through the actual CLI binary without
/// requiring a native mount helper. This is intentionally a separate command
/// from the native mount lifecycle: it proves the CLI constructs a filesystem
/// through `mount-rs-sdk`, performs real driver I/O, and releases provider
/// resources before an optional durable reopen.
async fn sdk_self_test_command(config_path: Option<&Path>, reopen: bool) -> Result<(), CliError> {
    let raw = CliOptions {
        config: config_path.map(Path::to_owned),
        ..CliOptions::default()
    };
    let options = resolve_cli_options(raw)?;
    if reopen && !supports_sdk_reopen(&options) {
        return Err(CliError::usage(
            "sdk-self-test --reopen requires a durable host, sqlite, or splitstore provider",
        ));
    }

    let (uid, gid) = effective_identity();
    let runtime = DriverRuntime::open(&options, uid, gid).await?;
    let path = format!(
        "/.mount-rs-rust-sdk-self-test-{}-{}.bin",
        std::process::id(),
        unique_default_owner()
    );
    let expected = b"mount-rs Rust SDK CLI self-test payload\0";
    let patch = b"partial";
    let patch_offset = 3_u64;
    let final_length = expected.len() - 2;
    let mut expected_final = expected.to_vec();
    expected_final[patch_offset as usize..patch_offset as usize + patch.len()]
        .copy_from_slice(patch);
    expected_final.truncate(final_length);
    let view = Loopback::from_arc(runtime.driver());
    let result = async {
        view.write_file(&path, expected).await?;
        let handle = view.open(&path, "r+", 0o666).await?;
        let result = async {
            let written = handle.write(patch, Some(patch_offset)).await?;
            if written != patch.len() {
                return Err(FsError::new(ErrorCode::Eio)
                    .with_syscall("sdk-self-test")
                    .with_message("Rust SDK CLI partial write length mismatch"));
            }
            handle.sync().await
        }
        .await;
        handle.close().await?;
        result?;
        view.truncate(&path, final_length as u64).await?;
        let actual = view.read_file(&path).await?;
        if actual != expected_final {
            return Err(FsError::new(ErrorCode::Eio)
                .with_syscall("sdk-self-test")
                .with_message("Rust SDK CLI partial/truncate readback mismatch"));
        }
        view.syncfs().await?;
        if !reopen {
            view.unlink(&path).await?;
            view.syncfs().await?;
        }
        Ok::<(), FsError>(())
    }
    .await;
    let shutdown = runtime.shutdown().await;
    result.map_err(CliError::from)?;
    shutdown.map_err(CliError::from)?;

    if reopen {
        let reopened = DriverRuntime::open(&options, uid, gid).await?;
        let reopened_view = Loopback::from_arc(reopened.driver());
        let result = async {
            let actual = reopened_view.read_file(&path).await?;
            if actual != expected_final {
                return Err(FsError::new(ErrorCode::Eio)
                    .with_syscall("sdk-self-test")
                    .with_message("Rust SDK CLI reopen partial/truncate readback mismatch"));
            }
            reopened_view.unlink(&path).await?;
            reopened_view.syncfs().await
        }
        .await;
        let shutdown = reopened.shutdown().await;
        result.map_err(CliError::from)?;
        shutdown.map_err(CliError::from)?;
        println!(
            "sdk self-test passed: Rust SDK wrote, shut down, reopened, and read {} (driver={})",
            path,
            options.driver.as_str()
        );
    } else {
        println!(
            "sdk self-test passed: Rust SDK wrote and read {} (driver={})",
            path,
            options.driver.as_str()
        );
    }
    Ok(())
}

fn supports_sdk_reopen(options: &CliOptions) -> bool {
    match options.driver {
        DriverChoice::Memory | DriverChoice::Remote => false,
        DriverChoice::Host | DriverChoice::Sqlite => true,
        DriverChoice::SplitStore => options.storage.as_deref().map_or(
            options.database.is_some() && options.blocks.is_some(),
            |storage| {
                !matches!(&storage.metadata, StorageProvider::Memory)
                    || !matches!(&storage.blocks, StorageProvider::Memory)
            },
        ),
    }
}

/// The storage `/readyz` keeps an eye on for a drive, where the drive does
/// not notice by itself that it has gone: the root of a `host` drive and
/// the database of a `sqlite` drive. A split-store drive reports its own
/// health, and a `memory` drive has no storage to lose.
fn checked_storage(
    options: &CliOptions,
) -> Result<Option<crate::storage_check::Storage>, CliError> {
    use crate::storage_check::Storage;
    Ok(match options.driver {
        DriverChoice::Host => Some(Storage::Directory(match options.root.as_deref() {
            Some(root) => expand_path(root),
            None => std::env::current_dir().map_err(io_error)?,
        })),
        DriverChoice::Sqlite => options
            .database
            .as_deref()
            .map(|database| Storage::File(expand_path(database))),
        DriverChoice::Memory | DriverChoice::SplitStore | DriverChoice::Remote => None,
    })
}

#[cfg(unix)]
fn http_file_identity(path: &Path) -> Result<Option<(u64, u64)>, CliError> {
    use std::os::unix::fs::MetadataExt;
    match std::fs::metadata(path) {
        Ok(info) => Ok(Some((info.dev(), info.ino()))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_error(error)),
    }
}

/// The static check only sees path spellings. Resolve symlinks including
/// dangling targets, then check existing files by identity on Unix. Never
/// open and close another descriptor here: that can drop SQLite's locks.
fn check_http_sqlite_files(
    http: &HttpServiceConfig,
) -> Result<std::collections::BTreeSet<PathBuf>, CliError> {
    if !http.require_distinct_sqlite_files {
        return Ok(Default::default());
    }
    let mut names = std::collections::BTreeMap::new();
    #[cfg(unix)]
    let mut files = std::collections::BTreeMap::new();
    for drive in &http.drives {
        let conflict = |other: &str| {
            CliError::usage(format!(
                "require_distinct_sqlite_files found a SQLite database or sidecar shared by drives '{}' and '{other}'",
                drive.id
            ))
        };
        for path in drive.driver.sqlite_paths() {
            let database = canonical_mountpoint_candidate(&expand_path(path))?;
            for name in crate::config::sqlite_file_names(&database) {
                // The parent is already resolved. A sidecar can itself
                // name a symlink, even before its target has been created.
                let name = if name.is_symlink() {
                    let target = canonical_mountpoint_candidate(&name)?;
                    // SQLite may recreate the sidecar as a regular file.
                    // Reserve both spellings for later token rotations.
                    if let Some(other) = names.insert(name, drive.id.as_str()) {
                        return Err(conflict(other));
                    }
                    target
                } else {
                    name
                };
                #[cfg(unix)]
                if let Some(key) = http_file_identity(&name)?
                    && let Some(other) = files.insert(key, drive.id.as_str())
                {
                    return Err(conflict(other));
                }
                if let Some(other) = names.insert(name, drive.id.as_str()) {
                    return Err(conflict(other));
                }
            }
        }
    }
    if names.is_empty() {
        return Ok(Default::default());
    }
    // A reloaded token file is opened and closed independently. Keep
    // it clear of SQLite's locks and the sidecars SQLite can replace.
    for drive in &http.drives {
        let crate::config::TokenSource::File(path) = &drive.token else {
            continue;
        };
        let conflict = |other: &str| {
            CliError::usage(format!(
                "require_distinct_sqlite_files found the token file of drive '{}' at a SQLite database or sidecar of drive '{other}'",
                drive.id
            ))
        };
        let name = canonical_mountpoint_candidate(path)?;
        if let Some(other) = names.get(&name) {
            return Err(conflict(other));
        }
        #[cfg(unix)]
        if let Some(key) = http_file_identity(&name)?
            && let Some(other) = files.get(&key)
        {
            return Err(conflict(other));
        }
    }
    // Keep the names for reloads. SQLite can remove and recreate
    // journals between polls, and the OS can reuse their inodes.
    Ok(names.into_keys().collect())
}

/// Keep each journal private even when another drive exports a host
/// directory. Resolve existing parents before opening any drive, then
/// recheck after creation (including case folding on macOS). Use path
/// components for ancestry so volume-1 and volume-10 are independent.
fn check_http_storage_paths(
    http: &HttpServiceConfig,
) -> Result<std::collections::BTreeSet<PathBuf>, CliError> {
    let mut reserved = check_http_sqlite_files(http)?;
    let mut journals = std::collections::BTreeSet::new();
    let conflict = || {
        CliError::usage(
            "a local journal directory must be separate from other volumes, host roots, caches, databases and tokens",
        )
    };
    for drive in &http.drives {
        if let Some(StorageProvider::LocalJournal { directory, .. }) =
            drive.driver.storage.as_ref().map(|s| &s.metadata)
            && !journals.insert(canonical_mountpoint_candidate(directory)?)
        {
            return Err(conflict());
        }
    }
    if journals.is_empty() {
        return Ok(reserved);
    }
    let inside = |path: &Path| path.ancestors().any(|part| journals.contains(part));
    if journals.iter().filter_map(|dir| dir.parent()).any(inside)
        || reserved.iter().any(|path| inside(path))
    {
        return Err(conflict());
    }
    let check_root = |path: &Path| -> Result<PathBuf, CliError> {
        let root = canonical_mountpoint_candidate(path)?;
        // Descendants are contiguous after their parent in Path order.
        if inside(&root)
            || journals
                .range(root.clone()..)
                .next()
                .is_some_and(|p| p.starts_with(&root))
        {
            return Err(conflict());
        }
        Ok(root)
    };
    for drive in &http.drives {
        if let Some(root) = &drive.driver.root {
            // Credentials for any drive must stay outside exported
            // directories, including across subsequent rotations.
            reserved.insert(check_root(&expand_path(root))?);
        }
        if let Some(storage) = &drive.driver.storage {
            if let Some(cache) = &storage.disk_cache {
                check_root(&cache.root)?;
            }
            if let StorageProvider::Local { path } = &storage.blocks {
                check_root(path)?;
            }
        }
        if !http.require_distinct_sqlite_files {
            for path in drive.driver.sqlite_paths() {
                let db = canonical_mountpoint_candidate(&expand_path(path))?;
                for file in crate::config::sqlite_file_names(&db) {
                    if inside(&file)
                        || (file.is_symlink() && inside(&canonical_mountpoint_candidate(&file)?))
                    {
                        return Err(conflict());
                    }
                }
            }
        }
    }
    for dir in journals {
        // Protect against replacement tokens pointing into a volume,
        // including hard links to either durable file.
        reserved.insert(dir.join("metadata.log"));
        reserved.insert(dir.join("blocks.pack"));
        reserved.insert(dir);
    }
    let protected = |path: &Path| path.ancestors().any(|part| reserved.contains(part));
    for drive in &http.drives {
        let crate::config::TokenSource::File(path) = &drive.token else {
            continue;
        };
        // Check the file and the location where an operator would
        // replace a symlink to a secret manager's current version.
        if protected(&canonical_mountpoint_candidate(path)?)
            || (path.is_symlink()
                && protected(&canonical_mountpoint_candidate(
                    path.parent().unwrap_or(Path::new(".")),
                )?))
        {
            return Err(CliError::usage(
                "keep the token file outside every local journal directory and HTTP host root",
            ));
        }
    }
    Ok(reserved)
}

struct HttpOpen<'a> {
    id: &'a str,
    options: CliOptions,
    shared: SharedResources,
}

/// Apply block settings to one handle. The direct open and any later
/// failover open use the same settings, without changing other drives.
fn http_drive_pool(
    drive: &crate::config::HttpDriveConfig,
    shared: Option<&mount_rs_sdk::SqliteWorkerPool>,
) -> Result<Option<mount_rs_sdk::SqliteWorkerPool>, CliError> {
    if drive.sqlite_block_page_bytes.is_none() && drive.sqlite_block_max_bytes.is_none() {
        return Ok(shared.cloned());
    }
    let mut pool = match shared {
        Some(pool) => pool.clone(),
        // Small rollback deployments normally use dedicated connections.
        // Pool only the drive with a configured block limit in that case.
        None => mount_rs_sdk::SqliteWorkerPool::new(drive.driver.sqlite_connections())?,
    };
    if let Some(bytes) = drive.sqlite_block_page_bytes {
        pool = pool.with_block_page_bytes(bytes)?;
    }
    if let Some(bytes) = drive.sqlite_block_max_bytes {
        pool = pool.with_block_max_bytes(bytes)?;
    }
    Ok(Some(pool))
}

/// Complete the entire batch before returning an error or observing a
/// shutdown signal. A successful open owns a writer lease even when a
/// sibling failed first. Retain every success under its own drive ID so
/// shutdown can release them all in reverse configuration order.
async fn open_http_batch<'a>(
    pending: &mut Vec<HttpOpen<'a>>,
    opened: &mut Vec<(&'a str, DriverRuntime)>,
    uid: u32,
    gid: u32,
    journal_tasks: bool,
) -> Result<(), CliError> {
    if pending.len() == 1 {
        let HttpOpen {
            id,
            options,
            shared,
        } = pending.pop().expect("one pending open");
        let runtime = DriverRuntime::open_inner(&options, uid, gid, None, shared).await?;
        opened.push((id, runtime));
        return Ok(());
    }
    // Opening a SQLite file and running migrations can block. Keep
    // the runtime available for lease renewals on already-open drives.
    let mut jobs = Vec::with_capacity(pending.len());
    for HttpOpen {
        id,
        options,
        shared,
    } in pending.drain(..)
    {
        // Local journals already hand disk I/O to their own workers.
        let job = if journal_tasks {
            tokio::spawn(async move {
                DriverRuntime::open_inner(&options, uid, gid, None, shared).await
            })
        } else {
            tokio::task::spawn_blocking(move || {
                tokio::runtime::Handle::current()
                    .block_on(DriverRuntime::open_inner(&options, uid, gid, None, shared))
            })
        };
        jobs.push((id, job));
    }
    let mut failure = None;
    for (id, job) in jobs {
        match job.await {
            Ok(Ok(runtime)) => opened.push((id, runtime)),
            Ok(Err(error)) => {
                failure.get_or_insert(error);
            }
            Err(_) => {
                failure.get_or_insert_with(|| {
                    CliError::runtime(format!("open task failed for HTTP drive '{id}'"))
                });
            }
        }
    }
    failure.map_or(Ok(()), Err)
}

async fn serve_http_command(config_path: &Path) -> Result<(), CliError> {
    let spec = load_config(config_path)?;
    let http = spec.http.as_ref().ok_or_else(|| {
        CliError::usage(format!(
            "config {} does not contain an http section",
            config_path.display()
        ))
    })?;
    let reserved = check_http_storage_paths(http)?;
    let (uid, gid) = effective_identity();
    #[cfg(feature = "observability")]
    let mut server_options = http_server_options(http, mount_rs_observability::global());
    #[cfg(not(feature = "observability"))]
    let mut server_options = http_server_options(http);
    let access_log = if http.access_log {
        Some(crate::access_log::JsonAccessLog::stderr().map_err(io_error)?)
    } else {
        None
    };
    // The metrics are counted from what the access log is told, whether
    // or not that log is written. The listener is bound before any drive
    // is opened, so that an address in use costs nothing to back out of;
    // it is kept until the command returns.
    let metrics = http
        .metrics
        .map(|_| mount_rs_http::HttpMetrics::new(env!("CARGO_PKG_VERSION")));
    let _metrics_listener = match (http.metrics, &metrics) {
        (Some(config), Some(metrics)) => {
            let listener = mount_rs_http::MetricsServer::start(
                config.listen,
                config.allow_non_loopback,
                Arc::clone(metrics),
            )
            .await
            .map_err(|error| CliError::runtime(format!("metrics listener: {error}")))?;
            let record = serde_json::json!({
                "event": "http_metrics_listening",
                "address": listener.local_addr().to_string(),
            });
            let _ = writeln!(std::io::stderr().lock(), "{record}");
            Some(listener)
        }
        _ => None,
    };
    let mut logs: Vec<Arc<dyn mount_rs_http::AccessLog>> = Vec::new();
    if let Some(log) = &access_log {
        logs.push(Arc::clone(log) as Arc<dyn mount_rs_http::AccessLog>);
        if let Some(metrics) = &metrics {
            let log = Arc::clone(log);
            metrics.observe_access_log_dropped(move || log.dropped_lines());
        }
    }
    if let Some(metrics) = &metrics {
        logs.push(Arc::clone(metrics) as Arc<dyn mount_rs_http::AccessLog>);
    }
    server_options.access_log = if logs.len() > 1 {
        Some(Arc::new(mount_rs_http::AccessLogs(logs)))
    } else {
        logs.pop()
    };
    let mut runtimes = Vec::with_capacity(http.drives.len());
    let mut registry = DriveRegistry::new();
    let mut sessions = crate::http_sessions::Sessions::new(http.max_request_bytes, http.sessions)?;
    let disk_budget = http
        .disk_cache_budget
        .map(|limits| {
            let mut budget =
                mount_rs_sdk::DiskCacheBudget::new(limits.workers, limits.fill_copies)?
                    .with_segment_bytes(limits.segment_bytes)
                    .with_layout(limits.layout)
                    .with_hot_bytes(limits.hot_bytes)
                    .with_background_read_fills(limits.background_read_fills);
            if let Some(limit) = limits.open_files {
                budget = budget.with_open_files(limit);
            }
            if limits.io_uring {
                budget.with_io_uring()
            } else {
                Ok(budget)
            }
        })
        .transpose()?;
    let databases: usize = http
        .drives
        .iter()
        .map(|drive| drive.driver.sqlite_connections())
        .sum();
    let sqlite_pool = drive_sqlite_pool(databases, http.sqlite_workers, http.sqlite_wal)?;

    let mut tidb_pools = HttpTidbPools::default();
    // The probes stay live until the server has drained.
    let mut storage_checks = crate::storage_check::StorageChecks::new();
    let mut configured_drives = Vec::with_capacity(http.drives.len());
    // The drives whose token is a file, which is read again while the
    // server runs.
    let mut token_files = Vec::new();
    let token_index = http.require_distinct_tokens.then(Arc::default);
    for drive in &http.drives {
        let mut assignment = crate::token_reload::TokenAssignment::new(token_index.clone());
        let invalid_drive = |error: &dyn std::fmt::Display| {
            CliError::usage(format!("invalid HTTP drive '{}': {error}", drive.id))
        };
        // Every check of the drive's token reads `tokens`: the file routes,
        // the session routes, and the owner in a forwarding cluster. A
        // reload of a token file replaces the set for all of them at once.
        const SESSION_CLIENT: &str = "configured-volume-client";
        let (tokens, credentials) = match &drive.token {
            crate::config::TokenSource::Env(variable) => {
                let token = std::env::var(&variable.name).map_err(|_| {
                    CliError::runtime(format!("missing environment variable {}", variable.name))
                })?;
                let tokens = assignment
                    .install(vec![token.clone()])
                    .map_err(|error| invalid_drive(&error))?;
                let credentials = if http.remote_sessions {
                    Some(mount_rs_cluster::SessionCredentials::new(vec![(
                        SESSION_CLIENT.into(),
                        token,
                    )])?)
                } else {
                    None
                };
                (tokens, credentials)
            }
            crate::config::TokenSource::File(path) => {
                // With sessions, a file is valid only if the session routes
                // accept each of its tokens, at startup and at each reload.
                let loaded =
                    crate::token_reload::LoadedTokens::load(path, http.remote_sessions, assignment)
                        .map_err(|error| invalid_drive(&error))?;
                let tokens = loaded.tokens();
                token_files.push((drive.id.clone(), loaded));
                // Each token of the file is a client of its own, so a
                // session belongs to the token that made it and is out of
                // reach once the file no longer lists that token.
                let credentials = if http.remote_sessions {
                    Some(mount_rs_cluster::SessionCredentials::for_drive(
                        SESSION_CLIENT,
                        tokens.clone(),
                    )?)
                } else {
                    None
                };
                (tokens, credentials)
            }
        };
        configured_drives.push((drive, tokens, credentials));
    }
    let mut ctrl_c = CtrlCHandler::install().await?;
    // Only a server with a token file takes SIGHUP for itself: without one
    // the signal does what it always did. Kept until the command returns:
    // dropping it stops the reloads.
    let _token_reloader = if token_files.is_empty() {
        None
    } else {
        let poll =
            (http.token_reload_seconds > 0).then(|| Duration::from_secs(http.token_reload_seconds));
        Some(crate::token_reload::TokenReloader::start(
            token_files,
            poll,
            reserved,
        )?)
    };
    let failover = http
        .forwarding
        .as_ref()
        .filter(|config| config.owner && config.failover.is_some());
    let startup = async {
        let mut owned = Vec::new();
        let mut candidates = Vec::new();
        let mut pending = Vec::new();
        let mut registrations = Vec::new();
        // Open private journals concurrently when every drive uses
        // this provider. Other servers keep their SQLite settings.
        let journal_tasks = failover.is_none()
            && http.drives.iter().all(|drive| {
                matches!(
                    drive.driver.storage.as_ref().map(|s| &s.metadata),
                    Some(StorageProvider::LocalJournal { .. })
                )
            });
        let width = if journal_tasks {
            8
        } else {
            http.sqlite_open_parallelism
        };
        for (index, (drive, tokens, credentials)) in configured_drives.into_iter().enumerate() {
            let options = drive.driver.to_options();
            let shared = SharedResources {
                disk_budget: disk_budget.clone(),
                sqlite_pool: http_drive_pool(drive, sqlite_pool.as_ref())?,
                metadata_pool: http_tidb_pool(
                    &mut tidb_pools.metadata,
                    http.tidb_metadata_pool_limit,
                    options.storage.as_ref().map(|storage| &storage.metadata),
                )?,
                block_pool: http_tidb_pool(
                    &mut tidb_pools.blocks,
                    http.tidb_block_pool_limit,
                    options.storage.as_ref().map(|storage| &storage.blocks),
                )?,
            };
            if failover.is_some() {
                // A failover candidate opens a drive only when it takes it
                // over, and may do so many times while the process runs.
                let factory = move || {
                    let (options, shared) = (options.clone(), shared.clone());
                    async move {
                        let opened =
                            DriverRuntime::open_inner(&options, uid, gid, None, shared).await;
                        let runtime = opened.map_err(|error| {
                            FsError::new(error.filesystem.unwrap_or(ErrorCode::Eio))
                                .with_syscall("open drive")
                                .with_message(error.message)
                        })?;
                        runtime.local().cloned().ok_or_else(|| {
                            FsError::new(ErrorCode::Enotsup).with_syscall("open drive")
                        })
                    }
                };
                candidates.push(mount_rs_cluster::FailoverDrive {
                    volume: drive.id.clone(),
                    tokens,
                    sessions: credentials,
                    factory: Arc::new(factory),
                });
                continue;
            }
            registrations.push((drive, tokens, credentials, checked_storage(&options)?));
            pending.push(HttpOpen {
                id: &drive.id,
                options,
                shared,
            });
            if pending.len() < width && index + 1 < http.drives.len() {
                continue;
            }
            let first = runtimes.len();
            open_http_batch(&mut pending, &mut runtimes, uid, gid, journal_tasks).await?;
            if poll_signal_registration(ctrl_c.signal.as_mut()).await? {
                return Err(CliError::runtime(
                    "received shutdown signal during HTTP startup",
                ));
            }
            debug_assert_eq!(registrations.len(), runtimes.len() - first);
            for ((drive, tokens, credentials, storage), (id, runtime)) in
                registrations.drain(..).zip(&runtimes[first..])
            {
                debug_assert_eq!(drive.id, *id);
                if http.forwarding.as_ref().is_some_and(|config| config.owner) {
                    let Some(filesystem) = runtime.local() else {
                        return Err(CliError::usage(
                            "peer owner requires a local splitstore runtime",
                        ));
                    };
                    owned.push((drive.id.clone(), tokens, filesystem.clone(), credentials));
                    continue;
                }
                if let Some(credentials) = credentials {
                    let filesystem = runtime.local().expect("HTTP config rejects remote drivers");
                    sessions.add(&drive.id, credentials, filesystem.clone())?;
                }
                let invalid_drive =
                    |error| CliError::usage(format!("invalid HTTP drive '{}': {error}", drive.id));
                let mut configured =
                    HttpDriveConfig::with_tokens(drive.id.clone(), runtime.driver(), tokens)
                        .map_err(invalid_drive)?;
                if let Some(storage) = storage {
                    configured =
                        configured.with_health_check(storage_checks.add(&drive.id, storage));
                }
                if let Some(metrics) = &metrics {
                    metrics.observe_drive(&configured);
                }
                registry.register(configured).map_err(invalid_drive)?;
            }
        }
        // A case-insensitive filesystem can resolve differently spelled
        // names to the same file only after the first creation.
        if failover.is_none() {
            check_http_storage_paths(http)?;
        }
        storage_checks.start().map_err(io_error)?;
        if let Some(config) = http.forwarding.as_ref().filter(|config| config.owner) {
            let drives = if failover.is_some() {
                // Releasing a drive drains its requests and then shuts it
                // down, each within its own limit.
                crate::http_sessions::OwnedDrives::Candidates {
                    drives: candidates,
                    release_timeout: Duration::from_millis(
                        http.drain_timeout_ms
                            .saturating_add(http.drive_shutdown_timeout_ms),
                    ),
                }
            } else {
                crate::http_sessions::OwnedDrives::Open(owned)
            };
            return crate::http_sessions::start_owner(
                config,
                drives,
                server_options.clone(),
                http.sessions,
                metrics.clone(),
            )
            .await;
        }
        sessions
            .start(registry, server_options.clone(), http.forwarding.as_ref())
            .await
    }
    .await;
    let server = match startup {
        Ok(ready) => ready,
        Err(mut primary) => {
            if let Err(cleanup) = shutdown_runtimes(http, &runtimes, &tidb_pools).await {
                primary
                    .message
                    .push_str(&format!(" (drive rollback failed: {cleanup})"));
                primary.abandoned = cleanup.abandons_running_work();
            }
            return leave_if_abandoned(Err(primary));
        }
    };

    let before_ready = poll_signal_registration(ctrl_c.signal.as_mut()).await;
    if !matches!(before_ready, Ok(false)) {
        let closed = server.close().await;
        let released = shutdown_runtimes(http, &runtimes, &tidb_pools).await;
        leave_if_abandoned(stop_failure(closed, released))?;
        before_ready?;
        return Err(CliError::runtime(
            "received shutdown signal during HTTP startup",
        ));
    }
    let drive_ids = http
        .drives
        .iter()
        .map(|drive| drive.id.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    println!("http listening at {} (drives: {drive_ids})", server.url());
    println!("Press Ctrl-C to stop.");
    if let Err(error) = std::io::stdout().flush() {
        let closed = server.close().await;
        let released = shutdown_runtimes(http, &runtimes, &tidb_pools).await;
        leave_if_abandoned(stop_failure(closed, released))?;
        return Err(io_error(error));
    }

    let mut accept_failures = 0;
    let mut connection_rejections = 0;
    let mut report_listener = || {
        let failures = server.accept_failures();
        if failures != accept_failures {
            // The listener retries by itself, so a failed accept has no
            // corresponding HTTP request or access log.
            accept_failures = failures;
            let record = serde_json::json!({"event":"http_accept_failed", "total":failures});
            let _ = writeln!(std::io::stderr().lock(), "{record}");
        }
        let rejected = server.connection_rejections();
        if rejected != connection_rejections {
            connection_rejections = rejected;
            let record = serde_json::json!({
                "event":"http_connection_limit", "total":rejected, "limit":http.max_connections
            });
            let _ = writeln!(std::io::stderr().lock(), "{record}");
        }
    };
    let signal_result = tokio::select! {
        _ = report_cache_stats(http, &runtimes, &server), if http.cache_report_interval_seconds.is_some() => unreachable!(),
        _ = clear_idle_caches(http,&runtimes,&server), if http.block_cache_idle_seconds.is_some() => unreachable!(),
        result = ctrl_c.wait_for_stop() => result,
        reason = async {
            loop {
                if let Some(reason) = server.failure() { break reason; }
                report_listener();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        } => Err(CliError::runtime(reason)),
    };
    // A console close or system shutdown on Windows leaves only a few
    // seconds before Windows ends the process, drained or not. Then the
    // drain gets half of them and the drives what is left, so the writer
    // lease is released before that happens rather than left to expire.
    let deadline = match signal_result {
        Ok(StopRequest::Deadline(budget)) => Some(StopBudget::start(budget)),
        _ => None,
    };
    // Keep SDK ownership alive through the listener/session drain.
    let closed = match &deadline {
        None => server.close().await,
        Some(budget) => {
            let drain = budget.total / 2;
            match tokio::time::timeout(drain, server.close()).await {
                Ok(closed) => closed,
                // What the drain was still serving is abandoned: the
                // process exits as soon as the drives are released.
                Err(_) => Err(CliError::abandoning(format!(
                    "drain cut short after {} ms: Windows ends the process about 5 s after a console close or system shutdown",
                    drain.as_millis()
                ))),
            }
        }
    };
    // Include any errors after the last poll, even if the client that
    // saw a reset caused an immediate shutdown.
    report_listener();
    if let Some(log) = access_log {
        // The listener has stopped: write out the lines of the last
        // requests before the drives, which may take a while, are closed.
        let limit = deadline
            .as_ref()
            .map_or(Duration::from_secs(2), |_| Duration::from_millis(250));
        let _ = tokio::task::spawn_blocking(move || log.flush(limit)).await;
    }
    // A drain that ran out of time has aborted what it was still serving.
    // Release the drives regardless, so the writer lease is free for the
    // replacement process, and still exit with the failure. A session,
    // handle or forwarded request still in flight is no reason to keep the
    // lease: each drive's shutdown waits for the operations it admitted,
    // then fences the rest, and the process is about to exit anyway.
    // That shutdown is bounded as well: a drive whose storage has stopped
    // answering must not keep the process from exiting.
    let drive_limit = Duration::from_millis(http.drive_shutdown_timeout_ms);
    let drive_limit = deadline
        .as_ref()
        .map_or(drive_limit, |budget| drive_limit.min(budget.remaining()));
    let released = shutdown_runtimes_within(drive_limit, &runtimes, &tidb_pools).await;
    leave_if_abandoned(stop_failure(closed, released))?;
    signal_result?;
    println!("http stopped");
    Ok(())
}

// One timer for the listener, including volumes acquired after startup.
// This future is dropped before draining the listener and releasing leases.
async fn clear_idle_caches(
    config: &HttpServiceConfig,
    runtimes: &[(&str, DriverRuntime)],
    server: &crate::http_sessions::Service,
) {
    let idle = Duration::from_secs(
        config
            .block_cache_idle_seconds
            .expect("idle expiry enabled"),
    );
    let sample = (idle / 4).min(Duration::from_secs(30));
    loop {
        tokio::time::sleep(sample).await;
        let owners = server.failover_filesystems();
        let caches = runtimes
            .iter()
            .filter_map(|(_, runtime)| runtime.local())
            .chain(owners.iter().map(|(_, fs)| fs));
        for (index, fs) in caches.enumerate() {
            fs.clear_idle_block_cache(idle);
            // Give shutdown and other work a turn on a large listener.
            if index % 32 == 31 {
                tokio::task::yield_now().await;
            }
        }
    }
}

async fn report_cache_stats(
    config: &HttpServiceConfig,
    runtimes: &[(&str, DriverRuntime)],
    server: &crate::http_sessions::Service,
) {
    let period = Duration::from_secs(
        config
            .cache_report_interval_seconds
            .expect("reporting enabled"),
    );
    loop {
        tokio::time::sleep(period).await;
        // Drives opened at startup, then the drives a failover candidate
        // owns at this moment (it opens none at startup).
        let open = runtimes
            .iter()
            .filter_map(|(id, runtime)| Some(((*id).to_owned(), runtime.local()?.clone())))
            .chain(server.failover_filesystems());
        for (drive, fs) in open {
            let ram = fs.block_cache_stats().await.map(|s| {
                serde_json::json!({
                    "hits": s.hits, "misses": s.misses, "evictions": s.evictions,
                    "backing_gets_completed": s.backing_gets_completed,
                    "backing_gets_failed": s.backing_gets_failed,
                    "backing_read_bytes": s.backing_read_bytes,
                    "backing_get_nanoseconds": s.backing_get_nanoseconds,
                    "resident_bytes": s.resident_bytes, "resident_entries": s.resident_entries,
                })
            });
            let disk = match fs.disk_cache_stats().await {
                Ok(stats) => stats.map(|s| serde_json::json!({
                    "hits": s.hits, "misses": s.misses, "evictions": s.evictions,
                    "resident_bytes": s.resident_bytes, "resident_entries": s.resident_entries,
                    "io_failures": s.io_failures, "corruptions": s.corruptions, "disabled": s.disabled,
                    "read_admission_nanoseconds": s.read_admission_nanoseconds,
                    "read_dispatch_nanoseconds": s.read_dispatch_nanoseconds,
                    "read_file_nanoseconds": s.read_file_nanoseconds,
                    "read_checksum_nanoseconds": s.read_checksum_nanoseconds,
                    "hybrid": s.hybrid, "hot_hits": s.hot_hits, "descriptor_hits": s.descriptor_hits,
                    "compactions": s.compactions, "compaction_bytes_written": s.compaction_bytes_written,
                    "coalesced_reads": s.coalesced_reads, "skipped_read_fills": s.skipped_read_fills,
                    "duplicate_puts": s.duplicate_puts,
                })),
                Err(error) => Some(serde_json::json!({"error": error.code.as_str()})),
            };
            if ram.is_some() || disk.is_some() {
                let record = serde_json::json!({"event":"mount_cache_stats", "drive":drive, "ram":ram, "disk":disk});
                let _ = tokio::task::spawn_blocking(move || {
                    writeln!(std::io::stderr().lock(), "{record}")
                })
                .await;
            }
        }
    }
}

fn http_server_options(
    config: &HttpServiceConfig,
    #[cfg(feature = "observability")] telemetry: Telemetry,
) -> HttpServerOptions {
    HttpServerOptions {
        host: config.host.clone(),
        allow_non_loopback: config.allow_non_loopback,
        port: config.port,
        max_request_bytes: config.max_request_bytes,
        max_upload_bytes: config.max_upload_bytes,
        max_response_bytes: config.max_response_bytes,
        max_directory_entries: config.max_directory_entries,
        read_chunk_bytes: config.read_chunk_bytes,
        tcp_nodelay: config.tcp_nodelay,
        http2_prior_knowledge: config.http2_prior_knowledge,
        drain_timeout: Duration::from_millis(config.drain_timeout_ms),
        max_connections: config.max_connections,
        request_timeout: Duration::from_millis(config.request_timeout_ms),
        max_buffered_upload_bytes: Some(config.max_buffered_upload_bytes),
        // Set by the caller, which owns the log's writer.
        access_log: None,
        // A server of a forwarding cluster serves by forwarding: one that
        // owns no drive is ready all the same.
        ready_without_drives: config.forwarding.is_some(),
        #[cfg(feature = "observability")]
        telemetry,
    }
}

/// The time a stop with a deadline has, counted from when the stop began.
struct StopBudget {
    total: Duration,
    started: std::time::Instant,
}

impl StopBudget {
    fn start(total: Duration) -> Self {
        Self {
            total,
            started: std::time::Instant::now(),
        }
    }

    /// What is left of the budget, but never less than a quarter of it: a
    /// drive shutdown given no time at all is certain to leave its lease.
    fn remaining(&self) -> Duration {
        self.left_after(self.started.elapsed())
    }

    fn left_after(&self, elapsed: Duration) -> Duration {
        self.total.saturating_sub(elapsed).max(self.total / 4)
    }
}

/// Shut the HTTP drives down in reverse config order, then the pools they
/// share, all within `config.drive_shutdown_timeout_ms`. A timeout reports
/// the drives left and requires immediate exit. See [`CliError::abandons_running_work`].
async fn shutdown_runtimes(
    config: &HttpServiceConfig,
    runtimes: &[(&str, DriverRuntime)],
    pools: &HttpTidbPools,
) -> Result<(), CliError> {
    let limit = Duration::from_millis(config.drive_shutdown_timeout_ms);
    shutdown_runtimes_within(limit, runtimes, pools).await
}

/// Shut the drives down as `shutdown_runtimes` does, within `limit`.
async fn shutdown_runtimes_within(
    limit: Duration,
    runtimes: &[(&str, DriverRuntime)],
    pools: &HttpTidbPools,
) -> Result<(), CliError> {
    let drives = runtimes
        .iter()
        .map(|(id, runtime)| {
            let runtime = runtime.clone();
            (*id, async move { runtime.shutdown().await })
        })
        .collect();
    let pools: Vec<_> = pools
        .metadata
        .values()
        .chain(pools.blocks.values())
        .cloned()
        .collect();
    let pools = async move {
        let mut first_error = None;
        for pool in pools {
            if let Err(error) = pool.close().await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    };
    shutdown_within(limit, drives, pools).await
}

/// Run `drives`' shutdowns one at a time, last first, then `shared`, and
/// give up on whatever is still running when `limit` has passed.
///
/// The first failure is returned once everything has been tried. A drive
/// that ran out of time is not a failure to carry on from: its shutdown is
/// abandoned where it stands, the drives before it are not attempted, and
/// the error names both, so that an incomplete shutdown is never reported
/// as a clean one.
///
/// The shutdowns run on a task of their own. A storage call that blocks its
/// thread instead of yielding (SQLite waiting for a lock, a file on a
/// mount that has stopped answering) then cannot keep this function from
/// noticing that the time is up.
async fn shutdown_within<F>(
    limit: Duration,
    drives: Vec<(&str, F)>,
    shared: impl Future<Output = FsResult<()>> + Send + 'static,
) -> Result<(), CliError>
where
    F: Future<Output = FsResult<()>> + Send + 'static,
{
    let (ids, shutdowns): (Vec<&str>, Vec<F>) = drives.into_iter().unzip();
    // How many drives, counted from the last, have finished shutting down.
    let finished = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let progress = Arc::clone(&finished);
    let mut everything = tokio::spawn(async move {
        let mut first_error = None;
        for shutdown in shutdowns.into_iter().rev() {
            if let Err(error) = shutdown.await {
                first_error.get_or_insert(error);
            }
            progress.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        // Shared pools close only after every volume borrowing them has shut down.
        if let Err(error) = shared.await {
            first_error.get_or_insert(error);
        }
        first_error.map_or(Ok(()), Err)
    });
    match tokio::time::timeout(limit, &mut everything).await {
        Ok(Ok(result)) => result.map_err(CliError::from),
        Ok(Err(stopped)) => Err(CliError::abandoning(format!(
            "drive shutdown did not complete: {stopped}"
        ))),
        Err(_) => {
            // Stops it at its next yield, if it ever yields.
            everything.abort();
            let remaining = ids.len() - finished.load(std::sync::atomic::Ordering::SeqCst);
            let left = match ids[..remaining].split_last() {
                Some((stuck, untried)) => {
                    let mut left = format!("drive '{stuck}' did not finish");
                    if !untried.is_empty() {
                        left.push_str(&format!(
                            " and {} not attempted",
                            untried
                                .iter()
                                .rev()
                                .map(|id| format!("'{id}'"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ));
                    }
                    left
                }
                None => "the shared storage pools did not close".to_owned(),
            };
            Err(CliError::abandoning(format!(
                "drive shutdown timed out after {} ms: {left}; a writer lease not released stays held until it expires, and writeback data not yet flushed may be lost",
                limit.as_millis()
            )))
        }
    }
}

/// Report `error` and end the process at once with its exit code: no
/// runtime shutdown, no destructors and no exit handlers. Any of those can
/// wait on the work that was abandoned: dropping a SQLite-backed drive, for
/// one, joins its storage thread, which is still inside the call that did
/// not return.
pub fn exit_without_waiting(error: &CliError) -> ! {
    eprintln!("mount-rs: {}", Color::from_env().red(error));
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().flush();
    #[cfg(unix)]
    // SAFETY: `_exit` takes no pointers and does not return.
    unsafe {
        libc::_exit(error.exit_code())
    }
    #[cfg(not(unix))]
    std::process::exit(error.exit_code())
}

/// Leave at once, here, when `result` is a failure that abandoned running
/// work: returning it would first drop the drives and the server.
fn leave_if_abandoned(result: Result<(), CliError>) -> Result<(), CliError> {
    if let Err(error) = &result
        && error.abandons_running_work()
    {
        exit_without_waiting(error);
    }
    result
}

/// The failure to exit with after a stop: the listener's, else the drives',
/// except that a drive shutdown which ran out of time is always reported,
/// with the listener's failure in front of it.
fn stop_failure(
    closed: Result<(), CliError>,
    released: Result<(), CliError>,
) -> Result<(), CliError> {
    match (closed, released) {
        (Err(closed), Err(released)) if released.abandons_running_work() => {
            Err(CliError::abandoning(format!("{closed}; {released}")))
        }
        (closed, released) => closed.and(released),
    }
}

async fn mount_command(options: CliOptions) -> Result<(), CliError> {
    crate::config::validate_resolved_options(&options)?;
    let mountpoints = requested_mountpoints(&options)?;
    let preopen_sqlite_path_guard = concurrent_sqlite_backing_requested(&options);
    let shared_view = shared_view_requested(&options);
    let auto_transport = if options.transport == TransportChoice::Auto {
        let probe = mount_rs_auto::probe_transports();
        Some(select_auto_transport(&options, &probe)?)
    } else {
        None
    };
    if shared_view
        && options.transport != TransportChoice::Nfs
        && auto_transport != Some(mount_rs_auto::Transport::Nfs)
    {
        return Err(CliError::usage(
            "shared mounts require NFS; use --transport nfs",
        ));
    }
    let (uid, gid) = effective_identity();
    if preopen_sqlite_path_guard {
        prepare_mountpoints_before_driver(&options, &mountpoints, true).await?;
    }
    let runtime = DriverRuntime::open(&options, uid, gid).await?;
    #[cfg(feature = "observability")]
    let telemetry = runtime.telemetry();

    let bare_driver = runtime.driver();
    if shared_view
        && (!bare_driver.supports_guarded_mutations() || !bare_driver.supports_guarded_reads())
    {
        let _ = runtime.shutdown().await;
        return Err(CliError::usage(
            "shared NFS views require a filesystem with atomic handle identity guards for reads and writes; use --driver memory or --driver splitstore",
        ));
    }
    if !options.empty
        && runtime.is_memory()
        && let Err(error) = seed_readme(Arc::clone(&bare_driver)).await
    {
        let _ = runtime.shutdown().await;
        return Err(error);
    }

    let color = Color::from_env();
    let watched = watch_driver(
        bare_driver,
        WatchOptions::new(
            !options.quiet && options.verbose,
            Color::from_env(),
            !options.quiet,
        ),
    );
    if !preopen_sqlite_path_guard
        && let Err(error) = prepare_mountpoints_before_driver(&options, &mountpoints, false).await
    {
        let _ = runtime.shutdown().await;
        return Err(error);
    }
    let mount_options = native_mount_options(&options, uid);

    let mut ctrl_c = match CtrlCHandler::install().await {
        Ok(handler) => handler,
        Err(error) => {
            let _ = runtime.shutdown().await;
            return Err(error);
        }
    };

    let mut mounted = Vec::with_capacity(mountpoints.len());
    for mountpoint in &mountpoints {
        let mount_future = mount_rs_auto::mount(watched.clone(), mountpoint, mount_options.clone());
        #[cfg(feature = "observability")]
        let mount_result = {
            let mount_path = mountpoint.to_string_lossy().into_owned();
            telemetry
                .observe_result("mount", "mount", Some(&mount_path), mount_future, |_| {
                    Some("mount_error")
                })
                .await
        };
        #[cfg(not(feature = "observability"))]
        let mount_result = mount_future.await;
        let mount = match mount_result {
            Ok(mount) => mount,
            Err(error) => {
                for previous in mounted.iter().rev() {
                    retry_unmount(previous, &mut ctrl_c).await;
                }
                let _ = runtime.shutdown().await;
                return Err(auto_error(error));
            }
        };
        println!(
            "{} {} at {} (source: {})",
            color.green("mounted"),
            transport_name(mount.transport()),
            mount.mountpoint().display(),
            mount.source().unwrap_or("transport-managed")
        );
        println!(
            "From another terminal: ls -l {}",
            mount.mountpoint().display()
        );
        mounted.push(mount);
    }
    if !options.read_only {
        println!(
            "Press Ctrl-C to unmount; requests are {}.",
            if options.quiet {
                "not logged"
            } else {
                "logged below"
            }
        );
    } else {
        println!("Press Ctrl-C to unmount; the mounted view is read-only.");
    }
    for mount in &mounted {
        if let Some(command) = stale_command_line(
            mount.mountpoint(),
            transport_name(mount.transport()),
            current_uid(),
        ) {
            println!(
                "If this process exits without unmounting, clear it with {}.",
                color.bold(command)
            );
        }
    }

    if mounted.len() == 1 {
        wait_for_shutdown(&mounted[0], &mut ctrl_c).await;
    } else {
        wait_for_multiple_nfs_shutdown(&mounted, &mut ctrl_c).await;
    }
    runtime.shutdown().await.map_err(CliError::from)?;
    for mount in &mounted {
        println!(
            "{} at {}",
            color.yellow("unmounted"),
            mount.mountpoint().display()
        );
        if let Some(stats) = session_stats(mount) {
            println!("  {}", color.dim(stats));
        }
    }
    Ok(())
}

pub(crate) async fn prepare_mountpoints_before_driver(
    options: &CliOptions,
    mountpoints: &[PathBuf],
    preopen: bool,
) -> Result<(), CliError> {
    let color = Color::from_env();
    if preopen {
        for mountpoint in mountpoints {
            if mountpoint_is_mounted(mountpoint).await? {
                return Err(CliError::runtime(format!(
                    "EBUSY: concurrent SQLite mountpoint is already mounted: {}",
                    mountpoint.display()
                )));
            }
        }
    }
    for mountpoint in mountpoints {
        if !preopen {
            unmount_stale(mountpoint, current_uid(), color).await;
        }
        std::fs::create_dir_all(mountpoint).map_err(io_error)?;
    }
    // Existing directories resolve case and normalization aliases on macOS.
    // This second check must run before a fresh metadata provider can install
    // its concurrent-mode marker or create a backing database inside a view.
    let canonical_mountpoints = mountpoints
        .iter()
        .map(std::fs::canonicalize)
        .collect::<std::io::Result<Vec<_>>>()
        .map_err(io_error)?;
    check_distinct_mountpoints(&canonical_mountpoints)?;
    validate_concurrent_sqlite_backing_paths(options, mountpoints)
}

pub(crate) async fn mountpoint_is_mounted(target: &Path) -> Result<bool, CliError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let platform = if cfg!(target_os = "macos") {
            mount_rs_nfs::NfsPlatform::Macos
        } else {
            mount_rs_nfs::NfsPlatform::Linux
        };
        let first = mount_rs_nfs::mount_entry_at(target, platform)
            .await
            .map_err(|error| {
                CliError::runtime(format!(
                    "cannot inspect mountpoint before SQLite open: {error}"
                ))
            })?;
        if first.is_some() {
            return Ok(true);
        }
        let Ok(canonical) = std::fs::canonicalize(target) else {
            return Ok(false);
        };
        if canonical == target {
            return Ok(false);
        }
        mount_rs_nfs::mount_entry_at(&canonical, platform)
            .await
            .map(|entry| entry.is_some())
            .map_err(|error| {
                CliError::runtime(format!(
                    "cannot inspect mountpoint before SQLite open: {error}"
                ))
            })
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = target;
        Err(CliError::runtime(
            "cannot verify mounted paths before concurrent SQLite open on this platform",
        ))
    }
}

fn sqlite_single_host_nfs_options(options: &CliOptions) -> Option<mount_rs_nfs::NfsMountOptions> {
    if !options.sqlite_single_host {
        return None;
    }

    let mut nfs = mount_rs_nfs::NfsMountOptions::sqlite_single_host();
    // A transport-specific override is complete, so carry the CLI's common
    // read-only setting into the profile instead of relying on AutoMount's
    // shared-field merge.
    nfs.read_only = options.read_only;
    Some(nfs)
}

fn native_mount_options(options: &CliOptions, uid: u32) -> AutoMountOptions {
    AutoMountOptions {
        transport: if options.transport == TransportChoice::Auto
            && options
                .storage
                .as_ref()
                .is_some_and(|storage| storage.delegated)
        {
            AutoTransport::Fuse
        } else if options.transport == TransportChoice::Auto && shared_view_requested(options) {
            AutoTransport::Nfs
        } else {
            options.transport.into()
        },
        read_only: Some(options.read_only),
        nfs: shared_view_nfs_options(options),
        fuse: Some(mount_rs_auto::MountOptions {
            allow_other: options.allow_other || uid == 0,
            uncached: options.fuse_uncached || options.driver == DriverChoice::Remote,
            ..mount_rs_auto::MountOptions::default()
        }),
        ..AutoMountOptions::default()
    }
}

fn shared_view_nfs_options(options: &CliOptions) -> Option<mount_rs_nfs::NfsMountOptions> {
    let mut nfs = sqlite_single_host_nfs_options(options);
    if !shared_view_requested(options) {
        return nfs;
    }

    let nfs_options = nfs.get_or_insert_with(mount_rs_nfs::NfsMountOptions::default);
    // A complete NFS override must explicitly carry the shared read-only
    // option. Disable client metadata/name caching so another mount's
    // committed namespace becomes visible on the next lookup.
    nfs_options.read_only = options.read_only;
    // Another server can commit between our mutation and its reply. WCC after
    // attributes could then describe a revision whose data this client has
    // never read, so omit the optional WCC fields in shared views.
    nfs_options.server_options.session.shared_concurrent_view = true;
    nfs_options.server_options.session.use_driver_ino = true;
    nfs_options.server_options.session.omit_wcc_attributes = true;
    #[cfg(target_os = "macos")]
    nfs_options
        .mount_options
        .extend(["noac".to_owned(), "nonegnamecache".to_owned()]);
    #[cfg(target_os = "linux")]
    nfs_options
        .mount_options
        .extend(["noac".to_owned(), "lookupcache=none".to_owned()]);
    nfs
}

fn shared_view_requested(options: &CliOptions) -> bool {
    !options.also_mountpoints.is_empty()
        || options
            .storage
            .as_ref()
            .is_some_and(|storage| storage.concurrent_writes && !storage.delegated)
}

fn select_auto_transport(
    options: &CliOptions,
    probe: &mount_rs_auto::AutoProbe,
) -> Result<mount_rs_auto::Transport, CliError> {
    if options
        .storage
        .as_ref()
        .is_some_and(|storage| storage.delegated)
    {
        if probe.fuse.usable {
            return Ok(mount_rs_auto::Transport::Fuse);
        }
        return Err(CliError::runtime(format!(
            "shared directory ownership native mounts require usable FUSE: {}",
            probe
                .fuse
                .reason
                .as_deref()
                .unwrap_or("FUSE is unavailable")
        )));
    }
    if shared_view_requested(options) {
        if probe.nfs.usable {
            return Ok(mount_rs_auto::Transport::Nfs);
        }
        return Err(CliError::runtime(format!(
            "shared mounts require a usable NFS client: {}",
            probe.nfs.reason.as_deref().unwrap_or("NFS is unavailable")
        )));
    }
    probe.chosen.ok_or_else(|| {
        CliError::runtime(
            probe
                .reason
                .clone()
                .unwrap_or_else(|| "no native transport is usable".to_owned()),
        )
    })
}

fn session_stats(mounted: &AutoMount) -> Option<String> {
    match mounted {
        AutoMount::Fuse { mount, .. } => mount.session_stats().map(|stats| {
            format!(
                "session stats: requests={} reads={} writes={} grouped_writes={} peak_write_group={} queued_reads={} peak_pending_reads={} rejected_reads={} interrupted_reads={}",
                stats.requests,
                stats.reads,
                stats.writes,
                stats.grouped_writes,
                stats.peak_write_group,
                stats.queued_reads,
                stats.peak_pending_reads,
                stats.rejected_reads,
                stats.interrupted_reads,
            )
        }),
        AutoMount::P9 { mount, .. } => {
            let stats = mount.connection.session.stats();
            Some(format!(
                "session stats: requests={} replies={} errors={} dropped={} flushed={}",
                stats.requests, stats.replies, stats.errors, stats.dropped, stats.flushed
            ))
        }
        // This follows the upstream CLI: NFS has no client-session close
        // equivalent to the FUSE/9P connection lifecycle.
        AutoMount::Nfs { .. } => None,
    }
}

async fn seed_readme(driver: Arc<dyn FsDriver>) -> Result<(), CliError> {
    const README: &str = include_str!("../../../README.md");
    let handle = driver.open("/README.md", "w", 0o644).await?;
    let result = async {
        let mut written = 0_usize;
        while written < README.len() {
            let count = handle
                .write(
                    README.as_bytes().get(written..).unwrap_or_default(),
                    Some(written as u64),
                )
                .await?;
            if count == 0 || count > README.len() - written {
                return Err(FsError::new(ErrorCode::Eio).with_syscall("write"));
            }
            written += count;
        }
        Ok(())
    }
    .await;
    let close = handle.close().await;
    result.and(close).map_err(CliError::from)
}

async fn wait_for_shutdown(mounted: &AutoMount, ctrl_c: &mut CtrlCHandler) {
    match mounted {
        AutoMount::Fuse { mount, .. } => {
            tokio::select! {
                result = wait_fuse_closed(mount.as_ref()) => {
                    if let Err(error) = result {
                        eprintln!("mount-rs: FUSE close listener failed: {error}");
                    }
                },
                signal = ctrl_c.wait() => {
                    if let Err(error) = signal {
                        eprintln!("mount-rs: SIGINT listener failed: {error}");
                    }
                }
            }
        }
        AutoMount::P9 { mount, .. } => {
            tokio::select! {
                () = mount.wait_closed() => {},
                signal = ctrl_c.wait() => {
                    if let Err(error) = signal {
                        eprintln!("mount-rs: SIGINT listener failed: {error}");
                    }
                }
            }
        }
        AutoMount::Nfs { .. } => loop {
            let shutdown_requested = tokio::select! {
                signal = ctrl_c.wait() => {
                    if let Err(error) = signal {
                        eprintln!("mount-rs: SIGINT listener failed: {error}");
                    }
                    true
                }
                () = tokio::time::sleep(Duration::from_millis(250)) => !mounted.active(),
            };
            if shutdown_requested {
                break;
            }
        },
    }

    // A transport close or SIGINT is a request to detach the mount. Keep its
    // provider and server alive until the transport confirms unmount, even if
    // the signal listener or a host unmount helper fails.
    retry_unmount(mounted, ctrl_c).await;
}

pub(crate) async fn wait_for_multiple_nfs_shutdown(
    mounted: &[AutoMount],
    ctrl_c: &mut CtrlCHandler,
) {
    loop {
        let shutdown_requested = tokio::select! {
            signal = ctrl_c.wait() => {
                if let Err(error) = signal {
                    eprintln!("mount-rs: SIGINT listener failed: {error}");
                }
                true
            }
            () = tokio::time::sleep(Duration::from_millis(250)) => {
                mounted.iter().all(|mount| !mount.active())
            },
        };
        if shutdown_requested {
            break;
        }
    }

    // A single CLI owns one driver and its FoundationDB client. Detach every
    // native mount before shutting that shared driver down.
    for mount in mounted.iter().rev() {
        retry_unmount(mount, ctrl_c).await;
    }
}

pub(crate) async fn retry_unmount(mounted: &AutoMount, ctrl_c: &mut CtrlCHandler) {
    let mut signal_available = true;
    loop {
        match mounted.unmount().await {
            Ok(()) => return,
            Err(error) => {
                eprintln!("mount-rs: unmount failed: {error}; press Ctrl-C to retry");
            }
        }

        if signal_available {
            if let Err(error) = ctrl_c.rearm().await {
                eprintln!("mount-rs: SIGINT listener failed: {error}; retrying unmount on a timer");
                signal_available = false;
            } else if let Err(error) = ctrl_c.wait().await {
                eprintln!("mount-rs: SIGINT listener failed: {error}; retrying unmount on a timer");
                signal_available = false;
            }
        } else {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

async fn wait_fuse_closed(mount: &mount_rs_auto::FuseMount) -> Result<(), CliError> {
    #[cfg(target_os = "linux")]
    {
        mount.wait_closed().await;
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = mount;
        Err(CliError::runtime(
            "the FUSE lifecycle is unavailable on this platform",
        ))
    }
}

fn render_probe(probe: &mount_rs_auto::AutoProbe, color: Color) -> String {
    let selected = probe.chosen.map(transport_name).unwrap_or("none");
    let mut output = format!(
        "platform: {}\npreference: {}\nchosen: {}\n",
        probe.platform,
        probe
            .preference
            .iter()
            .map(|transport| transport_name(*transport))
            .collect::<Vec<_>>()
            .join(", "),
        if probe.chosen.is_some() {
            color.green(selected).to_string()
        } else {
            color.red(selected).to_string()
        }
    );
    for (name, value) in [
        ("fuse", &probe.fuse),
        ("9p", &probe.p9),
        ("nfs", &probe.nfs),
    ] {
        let state = if value.usable {
            color.green("usable").to_string()
        } else {
            format!(
                "{} ({})",
                color.red("unavailable"),
                value.reason.as_deref().unwrap_or("no reason reported")
            )
        };
        output.push_str(&format!("{name}: {state}\n"));
    }
    if let Some(reason) = &probe.reason {
        output.push_str(&format!("reason: {}\n", color.red(reason)));
    }
    output
}

fn auto_error(error: AutoMountError) -> CliError {
    CliError::runtime(error.to_string())
}

fn io_error(error: std::io::Error) -> CliError {
    CliError::runtime(error.to_string())
}

fn resolve_mountpoint(requested: Option<&Path>) -> Result<PathBuf, CliError> {
    let path = requested
        .map(Path::to_owned)
        .or_else(|| std::env::var_os("MOUNT_RS_MOUNTPOINT").map(PathBuf::from))
        .or_else(|| std::env::var_os("MOUNTX_MOUNTPOINT").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("~/mountx"));
    Ok(expand_path(&path))
}

fn requested_mountpoints(options: &CliOptions) -> Result<Vec<PathBuf>, CliError> {
    let mut paths = vec![resolve_mountpoint(options.mountpoint.as_deref())?];
    for additional in &options.also_mountpoints {
        paths.push(resolve_mountpoint(Some(additional))?);
    }
    if paths.len() > 1 {
        // A parent component can resolve through an earlier symlink, so
        // lexical `..` cleanup would silently change the target directory.
        // Keep ordinary single mounts' OS path semantics; require simple
        // paths for a multi-mount command before it touches any directory.
        if let Some(path) = paths.iter().find(|path| {
            path.components()
                .any(|component| component == std::path::Component::ParentDir)
        }) {
            return Err(CliError::usage(format!(
                "multiple mountpoints cannot contain '..': {}",
                path.display()
            )));
        }
        let candidates = paths
            .iter()
            .map(|path| canonical_mountpoint_candidate(path))
            .collect::<Result<Vec<_>, _>>()?;
        check_distinct_mountpoints(&candidates)?;
    }
    validate_concurrent_sqlite_backing_paths(options, &paths)?;
    Ok(paths)
}

fn validate_concurrent_sqlite_backing_paths(
    options: &CliOptions,
    mountpoints: &[PathBuf],
) -> Result<(), CliError> {
    let Some(storage) = options
        .storage
        .as_ref()
        .filter(|storage| storage.concurrent_writes)
    else {
        return Ok(());
    };
    for (role, provider) in [("metadata", &storage.metadata), ("blocks", &storage.blocks)] {
        let StorageProvider::Sqlite { path } = provider else {
            continue;
        };
        let backing = canonical_mountpoint_candidate(&expand_path(path))?;
        for mountpoint in mountpoints {
            let candidate = canonical_mountpoint_candidate(mountpoint)?;
            if path_is_or_below(&backing, &candidate) {
                return Err(CliError::usage(format!(
                    "concurrent SQLite backing {role} path must be outside every mountpoint: {} is under {}",
                    backing.display(),
                    candidate.display()
                )));
            }
        }
    }
    Ok(())
}

fn concurrent_sqlite_backing_requested(options: &CliOptions) -> bool {
    options.storage.as_ref().is_some_and(|storage| {
        storage.concurrent_writes
            && (matches!(storage.metadata, StorageProvider::Sqlite { .. })
                || matches!(storage.blocks, StorageProvider::Sqlite { .. }))
    })
}

pub(crate) fn check_distinct_mountpoints(paths: &[PathBuf]) -> Result<(), CliError> {
    for (index, path) in paths.iter().enumerate() {
        for other in paths.iter().skip(index + 1) {
            if path_is_or_below(path, other) || path_is_or_below(other, path) {
                return Err(CliError::usage(format!(
                    "mountpoints must be distinct and not nested: {} and {}",
                    path.display(),
                    other.display()
                )));
            }
        }
    }
    Ok(())
}

fn path_is_or_below(path: &Path, parent: &Path) -> bool {
    if path.starts_with(parent) {
        return true;
    }
    // An existing ancestor can be the same directory through case folding,
    // Unicode normalization, or a symlink even if its path spelling differs.
    #[cfg(target_os = "macos")]
    if macos_has_mountpoint_inode_in_ancestors(path, parent) {
        return true;
    }
    false
}

#[cfg(target_os = "macos")]
fn macos_has_mountpoint_inode_in_ancestors(path: &Path, parent: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;

    let Ok(mountpoint) = std::fs::metadata(parent) else {
        return false;
    };
    path.ancestors().any(|ancestor| {
        std::fs::metadata(ancestor).is_ok_and(|metadata| {
            metadata.dev() == mountpoint.dev() && metadata.ino() == mountpoint.ino()
        })
    })
}

fn canonical_mountpoint_candidate(path: &Path) -> Result<PathBuf, CliError> {
    let mut symlink_hops = 0;
    canonical_candidate_with_dangling_links(path, &mut symlink_hops)
}

fn canonical_candidate_with_dangling_links(
    path: &Path,
    symlink_hops: &mut usize,
) -> Result<PathBuf, CliError> {
    const MAX_SYMLINK_HOPS: usize = 40;

    let mut ancestor = path;
    let mut missing = Vec::new();
    loop {
        match std::fs::canonicalize(ancestor) {
            Ok(mut canonical) => {
                for name in missing.iter().rev() {
                    if name == ".." {
                        canonical.pop();
                    } else if name != "." {
                        canonical.push(name);
                    }
                }
                return Ok(canonical);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                match std::fs::symlink_metadata(ancestor) {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        *symlink_hops += 1;
                        if *symlink_hops > MAX_SYMLINK_HOPS {
                            return Err(CliError::usage(format!(
                                "too many symlinks in path: {}",
                                path.display()
                            )));
                        }
                        let link = std::fs::read_link(ancestor).map_err(io_error)?;
                        let mut target = if link.is_absolute() {
                            link
                        } else {
                            ancestor
                                .parent()
                                .ok_or_else(|| {
                                    CliError::usage(format!(
                                        "invalid symlink path: {}",
                                        ancestor.display()
                                    ))
                                })?
                                .join(link)
                        };
                        for name in missing.iter().rev() {
                            target.push(name);
                        }
                        return canonical_candidate_with_dangling_links(&target, symlink_hops);
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(io_error(error)),
                }
                let component = ancestor.components().next_back().ok_or_else(|| {
                    CliError::usage(format!("invalid mountpoint: {}", path.display()))
                })?;
                if matches!(
                    component,
                    std::path::Component::RootDir | std::path::Component::Prefix(_)
                ) {
                    return Err(CliError::usage(format!(
                        "invalid mountpoint: {}",
                        path.display()
                    )));
                }
                missing.push(component.as_os_str().to_os_string());
                ancestor = ancestor.parent().ok_or_else(|| {
                    CliError::usage(format!("invalid mountpoint: {}", path.display()))
                })?;
            }
            Err(error) => return Err(io_error(error)),
        }
    }
}

fn expand_path(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    if text == "~" {
        return home_directory();
    }
    if let Some(rest) = text.strip_prefix("~/") {
        return home_directory().join(rest);
    }
    if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    }
}

fn home_directory() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub(crate) fn effective_identity() -> (u32, u32) {
    let uid = std::env::var("SUDO_UID")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(current_uid);
    let gid = std::env::var("SUDO_GID")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(current_gid);
    (uid, gid)
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // SAFETY: getuid has no pointer arguments or retained state.
    unsafe { libc::getuid() as u32 }
}

#[cfg(not(unix))]
const fn current_uid() -> u32 {
    0
}

#[cfg(unix)]
fn current_gid() -> u32 {
    // SAFETY: getgid has no pointer arguments or retained state.
    unsafe { libc::getgid() as u32 }
}

#[cfg(not(unix))]
const fn current_gid() -> u32 {
    0
}

fn transport_name(transport: mount_rs_auto::Transport) -> &'static str {
    match transport {
        mount_rs_auto::Transport::Fuse => "fuse",
        mount_rs_auto::Transport::P9 => "9p",
        mount_rs_auto::Transport::Nfs => "nfs",
    }
}

impl From<TransportChoice> for AutoTransport {
    fn from(value: TransportChoice) -> Self {
        match value {
            TransportChoice::Auto => Self::Auto,
            TransportChoice::Fuse => Self::Fuse,
            TransportChoice::P9 => Self::P9,
            TransportChoice::Nfs => Self::Nfs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{SplitStorageConfig, StorageProvider};
    use crate::parser::parse_args;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn dispatch_and_drive_open_keep_large_child_futures_out_of_line() {
        // A future's size only bounds its stored state. The CLI integration
        // tests exercise the actual nested calls on the Windows main stack.
        let options = CliOptions::default();
        let entry = run(std::env::args_os());
        let drive = DriverRuntime::open(&options, 0, 0);
        for (name, size) in [
            ("dispatch", std::mem::size_of_val(&entry)),
            ("open", std::mem::size_of_val(&drive)),
        ] {
            assert!(size < 16 * 1024, "{name} stores {size} bytes inline");
        }
    }

    type DriveShutdown = Pin<Box<dyn Future<Output = FsResult<()>> + Send>>;

    #[tokio::test]
    async fn tidb_pools_keep_role_and_volume_boundaries() {
        // Seed two independent lazy pools under the same variable name.
        // Selecting an existing entry must not need a connection or an env read.
        let mut pools = HttpTidbPools::default();
        let metadata = mount_rs_sdk::TidbStorePool::new("mysql://localhost/test", 3).unwrap();
        let blocks = mount_rs_sdk::TidbStorePool::new("mysql://localhost/test", 2).unwrap();
        pools.metadata.insert("SAME".into(), metadata.clone());
        pools.blocks.insert("SAME".into(), blocks.clone());
        let provider = StorageProvider::Tidb {
            connection: EnvReference {
                name: "SAME".into(),
            },
            volume_key: "volume-a".into(),
            durable: true,
        };
        let get =
            |pools: &mut TidbPools, limit| http_tidb_pool(pools, limit, Some(&provider)).unwrap();
        assert_eq!(get(&mut pools.blocks, None), None);
        assert_eq!(get(&mut pools.metadata, Some(3)), Some(metadata.clone()));
        assert_eq!(get(&mut pools.blocks, Some(2)), Some(blocks.clone()));
        assert_ne!(metadata, blocks);
        assert_eq!(
            http_tidb_pool(&mut pools.blocks, Some(2), Some(&StorageProvider::Memory)).unwrap(),
            None
        );
        for (key, durable) in [("volume-a", true), ("volume-b", false)] {
            let mut store = StoreConfig::Tidb {
                connection: "mysql://localhost/test".into(),
                volume_key: key.into(),
                durable,
            };
            let original = store.clone();
            use_tidb_pool(&mut store, None);
            assert_eq!(store, original);
            use_tidb_pool(&mut store, get(&mut pools.blocks, Some(2)));
            assert_eq!(
                store,
                StoreConfig::TidbShared {
                    pool: blocks.clone(),
                    volume_key: key.into(),
                    durable,
                }
            );
        }
        shutdown_runtimes_within(Duration::from_secs(5), &[], &pools)
            .await
            .unwrap();
    }

    /// A drive shutdown that records that it ran, and then finishes, fails
    /// or never returns.
    fn drive<'a>(
        id: &'a str,
        order: &Arc<std::sync::Mutex<Vec<String>>>,
        outcome: Option<FsResult<()>>,
    ) -> (&'a str, DriveShutdown) {
        let order = order.clone();
        let name = id.to_owned();
        (
            id,
            Box::pin(async move {
                order.lock().unwrap().push(name);
                match outcome {
                    Some(outcome) => outcome,
                    None => std::future::pending().await,
                }
            }),
        )
    }

    #[tokio::test]
    async fn drives_shut_down_last_first_and_then_the_shared_pools() {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let pools = order.clone();
        let result = shutdown_within(
            Duration::from_secs(30),
            vec![
                drive("a", &order, Some(Ok(()))),
                drive("b", &order, Some(Ok(()))),
                drive("c", &order, Some(Ok(()))),
            ],
            async move {
                pools.lock().unwrap().push("pools".to_owned());
                Ok(())
            },
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(*order.lock().unwrap(), ["c", "b", "a", "pools"]);
    }

    #[tokio::test]
    async fn a_drive_that_fails_to_shut_down_does_not_stop_the_others() {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let error = shutdown_within(
            Duration::from_secs(30),
            vec![
                drive("a", &order, Some(Ok(()))),
                drive("b", &order, Some(Err(FsError::new(ErrorCode::Eio)))),
                drive("c", &order, Some(Err(FsError::new(ErrorCode::Enospc)))),
            ],
            async { Ok(()) },
        )
        .await
        .unwrap_err();
        assert_eq!(*order.lock().unwrap(), ["c", "b", "a"]);
        // The first failure, and an ordinary one: everything was tried.
        assert!(error.to_string().contains("ENOSPC"), "{error}");
        assert_eq!(error.exit_code(), 1);
        assert!(!error.abandons_running_work());
    }

    #[tokio::test]
    async fn a_drive_shutdown_that_runs_out_of_time_is_an_error_naming_what_was_left() {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let pools_closed = Arc::new(AtomicBool::new(false));
        let closed = pools_closed.clone();
        let started = std::time::Instant::now();
        let error = shutdown_within(
            Duration::from_millis(100),
            vec![
                drive("first", &order, Some(Ok(()))),
                drive("second", &order, Some(Ok(()))),
                drive("stuck", &order, None),
                drive("last", &order, Some(Ok(()))),
            ],
            async move {
                closed.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .expect_err("a shutdown that did not finish is never reported as clean");
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert!(started.elapsed() < Duration::from_secs(10));
        // Nothing after the stuck drive ran, the shared pools included:
        // they are still in use by a drive that has not shut down.
        assert_eq!(*order.lock().unwrap(), ["last", "stuck"]);
        assert!(!pools_closed.load(Ordering::SeqCst));
        let message = error.to_string();
        assert!(message.contains("timed out after 100 ms"), "{message}");
        assert!(
            message.contains("drive 'stuck' did not finish"),
            "{message}"
        );
        assert!(
            message.contains("'second', 'first' not attempted"),
            "{message}"
        );
        assert!(!message.contains("'last'"), "{message}");
        assert_eq!(error.exit_code(), 1);
        assert!(error.abandons_running_work());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_drive_shutdown_that_blocks_its_thread_still_runs_out_of_time() {
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let started = std::time::Instant::now();
        let error = shutdown_within(
            Duration::from_millis(100),
            vec![(
                "blocked",
                Box::pin(async move {
                    // What a storage call that never yields looks like.
                    let _ = blocked.recv_timeout(Duration::from_secs(20));
                    Ok(())
                }) as DriveShutdown,
            )],
            async { Ok(()) },
        )
        .await
        .unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the bound waited for the blocked thread: {:?}",
            started.elapsed()
        );
        assert!(
            error.to_string().contains("drive 'blocked' did not finish"),
            "{error}"
        );
        assert!(error.abandons_running_work());
        drop(release);
    }

    #[tokio::test]
    async fn shared_pools_that_do_not_close_in_time_are_named() {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let error = shutdown_within(
            Duration::from_millis(50),
            vec![drive("only", &order, Some(Ok(())))],
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("the shared storage pools did not close"),
            "{error}"
        );
        assert!(error.abandons_running_work());
    }

    #[test]
    fn a_timed_out_drive_shutdown_is_reported_whatever_else_failed() {
        let drain = || CliError::runtime("HTTP server close timed out");
        let drives = || CliError::abandoning("drive shutdown timed out after 5 ms");

        assert!(stop_failure(Ok(()), Ok(())).is_ok());
        let error = stop_failure(Err(drain()), Ok(())).unwrap_err();
        assert_eq!(error.to_string(), "HTTP server close timed out");
        assert!(!error.abandons_running_work());

        let error = stop_failure(Ok(()), Err(drives())).unwrap_err();
        assert!(error.abandons_running_work());

        // Both: the exit must not wait, and the message keeps both causes.
        let error = stop_failure(Err(drain()), Err(drives())).unwrap_err();
        assert!(error.abandons_running_work());
        assert_eq!(
            error.to_string(),
            "HTTP server close timed out; drive shutdown timed out after 5 ms"
        );
        assert_eq!(error.exit_code(), 1);

        // A drive that failed, rather than hung, leaves the drain's failure
        // as the one reported, as before.
        let failed = CliError::from(FsError::new(ErrorCode::Eio));
        let error = stop_failure(Err(drain()), Err(failed)).unwrap_err();
        assert_eq!(error.to_string(), "HTTP server close timed out");
        assert!(!error.abandons_running_work());
    }

    #[tokio::test]
    async fn remote_runtime_owns_keepalive_and_releases_capacity_on_shutdown() {
        use mount_rs_cluster::{SessionCredentials, SessionHttpHandler, VolumeSessions};
        use mount_rs_http::HttpServer;
        let owner = Arc::new(
            Filesystem::split(SplitOptions::memory("cli-keepalive", 4096))
                .await
                .unwrap(),
        );
        let registry =
            Arc::new(VolumeSessions::new(owner.clone(), 1, 4, Duration::from_secs(1)).unwrap());
        let secret = "k".repeat(32);
        let handler = SessionHttpHandler::new(
            "volume",
            SessionCredentials::new(vec![("client".into(), secret.clone())]).unwrap(),
            registry.clone(),
        )
        .unwrap();
        let server = HttpServer::start_with_handler(Arc::new(handler), Default::default())
            .await
            .unwrap();
        let remote = mount_rs_remote::RemoteFs::connect(
            &server.url(),
            "volume",
            &secret,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let remote = Arc::new(RemoteRuntime::new(remote));
        let runtime = DriverRuntime {
            backend: Backend::Remote(remote.clone()),
            #[cfg(feature = "observability")]
            telemetry: mount_rs_observability::global(),
        };
        let file = runtime.driver().open("/idle", "w+", 0o600).await.unwrap();
        for _ in 0..7 {
            tokio::time::sleep(Duration::from_millis(350)).await;
            assert_eq!(registry.expire_idle().await.unwrap(), 0);
        }
        assert_eq!(file.stat().await.unwrap().size, 0);
        runtime.shutdown().await.unwrap();
        assert!(remote.worker.reported(), "the keepalive result was taken");
        // A second shutdown has no worker result left to report.
        remote.worker.join().await.unwrap();
        let next = mount_rs_remote::RemoteFs::connect(
            &server.url(),
            "volume",
            &secret,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        next.shutdown().await.unwrap();
        server.close().await.unwrap();
        registry.close().await.unwrap();
        owner.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn configured_disk_cache_is_used_by_the_cli_runtime() {
        use mount_rs_sdk::DiskCacheLayout::{Auto, Files, Hybrid};
        for (shared, drive, expected) in [
            (Auto, Auto, true),
            (Files, Auto, false),
            (Hybrid, Files, false),
            (Files, Hybrid, true),
        ] {
            let root =
                std::env::temp_dir().join(format!("mount-rs-cli-disk-{}", unique_default_owner()));
            std::fs::create_dir(&root).unwrap();
            let options = CliOptions {
                driver: DriverChoice::SplitStore,
                storage: Some(Box::new(SplitStorageConfig {
                    disk_cache_layout: drive,
                    verify_backing_blocks: false,
                    disk_cache: Some(mount_rs_sdk::DiskCacheOptions {
                        root: root.clone(),
                        scope: "cli-test-generation".into(),
                        max_bytes: 4096,
                        max_entries: 8,
                    }),
                    runtime: Some(Default::default()),
                    metadata: StorageProvider::Memory,
                    blocks: StorageProvider::Memory,
                    chunk_size_bytes: 4096,
                    lease_ttl_ms: None,
                    concurrent_writes: false,
                    inode_updates: false,
                    writeback: false,
                    delegated: false,
                    checkout_path: None,
                    owner: Some("disk-test-owner".into()),
                })),
                ..CliOptions::default()
            };
            let runtime = DriverRuntime::open_inner(
                &options,
                1000,
                1000,
                None,
                SharedResources {
                    disk_budget: Some(
                        mount_rs_sdk::DiskCacheBudget::new(1, 1)
                            .unwrap()
                            .with_layout(shared),
                    ),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let driver = runtime.driver();
            let handle = driver.open("/file", "w+", 0o600).await.unwrap();
            handle.write(b"disk", Some(0)).await.unwrap();
            let mut bytes = [0; 4];
            handle.read(&mut bytes, Some(0)).await.unwrap();
            assert_eq!(&bytes, b"disk");
            let filesystem = runtime.local().expect("expected local driver");
            let stats = filesystem.disk_cache_stats().await.unwrap().unwrap();
            assert_eq!(stats.hybrid, expected);
            assert_eq!(stats.hits, 1);
            handle.close().await.unwrap();
            drop(handle);
            drop(driver);
            runtime.shutdown().await.unwrap();
            drop(runtime);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    struct RegistrationProbe {
        registered: Arc<AtomicBool>,
    }

    impl Future for RegistrationProbe {
        type Output = std::io::Result<()>;

        fn poll(self: Pin<&mut Self>, context: &mut std::task::Context<'_>) -> Poll<Self::Output> {
            self.registered.store(true, Ordering::Release);
            context.waker().wake_by_ref();
            Poll::Pending
        }
    }

    #[test]
    fn console_events_map_to_the_stop_windows_allows() {
        // Ctrl-C and Ctrl-Break leave the process running until it exits.
        assert_eq!(
            console_stop(ConsoleEvent::CtrlC),
            Some(StopRequest::Unbounded)
        );
        assert_eq!(
            console_stop(ConsoleEvent::CtrlBreak),
            Some(StopRequest::Unbounded)
        );
        // A close or shutdown is followed about 5 s later by Windows ending
        // the process, so the stop must fit well inside that.
        for event in [ConsoleEvent::Close, ConsoleEvent::Shutdown] {
            let Some(StopRequest::Deadline(budget)) = console_stop(event) else {
                panic!("{event:?} must stop the server within a deadline");
            };
            assert!(budget < Duration::from_secs(5), "{event:?}: {budget:?}");
            assert!(budget >= Duration::from_secs(2), "{event:?}: {budget:?}");
        }
        // A service receives logoff whenever any user signs out.
        assert_eq!(console_stop(ConsoleEvent::Logoff), None);
    }

    #[test]
    fn stop_budget_leaves_the_drives_time_even_when_spent() {
        let budget = StopBudget::start(Duration::from_secs(4));
        assert!(budget.remaining() <= Duration::from_secs(4));
        assert_eq!(budget.left_after(Duration::ZERO), Duration::from_secs(4));
        let half = Duration::from_secs(2);
        assert_eq!(budget.left_after(half), half);
        let spent = Duration::from_secs(12);
        assert_eq!(budget.left_after(spent), Duration::from_secs(1));
    }

    #[tokio::test]
    async fn signal_registration_is_acknowledged_before_mount_start() {
        let registered = Arc::new(AtomicBool::new(false));
        let mut signal = Box::pin(RegistrationProbe {
            registered: Arc::clone(&registered),
        });

        assert!(!poll_signal_registration(signal.as_mut()).await.unwrap());
        assert!(registered.load(Ordering::Acquire));
    }

    #[test]
    fn mountpoint_expansion_is_cross_platform_and_shell_like() {
        let home = home_directory();
        assert_eq!(expand_path(Path::new("~")), home);
        assert_eq!(expand_path(Path::new("~/mount-rs")), home.join("mount-rs"));
        assert!(expand_path(Path::new("relative")).is_absolute());
    }

    #[test]
    fn duplicate_or_nested_mountpoints_are_rejected_before_mounting() {
        let options = CliOptions {
            mountpoint: Some(PathBuf::from("/tmp/mount-rs-view")),
            also_mountpoints: vec![PathBuf::from("/tmp/mount-rs-view/../mount-rs-view")],
            ..CliOptions::default()
        };
        let error = requested_mountpoints(&options).expect_err("duplicate path must fail");
        assert_eq!(error.exit_code(), 2);
        assert!(error.to_string().contains("cannot contain '..'"));

        let nested = [
            PathBuf::from("/tmp/mount-rs-view"),
            PathBuf::from("/tmp/mount-rs-view/child"),
        ];
        assert!(check_distinct_mountpoints(&nested).is_err());
    }

    #[test]
    fn concurrent_sqlite_backing_must_be_outside_every_mountpoint() {
        let scope = std::env::temp_dir().join(format!(
            "mount-rs-cli-concurrent-sqlite-paths-{}",
            std::process::id()
        ));
        let primary = scope.join("view-a");
        let secondary = scope.join("view-b");
        let metadata = scope.join("metadata.sqlite");
        let blocks = scope.join("blocks.sqlite");
        let mut options = CliOptions {
            mountpoint: Some(primary.clone()),
            also_mountpoints: vec![secondary.clone()],
            transport: TransportChoice::Nfs,
            driver: DriverChoice::SplitStore,
            storage: Some(Box::new(SplitStorageConfig {
                disk_cache_layout: Default::default(),
                verify_backing_blocks: false,
                disk_cache: None,
                runtime: None,
                metadata: StorageProvider::Sqlite {
                    path: primary.join("metadata.sqlite"),
                },
                blocks: StorageProvider::Sqlite {
                    path: blocks.clone(),
                },
                chunk_size_bytes: 4096,
                lease_ttl_ms: None,
                concurrent_writes: true,
                inode_updates: false,
                delegated: false,
                checkout_path: None,
                writeback: false,
                owner: None,
            })),
            ..CliOptions::default()
        };
        let error = requested_mountpoints(&options)
            .expect_err("metadata inside the primary mount must fail before driver open");
        assert!(error.to_string().contains("SQLite backing"), "{error}");

        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: metadata.clone(),
        };
        options.storage.as_mut().unwrap().blocks = StorageProvider::Sqlite {
            path: secondary.join("blocks.sqlite"),
        };
        let error = requested_mountpoints(&options)
            .expect_err("blocks inside an additional mount must fail before driver open");
        assert!(error.to_string().contains("SQLite backing"), "{error}");

        options.storage.as_mut().unwrap().blocks = StorageProvider::Sqlite { path: blocks };
        assert!(requested_mountpoints(&options).is_ok());
        options.storage.as_mut().unwrap().concurrent_writes = false;
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: primary.join("legacy.sqlite"),
        };
        assert!(
            requested_mountpoints(&options).is_ok(),
            "existing single-writer layouts remain unchanged"
        );
    }

    #[test]
    fn concurrent_sqlite_backing_guard_resolves_dotdot_below_missing_paths() {
        let scope = std::env::temp_dir().join(format!(
            "mount-rs-cli-concurrent-sqlite-dotdot-{}",
            std::process::id()
        ));
        let view = scope.join("view");
        let mut options = CliOptions {
            mountpoint: Some(view.clone()),
            transport: TransportChoice::Nfs,
            driver: DriverChoice::SplitStore,
            storage: Some(Box::new(SplitStorageConfig {
                disk_cache_layout: Default::default(),
                verify_backing_blocks: false,
                disk_cache: None,
                runtime: None,
                metadata: StorageProvider::Sqlite {
                    path: scope.join("missing/../view/metadata.sqlite"),
                },
                blocks: StorageProvider::Sqlite {
                    path: scope.join("blocks.sqlite"),
                },
                chunk_size_bytes: 4096,
                lease_ttl_ms: None,
                concurrent_writes: true,
                inode_updates: false,
                delegated: false,
                checkout_path: None,
                writeback: false,
                owner: None,
            })),
            ..CliOptions::default()
        };
        let error = requested_mountpoints(&options)
            .expect_err("dotdot must not hide backing under a missing mountpoint");
        assert!(error.to_string().contains("SQLite backing"), "{error}");

        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: scope.join("view/../metadata.sqlite"),
        };
        assert!(
            requested_mountpoints(&options).is_ok(),
            "dotdot resolving outside the mountpoint must remain valid"
        );
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_sqlite_guard_resolves_dangling_backing_symlink_into_absent_view() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after Unix epoch")
            .as_nanos();
        let scope = std::env::temp_dir().join(format!(
            "mount-rs-cli-dangling-backing-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir(&scope).expect("create private test scope");
        let view = scope.join("view");
        let metadata_link = scope.join("metadata-link.sqlite");
        std::os::unix::fs::symlink("view/metadata.sqlite", &metadata_link)
            .expect("create dangling relative backing link");
        let blocks = scope.join("blocks.sqlite");
        let mut options = CliOptions {
            mountpoint: Some(view.clone()),
            transport: TransportChoice::Nfs,
            driver: DriverChoice::SplitStore,
            storage: Some(Box::new(SplitStorageConfig {
                disk_cache_layout: Default::default(),
                verify_backing_blocks: false,
                disk_cache: None,
                runtime: None,
                metadata: StorageProvider::Sqlite {
                    path: metadata_link.clone(),
                },
                blocks: StorageProvider::Sqlite {
                    path: blocks.clone(),
                },
                chunk_size_bytes: 4096,
                lease_ttl_ms: None,
                concurrent_writes: true,
                inode_updates: false,
                delegated: false,
                checkout_path: None,
                writeback: false,
                owner: None,
            })),
            ..CliOptions::default()
        };
        let error = requested_mountpoints(&options).expect_err(
            "dangling backing link into the absent view must fail before provider open",
        );
        assert!(error.to_string().contains("SQLite backing"), "{error}");
        assert!(!view.exists());
        assert!(!view.join("metadata.sqlite").exists());
        assert!(!blocks.exists());

        let directory_link = scope.join("directory-link");
        std::os::unix::fs::symlink("view/missing-directory", &directory_link)
            .expect("create dangling intermediate link");
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: directory_link.join("nested/metadata.sqlite"),
        };
        let error = requested_mountpoints(&options)
            .expect_err("dangling intermediate link into the view must also fail");
        assert!(error.to_string().contains("SQLite backing"), "{error}");

        std::fs::remove_file(&directory_link).expect("remove intermediate link");
        std::fs::remove_file(&metadata_link).expect("remove backing link");
        std::os::unix::fs::symlink("outside/metadata.sqlite", &metadata_link)
            .expect("create dangling backing link outside the view");
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: metadata_link.clone(),
        };
        assert!(
            requested_mountpoints(&options).is_ok(),
            "a dangling link to an unrelated outside sibling must remain valid"
        );
        std::fs::remove_file(&metadata_link).expect("remove outside backing link");

        let cycle_a = scope.join("cycle-a");
        let cycle_b = scope.join("cycle-b");
        std::os::unix::fs::symlink("cycle-b", &cycle_a).expect("create cycle A");
        std::os::unix::fs::symlink("cycle-a", &cycle_b).expect("create cycle B");
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: cycle_a.clone(),
        };
        assert!(
            requested_mountpoints(&options).is_err(),
            "a cyclic backing symlink must fail before provider open"
        );
        std::fs::remove_file(&cycle_a).expect("remove cycle A");
        std::fs::remove_file(&cycle_b).expect("remove cycle B");
        std::fs::remove_dir(&scope).expect("remove empty private test scope");
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn concurrent_sqlite_backing_guard_rejects_uncreated_apfs_aliases() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after Unix epoch")
            .as_nanos();
        let scope = std::env::temp_dir().join(format!(
            "mount-rs-cli-uncreated-apfs-aliases-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir(&scope).expect("create private test scope");
        let probe = scope.join("case-probe");
        std::fs::create_dir(&probe).expect("create sensitivity probe");
        assert!(
            scope.join("CASE-PROBE").exists(),
            "this regression needs a case-insensitive macOS test volume"
        );
        std::fs::remove_dir(&probe).expect("remove sensitivity probe");
        let composed_probe = scope.join("caf\u{e9}-probe");
        std::fs::create_dir(&composed_probe).expect("create normalization probe");
        assert!(
            scope.join("cafe\u{301}-probe").exists(),
            "this regression needs an APFS-style normalization-equivalent volume"
        );
        std::fs::remove_dir(&composed_probe).expect("remove normalization probe");
        let case_fold_probe = scope.join("\u{df}-probe");
        std::fs::create_dir(&case_fold_probe).expect("create Unicode case-fold probe");
        assert!(
            scope.join("ss-probe").exists(),
            "this regression needs a macOS volume where sharp-s aliases ss"
        );
        std::fs::remove_dir(&case_fold_probe).expect("remove Unicode case-fold probe");

        let mountpoint = scope.join("mnt");
        let metadata = scope.join("MNT/metadata.sqlite");
        let blocks = scope.join("blocks.sqlite");
        let mut options = CliOptions {
            mountpoint: Some(mountpoint.clone()),
            transport: TransportChoice::Nfs,
            driver: DriverChoice::SplitStore,
            storage: Some(Box::new(SplitStorageConfig {
                disk_cache_layout: Default::default(),
                verify_backing_blocks: false,
                disk_cache: None,
                runtime: None,
                metadata: StorageProvider::Sqlite {
                    path: metadata.clone(),
                },
                blocks: StorageProvider::Sqlite {
                    path: blocks.clone(),
                },
                chunk_size_bytes: 4096,
                lease_ttl_ms: None,
                concurrent_writes: true,
                inode_updates: false,
                delegated: false,
                checkout_path: None,
                writeback: false,
                owner: None,
            })),
            ..CliOptions::default()
        };
        assert!(!mountpoint.exists(), "mountpoint must start absent");
        assert!(!metadata.exists(), "backing must start absent");
        let paths = requested_mountpoints(&options)
            .expect("an absent spelling needs actual volume identity before rejection");
        let error = prepare_mountpoints_before_driver(&options, &paths, true)
            .await
            .expect_err("case-equivalent absent backing must be rejected before provider open");
        assert!(error.to_string().contains("SQLite backing"), "{error}");
        assert_eq!(error.exit_code(), 2);
        assert!(
            mountpoint.exists(),
            "the volume identity was checked after materialization"
        );
        assert!(!metadata.exists(), "path guard must not create metadata");
        assert!(!blocks.exists(), "path guard must not create blocks");
        std::fs::remove_dir(&mountpoint).expect("remove empty materialized view");

        let composed_mountpoint = scope.join("caf\u{e9}");
        let decomposed_backing = scope.join("cafe\u{301}/metadata.sqlite");
        options.mountpoint = Some(composed_mountpoint.clone());
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: decomposed_backing.clone(),
        };
        let paths = requested_mountpoints(&options)
            .expect("an absent spelling needs actual volume identity before rejection");
        let error = prepare_mountpoints_before_driver(&options, &paths, true)
            .await
            .expect_err(
                "normalization-equivalent absent backing must be rejected before provider open",
            );
        assert!(error.to_string().contains("SQLite backing"), "{error}");
        assert!(composed_mountpoint.exists());
        assert!(!decomposed_backing.exists());
        assert!(!blocks.exists());
        std::fs::remove_dir(&composed_mountpoint).expect("remove empty materialized view");

        let sharp_s_mountpoint = scope.join("\u{df}");
        let ss_backing = scope.join("ss/metadata.sqlite");
        options.mountpoint = Some(sharp_s_mountpoint.clone());
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: ss_backing.clone(),
        };
        let paths = requested_mountpoints(&options)
            .expect("Unicode case-fold alias is checked against the actual volume before open");
        let error = prepare_mountpoints_before_driver(&options, &paths, true)
            .await
            .expect_err("sharp-s and ss missing components must be rejected as APFS aliases");
        assert!(error.to_string().contains("SQLite backing"), "{error}");
        assert_eq!(error.exit_code(), 2, "failure must precede provider open");
        assert!(
            sharp_s_mountpoint.exists(),
            "the alias was resolved by the actual volume"
        );
        assert!(!ss_backing.exists());
        assert!(
            !blocks.exists(),
            "the provider must not create either backing database"
        );
        std::fs::remove_dir(&sharp_s_mountpoint).expect("remove empty materialized view");

        options.mountpoint = Some(mountpoint.clone());
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: scope.join("MNT2/metadata.sqlite"),
        };
        assert!(
            requested_mountpoints(&options).is_ok(),
            "segment containment must preserve an unrelated ASCII sibling"
        );
        let unicode_view = scope.join("\u{3b1}");
        options.mountpoint = Some(unicode_view.clone());
        options.storage.as_mut().unwrap().metadata = StorageProvider::Sqlite {
            path: scope.join("\u{3b2}/metadata.sqlite"),
        };
        let paths = requested_mountpoints(&options)
            .expect("unrelated Unicode siblings should not be treated as APFS aliases");
        prepare_mountpoints_before_driver(&options, &paths, true)
            .await
            .expect("volume-aware recheck keeps unrelated Unicode backing outside the view");
        assert!(
            unicode_view.exists(),
            "volume-aware recheck materializes only the requested view"
        );
        assert!(
            !scope.join("\u{3b2}").exists(),
            "unrelated Unicode siblings should not be treated as APFS aliases"
        );
        std::fs::remove_dir(&unicode_view).expect("remove empty Unicode view");
        options.mountpoint = Some(mountpoint.clone());
        options.also_mountpoints = vec![scope.join("MNT")];
        let paths = requested_mountpoints(&options)
            .expect("absent case variant views need actual volume identity before rejection");
        let error = prepare_mountpoints_before_driver(&options, &paths, true)
            .await
            .expect_err("uncreated case-equivalent view paths must be distinct before open");
        assert!(
            error.to_string().contains("distinct and not nested"),
            "{error}"
        );
        assert!(mountpoint.exists());
        assert!(
            scope.join("MNT").exists(),
            "APFS resolves both spellings to one view"
        );
        std::fs::remove_dir(&mountpoint).expect("remove aliased empty view");

        std::fs::remove_dir(&scope).expect("remove empty private test scope");
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn concurrent_sqlite_preopen_guard_rejects_an_existing_mount_without_detaching_it() {
        let root = PathBuf::from("/");
        assert!(
            mountpoint_is_mounted(&root)
                .await
                .expect("read the host mount table"),
            "the test needs the root filesystem's mount entry"
        );
        let options = CliOptions::default();
        let error = prepare_mountpoints_before_driver(&options, std::slice::from_ref(&root), true)
            .await
            .expect_err("a mounted path must fail before stale unmount or provider open");
        assert!(error.to_string().starts_with("EBUSY:"), "{error}");
        assert_eq!(error.exit_code(), 1);
        assert!(
            mountpoint_is_mounted(&root)
                .await
                .expect("read the mount table after rejection"),
            "pre-open path validation must leave an existing mount attached"
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_nested_mountpoint_is_rejected_before_directory_creation() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after Unix epoch")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "mount-rs-cli-path-check-{}-{nonce}",
            std::process::id()
        ));
        let primary = root.join("primary");
        let alias = root.join("alias");
        std::fs::create_dir_all(&primary).expect("create test primary path");
        std::os::unix::fs::symlink(&primary, &alias).expect("create test alias");
        let nested = primary.join("child");
        let options = CliOptions {
            mountpoint: Some(primary),
            also_mountpoints: vec![alias.join("child")],
            ..CliOptions::default()
        };
        let outcome = requested_mountpoints(&options);
        let created_nested = nested.exists();
        std::fs::remove_file(&alias).expect("remove test alias");
        std::fs::remove_dir_all(&root).expect("remove test scope");
        let error = outcome.expect_err("symlinked child must be rejected");
        assert!(error.to_string().contains("distinct and not nested"));
        assert!(
            !created_nested,
            "path validation created a nested directory"
        );
    }

    #[test]
    fn structured_storage_propagates_explicit_lease_ttl() {
        let options = CliOptions {
            driver: DriverChoice::SplitStore,
            storage: Some(Box::new(SplitStorageConfig {
                disk_cache_layout: Default::default(),
                verify_backing_blocks: false,
                disk_cache: None,
                runtime: None,
                metadata: StorageProvider::Memory,
                blocks: StorageProvider::Memory,
                chunk_size_bytes: 4096,
                lease_ttl_ms: Some(120_000),
                concurrent_writes: false,
                inode_updates: false,
                delegated: false,
                checkout_path: None,
                writeback: false,
                owner: Some("runtime-ttl-test-owner".to_owned()),
            })),
            ..CliOptions::default()
        };
        let split = split_options(&options, 1000, 1000).unwrap();
        assert_eq!(split.lease_ttl, Duration::from_millis(120_000));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn offline_directory_commands_enroll_report_and_recover_exact_sqlite_fences() {
        use mount_rs_core::storage::MetadataStore;
        let temp = tempfile::tempdir().unwrap();
        let metadata_path = temp.path().join("metadata.sqlite");
        let block_path = temp.path().join("blocks.sqlite");
        let mut bootstrap_options = SplitOptions::memory("cli-bootstrap", 4096);
        bootstrap_options.metadata = StoreConfig::Sqlite {
            path: metadata_path.clone(),
        };
        bootstrap_options.blocks = StoreConfig::Sqlite {
            path: block_path.clone(),
        };
        let bootstrap = Filesystem::split(bootstrap_options).await.unwrap();
        bootstrap
            .driver()
            .mkdir("/project", mount_rs_core::MkdirOptions::default())
            .await
            .unwrap();
        bootstrap.shutdown().await.unwrap();
        let revision = mount_rs_sqlite::SqliteMetadataStore::open(&metadata_path)
            .unwrap()
            .load()
            .await
            .unwrap()
            .revision;
        let config = temp.path().join("shared.json");
        std::fs::write(
            &config,
            serde_json::json!({"version":1,"driver":{"kind":"splitstore","storage":{
                "ownership_mode":"shared","checkout_path":"/project",
                "metadata":{"kind":"sqlite","path":metadata_path},
                "blocks":{"kind":"sqlite","path":block_path}
            }}})
            .to_string(),
        )
        .unwrap();
        let config_arg = config.to_str().unwrap();
        assert!(
            run([
                "mount-rs",
                "enroll-directory-ownership",
                "--config",
                config_arg,
                "--expected-revision",
                "0"
            ])
            .await
            .is_err()
        );
        run([
            "mount-rs",
            "enroll-directory-ownership",
            "--config",
            config_arg,
            "--expected-revision",
            &revision.to_string(),
        ])
        .await
        .unwrap();
        let shared = directory_ownership_options(&config).unwrap();
        let first = Filesystem::split(shared.clone()).await.unwrap();
        let old = first.delegation_status().await.unwrap().unwrap().token;
        first.checkin_scope().await.unwrap();
        let second = Filesystem::split(directory_ownership_options(&config).unwrap())
            .await
            .unwrap();
        let current = second.delegation_status().await.unwrap().unwrap().token;
        assert!(current.fence > old.fence);
        assert!(
            run([
                "mount-rs",
                "recover-directory-ownership",
                "--config",
                config_arg,
                "--root-inode",
                &old.root.to_string(),
                "--expected-fence",
                &old.fence.to_string()
            ])
            .await
            .is_err()
        );
        let state = Filesystem::directory_ownership_state(shared.clone())
            .await
            .unwrap();
        assert_eq!(state.as_ref().unwrap().grants[&current.root].token, current);
        let json: serde_json::Value =
            serde_json::from_str(&render_directory_ownership_state(&state).unwrap()).unwrap();
        assert_eq!(
            json["grants"][current.root.to_string()]["token"]["fence"],
            current.fence
        );
        run([
            "mount-rs",
            "directory-ownership-status",
            "--config",
            config_arg,
        ])
        .await
        .unwrap();
        drop(second);
        run([
            "mount-rs",
            "recover-directory-ownership",
            "--config",
            config_arg,
            "--root-inode",
            &current.root.to_string(),
            "--expected-fence",
            &current.fence.to_string(),
        ])
        .await
        .unwrap();
        assert!(
            Filesystem::directory_ownership_state(shared)
                .await
                .unwrap()
                .unwrap()
                .grants
                .is_empty()
        );
        first.shutdown().await.unwrap();
    }

    #[test]
    fn structured_storage_propagates_shared_checkout_without_legacy_nfs_restrictions() {
        let spec = crate::config::parse_config_str(
            r#"{"version":1,"driver":{"kind":"splitstore","storage":{
                "ownership_mode":"shared","checkout_path":"/project", "metadata":{"kind":"sqlite","path":"/tmp/shared-meta.sqlite"},
                "blocks":{"kind":"sqlite","path":"/tmp/shared-blocks.sqlite"}}}}"#,
            Path::new("/tmp"),
        )
        .unwrap();
        let options = spec.to_options();
        let split = split_options(&options, 1000, 1000).unwrap();
        assert!(split.delegated);
        assert_eq!(split.checkout_path.as_deref(), Some("/project"));
        assert!(split.concurrent_writes);
        assert!(!shared_view_requested(&options));
    }

    #[test]
    fn delegated_shared_native_options_pin_auto_to_fuse() {
        let spec = crate::config::parse_config_str(
            r#"{"version":1,"driver":{"kind":"splitstore","storage":{
                "ownership_mode":"shared","checkout_path":"/project", "metadata":{"kind":"sqlite","path":"/tmp/shared-meta.sqlite"},
                "blocks":{"kind":"sqlite","path":"/tmp/shared-blocks.sqlite"}}}}"#,
            Path::new("/tmp"),
        ).unwrap();
        let options = spec.to_options();
        let actual = native_mount_options(&options, 1000);
        assert_eq!(actual.transport, AutoTransport::Fuse);
    }

    #[test]
    fn delegated_shared_auto_requires_fuse_and_rejects_cache_unqualified_transports() {
        let spec = crate::config::parse_config_str(
            r#"{"version":1,"driver":{"kind":"splitstore","storage":{
                "ownership_mode":"shared","checkout_path":"/project", "metadata":{"kind":"sqlite","path":"/tmp/shared-meta.sqlite"},
                "blocks":{"kind":"sqlite","path":"/tmp/shared-blocks.sqlite"}}}}"#,
            Path::new("/tmp"),
        )
        .unwrap();
        let mut options = spec.to_options();
        let probe = mount_rs_auto::probe_transports_for("darwin");
        assert!(select_auto_transport(&options, &probe).is_err());
        options.transport = TransportChoice::Nfs;
        assert!(crate::config::validate_resolved_options(&options).is_err());
        options.transport = TransportChoice::P9;
        assert!(crate::config::validate_resolved_options(&options).is_err());
        options.transport = TransportChoice::Fuse;
        assert!(crate::config::validate_resolved_options(&options).is_ok());
    }

    #[test]
    fn structured_storage_propagates_exclusive_writeback() {
        let spec = crate::config::parse_config_str(
            r#"{"version":1,"driver":{"kind":"splitstore","storage":{
                "ownership_mode":"exclusive","metadata":{"kind":"memory"},
                "blocks":{"kind":"memory"}}}}"#,
            Path::new("/tmp"),
        )
        .unwrap();
        let split = split_options(&spec.to_options(), 1000, 1000).unwrap();
        assert!(split.writeback);
        assert!(!split.concurrent_writes);
    }

    #[test]
    fn probe_rendering_reports_each_transport_without_mounting() {
        let probe = mount_rs_auto::probe_transports_for("darwin");
        let rendered = render_probe(&probe, Color::disabled());
        assert!(rendered.contains("platform: darwin"));
        assert!(rendered.contains("fuse:"));
        assert!(rendered.contains("9p:"));
        assert!(rendered.contains("nfs:"));
        assert!(!rendered.contains('\u{1b}'));
    }

    #[test]
    fn probe_and_help_parse_before_any_driver_is_opened() {
        assert!(matches!(
            parse_args(["mount-rs", "probe"]),
            Ok(Command::Probe)
        ));
        assert!(matches!(
            parse_args(["mount-rs", "--help"]),
            Ok(Command::Help)
        ));
    }

    #[test]
    fn driver_labels_are_explicit() {
        assert_eq!(DriverChoice::SplitStore.as_str(), "splitstore");
        assert_eq!(TransportChoice::P9.as_str(), "9p");
    }

    #[test]
    fn sqlite_single_host_profile_is_an_nfs_only_override() {
        let options = CliOptions {
            read_only: true,
            sqlite_single_host: true,
            ..CliOptions::default()
        };
        let nfs = sqlite_single_host_nfs_options(&options).expect("profile override");
        assert!(nfs.hard);
        assert!(nfs.read_only);
        assert!(!nfs.server_options.session.shared_concurrent_view);
        assert!(!nfs.server_options.session.omit_wcc_attributes);
        assert_eq!(nfs.version, mount_rs_nfs::NfsVersion::V3);
        let rendered =
            mount_rs_nfs::nfs_mount_options(2049, &nfs, mount_rs_nfs::NfsPlatform::Linux)
                .expect("profile renders");
        assert!(rendered.contains("local_lock=all"));
        assert!(rendered.contains("hard"));
    }

    #[test]
    fn shared_nfs_views_disable_client_metadata_and_name_caches() {
        let options = CliOptions {
            read_only: true,
            also_mountpoints: vec![PathBuf::from("/tmp/second-view")],
            ..CliOptions::default()
        };
        let nfs = shared_view_nfs_options(&options).expect("NFS shared-view override");
        assert!(nfs.read_only);
        assert!(nfs.server_options.session.shared_concurrent_view);
        assert!(nfs.server_options.session.use_driver_ino);
        assert!(nfs.server_options.session.omit_wcc_attributes);
        #[cfg(target_os = "macos")]
        {
            let rendered =
                mount_rs_nfs::nfs_mount_options(2049, &nfs, mount_rs_nfs::NfsPlatform::Macos)
                    .expect("macOS NFS options");
            assert!(rendered.contains(",noac,"), "{rendered}");
            assert!(
                rendered.contains(",nonegnamecache,") || rendered.ends_with(",nonegnamecache"),
                "{rendered}"
            );
        }
        #[cfg(target_os = "linux")]
        {
            let rendered =
                mount_rs_nfs::nfs_mount_options(2049, &nfs, mount_rs_nfs::NfsPlatform::Linux)
                    .expect("Linux NFS options");
            assert!(rendered.contains(",noac,"), "{rendered}");
            assert!(rendered.ends_with(",lookupcache=none"), "{rendered}");
        }
    }

    #[test]
    fn shared_auto_transport_selects_nfs_even_when_fuse_is_preferred() {
        let mut probe = mount_rs_auto::probe_transports_for("linux");
        probe.chosen = Some(mount_rs_auto::Transport::Fuse);
        probe.nfs.usable = true;
        probe.nfs.reason = None;
        let options = CliOptions {
            transport: TransportChoice::Auto,
            also_mountpoints: vec![PathBuf::from("/tmp/second-view")],
            ..CliOptions::default()
        };
        assert_eq!(
            select_auto_transport(&options, &probe).unwrap(),
            mount_rs_auto::Transport::Nfs
        );

        probe.nfs.usable = false;
        probe.nfs.reason = Some("no NFS client".to_owned());
        let error = select_auto_transport(&options, &probe)
            .expect_err("shared auto mode must fail when NFS is unavailable");
        assert!(error.to_string().contains("no NFS client"));
    }

    #[tokio::test]
    async fn shared_nfs_rejects_host_before_creating_mountpoints() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after Unix epoch")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "mount-rs-cli-shared-host-check-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).expect("create host root");
        let first = root.join("view-a");
        let second = root.join("view-b");
        let options = CliOptions {
            driver: DriverChoice::Host,
            root: Some(root.clone()),
            transport: TransportChoice::Nfs,
            mountpoint: Some(first.clone()),
            also_mountpoints: vec![second.clone()],
            ..CliOptions::default()
        };

        let error = mount_command(options)
            .await
            .expect_err("host driver has no atomic handle identity guards");
        assert_eq!(error.exit_code(), 2);
        assert!(error.to_string().contains("atomic handle identity guards"));
        assert!(!first.exists());
        assert!(!second.exists());
        std::fs::remove_dir_all(&root).expect("remove host root");
    }

    #[test]
    fn sqlite_single_host_profile_is_omitted_by_default() {
        assert!(sqlite_single_host_nfs_options(&CliOptions::default()).is_none());
    }

    #[tokio::test]
    async fn memory_and_splitstore_driver_choices_are_live_filesystems() {
        let memory_options = CliOptions::default();
        let memory = DriverRuntime::open(&memory_options, 1000, 1000)
            .await
            .unwrap();
        let memory_driver = memory.driver();
        assert!(memory_driver.stat("/").await.unwrap().is_directory());
        seed_readme(Arc::clone(&memory_driver)).await.unwrap();
        assert!(memory_driver.stat("/README.md").await.unwrap().is_file());
        memory.shutdown().await.unwrap();

        let split_options = CliOptions {
            driver: DriverChoice::SplitStore,
            ..CliOptions::default()
        };
        let split = DriverRuntime::open(&split_options, 1000, 1000)
            .await
            .unwrap();
        let split_driver = split.driver();
        let handle = split_driver.open("/data", "w", 0o644).await.unwrap();
        assert_eq!(handle.write(b"split", Some(0)).await.unwrap(), 5);
        handle.close().await.unwrap();
        assert_eq!(split_driver.stat("/data").await.unwrap().size, 5);
        split.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn structured_memory_storage_is_a_live_provider_composition() {
        let options = CliOptions {
            driver: DriverChoice::SplitStore,
            storage: Some(Box::new(SplitStorageConfig {
                disk_cache_layout: Default::default(),
                verify_backing_blocks: false,
                disk_cache: None,
                runtime: None,
                metadata: StorageProvider::Memory,
                blocks: StorageProvider::Memory,
                chunk_size_bytes: 4096,
                lease_ttl_ms: Some(120_000),
                concurrent_writes: false,
                inode_updates: false,
                delegated: false,
                checkout_path: None,
                writeback: false,
                owner: Some("runtime-test-owner".to_owned()),
            })),
            ..CliOptions::default()
        };
        let runtime = DriverRuntime::open(&options, 1000, 1000).await.unwrap();
        let driver = runtime.driver();
        let handle = driver.open("/config", "w", 0o644).await.unwrap();
        assert_eq!(handle.write(b"config", Some(0)).await.unwrap(), 6);
        handle.close().await.unwrap();
        let handle = driver.open("/config", "r", 0).await.unwrap();
        let mut bytes = [0_u8; 6];
        assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), 6);
        assert_eq!(&bytes, b"config");
        handle.close().await.unwrap();
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn structured_sqlite_storage_is_a_live_provider_composition() {
        let stem = format!("mount-rs-cli-storage-{}", unique_default_owner());
        let metadata_path = std::env::temp_dir().join(format!("{stem}-metadata.db"));
        let blocks_path = std::env::temp_dir().join(format!("{stem}-blocks.db"));
        let options = CliOptions {
            driver: DriverChoice::SplitStore,
            storage: Some(Box::new(SplitStorageConfig {
                disk_cache_layout: Default::default(),
                verify_backing_blocks: false,
                disk_cache: None,
                runtime: None,
                metadata: StorageProvider::Sqlite {
                    path: metadata_path.clone(),
                },
                blocks: StorageProvider::Sqlite {
                    path: blocks_path.clone(),
                },
                chunk_size_bytes: 4096,
                lease_ttl_ms: None,
                concurrent_writes: false,
                inode_updates: false,
                delegated: false,
                checkout_path: None,
                writeback: false,
                owner: None,
            })),
            ..CliOptions::default()
        };
        let runtime = DriverRuntime::open(&options, 1000, 1000).await.unwrap();
        let driver = runtime.driver();
        let handle = driver.open("/sqlite", "w", 0o644).await.unwrap();
        assert_eq!(handle.write(b"sqlite", Some(0)).await.unwrap(), 6);
        handle.close().await.unwrap();
        runtime.shutdown().await.unwrap();
        let _ = std::fs::remove_file(metadata_path);
        let _ = std::fs::remove_file(blocks_path);
    }

    #[tokio::test]
    async fn sqlite_root_owner_is_metadata_and_persists_across_reopen() {
        let database = std::env::temp_dir().join(format!(
            "mount-rs-cli-root-owner-{}.db",
            unique_default_owner()
        ));
        let options = CliOptions {
            driver: DriverChoice::Sqlite,
            database: Some(database.clone()),
            root_uid: Some(501),
            root_gid: Some(20),
            ..CliOptions::default()
        };

        let runtime = DriverRuntime::open(&options, 1000, 1000).await.unwrap();
        let root = runtime.driver().stat("/").await.unwrap();
        assert_eq!((root.uid, root.gid), (501, 20));
        runtime.shutdown().await.unwrap();
        drop(runtime);

        let reopened = DriverRuntime::open(&options, 2000, 2000).await.unwrap();
        let root = reopened.driver().stat("/").await.unwrap();
        assert_eq!((root.uid, root.gid), (501, 20));
        reopened.shutdown().await.unwrap();
        drop(reopened);
        let _ = std::fs::remove_file(database);
    }

    #[tokio::test]
    async fn sqlite_persisted_zero_root_is_not_implicitly_taken_or_readonly_migrated() {
        let database = std::env::temp_dir().join(format!(
            "mount-rs-cli-default-root-owner-{}.db",
            unique_default_owner()
        ));
        let initial = CliOptions {
            driver: DriverChoice::Sqlite,
            database: Some(database.clone()),
            root_uid: Some(0),
            root_gid: Some(0),
            ..CliOptions::default()
        };

        let runtime = DriverRuntime::open(&initial, 1000, 1001).await.unwrap();
        let handle = runtime
            .driver()
            .open("/sentinel", "w", 0o644)
            .await
            .unwrap();
        assert_eq!(handle.write(b"root-owned", Some(0)).await.unwrap(), 10);
        handle.close().await.unwrap();
        runtime.shutdown().await.unwrap();
        drop(runtime);

        let implicit = CliOptions {
            root_uid: None,
            root_gid: None,
            ..initial.clone()
        };
        let error = match DriverRuntime::open(&implicit, 2000, 2001).await {
            Ok(_) => panic!("a persisted 0:0 root must not be implicitly taken over"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("explicit writable ownership migration")
        );

        let read_only_mismatch = CliOptions {
            read_only: true,
            root_uid: Some(2000),
            root_gid: Some(2001),
            ..initial.clone()
        };
        let error = match DriverRuntime::open(&read_only_mismatch, 2000, 2001).await {
            Ok(_) => panic!("read-only ownership mismatch must not mutate persisted metadata"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("refusing to mutate"));

        let preserved = CliOptions {
            read_only: true,
            ..initial
        };
        let reopened = DriverRuntime::open(&preserved, 2000, 2001).await.unwrap();
        let root = reopened.driver().stat("/").await.unwrap();
        assert_eq!((root.uid, root.gid), (0, 0));
        let handle = reopened.driver().open("/sentinel", "r", 0).await.unwrap();
        let mut bytes = [0_u8; 10];
        assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), bytes.len());
        assert_eq!(&bytes, b"root-owned");
        handle.close().await.unwrap();
        reopened.shutdown().await.unwrap();
        drop(reopened);
        let _ = std::fs::remove_file(database);
    }
}
