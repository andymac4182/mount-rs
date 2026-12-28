//! Filesystem facade and its shutdown lifecycle.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use mount_rs_chunked::{
    BlockCacheStats, ChunkedFs, ChunkedOptions, migrate_mrc1_backing,
    migrate_trusted_unstamped_mrc1_backing,
};
use mount_rs_core::storage::{
    BlockStore, ConcurrentBackingId, DelegatedRecovery, DelegationState, MetadataStore,
};
use mount_rs_core::turn_gate::TurnLock;
use mount_rs_core::versioning::VolumeId;
use mount_rs_core::{ErrorCode, FsDriver, FsError, Result};
use mount_rs_host::{DiskCacheBudget, DiskCacheStats, HostFs, HostFsOptions};
use mount_rs_memfs::{MemoryFs, MemoryOptions};
use mount_rs_sqlite_fs::{SqliteFs, open_sqlite};

use crate::options::{
    DiskCacheOptions, FoundationDbLeaseAuthority, SplitOptions, SplitRuntimeOptions, StoreConfig,
};
use crate::providers::{CacheLayers, StorageResources, open_storage, open_storage_layered};
use crate::stores::{ErasedBlockStore, ErasedMetadataStore};
#[cfg(feature = "observability")]
use crate::{Telemetry, global_telemetry};

/// Identifies the top-level filesystem construction used by an SDK consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilesystemKind {
    Memory,
    Host,
    Sqlite,
    SplitStore,
}

/// A Rust SDK filesystem and its provider cleanup lifecycle.
#[derive(Clone)]
pub struct Filesystem {
    inner: FilesystemInner,
}

/// Decorate an opened block provider while preserving its cleanup lifecycle.
/// The decorator must preserve backing authority and flush barrier semantics.
pub trait BlockStoreDecorator: Send + Sync {
    fn decorate(
        &self,
        config: &StoreConfig,
        store: Arc<dyn BlockStore>,
    ) -> Result<Arc<dyn BlockStore>>;
}

// Session path operations and opens request a driver repeatedly. Allocate
// its shared wrapper once per filesystem and reuse it across those calls.
#[derive(Clone)]
enum FilesystemInner {
    Memory(Arc<MemoryFs>),
    Host(Arc<HostFs>),
    Sqlite(Arc<SqliteFs>),
    Split(
        Arc<ChunkedFs<ErasedMetadataStore, ErasedBlockStore>>,
        Arc<SplitResources>,
    ),
}

struct SplitResources {
    providers: StorageResources,
    shutdown: TurnLock<SplitShutdown>,
}

// Keep the driver result and the in-flight close together across cancellation.
// The future owns only provider handles, never the gate that stores it.
type PendingClose = Pin<Box<dyn Future<Output = (Result<()>, Result<()>)> + Send>>;

#[derive(Default)]
enum SplitShutdown {
    #[default]
    Open,
    Closing(PendingClose),
    Closed,
}

impl Filesystem {
    /// Construct a volatile in-memory filesystem.
    pub fn memory(options: MemoryOptions) -> Self {
        Self {
            inner: FilesystemInner::Memory(Arc::new(MemoryFs::new(options))),
        }
    }

    /// Construct a host-backed filesystem rooted at `root`.
    pub fn host(root: impl AsRef<Path>, options: HostFsOptions) -> Self {
        Self {
            inner: FilesystemInner::Host(Arc::new(HostFs::with_options(root, options))),
        }
    }

    /// Open a durable SQLite-backed filesystem.
    pub async fn sqlite(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            inner: FilesystemInner::Sqlite(Arc::new(open_sqlite(path).await?)),
        })
    }

    /// Open a snapshot database on a shared pool of blocking workers.
    pub async fn sqlite_with_pool(
        path: impl AsRef<Path>,
        pool: &crate::SqliteWorkerPool,
    ) -> Result<Self> {
        let store = mount_rs_sqlite::SqliteStore::open_with_pool(path, pool)?;
        Ok(Self {
            inner: FilesystemInner::Sqlite(Arc::new(SqliteFs::open(store).await?)),
        })
    }

    /// Open a filesystem composed from independent metadata and block stores.
    pub async fn split(options: SplitOptions) -> Result<Self> {
        Self::split_impl(options, None, None).await
    }

    /// Open split storage with an application-owned block provider decorator.
    pub async fn split_with_block_decorator(
        options: SplitOptions,
        decorator: &dyn BlockStoreDecorator,
    ) -> Result<Self> {
        Self::split_impl(options, Some(decorator), None).await
    }

    /// Open an exclusive split store with explicit owner-serving policies:
    /// lease length, atime, idle-owner heartbeat and an optional RAM block
    /// cache. `runtime.lease_ttl` replaces `options.lease_ttl`.
    pub async fn split_with_runtime(
        options: SplitOptions,
        runtime: SplitRuntimeOptions,
    ) -> Result<Self> {
        Self::split_impl(
            options,
            None,
            Some(RuntimeSetup {
                runtime,
                disk_cache: None,
                budget: DiskCacheBudget::default(),
                verify_blocks: false,
            }),
        )
        .await
    }

    /// Add a persistent disk cache beneath the optional RAM cache. The root must
    /// already exist and be application-owned. Drop all filesystem/driver clones
    /// after shutdown to release the scope's exclusive cache-directory lock.
    pub async fn split_with_disk_cache(
        options: SplitOptions,
        runtime: SplitRuntimeOptions,
        disk_cache: DiskCacheOptions,
    ) -> Result<Self> {
        Self::split_with_disk_cache_budget(options, runtime, disk_cache, DiskCacheBudget::default())
            .await
    }

    /// Share disk-worker and fill-copy admission across volumes by passing clones
    /// of one budget. Resident cache byte/entry limits remain per volume.
    pub async fn split_with_disk_cache_budget(
        options: SplitOptions,
        runtime: SplitRuntimeOptions,
        disk_cache: DiskCacheOptions,
        budget: DiskCacheBudget,
    ) -> Result<Self> {
        Self::split_impl(
            options,
            None,
            Some(RuntimeSetup {
                runtime,
                disk_cache: Some(disk_cache),
                budget,
                verify_blocks: false,
            }),
        )
        .await
    }

    /// Recovery open: verify every referenced immutable block against the
    /// authoritative provider before handing the filesystem to the caller.
    pub async fn split_with_verified_blocks(
        options: SplitOptions,
        runtime: SplitRuntimeOptions,
        disk_cache: Option<DiskCacheOptions>,
        budget: DiskCacheBudget,
    ) -> Result<Self> {
        Self::split_impl(
            options,
            None,
            Some(RuntimeSetup {
                runtime,
                disk_cache,
                budget,
                verify_blocks: true,
            }),
        )
        .await
    }

    async fn split_impl(
        options: SplitOptions,
        decorator: Option<&dyn BlockStoreDecorator>,
        setup: Option<RuntimeSetup>,
    ) -> Result<Self> {
        if options.chunk_size_bytes == 0 {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("chunk_size_bytes must be greater than zero"));
        }
        validate_concurrent_split_options(&options)?;
        if let Some(setup) = &setup {
            setup.validate(&options)?;
        }
        let lease_ttl = setup
            .as_ref()
            .map_or(options.lease_ttl, |setup| setup.runtime.lease_ttl);
        let mut chunk_options = ChunkedOptions::fixed(options.owner, options.chunk_size_bytes)?
            .with_lease_ttl(lease_ttl)
            .with_concurrent_writes(options.concurrent_writes)
            .with_inode_updates(options.inode_updates)
            .with_writeback(options.writeback)
            .with_identity(options.uid, options.gid, options.umask);
        if options.delegated {
            chunk_options =
                chunk_options.with_ownership_mode(mount_rs_chunked::OwnershipMode::Shared);
            if let Some(path) = options.checkout_path.clone() {
                chunk_options = chunk_options.with_checkout_path(path);
            }
        }
        // Startup block checks apply only to the owner-serving runtime
        // constructors; plain `split` keeps its established open semantics.
        let checked_startup = setup.is_some();
        let mut layers = CacheLayers::default();
        let mut verify_blocks = false;
        if let Some(setup) = setup {
            chunk_options = chunk_options
                .with_atime_policy(setup.runtime.atime_policy)
                .with_read_lease_cache_window(setup.runtime.read_lease_cache_window);
            layers = CacheLayers {
                block_cache: setup.runtime.block_cache,
                disk_cache: setup.disk_cache,
                budget: setup.budget,
            };
            verify_blocks = setup.verify_blocks;
        }
        let opened =
            open_storage_layered(&options.metadata, &options.blocks, decorator, layers).await?;
        let resources = opened.resources.clone();
        let driver = if checked_startup && matches!(options.blocks, StoreConfig::Memory) {
            // A fresh in-memory block store cannot hold earlier committed extents.
            ChunkedFs::open_with_empty_blocks(opened.metadata, opened.blocks, chunk_options).await
        } else if checked_startup
            && !verify_blocks
            && matches!(
                options.metadata,
                StoreConfig::Tidb { .. } | StoreConfig::TidbShared { .. }
            )
            && matches!(
                options.blocks,
                StoreConfig::Local { .. }
                    | StoreConfig::LocalWithWriteBudget { .. }
                    | StoreConfig::R2 { .. }
                    | StoreConfig::R2Shared { .. }
            )
        {
            ChunkedFs::open_with_backing_probe(
                opened.metadata,
                opened.blocks,
                chunk_options,
                opened.authoritative.as_ref(),
            )
            .await
        } else {
            ChunkedFs::open(opened.metadata, opened.blocks, chunk_options).await
        };
        match driver {
            Ok(driver) => {
                if verify_blocks
                    && let Err(error) = driver
                        .verify_backing_extents(opened.authoritative.as_ref())
                        .await
                {
                    let _ = driver.shutdown().await;
                    let _ = resources.close().await;
                    return Err(error);
                }
                #[cfg(unix)]
                if let Some(mount_rs_journal::Recycling {
                    requests,
                    reclaimer,
                }) = opened.recycling
                    && let Err(error) = driver
                        .start_block_reuse(requests, move |lease, revision, live| {
                            reclaimer.apply(lease, revision, live)
                        })
                {
                    let _ = driver.shutdown().await;
                    let _ = resources.close().await;
                    return Err(error);
                }
                let resources = Arc::new(SplitResources {
                    providers: resources,
                    shutdown: TurnLock::default(),
                });
                Ok(Self {
                    inner: FilesystemInner::Split(Arc::new(driver), resources),
                })
            }
            Err(error) => {
                let _ = resources.close().await;
                Err(error)
            }
        }
    }

    /// Validate split-store ownership for server registration/admission.
    /// The returned generation is a snapshot; it does not authorize later writes.
    pub async fn checked_owner_fence(&self) -> Result<u64> {
        match &self.inner {
            FilesystemInner::Split(fs, _) => fs.checked_owner_fence().await,
            _ => Err(FsError::enotsup(
                "owner registration requires a split-store volume",
            )),
        }
    }

    /// Cache counters for split stores with the optional local RAM cache enabled.
    pub async fn block_cache_stats(&self) -> Option<BlockCacheStats> {
        match &self.inner {
            FilesystemInner::Split(_, resources) => match &resources.providers.cache {
                Some(cache) => Some(cache.stats().await),
                None => None,
            },
            _ => None,
        }
    }

    /// Evict only RAM block-cache copies. Disk cache, backing data and metadata remain
    /// untouched. Useful for cache administration and explicit cold-read audits.
    pub async fn clear_block_cache(&self) {
        if let FilesystemInner::Split(_, resources) = &self.inner
            && let Some(cache) = &resources.providers.cache
        {
            cache.clear().await;
        }
    }

    /// Sample the local RAM block cache and clear it if successive
    /// observations span at least `period` without activity. Call
    /// periodically. Returns false for a busy, empty or absent cache.
    pub fn clear_idle_block_cache(&self, period: std::time::Duration) -> bool {
        match &self.inner {
            FilesystemInner::Split(_, resources) => resources
                .providers
                .cache
                .as_ref()
                .is_some_and(|cache| cache.clear_if_idle(period)),
            _ => false,
        }
    }

    /// Counters for the optional persistent disk cache (independent of RAM).
    pub async fn disk_cache_stats(&self) -> Result<Option<DiskCacheStats>> {
        if let FilesystemInner::Split(_, resources) = &self.inner
            && let Some(cache) = &resources.providers.disk_cache
        {
            return cache.stats().await.map(Some);
        }
        Ok(None)
    }

    /// Clear disk copies only, retaining RAM entries and authoritative data.
    /// Clear both tiers while requests are quiescent for a fully cold audit.
    pub async fn clear_disk_cache(&self) -> Result<()> {
        if let FilesystemInner::Split(_, resources) = &self.inner
            && let Some(cache) = &resources.providers.disk_cache
        {
            cache.clear().await?;
        }
        Ok(())
    }

    /// Bind an offline MRC1 volume to its verified shared block backing.
    /// Call this only after all older mounts of the volume have stopped.
    /// Provider teardown is attempted after migration; teardown errors do not
    /// replace an acknowledged backing ID or the original migration error.
    pub async fn migrate_concurrent_backing(
        options: SplitOptions,
        expected_revision: u64,
    ) -> Result<ConcurrentBackingId> {
        if !options.concurrent_writes {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("migrate-concurrent-backing requires concurrent_writes"));
        }
        validate_concurrent_split_options(&options)?;
        let opened = open_storage(&options.metadata, &options.blocks).await?;
        let migration =
            migrate_mrc1_backing(&opened.metadata, &opened.blocks, expected_revision).await;
        complete_migration_after_teardown(migration, opened.close()).await
    }

    /// Enroll an initialized volume in directory ownership after all old mounts
    /// have stopped. Expected revision protects against accidental migration races.
    pub async fn enroll_directory_ownership(
        options: SplitOptions,
        expected_revision: u64,
    ) -> Result<ConcurrentBackingId> {
        if !options.delegated {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("directory enrollment requires shared ownership"));
        }
        validate_concurrent_split_options(&options)?;
        let opened = open_storage(&options.metadata, &options.blocks).await?;
        let enrollment = async {
            let loaded = opened.metadata.load().await?;
            loaded.validate()?;
            if loaded.revision != expected_revision || loaded.namespace.is_none() {
                return Err(FsError::new(ErrorCode::Eagain)
                    .with_message("initialized namespace revision changed"));
            }
            let backing = opened.blocks.prepare_concurrent_backing().await?;
            opened
                .metadata
                .prepare_delegated_mode(backing, expected_revision)
                .await?;
            opened.blocks.verify_concurrent_backing(backing).await?;
            Ok(backing)
        }
        .await;
        complete_migration_after_teardown(enrollment, opened.close()).await
    }

    /// Read persisted grants without mounting the filesystem.
    pub async fn directory_ownership_state(
        options: SplitOptions,
    ) -> Result<Option<DelegationState>> {
        validate_concurrent_split_options(&options)?;
        let opened = open_storage(&options.metadata, &options.blocks).await?;
        let state = async {
            let state = opened.metadata.delegation_state().await?;
            if let Some(state) = &state {
                opened
                    .blocks
                    .verify_concurrent_backing(state.backing)
                    .await?;
            }
            Ok(state)
        }
        .await;
        let _ = opened.close().await;
        state
    }

    /// Retire exactly the observed crashed-owner fence. Stop the owner's native
    /// mount before recovery; kernel caches are invalidated by unmount/remount.
    pub async fn recover_directory_ownership(
        options: SplitOptions,
        root: u64,
        expected_fence: u64,
    ) -> Result<()> {
        if !options.delegated {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("directory recovery requires shared ownership"));
        }
        validate_concurrent_split_options(&options)?;
        let opened = open_storage(&options.metadata, &options.blocks).await?;
        let recovery = async {
            let state = opened
                .metadata
                .delegation_state()
                .await?
                .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
            opened
                .blocks
                .verify_concurrent_backing(state.backing)
                .await?;
            opened
                .metadata
                .recover(&DelegatedRecovery {
                    backing: state.backing,
                    root,
                    expected_fence,
                })
                .await
        }
        .await;
        let _ = opened.close().await;
        recovery
    }

    /// Explicit operator-authorized recovery for an old unstamped SQLite MRC1
    /// metadata file. Only use after all old writers are stopped and the
    /// selected file is asserted to be the sole active metadata copy.
    /// These operator assertions cannot be proved by the expected volume ID.
    pub async fn reenroll_trusted_unstamped_sqlite_mrc1(
        options: SplitOptions,
        expected_revision: u64,
        expected_volume: VolumeId,
    ) -> Result<ConcurrentBackingId> {
        if !options.concurrent_writes
            || !matches!(
                options.metadata,
                StoreConfig::Sqlite { .. } | StoreConfig::SqliteShared { .. }
            )
        {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("trusted MRC1 reenrollment requires concurrent SQLite metadata"));
        }
        validate_concurrent_split_options(&options)?;
        let opened = open_storage(&options.metadata, &options.blocks).await?;
        let migration = migrate_trusted_unstamped_mrc1_backing(
            &opened.metadata,
            &opened.blocks,
            expected_revision,
            expected_volume,
        )
        .await;
        complete_migration_after_teardown(migration, opened.close()).await
    }

    /// Return the shared driver contract used by transports and loopback
    /// clients. The returned handle remains valid until this filesystem is
    /// shut down.
    pub fn driver(&self) -> Arc<dyn FsDriver> {
        match &self.inner {
            FilesystemInner::Memory(driver) => driver.clone(),
            FilesystemInner::Host(driver) => driver.clone(),
            FilesystemInner::Sqlite(driver) => driver.clone(),
            FilesystemInner::Split(driver, _) => driver.clone(),
        }
    }

    /// Claim a directory for direct SDK access. Native transports must claim
    /// before mounting and unmount before handing the directory to another client.
    pub async fn checkout_scope(
        &self,
        path: &str,
    ) -> Result<mount_rs_core::storage::DirectoryGrant> {
        match &self.inner {
            FilesystemInner::Split(driver, _) => driver.checkout_scope(path).await,
            _ => Err(FsError::new(ErrorCode::Enotsup)),
        }
    }

    /// Flush and release directory authority after all handles have closed.
    pub async fn checkin_scope(&self) -> Result<()> {
        match &self.inner {
            FilesystemInner::Split(driver, _) => driver.checkin_scope().await,
            _ => Err(FsError::new(ErrorCode::Enotsup)),
        }
    }

    pub async fn delegation_status(
        &self,
    ) -> Result<Option<mount_rs_core::storage::DirectoryGrant>> {
        match &self.inner {
            FilesystemInner::Split(driver, _) => driver.delegation_status().await,
            _ => Err(FsError::new(ErrorCode::Enotsup)),
        }
    }

    /// Return a driver decorated with optional application-owned telemetry.
    ///
    /// The decorator is feature-gated so the default SDK build has no
    /// observability dependency or runtime work. It only instruments this
    /// returned driver view; filesystem construction, shutdown, and the
    /// existing [`Self::driver`] behavior remain unchanged.
    #[cfg(feature = "observability")]
    pub fn driver_with_telemetry(&self, telemetry: Telemetry) -> Arc<dyn FsDriver> {
        mount_rs_observability::InstrumentedDriver::from_arc(self.driver(), telemetry).into_arc()
    }

    /// Return a driver decorated with the process-wide application telemetry.
    ///
    /// Applications can install exporters and then call
    /// [`crate::set_global_telemetry`] during startup. The default global handle is
    /// disabled, so this method is also a no-op at runtime until the
    /// application explicitly enables telemetry.
    #[cfg(feature = "observability")]
    pub fn observed_driver(&self) -> Arc<dyn FsDriver> {
        self.driver_with_telemetry(global_telemetry())
    }

    pub const fn kind(&self) -> FilesystemKind {
        match &self.inner {
            FilesystemInner::Memory(_) => FilesystemKind::Memory,
            FilesystemInner::Host(_) => FilesystemKind::Host,
            FilesystemInner::Sqlite(_) => FilesystemKind::Sqlite,
            FilesystemInner::Split(_, _) => FilesystemKind::SplitStore,
        }
    }

    /// Release writer leases and provider resources in the safe order.
    /// Retry shutdown after a transient flush or release failure. Split
    /// providers stay open while the driver still needs them for cleanup.
    /// Any clone can resume interrupted provider teardown and receive the
    /// driver's original error.
    pub async fn shutdown(&self) -> Result<()> {
        match &self.inner {
            FilesystemInner::Split(driver, resources) => {
                let mut shutdown = resources.shutdown.lock().await;
                if matches!(*shutdown, SplitShutdown::Open) {
                    let driver_result = driver.shutdown().await;
                    if driver_result.is_err() && !driver.shutdown_complete() {
                        return driver_result;
                    }
                    let providers = resources.providers.clone();
                    *shutdown = SplitShutdown::Closing(Box::pin(async move {
                        (driver_result, providers.close().await)
                    }));
                }
                let SplitShutdown::Closing(close) = &mut *shutdown else {
                    return Ok(());
                };
                let (driver_result, resources_result) = close.await;
                *shutdown = if resources_result.is_ok() {
                    SplitShutdown::Closed
                } else {
                    SplitShutdown::Open
                };
                driver_result.and(resources_result)
            }
            FilesystemInner::Memory(_) | FilesystemInner::Host(_) | FilesystemInner::Sqlite(_) => {
                Ok(())
            }
        }
    }
}

fn sqlite_durable_path(path: &Path) -> bool {
    let value = path.to_string_lossy();
    !value.is_empty() && value != ":memory:" && !value.starts_with("file:")
}

async fn complete_migration_after_teardown(
    migration: Result<ConcurrentBackingId>,
    teardown: impl Future<Output = Result<()>>,
) -> Result<ConcurrentBackingId> {
    // A committed MRC2 CAS cannot be reversed by a later close error. Keep
    // provider teardown best effort and preserve the migration outcome.
    let _ = teardown.await;
    migration
}

fn validate_concurrent_split_options(options: &SplitOptions) -> Result<()> {
    let local_journal = matches!(&options.metadata, StoreConfig::LocalJournal { .. })
        || matches!(&options.blocks, StoreConfig::LocalJournal { .. });
    if local_journal
        && (options.metadata != options.blocks
            || options.concurrent_writes
            || options.writeback
            || options.delegated
            || options.inode_updates)
    {
        return Err(FsError::new(ErrorCode::Einval).with_message(
            "a local journal requires a matching pair and synchronous, single-owner publication",
        ));
    }
    #[cfg(unix)]
    if local_journal && options.chunk_size_bytes > mount_rs_journal::MAX_BLOCK_BYTES {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("local journal chunks cannot exceed 16 MiB"));
    }
    if options.inode_updates
        && (!options.concurrent_writes || options.delegated || options.writeback)
    {
        return Err(FsError::new(ErrorCode::Einval).with_message(
            "inode_updates requires concurrent writes without directory ownership or writeback",
        ));
    }
    if options.delegated && (!options.concurrent_writes || options.writeback) {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("directory ownership requires shared mode without writeback"));
    }
    if options.checkout_path.is_some() && !options.delegated {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("checkout_path requires directory ownership"));
    }
    if options.concurrent_writes && options.writeback {
        return Err(
            FsError::new(ErrorCode::Einval).with_message("writeback requires exclusive ownership")
        );
    }
    if options.concurrent_writes {
        match &options.metadata {
            StoreConfig::FoundationDb {
                lease_authority: FoundationDbLeaseAuthority::RevisionCas,
                ..
            }
            | StoreConfig::Pglite { .. }
            | StoreConfig::Tidb { .. } => {}
            StoreConfig::Sqlite { path } | StoreConfig::SqliteShared { path, .. }
                if sqlite_durable_path(path) => {}
            StoreConfig::Sqlite { .. } | StoreConfig::SqliteShared { .. } => {
                return Err(FsError::new(ErrorCode::Einval).with_message(
                    "concurrent_writes SQLite metadata requires a durable local database path",
                ));
            }
            _ => {
                return Err(FsError::new(ErrorCode::Einval).with_message(
                    "concurrent_writes requires SQLite, PGlite, TiDB, or FoundationDB revision-CAS metadata",
                ));
            }
        }
        match &options.blocks {
            StoreConfig::Memory => {
                return Err(FsError::new(ErrorCode::Einval).with_message(
                    "concurrent_writes requires a shared block provider; memory blocks are unavailable to independent mounts",
                ));
            }
            StoreConfig::Sqlite { path } | StoreConfig::SqliteShared { path, .. }
                if !matches!(
                    &options.metadata,
                    StoreConfig::Sqlite { .. } | StoreConfig::SqliteShared { .. }
                ) || !sqlite_durable_path(path) =>
            {
                return Err(FsError::new(ErrorCode::Einval).with_message(
                    "concurrent_writes requires a shared block provider; local SQLite blocks require local SQLite metadata on the same host and a durable block database path",
                ));
            }
            _ => {}
        }
    } else if matches!(
        &options.metadata,
        StoreConfig::FoundationDb {
            lease_authority: FoundationDbLeaseAuthority::RevisionCas,
            ..
        }
    ) {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("FoundationDB revision-CAS metadata requires concurrent_writes"));
    }
    Ok(())
}

/// Owner-serving policies applied by the `split_with_*` runtime constructors.
struct RuntimeSetup {
    runtime: SplitRuntimeOptions,
    disk_cache: Option<DiskCacheOptions>,
    budget: DiskCacheBudget,
    verify_blocks: bool,
}

impl RuntimeSetup {
    fn validate(&self, options: &SplitOptions) -> Result<()> {
        if options.concurrent_writes || options.delegated {
            return Err(FsError::enotsup(
                "split runtime options require exclusive ownership",
            ));
        }
        if self.runtime.read_parallelism != 1 {
            return Err(FsError::new(ErrorCode::Einval).with_message(
                "read_parallelism must be 1; parallel block reads are not supported",
            ));
        }
        if self.disk_cache.as_ref().is_some_and(|cache| {
            cache.scope.is_empty() || cache.max_bytes < 80 || cache.max_entries == 0
        }) {
            return Err(
                FsError::new(ErrorCode::Einval).with_message("invalid disk cache scope or bounds")
            );
        }
        if self
            .runtime
            .block_cache
            .is_some_and(|cache| cache.max_bytes == 0 || cache.max_entries == 0)
        {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("enabled block cache requires positive byte and entry limits"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::storage::BlockId;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Waker};

    #[derive(Default)]
    struct FailNextFlush(Arc<AtomicBool>);

    impl BlockStoreDecorator for FailNextFlush {
        fn decorate(
            &self,
            _config: &StoreConfig,
            store: Arc<dyn BlockStore>,
        ) -> Result<Arc<dyn BlockStore>> {
            Ok(Arc::new(FaultBlocks(store, self.0.clone())))
        }
    }

    struct FaultBlocks(Arc<dyn BlockStore>, Arc<AtomicBool>);

    #[async_trait::async_trait]
    impl BlockStore for FaultBlocks {
        fn durable(&self) -> bool {
            self.0.durable()
        }

        async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
            self.0.put(bytes).await
        }

        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.0.get(id).await
        }

        async fn flush(&self) -> Result<()> {
            if self.1.swap(false, Ordering::SeqCst) {
                return Err(FsError::new(ErrorCode::Enospc));
            }
            self.0.flush().await
        }

        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.0.delete(id).await
        }
    }

    #[tokio::test]
    async fn split_shutdown_keeps_providers_open_only_while_cleanup_needs_them() {
        for writeback in [false, true] {
            let fault = FailNextFlush::default();
            let fs = Filesystem::split_with_block_decorator(
                SplitOptions::memory("shutdown", 4096).with_writeback(writeback),
                &fault,
            )
            .await
            .unwrap();
            let FilesystemInner::Split(driver, resources) = &fs.inner else {
                unreachable!()
            };
            let metadata = driver.metadata_store();
            driver.write_file("/file", b"data").await.unwrap();
            let before = metadata.load().await.unwrap().revision;
            if !writeback {
                // A strict read leaves an atime to publish on shutdown.
                let file = driver.open("/file", "r", 0).await.unwrap();
                let mut bytes = [0; 4];
                assert_eq!(file.read(&mut bytes, Some(0)).await.unwrap(), 4);
                file.close().await.unwrap();
            }
            fault.0.store(true, Ordering::SeqCst);
            assert_eq!(fs.shutdown().await.unwrap_err().code, ErrorCode::Enospc);
            let attempts = &resources.providers.close_probe.attempts;
            assert_eq!(attempts.load(Ordering::SeqCst), usize::from(writeback));
            assert_eq!(metadata.load().await.unwrap().revision, before);
            if !writeback {
                fs.clone().shutdown().await.unwrap();
                assert_eq!(attempts.load(Ordering::SeqCst), 1);
                assert_eq!(metadata.load().await.unwrap().revision, before + 1);
            }
            let reopened = ChunkedFs::open(
                metadata.as_ref().clone(),
                driver.block_store().as_ref().clone(),
                ChunkedOptions::fixed("reopened", 4096).unwrap(),
            )
            .await
            .expect("shutdown must release the lease before closing providers");
            reopened.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn cloned_shutdown_resumes_close_and_reports_the_unobserved_drain_error_once() {
        let fault = FailNextFlush::default();
        let fs = Filesystem::split_with_block_decorator(
            SplitOptions::memory("shutdown", 4096).with_writeback(true),
            &fault,
        )
        .await
        .unwrap();
        let other = fs.clone();
        let FilesystemInner::Split(driver, resources) = &fs.inner else {
            unreachable!()
        };
        driver.write_file("/file", b"old").await.unwrap();
        driver.syncfs().await.unwrap();
        driver.write_file("/file", b"replacement").await.unwrap();
        fault.0.store(true, Ordering::SeqCst);

        let probe = &resources.providers.close_probe;
        let hold = probe.gate.lock().await;
        let mut cx = Context::from_waker(Waker::noop());
        let mut first = Box::pin(fs.shutdown());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(driver.shutdown_complete());
        assert_eq!(probe.attempts.load(Ordering::SeqCst), 1);
        let mut retry = Box::pin(other.shutdown());
        assert!(retry.as_mut().poll(&mut cx).is_pending());
        drop(first);
        assert!(retry.as_mut().poll(&mut cx).is_pending());
        drop(hold);
        let error = retry.await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Enospc);
        assert_eq!(error.syscall.as_deref(), Some("block-flush"));
        fs.shutdown().await.unwrap();
        assert_eq!(probe.attempts.load(Ordering::SeqCst), 1);

        let reopened = ChunkedFs::open(
            driver.metadata_store().as_ref().clone(),
            driver.block_store().as_ref().clone(),
            ChunkedOptions::fixed("reopened", 4096).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(reopened.read_file("/file").await.unwrap(), b"old");
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cloned_shutdown_closes_providers_after_canceled_committed_release() {
        let fs = Filesystem::split(SplitOptions::memory("shutdown", 4096))
            .await
            .unwrap();
        let other = fs.clone();
        let FilesystemInner::Split(driver, resources) = &fs.inner else {
            unreachable!()
        };
        let metadata = driver.metadata_store();
        let reply = metadata.release_reply.lock().await;
        let mut first = Box::pin(fs.shutdown());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        // The release committed, but the original caller never got its reply.
        let successor = metadata
            .acquire_writer("next", std::time::Duration::from_secs(30))
            .await
            .unwrap();
        drop(first);
        drop(reply);
        assert!(!driver.shutdown_complete());
        let attempts = &resources.providers.close_probe.attempts;
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
        let error = other.shutdown().await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Estale);
        assert!(driver.shutdown_complete());
        fs.shutdown().await.unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        metadata.release_writer(&successor).await.unwrap();
    }

    #[tokio::test]
    async fn driver_access_reuses_storage_across_filesystem_clones() {
        let split = Filesystem::split(SplitOptions::memory("sdk-driver-share", 4096))
            .await
            .unwrap();
        for fs in [Filesystem::memory(MemoryOptions::default()), split] {
            let other = fs.clone();
            let driver = fs.driver();
            assert!(Arc::ptr_eq(&driver, &fs.driver()));
            assert!(Arc::ptr_eq(&driver, &other.driver()));
            let weak = Arc::downgrade(&driver);
            driver.write_file("/one", b"abc").await.unwrap();
            drop(driver);
            drop(other);
            assert_eq!(fs.driver().stat("/one").await.unwrap().size, 3);
            fs.shutdown().await.unwrap();
            drop(fs);
            assert!(weak.upgrade().is_none());
        }
    }

    #[tokio::test]
    async fn inode_options_reject_incompatible_modes_before_opening_storage() {
        let base = SplitOptions {
            metadata: StoreConfig::Tidb {
                connection: "mysql://root@127.0.0.1:1/test".into(),
                volume_key: "inode-validation".into(),
                durable: true,
            },
            blocks: StoreConfig::Tidb {
                connection: "mysql://root@127.0.0.1:1/test".into(),
                volume_key: "inode-validation".into(),
                durable: true,
            },
            ..SplitOptions::memory("inode-validation", 4096).with_inode_updates(true)
        };
        for options in [
            base.clone().with_writeback(true),
            base.clone()
                .with_ownership_mode(mount_rs_chunked::OwnershipMode::Shared),
            base.clone().with_concurrent_writes(false),
        ] {
            let error = Filesystem::split(options).await.err().unwrap();
            assert_eq!(error.code, ErrorCode::Einval);
            assert!(error.to_string().contains("inode_updates"));
        }
        let error = Filesystem::split(
            SplitOptions::memory("inode-validation", 4096).with_inode_updates(true),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.code, ErrorCode::Einval);
        assert!(error.to_string().contains("concurrent_writes requires"));
        assert!(base.clone().with_inode_updates(false).concurrent_writes);
        assert!(base.clone().with_concurrent_writes(true).inode_updates);
        assert!(base.with_inode_updates(true).concurrent_writes);
    }

    #[tokio::test]
    async fn concurrent_tidb_validates_shared_pairing_before_connecting() {
        let tidb = StoreConfig::Tidb {
            connection: "mysql://root@127.0.0.1:1/test".to_owned(),
            volume_key: "sdk-tidb".to_owned(),
            durable: true,
        };
        let mut options = SplitOptions {
            metadata: tidb.clone(),
            blocks: tidb,
            ..SplitOptions::memory("sdk-tidb", 4096)
        }
        .with_concurrent_writes(true);
        validate_concurrent_split_options(&options).expect("TiDB pair supports shared writes");
        for blocks in [
            StoreConfig::Memory,
            StoreConfig::Sqlite {
                path: "blocks.sqlite".into(),
            },
        ] {
            options.blocks = blocks;
            let error = Filesystem::split(options.clone())
                .await
                .err()
                .expect("reject local blocks before attempting the unreachable endpoint");
            assert_eq!(error.code, ErrorCode::Einval);
            assert!(error.to_string().contains("shared block"));
        }
    }

    #[tokio::test]
    async fn migrate_requires_concurrent_writes_before_opening_backing() {
        let options = SplitOptions::memory("sdk-migration-disabled", 4096);
        let error = Filesystem::migrate_concurrent_backing(options, 0)
            .await
            .expect_err("migration requires the concurrent writer mode");
        assert_eq!(error.code, ErrorCode::Einval);
        assert!(error.to_string().contains("concurrent_writes"));
    }

    #[tokio::test]
    async fn migrate_reuses_split_pairing_rules_before_opening_provider() {
        let options = SplitOptions {
            metadata: StoreConfig::FoundationDb {
                cluster_file: "/nonexistent/sdk-migration-fdb.cluster".into(),
                volume_key: "sdk-migration-pairing".to_owned(),
                durable: true,
                lease_authority: FoundationDbLeaseAuthority::RevisionCas,
            },
            blocks: StoreConfig::Memory,
            ..SplitOptions::memory("sdk-migration-pairing", 4096)
        }
        .with_concurrent_writes(true);
        let error = Filesystem::migrate_concurrent_backing(options, 0)
            .await
            .expect_err("local blocks must fail before FoundationDB opens");
        assert_eq!(error.code, ErrorCode::Einval);
        assert!(error.to_string().contains("shared block"));
    }

    #[tokio::test]
    async fn acknowledged_migration_keeps_backing_id_after_teardown_error() {
        let backing = ConcurrentBackingId::from_bytes([0x42; 16]).unwrap();
        let close_attempted = AtomicBool::new(false);
        let teardown = async {
            close_attempted.store(true, Ordering::SeqCst);
            Err::<(), FsError>(FsError::new(ErrorCode::Eio).with_syscall("provider close"))
        };

        let returned = complete_migration_after_teardown(Ok(backing), teardown)
            .await
            .expect("an acknowledged migration remains successful after teardown fails");
        assert!(close_attempted.load(Ordering::SeqCst));
        assert_eq!(returned, backing);
    }

    #[tokio::test]
    async fn failed_migration_still_attempts_teardown_and_keeps_primary_error() {
        let close_attempted = AtomicBool::new(false);
        let teardown = async {
            close_attempted.store(true, Ordering::SeqCst);
            Err::<(), FsError>(FsError::new(ErrorCode::Eio).with_syscall("provider close"))
        };

        let error = complete_migration_after_teardown(
            Err(FsError::new(ErrorCode::Eagain).with_syscall("migrate MRC1 backing")),
            teardown,
        )
        .await
        .expect_err("migration failure remains primary after teardown fails");
        assert!(close_attempted.load(Ordering::SeqCst));
        assert_eq!(error.code, ErrorCode::Eagain);
    }
}
