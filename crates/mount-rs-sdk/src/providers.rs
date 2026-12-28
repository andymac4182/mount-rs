//! Built-in provider opening and resource cleanup.

#[cfg(all(
    feature = "foundationdb",
    any(
        all(target_os = "linux", target_arch = "x86_64"),
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "macos", target_arch = "aarch64"),
    )
))]
use std::path::Path;
use std::sync::Arc;

use mount_rs_aws_s3::{AwsS3BlockStore, AwsS3Config};
use mount_rs_chunked::CachedBlockStore;
use mount_rs_core::storage::{BlockStore, MetadataStore};
use mount_rs_core::{Result, backend_error};
#[cfg(all(
    feature = "foundationdb",
    any(
        all(target_os = "linux", target_arch = "x86_64"),
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "macos", target_arch = "aarch64"),
    )
))]
use mount_rs_foundationdb::{
    FoundationDbLimits, FoundationDbSharedLeaseOracle, FoundationDbStorage,
    FoundationDbStorageOptions,
};
use mount_rs_host::{DiskCacheBudget, DiskCachedBlockStore, LocalBlockStore};
use mount_rs_memory::{MemoryBlockStore, MemoryMetadataStore};
use mount_rs_pglite::{PgliteBlockStore, PgliteMetadataStore, PgliteStorageOptions};
use mount_rs_r2::{R2BlockStore, R2Config};
use mount_rs_rustfs::{RustFsBlockStore, RustFsConfig};
use mount_rs_slatedb::{SlateDbMetadataStore, rustfs_object_store};
use mount_rs_sqlite::{SqliteBlockStore, SqliteMetadataStore};
use mount_rs_tidb::{TidbBlockStore, TidbMetadataStore, TidbStorageOptions};

#[cfg(all(
    feature = "foundationdb",
    any(
        all(target_os = "linux", target_arch = "x86_64"),
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "macos", target_arch = "aarch64"),
    )
))]
use crate::options::FoundationDbLeaseAuthority;
use crate::options::{BlockCacheOptions, DiskCacheOptions, StoreConfig};
use crate::stores::{ErasedBlockStore, ErasedMetadataStore};

#[derive(Clone)]
enum ProviderResource {
    PgliteMetadata(PgliteMetadataStore),
    PgliteBlocks(PgliteBlockStore),
    TidbMetadata(TidbMetadataStore),
    TidbBlocks(TidbBlockStore),
    SlateDbMetadata(SlateDbMetadataStore),
    #[cfg(all(
        feature = "foundationdb",
        any(
            all(target_os = "linux", target_arch = "x86_64"),
            all(target_os = "linux", target_arch = "aarch64"),
            all(target_os = "macos", target_arch = "x86_64"),
            all(target_os = "macos", target_arch = "aarch64"),
        )
    ))]
    FoundationDb(FoundationDbStorage),
}

impl ProviderResource {
    async fn close(&self) -> Result<()> {
        match self {
            Self::PgliteMetadata(store) => store.close().await,
            Self::PgliteBlocks(store) => store.close().await,
            Self::TidbMetadata(store) => store.close().await,
            Self::TidbBlocks(store) => store.close().await,
            Self::SlateDbMetadata(store) => store.close().await,
            #[cfg(all(
                feature = "foundationdb",
                any(
                    all(target_os = "linux", target_arch = "x86_64"),
                    all(target_os = "linux", target_arch = "aarch64"),
                    all(target_os = "macos", target_arch = "x86_64"),
                    all(target_os = "macos", target_arch = "aarch64"),
                )
            ))]
            // FoundationDB storage owns the process-scoped network guard. It
            // must stay alive until the provider handles themselves are
            // dropped, so shutdown only releases the chunked lease here.
            Self::FoundationDb(storage) => {
                let _ = storage;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct CloseProbe {
    pub(crate) attempts: std::sync::atomic::AtomicUsize,
    pub(crate) gate: mount_rs_core::turn_gate::TurnGate,
}

#[derive(Clone, Default)]
pub(crate) struct StorageResources {
    pub(crate) disk_cache: Option<DiskCachedBlockStore<dyn BlockStore>>,
    pub(crate) cache: Option<CachedBlockStore<dyn BlockStore>>,
    resources: Vec<ProviderResource>,
    #[cfg(test)]
    pub(crate) close_probe: Arc<CloseProbe>,
}

impl StorageResources {
    pub(crate) async fn close(&self) -> Result<()> {
        #[cfg(test)]
        {
            self.close_probe
                .attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _turn = self.close_probe.gate.lock().await;
        }
        let mut first_error = None;
        for resource in &self.resources {
            if let Err(error) = resource.close().await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

pub(crate) struct OpenStorage {
    #[cfg(unix)]
    pub(crate) recycling: Option<mount_rs_journal::Recycling>,
    /// The provider block store beneath any local caches.
    pub(crate) authoritative: Arc<dyn BlockStore>,
    pub(crate) metadata: ErasedMetadataStore,
    pub(crate) blocks: ErasedBlockStore,
    pub(crate) resources: StorageResources,
}

impl OpenStorage {
    pub(crate) async fn close(self) -> Result<()> {
        // The provider handles and FoundationDB network guard remain owned by
        // `self` until resource shutdown finishes on both result paths.
        self.resources.close().await
    }
}

pub(crate) async fn open_storage(
    metadata: &StoreConfig,
    blocks: &StoreConfig,
) -> Result<OpenStorage> {
    open_storage_decorated(metadata, blocks, None).await
}

/// Optional owner-local cache tiers layered above the authoritative blocks.
#[derive(Clone, Default)]
pub(crate) struct CacheLayers {
    pub(crate) block_cache: Option<BlockCacheOptions>,
    pub(crate) disk_cache: Option<DiskCacheOptions>,
    pub(crate) budget: DiskCacheBudget,
}

pub(crate) async fn open_storage_decorated(
    metadata: &StoreConfig,
    blocks: &StoreConfig,
    decorator: Option<&dyn crate::filesystem::BlockStoreDecorator>,
) -> Result<OpenStorage> {
    open_storage_layered(metadata, blocks, decorator, CacheLayers::default()).await
}

struct ProviderPair {
    metadata: Arc<dyn MetadataStore>,
    blocks: Arc<dyn BlockStore>,
    resources: Vec<ProviderResource>,
    #[cfg(unix)]
    recycling: Option<mount_rs_journal::Recycling>,
}

fn require_pair() -> mount_rs_core::FsError {
    mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Einval)
        .with_message("both local journal roles must belong to the same volume")
}

async fn open_pair(metadata: &StoreConfig, blocks: &StoreConfig) -> Result<ProviderPair> {
    // Do not create either half of a mismatched pair.
    if matches!(metadata, StoreConfig::LocalJournal { .. })
        || matches!(blocks, StoreConfig::LocalJournal { .. })
    {
        if metadata != blocks {
            return Err(require_pair());
        }
        #[cfg(unix)]
        if let StoreConfig::LocalJournal {
            directory,
            block_max_bytes,
            reuse_after_bytes,
            paired_checkpoints,
            expected_volume_id,
        } = metadata
        {
            let (mut metadata, blocks, recycling) = if let Some(threshold) = reuse_after_bytes {
                let (metadata, blocks, recycling) = mount_rs_journal::open_with_reuse(
                    directory,
                    *block_max_bytes,
                    *expected_volume_id,
                    *threshold,
                )
                .await?;
                (metadata, blocks, Some(recycling))
            } else {
                let (metadata, blocks) = match *expected_volume_id {
                    Some(id) => {
                        mount_rs_journal::open_existing(directory, *block_max_bytes, id).await?
                    }
                    None => mount_rs_journal::open(directory, *block_max_bytes).await?,
                };
                (metadata, blocks, None)
            };
            if *paired_checkpoints {
                metadata.enable_paired_checkpoints().await;
            }
            return Ok(ProviderPair {
                metadata: Arc::new(metadata),
                blocks: Arc::new(blocks),
                resources: Vec::new(),
                recycling,
            });
        }
        return Err(mount_rs_core::FsError::enotsup(
            "local journals require Unix",
        ));
    }
    let (metadata, mut metadata_resources) = open_metadata(metadata).await?;
    let (blocks, mut block_resources) = match open_blocks(blocks).await {
        Ok(opened) => opened,
        Err(error) => {
            let resources = StorageResources {
                resources: metadata_resources,
                ..Default::default()
            };
            let _ = resources.close().await;
            return Err(error);
        }
    };
    metadata_resources.append(&mut block_resources);
    Ok(ProviderPair {
        metadata,
        blocks,
        resources: metadata_resources,
        #[cfg(unix)]
        recycling: None,
    })
}

pub(crate) async fn open_storage_layered(
    metadata: &StoreConfig,
    blocks: &StoreConfig,
    decorator: Option<&dyn crate::filesystem::BlockStoreDecorator>,
    layers: CacheLayers,
) -> Result<OpenStorage> {
    let block_config = blocks;
    if decorator.is_some()
        && matches!(
            blocks,
            StoreConfig::LocalJournal {
                reuse_after_bytes: Some(_),
                ..
            }
        )
    {
        return Err(mount_rs_core::FsError::enotsup(
            "journal reuse with external block decorators",
        ));
    }
    let ProviderPair {
        metadata,
        blocks,
        resources: metadata_resources,
        #[cfg(unix)]
        recycling,
    } = open_pair(metadata, blocks).await?;
    let blocks = match decorator {
        Some(decorator) => match decorator.decorate(block_config, blocks) {
            Ok(blocks) => blocks,
            Err(error) => {
                let resources = StorageResources {
                    resources: metadata_resources,
                    ..Default::default()
                };
                let _ = resources.close().await;
                return Err(error);
            }
        },
        None => blocks,
    };
    let authoritative = blocks.clone();
    let disk_cache = match layers.disk_cache {
        Some(options) => match DiskCachedBlockStore::open_with_budget(
            blocks.clone(),
            options.root,
            &options.scope,
            options.max_bytes,
            options.max_entries,
            layers.budget,
        )
        .await
        {
            Ok(cache) => Some(cache),
            Err(error) => {
                let resources = StorageResources {
                    resources: metadata_resources,
                    ..Default::default()
                };
                let _ = resources.close().await;
                return Err(error);
            }
        },
        None => None,
    };
    let blocks: Arc<dyn BlockStore> = match &disk_cache {
        Some(cache) => Arc::new(cache.clone()),
        None => blocks,
    };
    let cache = layers.block_cache.map(|options| {
        CachedBlockStore::from_shared(blocks.clone(), options.max_bytes, options.max_entries)
    });
    let blocks: Arc<dyn BlockStore> = match &cache {
        Some(cache) => Arc::new(cache.clone()),
        None => blocks,
    };
    #[cfg(feature = "observability")]
    let (metadata, blocks) = {
        let telemetry = mount_rs_observability::global();
        (
            ErasedMetadataStore::new(metadata, telemetry.clone()),
            ErasedBlockStore::new(blocks, telemetry),
        )
    };
    #[cfg(not(feature = "observability"))]
    let (metadata, blocks) = (
        ErasedMetadataStore::new(metadata),
        ErasedBlockStore::new(blocks),
    );
    Ok(OpenStorage {
        #[cfg(unix)]
        recycling,
        authoritative,
        metadata,
        blocks,
        resources: StorageResources {
            cache,
            disk_cache,
            resources: metadata_resources,
            #[cfg(test)]
            close_probe: Arc::default(),
        },
    })
}

async fn open_metadata(
    provider: &StoreConfig,
) -> Result<(Arc<dyn MetadataStore>, Vec<ProviderResource>)> {
    match provider {
        StoreConfig::LocalJournal { .. } => Err(require_pair()),
        StoreConfig::Local { .. } | StoreConfig::LocalWithWriteBudget { .. } => Err(
            mount_rs_core::FsError::enotsup("local files are block-only"),
        ),
        StoreConfig::TidbShared {
            pool,
            volume_key,
            durable,
        } => {
            // The application owns the pool; closing this volume leaves it open.
            let store = pool
                .metadata(TidbStorageOptions::new(volume_key.clone()).with_durable(*durable))
                .await?;
            Ok((Arc::new(store), Vec::new()))
        }
        StoreConfig::Memory => Ok((Arc::new(MemoryMetadataStore::new()), Vec::new())),
        StoreConfig::Sqlite { path } => {
            Ok((Arc::new(SqliteMetadataStore::open(path)?), Vec::new()))
        }
        StoreConfig::SqliteShared { path, pool } => Ok((
            Arc::new(SqliteMetadataStore::open_with_pool(path, pool)?),
            Vec::new(),
        )),
        StoreConfig::Pglite {
            connection,
            volume_key,
            durable,
        } => {
            let store = PgliteMetadataStore::connect_with_options(
                connection,
                PgliteStorageOptions::new(volume_key.clone()).with_durable(*durable),
            )
            .await?;
            Ok((
                Arc::new(store.clone()),
                vec![ProviderResource::PgliteMetadata(store)],
            ))
        }
        StoreConfig::Tidb {
            connection,
            volume_key,
            durable,
        } => {
            let store = TidbMetadataStore::connect_with_options(
                connection,
                TidbStorageOptions::new(volume_key.clone()).with_durable(*durable),
            )
            .await?;
            Ok((
                Arc::new(store.clone()),
                vec![ProviderResource::TidbMetadata(store)],
            ))
        }
        StoreConfig::SlateDb {
            endpoint,
            bucket,
            region,
            path,
            access_key_id,
            secret_access_key,
            durable,
        } => {
            let config = RustFsConfig {
                endpoint: endpoint.clone(),
                bucket: bucket.clone(),
                region: region.clone(),
                access_key_id: access_key_id.clone(),
                secret_access_key: secret_access_key.clone(),
            };
            let objects = rustfs_object_store(&config)?;
            let store = SlateDbMetadataStore::open_with_durable(path, objects, *durable).await?;
            Ok((
                Arc::new(store.clone()),
                vec![ProviderResource::SlateDbMetadata(store)],
            ))
        }
        StoreConfig::FoundationDb {
            cluster_file,
            volume_key,
            durable,
            lease_authority,
        } => {
            #[cfg(all(
                feature = "foundationdb",
                any(
                    all(target_os = "linux", target_arch = "x86_64"),
                    all(target_os = "linux", target_arch = "aarch64"),
                    all(target_os = "macos", target_arch = "x86_64"),
                    all(target_os = "macos", target_arch = "aarch64"),
                )
            ))]
            {
                let storage =
                    open_foundationdb_storage(cluster_file, volume_key, *durable, lease_authority)?;
                let store = storage.metadata();
                Ok((
                    Arc::new(store),
                    vec![ProviderResource::FoundationDb(storage)],
                ))
            }
            #[cfg(not(all(
                feature = "foundationdb",
                any(
                    all(target_os = "linux", target_arch = "x86_64"),
                    all(target_os = "linux", target_arch = "aarch64"),
                    all(target_os = "macos", target_arch = "x86_64"),
                    all(target_os = "macos", target_arch = "aarch64"),
                )
            )))]
            {
                let _ = (cluster_file, volume_key, durable, lease_authority);
                Err(mount_rs_core::FsError::enotsup(
                    "FoundationDB SDK support (enable the foundationdb feature on a supported native target)",
                ))
            }
        }
        StoreConfig::R2 { .. }
        | StoreConfig::R2Shared { .. }
        | StoreConfig::RustFs { .. }
        | StoreConfig::AwsS3 { .. } => Err(backend_error(
            "object-store metadata is unsupported; R2, RustFS, and AWS S3 are block-only",
        )),
    }
}

async fn open_blocks(
    provider: &StoreConfig,
) -> Result<(Arc<dyn BlockStore>, Vec<ProviderResource>)> {
    match provider {
        StoreConfig::LocalJournal { .. } => Err(require_pair()),
        StoreConfig::Local { path } => Ok((Arc::new(LocalBlockStore::open(path)?), Vec::new())),
        StoreConfig::LocalWithWriteBudget { path, budget } => Ok((
            Arc::new(LocalBlockStore::open_with_write_budget(
                path,
                budget.clone(),
            )?),
            Vec::new(),
        )),
        StoreConfig::TidbShared {
            pool,
            volume_key,
            durable,
        } => {
            let store = pool
                .blocks(TidbStorageOptions::new(volume_key.clone()).with_durable(*durable))
                .await?;
            Ok((Arc::new(store), Vec::new()))
        }
        StoreConfig::R2Shared {
            client,
            prefix,
            durable,
        } => Ok((
            Arc::new(client.blocks(prefix.clone(), *durable)?),
            Vec::new(),
        )),
        StoreConfig::Memory => Ok((Arc::new(MemoryBlockStore::new()), Vec::new())),
        StoreConfig::SlateDb { .. } => Err(mount_rs_core::FsError::enotsup(
            "SlateDB is a metadata provider; use RustFS for immutable blocks",
        )),
        StoreConfig::Sqlite { path } => Ok((Arc::new(SqliteBlockStore::open(path)?), Vec::new())),
        StoreConfig::SqliteShared { path, pool } => Ok((
            Arc::new(SqliteBlockStore::open_with_pool(path, pool)?),
            Vec::new(),
        )),
        StoreConfig::Pglite {
            connection,
            volume_key,
            durable,
        } => {
            let store = PgliteBlockStore::connect_with_options(
                connection,
                PgliteStorageOptions::new(volume_key.clone()).with_durable(*durable),
            )
            .await?;
            Ok((
                Arc::new(store.clone()),
                vec![ProviderResource::PgliteBlocks(store)],
            ))
        }
        StoreConfig::Tidb {
            connection,
            volume_key,
            durable,
        } => {
            let store = TidbBlockStore::connect_with_options(
                connection,
                TidbStorageOptions::new(volume_key.clone()).with_durable(*durable),
            )
            .await?;
            Ok((
                Arc::new(store.clone()),
                vec![ProviderResource::TidbBlocks(store)],
            ))
        }
        StoreConfig::FoundationDb {
            cluster_file,
            volume_key,
            durable,
            lease_authority,
        } => {
            #[cfg(all(
                feature = "foundationdb",
                any(
                    all(target_os = "linux", target_arch = "x86_64"),
                    all(target_os = "linux", target_arch = "aarch64"),
                    all(target_os = "macos", target_arch = "x86_64"),
                    all(target_os = "macos", target_arch = "aarch64"),
                )
            ))]
            {
                let storage =
                    open_foundationdb_storage(cluster_file, volume_key, *durable, lease_authority)?;
                let store = storage.blocks();
                Ok((
                    Arc::new(store),
                    vec![ProviderResource::FoundationDb(storage)],
                ))
            }
            #[cfg(not(all(
                feature = "foundationdb",
                any(
                    all(target_os = "linux", target_arch = "x86_64"),
                    all(target_os = "linux", target_arch = "aarch64"),
                    all(target_os = "macos", target_arch = "x86_64"),
                    all(target_os = "macos", target_arch = "aarch64"),
                )
            )))]
            {
                let _ = (cluster_file, volume_key, durable, lease_authority);
                Err(mount_rs_core::FsError::enotsup(
                    "FoundationDB SDK support (enable the foundationdb feature on a supported native target)",
                ))
            }
        }
        StoreConfig::R2 {
            endpoint,
            bucket,
            prefix,
            access_key_id,
            secret_access_key,
            durable,
        } => {
            let config = R2Config {
                endpoint: endpoint.clone(),
                bucket: bucket.clone(),
                access_key_id: access_key_id.clone(),
                secret_access_key: secret_access_key.clone(),
                state_key: prefix.clone(),
            };
            let store = R2BlockStore::from_config_with_durable(&config, prefix.clone(), *durable)?;
            Ok((Arc::new(store), Vec::new()))
        }
        StoreConfig::RustFs {
            endpoint,
            bucket,
            region,
            prefix,
            access_key_id,
            secret_access_key,
            durable,
        } => {
            let config = RustFsConfig {
                endpoint: endpoint.clone(),
                bucket: bucket.clone(),
                region: region.clone(),
                access_key_id: access_key_id.clone(),
                secret_access_key: secret_access_key.clone(),
            };
            let store = RustFsBlockStore::from_config(&config, prefix.clone(), *durable)?;
            Ok((Arc::new(store), Vec::new()))
        }
        StoreConfig::AwsS3 {
            bucket,
            region,
            prefix,
            durable,
        } => {
            let config = AwsS3Config {
                bucket: bucket.clone(),
                region: region.clone(),
            };
            let store =
                AwsS3BlockStore::from_config_with_durable(&config, prefix.clone(), *durable)?;
            Ok((Arc::new(store), Vec::new()))
        }
    }
}

#[cfg(all(
    feature = "foundationdb",
    any(
        all(target_os = "linux", target_arch = "x86_64"),
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "macos", target_arch = "aarch64"),
    )
))]
fn open_foundationdb_storage(
    cluster_file: &Path,
    volume_key: &str,
    durable: bool,
    lease_authority: &FoundationDbLeaseAuthority,
) -> Result<FoundationDbStorage> {
    let options = FoundationDbStorageOptions::new(volume_key).with_durable(durable);
    let options = match lease_authority {
        FoundationDbLeaseAuthority::PersistedSingleAuthority => {
            options.with_persisted_lease_oracle()
        }
        FoundationDbLeaseAuthority::SharedProvider { authority_prefix } => {
            let oracle = FoundationDbSharedLeaseOracle::connect(
                cluster_file,
                authority_prefix,
                FoundationDbLimits::default(),
            )?;
            options.with_production_lease_oracle(oracle)
        }
        FoundationDbLeaseAuthority::RevisionCas => options.without_lease_oracle(),
    };
    FoundationDbStorage::connect(cluster_file, options)
}
