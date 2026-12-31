//! Public Rust consumer API for mount-rs.
//!
//! Backend implementations remain separate integration crates. This facade
//! gives applications and the Rust CLI one stable place to construct a
//! filesystem, compose independent metadata/block providers, access the
//! shared [`mount_rs_core::FsDriver`] contract, and finish provider cleanup.

pub mod filesystem;
pub mod options;
mod providers;
mod stores;

pub use filesystem::{BlockStoreDecorator, Filesystem, FilesystemKind};
pub use mount_rs_auto::{
    AutoMount, AutoMountError, AutoMountOptions, AutoProbe, AutoTransport, Transport,
    TransportProbe, probe_transports,
};
pub use mount_rs_block_cache::{BlockCacheStats, DiskCacheBudget, DiskCacheLayout, DiskCacheStats};
pub use mount_rs_chunked::{AtimePolicy, OwnershipMode};
pub use mount_rs_core::{
    Capabilities, DirEntry, ErrorCode, FileHandle, FsDriver, Loopback, MkdirOptions, OpenFlags,
    Result, Stats, StatsFs,
};
pub use mount_rs_host::HostFsOptions as HostOptions;
pub use mount_rs_host::LocalWriteBudget;
pub use mount_rs_memfs::MemoryOptions;
#[cfg(feature = "observability")]
pub use mount_rs_observability::{
    Telemetry, TelemetryConfig, global as global_telemetry, set_global as set_global_telemetry,
};
pub use mount_rs_r2::SharedR2Client;
pub use mount_rs_sqlite::SqliteWorkerPool;
pub use mount_rs_tidb::TidbStorePool;
pub use options::{
    BlockCacheOptions, DiskCacheOptions, FoundationDbLeaseAuthority, SplitOptions,
    SplitRuntimeOptions, StoreConfig,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn write_through_caches_preserve_the_backing_put_barrier() {
        use crate::providers::open_storage_layered;
        use mount_rs_block_cache::CacheLayers;
        use mount_rs_core::storage::BlockStore;

        let pool = SqliteWorkerPool::new(2).unwrap();
        for sqlite in [false, true] {
            for disk in [false, true] {
                if disk && !cfg!(unix) {
                    continue;
                }
                let root = tempfile::tempdir().unwrap();
                let store = if sqlite {
                    StoreConfig::SqliteShared {
                        path: root.path().join("blocks.db"),
                        pool: pool.clone(),
                    }
                } else {
                    StoreConfig::Memory
                };
                let layers = CacheLayers {
                    block_cache: Some(BlockCacheOptions {
                        max_bytes: 1024,
                        max_entries: 4,
                    }),
                    disk_cache: disk.then(|| DiskCacheOptions {
                        root: root.path().to_owned(),
                        scope: "test-volume".into(),
                        max_bytes: 1024,
                        max_entries: 4,
                    }),
                    ..Default::default()
                };
                let opened = open_storage_layered(&StoreConfig::Memory, &store, None, layers)
                    .await
                    .unwrap();
                assert_eq!(opened.blocks.put_includes_flush_barrier(), sqlite);
                let id = opened.blocks.put(b"checked").await.unwrap();
                assert_eq!(opened.authoritative.get(&id).await.unwrap(), b"checked");
                opened.blocks.flush().await.unwrap();
                opened.close().await.unwrap();
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hybrid_only_exposes_hot_hits_through_disk_controls() {
        let root = tempfile::tempdir().unwrap();
        let filesystem = Filesystem::split_with_disk_cache_budget(
            SplitOptions::memory("hybrid", 65536),
            SplitRuntimeOptions::default(),
            DiskCacheOptions {
                root: root.path().to_owned(),
                scope: "disposable-generation".into(),
                max_bytes: 4 << 20,
                max_entries: 128,
            },
            DiskCacheBudget::default()
                .with_hybrid(true)
                .with_hot_bytes(1 << 20),
        )
        .await
        .unwrap();
        let view = Loopback::from_arc(filesystem.driver());
        let bytes = vec![37; 65536 + 4096];
        view.write_file("/data", &bytes).await.unwrap();
        for _ in 0..2 {
            filesystem.clear_block_cache().await;
            assert_eq!(view.read_file("/data").await.unwrap(), bytes);
        }
        assert!(filesystem.block_cache_stats().await.is_none());
        let stats = filesystem.disk_cache_stats().await.unwrap().unwrap();
        assert_eq!(stats.resident_entries, 2);
        assert!(stats.hot_hits >= 2);
        let driver = filesystem.driver();
        let pinned = driver
            .try_cached_file_snapshot("/data", bytes.len())
            .unwrap();
        if mount_rs_core::diagnostics::profile::enabled() {
            // Profiling requires the regular, instrumented read path.
            assert!(pinned.is_none());
        } else {
            let snapshot = pinned.as_ref().unwrap();
            assert_eq!(snapshot.bytes.len(), 2);
            assert_eq!(snapshot.bytes[0].as_ref(), &bytes[..65536]);
            assert_eq!(snapshot.bytes[1].as_ref(), &bytes[65536..]);
            let after = filesystem.disk_cache_stats().await.unwrap().unwrap();
            assert_eq!(after.hot_hits, stats.hot_hits + 2);
        }
        filesystem.clear_disk_cache().await.unwrap();
        assert!(
            driver
                .try_cached_file_snapshot("/data", bytes.len())
                .unwrap()
                .is_none()
        );
        if let Some(snapshot) = pinned {
            assert_eq!(snapshot.bytes[0].as_ref(), &bytes[..65536]);
        }
        assert_eq!(
            filesystem
                .disk_cache_stats()
                .await
                .unwrap()
                .unwrap()
                .resident_entries,
            0
        );
        assert_eq!(view.read_file("/data").await.unwrap(), bytes);
        filesystem.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn block_decorator_receives_original_config_and_is_used() {
        struct Reject;
        impl BlockStoreDecorator for Reject {
            fn decorate(
                &self,
                config: &StoreConfig,
                _store: std::sync::Arc<dyn mount_rs_core::storage::BlockStore>,
            ) -> Result<std::sync::Arc<dyn mount_rs_core::storage::BlockStore>> {
                assert!(matches!(config, StoreConfig::Memory));
                Err(mount_rs_core::FsError::new(ErrorCode::Eacces)
                    .with_message("decorator rejection"))
            }
        }
        let error = Filesystem::split_with_block_decorator(
            SplitOptions::memory("decorated", 4096),
            &Reject,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.code, ErrorCode::Eacces);
        assert!(error.to_string().contains("decorator rejection"));
    }

    #[tokio::test]
    async fn decorated_filesystem_preserves_io_and_shutdown() {
        struct PassThrough;
        impl BlockStoreDecorator for PassThrough {
            fn decorate(
                &self,
                _config: &StoreConfig,
                store: std::sync::Arc<dyn mount_rs_core::storage::BlockStore>,
            ) -> Result<std::sync::Arc<dyn mount_rs_core::storage::BlockStore>> {
                Ok(store)
            }
        }
        let filesystem = Filesystem::split_with_block_decorator(
            SplitOptions::memory("decorated-io", 4),
            &PassThrough,
        )
        .await
        .unwrap();
        let view = Loopback::from_arc(filesystem.driver());
        view.write_file("/data", b"multiple chunks").await.unwrap();
        assert_eq!(view.read_file("/data").await.unwrap(), b"multiple chunks");
        filesystem.shutdown().await.unwrap();
    }

    #[test]
    fn ownership_builders_preserve_legacy_defaults_and_select_writeback() {
        let legacy = SplitOptions::memory("legacy", 4096);
        assert!(!legacy.writeback);
        assert!(!legacy.concurrent_writes);
        assert!(!legacy.delegated);
        assert!(legacy.checkout_path.is_none());
        let exclusive = legacy.clone().with_ownership_mode(OwnershipMode::Exclusive);
        assert!(exclusive.writeback);
        assert!(!exclusive.concurrent_writes);
        let shared = exclusive.with_ownership_mode(OwnershipMode::Shared);
        assert!(!shared.writeback);
        assert!(shared.concurrent_writes);
        assert!(shared.delegated);
        let scoped = shared.with_checkout_path("/tenant");
        assert_eq!(scoped.checkout_path.as_deref(), Some("/tenant"));
        let legacy_cas = scoped.clone().with_concurrent_writes(true);
        assert!(!legacy_cas.delegated);
        assert!(legacy_cas.checkout_path.is_none());
        let exclusive = scoped.with_ownership_mode(OwnershipMode::Exclusive);
        assert!(!exclusive.delegated);
        assert!(exclusive.checkout_path.is_none());
    }

    #[tokio::test]
    async fn shared_writeback_is_rejected_before_provider_open() {
        let options = SplitOptions::memory("invalid", 4096)
            .with_concurrent_writes(true)
            .with_writeback(true);
        let error = Filesystem::split(options).await.err().unwrap();
        assert_eq!(error.code, ErrorCode::Einval);
        assert!(error.to_string().contains("writeback requires exclusive"));
    }

    #[test]
    fn store_config_debug_redacts_credential_bearing_values() {
        let r2 = StoreConfig::R2 {
            endpoint: "https://example.invalid".to_owned(),
            bucket: "bucket".to_owned(),
            prefix: "volume".to_owned(),
            access_key_id: "access-key".to_owned(),
            secret_access_key: "secret-value".to_owned(),
            durable: true,
        };
        let pglite = StoreConfig::Pglite {
            connection: "postgres://user:password@example.invalid/db".to_owned(),
            volume_key: "volume".to_owned(),
            durable: true,
        };
        let mut rustfs = StoreConfig::RustFs {
            endpoint: "http://127.0.0.1:9878/tenant-secret".to_owned(),
            bucket: "bucket".to_owned(),
            region: "us-east-1".to_owned(),
            prefix: "volume".to_owned(),
            access_key_id: "rustfs-access-key".to_owned(),
            secret_access_key: "rustfs-secret-value".to_owned(),
            durable: true,
        };
        let slatedb = StoreConfig::SlateDb {
            endpoint: "http://127.0.0.1:9878/private-path".to_owned(),
            bucket: "bucket".to_owned(),
            region: "us-east-1".to_owned(),
            path: "metadata".to_owned(),
            access_key_id: "slatedb-access-key".to_owned(),
            secret_access_key: "slatedb-secret".to_owned(),
            durable: false,
        };
        let slatedb_debug = format!("{slatedb:?}");
        assert!(!slatedb_debug.contains("private-path"));
        assert!(!slatedb_debug.contains("slatedb-access-key"));
        assert!(!slatedb_debug.contains("slatedb-secret"));

        let r2_debug = format!("{r2:?}");
        let pglite_debug = format!("{pglite:?}");
        let rustfs_debug = format!("{rustfs:?}");

        assert!(r2_debug.contains("<redacted>"));
        assert!(!r2_debug.contains("access-key"));
        assert!(!r2_debug.contains("secret-value"));
        assert!(pglite_debug.contains("<redacted>"));
        assert!(!pglite_debug.contains("password"));
        assert!(rustfs_debug.contains("<redacted>"));
        assert!(rustfs_debug.contains("http://127.0.0.1:9878"));
        assert!(!rustfs_debug.contains("tenant-secret"));
        assert!(!rustfs_debug.contains("rustfs-access-key"));
        assert!(!rustfs_debug.contains("rustfs-secret-value"));
        if let StoreConfig::RustFs { endpoint, .. } = &mut rustfs {
            *endpoint = "https://example.invalid:tenant-secret".to_owned();
        }
        assert!(!format!("{rustfs:?}").contains("tenant-secret"));
    }

    #[tokio::test]
    async fn memory_sdk_roundtrip_uses_public_driver() {
        let filesystem = Filesystem::memory(MemoryOptions::default());
        let view = Loopback::from_arc(filesystem.driver());
        view.write_file("/sdk.txt", b"rust sdk").await.unwrap();
        assert_eq!(view.read_file("/sdk.txt").await.unwrap(), b"rust sdk");
        assert_eq!(filesystem.kind(), FilesystemKind::Memory);
        filesystem.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn explicit_journal_sync_checks_the_lease_without_appending_a_renewal() {
        for paired in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("volume");
            let mut options = SplitOptions::local_journal(&path, "owner", 4096, None);
            if paired {
                options = options.with_paired_checkpoints().unwrap();
            }
            let runtime = SplitRuntimeOptions::default();
            let fs = Filesystem::split_with_runtime(options.clone(), runtime)
                .await
                .unwrap();
            let driver = fs.driver();
            driver.write_file("/doc", b"value").await.unwrap();
            driver.syncfs().await.unwrap();
            let log = path.join("metadata.log");
            let before = std::fs::read(&log).unwrap();
            let reader = driver.open("/doc", "r", 0).await.unwrap();
            let mut bytes = [0; 5];
            assert_eq!(reader.read(&mut bytes, Some(0)).await.unwrap(), 5);
            assert_eq!(&bytes, b"value");
            reader.sync().await.unwrap();
            reader.datasync().await.unwrap();
            reader.close().await.unwrap();
            drop(reader);
            driver.syncfs().await.unwrap();
            assert_eq!(std::fs::read(&log).unwrap(), before);
            drop(driver);
            fs.shutdown().await.unwrap();
            drop(fs);
            let reopened = Filesystem::split_with_runtime(options, runtime)
                .await
                .unwrap();
            assert_eq!(reopened.driver().read_file("/doc").await.unwrap(), b"value");
            reopened.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn journal_sync_failure_closes_the_live_owner() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("volume");
        let options = SplitOptions::local_journal(&path, "owner", 4096, None);
        let fs = Filesystem::split_with_runtime(options, SplitRuntimeOptions::default())
            .await
            .unwrap();
        let driver = fs.driver();
        driver.write_file("/doc", b"value").await.unwrap();
        driver.syncfs().await.unwrap();
        let log = path.join("metadata.log");
        let moved = path.join("old.log");
        std::fs::rename(&log, &moved).unwrap();
        std::fs::copy(&moved, &log).unwrap();
        assert_eq!(driver.syncfs().await.unwrap_err().code, ErrorCode::Eio);
        // Restoring the file must not silently revive a failed filesystem.
        std::fs::rename(&moved, &log).unwrap();
        assert_eq!(
            driver.read_file("/doc").await.unwrap_err().code,
            ErrorCode::Eio
        );
        assert_eq!(driver.syncfs().await.unwrap_err().code, ErrorCode::Eio);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn local_journal_reopens_with_the_owner_from_create() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("volume");
        let options = SplitOptions::local_journal(&path, "owner", 4096, None)
            .with_paired_checkpoints()
            .unwrap();
        let runtime = SplitRuntimeOptions::default();
        let fs = Filesystem::split_with_runtime(options.clone(), runtime)
            .await
            .unwrap();
        let flags = OpenFlags::parse("wx+", "/doc").unwrap();
        let file = fs
            .driver()
            .try_open_with_create_owner("/doc", flags, 0o600, 301, 302)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(file.write(b"abc", Some(0)).await.unwrap(), 3);
        file.close().await.unwrap();
        drop(file);
        fs.shutdown().await.unwrap();
        drop(fs);
        let fs = Filesystem::split_with_runtime(options, runtime)
            .await
            .unwrap();
        let stat = fs.driver().stat("/doc").await.unwrap();
        assert_eq!((stat.uid, stat.gid, stat.mode & 0o777), (301, 302, 0o600));
        assert_eq!(fs.driver().read_file("/doc").await.unwrap(), b"abc");
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn local_journal_can_reopen_with_a_cold_cache() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("volume");
        let options = SplitOptions::local_journal(&path, "owner", 4096, None);
        let runtime = SplitRuntimeOptions {
            block_cache: Some(BlockCacheOptions {
                max_bytes: 131072,
                max_entries: 32,
            }),
            ..Default::default()
        };
        let payload = vec![73; 12003];
        let id = {
            let fs = Filesystem::split_with_runtime(options.clone(), runtime)
                .await
                .unwrap();
            let view = Loopback::from_arc(fs.driver());
            let id = fs.checked_owner_fence().await.unwrap();
            view.write_file("/private", &payload).await.unwrap();
            assert_eq!(view.read_file("/private").await.unwrap(), payload);
            assert!(Filesystem::split(options.clone()).await.is_err());
            fs.shutdown().await.unwrap();
            id
        };
        let volume_id = mount_rs_journal::offline::volume_id(&path).unwrap();
        let mut wrong = volume_id;
        wrong[0] ^= 1;
        let pinned = |id| SplitOptions::existing_local_journal(&path, "owner", 4096, None, id);
        assert!(Filesystem::split(pinned(wrong)).await.is_err());
        let fs = Filesystem::split_with_verified_blocks(
            pinned(volume_id),
            runtime,
            None,
            DiskCacheBudget::default(),
        )
        .await
        .unwrap();
        assert!(fs.checked_owner_fence().await.unwrap() > id);
        let view = Loopback::from_arc(fs.driver());
        assert_eq!(view.read_file("/private").await.unwrap(), payload);
        fs.shutdown().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_journal_reuse_keeps_whole_blocks_behind_sparse_extents() {
        const CHUNK: usize = 65536;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("volume");
        let cap = 16 * CHUNK as u64;
        let options = SplitOptions::local_journal(&path, "owner", CHUNK, Some(cap))
            .with_journal_reuse(CHUNK as u64)
            .unwrap();
        let fs = Filesystem::split_with_runtime(
            options.clone(),
            SplitRuntimeOptions {
                block_cache: Some(BlockCacheOptions {
                    max_bytes: 4 * CHUNK,
                    max_entries: 8,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let driver = fs.driver();
        // A single surviving byte still needs the checksum of the entire
        // original block. Leave a large hole before the second chunk.
        driver.write_file("/file", &vec![91; CHUNK]).await.unwrap();
        driver.truncate("/file", 1).await.unwrap();
        let handle = driver.open("/file", "r+", 0).await.unwrap();
        let mut expected = vec![91];
        for generation in 1..=96_u8 {
            let offset = CHUNK + (usize::from(generation) * 4093) % CHUNK;
            let len = 1 + (usize::from(generation) * 509) % 8193;
            let payload = vec![generation; len];
            assert_eq!(
                handle.write(&payload, Some(offset as u64)).await.unwrap(),
                len
            );
            expected.resize(expected.len().max(offset + len), 0);
            expected[offset..offset + len].copy_from_slice(&payload);
            if generation % 5 == 0 {
                handle.truncate((offset + 1) as u64).await.unwrap();
                expected.truncate(offset + 1);
            }
            // Replace and unlink another file on the same pack. Force
            // reuse through much more than the pack limit and a checkpoint.
            driver
                .write_file("/scratch", &vec![!generation; CHUNK])
                .await
                .unwrap();
            driver.rename("/scratch", "/noise").await.unwrap();
            if generation % 4 == 0 {
                driver.unlink("/noise").await.unwrap();
            }
            assert_eq!(driver.read_file("/file").await.unwrap(), expected);
        }
        handle.close().await.unwrap();
        fs.shutdown().await.unwrap();
        drop((handle, driver, fs));
        assert!(std::fs::metadata(path.join("blocks.pack")).unwrap().len() <= cap);
        let fs = Filesystem::split_with_verified_blocks(
            options,
            SplitRuntimeOptions::default(),
            None,
            DiskCacheBudget::default(),
        )
        .await
        .unwrap();
        let driver = fs.driver();
        assert_eq!(driver.read_file("/file").await.unwrap(), expected);
        for removed in ["/scratch", "/noise"] {
            assert_eq!(
                driver.read_file(removed).await.unwrap_err().code,
                ErrorCode::Enoent
            );
        }
        fs.shutdown().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_journal_restore_checks_the_bytes_behind_reused_addresses() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("volume");
        let pack = path.join("blocks.pack");
        let log = path.join("metadata.log");
        let options = SplitOptions::local_journal(&path, "owner", 4096, Some(3 * 4096))
            .with_journal_reuse(4096)
            .unwrap();
        let mut prior = None;
        for version in 1..=4 {
            let fs = Filesystem::split(options.clone()).await.unwrap();
            fs.driver()
                .write_file("/data", &[version; 4096])
                .await
                .unwrap();
            fs.shutdown().await.unwrap();
            drop(fs);
            if version == 2 {
                prior = Some((std::fs::read(&log).unwrap(), std::fs::read(&pack).unwrap()));
            }
        }
        let (old_log, old_pack) = prior.unwrap();
        let id = mount_rs_journal::offline::volume_id(&path).unwrap();
        let current_pack = std::fs::read(&pack).unwrap();
        assert_eq!(old_pack.len(), 3 * 4096);
        assert_eq!(current_pack.len(), old_pack.len());
        assert_eq!(old_pack[..4096], current_pack[..4096]);
        assert_ne!(old_pack[8192..], current_pack[8192..]);
        let open = || {
            Filesystem::split_with_verified_blocks(
                SplitOptions::existing_local_journal(&path, "owner", 4096, Some(3 * 4096), id)
                    .with_journal_reuse(4096)
                    .unwrap(),
                SplitRuntimeOptions::default(),
                None,
                DiskCacheBudget::default(),
            )
        };
        // A pinned volume and valid ranges alone cannot distinguish two
        // backups of that volume. Mix two versions in a disposable restore.
        std::fs::write(&log, &old_log).unwrap();
        assert_eq!(mount_rs_journal::offline::volume_id(&path).unwrap(), id);
        assert_eq!(
            open().await.err().unwrap().code,
            mount_rs_core::ErrorCode::Eio
        );
        assert_eq!(std::fs::read(&pack).unwrap(), current_pack);
        // The matching cold backup has the original complete contents.
        std::fs::write(&pack, old_pack).unwrap();
        std::fs::write(&log, old_log).unwrap();
        let fs = open().await.unwrap();
        assert_eq!(fs.driver().read_file("/data").await.unwrap(), vec![2; 4096]);
        fs.shutdown().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_journal_reuse_preserves_unlinked_handles_downloads_streams_and_hard_links() {
        for cached in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("volume");
            let options = SplitOptions::local_journal(&path, "owner", 4096, Some(24 * 4096))
                .with_journal_reuse(4096)
                .unwrap();
            let runtime = SplitRuntimeOptions {
                block_cache: cached.then_some(BlockCacheOptions {
                    max_bytes: 131072,
                    max_entries: 32,
                }),
                ..Default::default()
            };
            let fs = Filesystem::split_with_runtime(options.clone(), runtime)
                .await
                .unwrap();
            let driver = fs.driver();
            driver.write_file("/orphan", &[8; 4096]).await.unwrap();
            let orphan = driver.open("/orphan", "r", 0).await.unwrap();
            driver.unlink("/orphan").await.unwrap();
            driver.write_file("/doc", &[2; 4096]).await.unwrap();
            let download = driver.open("/doc", "r", 0).await.unwrap();
            download.pin_read_version().await.unwrap().unwrap();
            driver.write_file("/doc", &[3; 4096]).await.unwrap();
            driver.link("/doc", "/link").await.unwrap();
            driver.unlink("/doc").await.unwrap();
            let mut stream = driver.begin_file_write("/stream").await.unwrap().unwrap();
            stream.write(&[4; 4101]).await.unwrap();
            for byte in 1..=192 {
                driver.write_file("/hot", &[byte; 8192]).await.unwrap();
                assert_eq!(driver.read_file("/hot").await.unwrap(), vec![byte; 8192]);
            }
            let mut buf = [0; 4096];
            assert_eq!(orphan.read(&mut buf, None).await.unwrap(), 4096);
            assert_eq!(buf, [8; 4096]);
            assert_eq!(download.read(&mut buf, None).await.unwrap(), 4096);
            assert_eq!(buf, [2; 4096]);
            orphan.close().await.unwrap();
            download.close().await.unwrap();
            stream.write(&[5; 4097]).await.unwrap();
            assert_eq!(stream.commit().await.unwrap(), 8198);
            assert!(std::fs::metadata(path.join("blocks.pack")).unwrap().len() <= 24 * 4096);
            fs.shutdown().await.unwrap();
            drop((orphan, download, driver, fs));
            let fs = Filesystem::split_with_verified_blocks(
                options,
                runtime,
                None,
                DiskCacheBudget::default(),
            )
            .await
            .unwrap();
            let driver = fs.driver();
            assert_eq!(driver.read_file("/hot").await.unwrap(), vec![192; 8192]);
            assert_eq!(driver.read_file("/link").await.unwrap(), vec![3; 4096]);
            assert_eq!(
                driver.read_file("/stream").await.unwrap(),
                [vec![4; 4101], vec![5; 4097]].concat()
            );
            fs.shutdown().await.unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn paired_checkpoints_are_optional_and_independent_of_block_reuse() {
        assert!(
            SplitOptions::memory("memory", 4096)
                .with_paired_checkpoints()
                .is_err()
        );
        let parent = tempfile::tempdir().unwrap();
        for (n, reuse) in [false, true].into_iter().enumerate() {
            let path = parent.path().join(format!("drive-{n}"));
            let log = path.join("metadata.log");
            let options = SplitOptions::local_journal(&path, "owner", 4096, None);
            let mut paired = options.clone().with_paired_checkpoints().unwrap();
            if reuse {
                paired = paired.with_journal_reuse(8192).unwrap();
            }
            let fs = Filesystem::split(paired).await.unwrap();
            for i in 1..=24 {
                fs.driver().write_file("/data", &[i; 4096]).await.unwrap();
            }
            let image = std::fs::read(&log).unwrap();
            assert_eq!(&image[..8], b"MRPAIR01");
            assert_eq!(image.len(), 56 * 1024);
            fs.shutdown().await.unwrap();
            drop(fs);
            assert_eq!(&std::fs::read(&log).unwrap()[..8], b"MRMETA01");
            let fs = Filesystem::split(options).await.unwrap();
            assert_eq!(fs.driver().read_file("/data").await.unwrap(), [24; 4096]);
            fs.shutdown().await.unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn local_journal_reuse_during_32_optimistic_writers_reopens_every_result() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("volume");
        let options = SplitOptions::local_journal(&path, "owner", 4096, Some(2 * 1024 * 1024))
            .with_journal_reuse(32768)
            .unwrap();
        for pass in 0..=3 {
            // Start small. The first set of writers grows beyond the
            // checkpoint size and the following mounts use ordinary logs.
            let settings = if pass == 0 {
                options.clone().with_paired_checkpoints().unwrap()
            } else {
                options.clone()
            };
            let fs = Filesystem::split(settings).await.unwrap();
            let mut writers = tokio::task::JoinSet::new();
            for index in 0u8..32 {
                let driver = fs.driver();
                writers.spawn(async move {
                    let path = format!("/item-{index}");
                    for generation in 1..=24 {
                        let mut block = vec![index + 1; 8190 + usize::from(index)];
                        block[..2].copy_from_slice(&[pass, generation]);
                        driver.write_file(&path, &block).await.unwrap();
                        assert_eq!(driver.read_file(&path).await.unwrap(), block);
                        if generation % 5 == 0 {
                            driver.unlink(&path).await.unwrap();
                        }
                    }
                });
            }
            while let Some(result) = writers.join_next().await {
                result.unwrap();
            }
            fs.shutdown().await.unwrap();
            drop(fs);
            let fs = Filesystem::split_with_verified_blocks(
                options.clone(),
                SplitRuntimeOptions::default(),
                None,
                DiskCacheBudget::default(),
            )
            .await
            .unwrap();
            for index in 0u8..32 {
                let mut expected = vec![index + 1; 8190 + usize::from(index)];
                expected[..2].copy_from_slice(&[pass, 24]);
                assert_eq!(
                    fs.driver()
                        .read_file(&format!("/item-{index}"))
                        .await
                        .unwrap(),
                    expected
                );
            }
            fs.shutdown().await.unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mismatched_journal_and_unsupported_modes_have_no_side_effects() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("volume");
        let options = SplitOptions::local_journal(&path, "owner", 4096, None);
        let invalid = [
            SplitOptions {
                metadata: StoreConfig::Memory,
                ..options.clone()
            },
            SplitOptions {
                blocks: StoreConfig::Memory,
                ..options.clone()
            },
            SplitOptions {
                blocks: StoreConfig::LocalJournal {
                    directory: path.clone(),
                    block_max_bytes: Some(8192),
                    reuse_after_bytes: None,
                    paired_checkpoints: false,
                    expected_volume_id: None,
                },
                ..options.clone()
            },
            SplitOptions {
                writeback: true,
                ..options.clone()
            },
            options.clone().with_concurrent_writes(true),
            options.with_inode_updates(true),
        ];
        for options in invalid {
            assert!(Filesystem::split(options).await.is_err());
            assert!(!path.exists());
        }
    }

    #[tokio::test]
    async fn split_sdk_roundtrip_uses_independent_memory_stores() {
        let filesystem = Filesystem::split(
            SplitOptions::memory("sdk-test-owner", 4).with_identity(1000, 1000, 0),
        )
        .await
        .unwrap();
        let view = Loopback::from_arc(filesystem.driver());
        view.write_file("/split.txt", b"split sdk").await.unwrap();
        assert_eq!(view.read_file("/split.txt").await.unwrap(), b"split sdk");
        assert_eq!(filesystem.kind(), FilesystemKind::SplitStore);
        filesystem.shutdown().await.unwrap();
    }

    #[cfg(not(unix))]
    #[tokio::test]
    async fn sqlite_directory_enrollment_rejects_unsupported_platform_without_publication() {
        use mount_rs_core::storage::MetadataStore;
        let temp = std::env::temp_dir().join(format!(
            "mount-sdk-unsupported-delegation-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&temp).unwrap();
        let metadata_path = temp.join("metadata.sqlite");
        let mut options = SplitOptions::memory("sdk-owner", 4096);
        options.metadata = StoreConfig::Sqlite {
            path: metadata_path.clone(),
        };
        options.blocks = StoreConfig::Sqlite {
            path: temp.join("blocks.sqlite"),
        };
        let bootstrap = Filesystem::split(options.clone()).await.unwrap();
        bootstrap.shutdown().await.unwrap();
        // SQLite on Windows does not share deletion while its handles are open.
        drop(bootstrap);
        let metadata = mount_rs_sqlite::SqliteMetadataStore::open(&metadata_path).unwrap();
        let before = metadata.load().await.unwrap();
        let error = Filesystem::enroll_directory_ownership(
            options.with_ownership_mode(OwnershipMode::Shared),
            before.revision,
        )
        .await
        .unwrap_err();
        assert!(error.is(mount_rs_core::ErrorCode::Enotsup));
        let after = metadata.load().await.unwrap();
        assert_eq!(after.revision, before.revision);
        assert_eq!(
            after.namespace.as_ref().map(|namespace| (
                &namespace.nodes,
                namespace.root,
                namespace.next_inode
            )),
            before.namespace.as_ref().map(|namespace| (
                &namespace.nodes,
                namespace.root,
                namespace.next_inode
            ))
        );
        drop(metadata);
        std::fs::remove_dir_all(temp).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn slatedb_rustfs_sdk_reopens() {
        let Ok(prefix) = std::env::var("RUSTFS_COMBO_PREFIX") else {
            return;
        };
        let required = |name: &str| std::env::var(name).unwrap();
        let endpoint = required("RUSTFS_ENDPOINT");
        let bucket = required("RUSTFS_BUCKET");
        let region = required("RUSTFS_REGION");
        let access_key_id = required("RUSTFS_ACCESS_KEY_ID");
        let secret_access_key = required("RUSTFS_SECRET_ACCESS_KEY");
        let mut options = SplitOptions::memory("slatedb-sdk-first", 65536);
        options.metadata = StoreConfig::SlateDb {
            endpoint: endpoint.clone(),
            bucket: bucket.clone(),
            region: region.clone(),
            path: format!("{prefix}/sdk-metadata"),
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            durable: false,
        };
        options.blocks = StoreConfig::RustFs {
            endpoint,
            bucket,
            region,
            prefix: format!("{prefix}/sdk-blocks"),
            access_key_id,
            secret_access_key,
            durable: false,
        };
        let filesystem = Filesystem::split(options.clone()).await.unwrap();
        let view = Loopback::from_arc(filesystem.driver());
        view.write_file("/sdk-slate.txt", b"SlateDB on RustFS")
            .await
            .unwrap();
        filesystem.shutdown().await.unwrap();
        drop(view);

        options.owner = "slatedb-sdk-reopen".to_owned();
        let reopened = Filesystem::split(options).await.unwrap();
        let view = Loopback::from_arc(reopened.driver());
        assert_eq!(
            view.read_file("/sdk-slate.txt").await.unwrap(),
            b"SlateDB on RustFS"
        );
        reopened.shutdown().await.unwrap();
    }

    // Delegated SQLite blocks bind a block ID to a physical file, which the
    // SQLite provider supports on Unix only; elsewhere it returns ENOTSUP.
    #[cfg(unix)]
    #[tokio::test]
    async fn sqlite_sdk_directory_handoff_and_expected_fence_recovery() {
        use mount_rs_core::storage::MetadataStore;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let temp = std::env::temp_dir().join(format!(
            "mount-sdk-delegation-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&temp).unwrap();
        let metadata_path = temp.join("metadata.sqlite");
        let mut options = SplitOptions::memory("sdk-owner", 4096);
        options.metadata = StoreConfig::Sqlite {
            path: metadata_path.clone(),
        };
        options.blocks = StoreConfig::Sqlite {
            path: temp.join("blocks.sqlite"),
        };
        let bootstrap = Filesystem::split(options.clone()).await.unwrap();
        let view = Loopback::from_arc(bootstrap.driver());
        view.mkdir("/left", MkdirOptions::default()).await.unwrap();
        view.mkdir("/right", MkdirOptions::default()).await.unwrap();
        bootstrap.shutdown().await.unwrap();
        let revision = mount_rs_sqlite::SqliteMetadataStore::open(&metadata_path)
            .unwrap()
            .load()
            .await
            .unwrap()
            .revision;
        let options = options.with_ownership_mode(OwnershipMode::Shared);
        Filesystem::enroll_directory_ownership(options.clone(), revision)
            .await
            .unwrap();
        let left = Filesystem::split(options.clone().with_checkout_path("/left"))
            .await
            .unwrap();
        let right = Filesystem::split(options.clone().with_checkout_path("/right"))
            .await
            .unwrap();
        let left_view = Loopback::from_arc(left.driver());
        let right_view = Loopback::from_arc(right.driver());
        left_view
            .write_file("/left/data", b"left durable bytes")
            .await
            .unwrap();
        right_view
            .write_file("/right/data", b"right durable bytes")
            .await
            .unwrap();
        assert!(left_view.read_file("/right/data").await.is_err());
        assert!(
            Filesystem::split(options.clone().with_checkout_path("/left"))
                .await
                .is_err()
        );
        let first = left.delegation_status().await.unwrap().unwrap();
        left.checkin_scope().await.unwrap();
        let handed = Filesystem::split(options.clone().with_checkout_path("/left"))
            .await
            .unwrap();
        let handed_view = Loopback::from_arc(handed.driver());
        assert_eq!(
            handed_view.read_file("/left/data").await.unwrap(),
            b"left durable bytes"
        );
        let second = handed.delegation_status().await.unwrap().unwrap();
        assert!(second.token.fence > first.token.fence);
        assert!(
            Filesystem::recover_directory_ownership(
                options.clone(),
                first.token.root,
                first.token.fence
            )
            .await
            .is_err()
        );
        Filesystem::recover_directory_ownership(
            options.clone(),
            second.token.root,
            second.token.fence,
        )
        .await
        .unwrap();
        assert!(
            handed_view
                .write_file("/left/data", b"stale")
                .await
                .is_err()
        );
        let fresh = Filesystem::split(options.clone().with_checkout_path("/left"))
            .await
            .unwrap();
        assert_eq!(
            Loopback::from_arc(fresh.driver())
                .read_file("/left/data")
                .await
                .unwrap(),
            b"left durable bytes"
        );
        let state = Filesystem::directory_ownership_state(options)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.grants.len(), 2);
        fresh.shutdown().await.unwrap();
        right.shutdown().await.unwrap();
        left.shutdown().await.unwrap();
        let _ = handed.shutdown().await;
        drop((
            left,
            right,
            handed,
            fresh,
            bootstrap,
            left_view,
            right_view,
            handed_view,
        ));
        std::fs::remove_dir_all(temp).unwrap();
    }

    #[tokio::test]
    async fn concurrent_sdk_rejects_process_local_block_backings_before_open() {
        let metadata = StoreConfig::FoundationDb {
            cluster_file: "/nonexistent/fdb.cluster".into(),
            volume_key: "sdk-concurrent-check".to_owned(),
            durable: true,
            lease_authority: FoundationDbLeaseAuthority::RevisionCas,
        };
        for blocks in [
            StoreConfig::Memory,
            StoreConfig::Sqlite {
                path: "/tmp/sdk-local-blocks.sqlite".into(),
            },
        ] {
            let options = SplitOptions {
                metadata: metadata.clone(),
                blocks,
                ..SplitOptions::memory("sdk-concurrent-check", 4096)
            }
            .with_concurrent_writes(true);
            let error = Filesystem::split(options)
                .await
                .err()
                .expect("local blocks must fail before provider open");
            assert_eq!(error.code, ErrorCode::Einval);
            assert!(error.to_string().contains("shared block"));
        }
    }

    #[tokio::test]
    async fn sqlite_concurrent_sdk_rejects_volatile_and_cross_provider_local_blocks() {
        let sqlite = StoreConfig::Sqlite {
            path: "/nonexistent/mount-rs-concurrent-metadata.sqlite".into(),
        };
        for (metadata, blocks) in [
            (sqlite.clone(), StoreConfig::Memory),
            (
                StoreConfig::Sqlite {
                    path: ":memory:".into(),
                },
                StoreConfig::Sqlite {
                    path: "/nonexistent/mount-rs-concurrent-blocks.sqlite".into(),
                },
            ),
            (
                sqlite.clone(),
                StoreConfig::Sqlite {
                    path: ":memory:".into(),
                },
            ),
            (
                StoreConfig::Pglite {
                    connection: "postgres://127.0.0.1:1/missing".to_owned(),
                    volume_key: "metadata".to_owned(),
                    durable: true,
                },
                StoreConfig::Sqlite {
                    path: "/nonexistent/mount-rs-concurrent-blocks.sqlite".into(),
                },
            ),
        ] {
            let error = Filesystem::split(
                SplitOptions {
                    metadata,
                    blocks,
                    ..SplitOptions::memory("sqlite-concurrent-check", 4096)
                }
                .with_concurrent_writes(true),
            )
            .await
            .err()
            .expect("unsupported pairing must fail before provider open");
            assert_eq!(error.code, ErrorCode::Einval);
        }
    }

    #[cfg(feature = "observability")]
    #[tokio::test]
    async fn opt_in_driver_telemetry_preserves_sdk_roundtrip() {
        let filesystem = Filesystem::memory(MemoryOptions::default());
        let telemetry = Telemetry::new(TelemetryConfig::enabled("sdk-test"));
        let view = Loopback::from_arc(filesystem.driver_with_telemetry(telemetry.clone()));
        view.write_file("/observed.txt", b"observed").await.unwrap();
        assert_eq!(view.read_file("/observed.txt").await.unwrap(), b"observed");
        assert!(telemetry.snapshot().operations > 0);
        filesystem.shutdown().await.unwrap();
    }
}
