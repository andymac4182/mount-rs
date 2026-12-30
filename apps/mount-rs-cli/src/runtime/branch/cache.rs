//! Clean, local packed-block caching for the trusted repository operator.
//! Resolve file paths at a pinned revision. No CLI input names a block.
use super::{Action, CliError, PackedBlockStore, Repository, WritebackOptions, cat, mount, output};
#[cfg(unix)]
use super::{canonical_mountpoint_candidate, expand_path, io_error, path_is_or_below};
use mount_rs_blob_cache::{
    CacheScope, IntegrityPolicy, LocalCache, LocalCacheConfig, PrefetchPolicy, RepositoryCache,
    ScopeIdentity,
};
use mount_rs_core::{ErrorCode, FsError, storage::NodeData};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Options {
    pub directory: PathBuf,
    pub memory_bytes: usize,
    pub disk_bytes: usize,
}

pub(super) async fn run(
    catalog: &Path,
    blocks: PackedBlockStore,
    options: Options,
    mut storage: Vec<PathBuf>,
    action: Action,
    writeback: Option<WritebackOptions>,
) -> Result<(), CliError> {
    // Check the catalog and physical backing before creating or scanning the
    // cache. On the second open the adapter itself enforces both bindings.
    let verified = Repository::open_with(catalog, blocks.clone()).await?;
    let scope = CacheScope {
        identity: ScopeIdentity {
            cluster: "mount-rs-cli".into(),
            partition: "local".into(),
            drive: verified.repository_id().into(),
        },
        backing: verified.authority(),
    };
    drop(verified);
    let directory = private_directory(&options.directory, &storage, &action)?;
    storage.push(directory.clone());
    let local = tokio::task::spawn_blocking(move || {
        LocalCache::new(LocalCacheConfig {
            directory,
            memory_bytes: options.memory_bytes,
            disk_bytes: options.disk_bytes,
            max_entries: 65_536,
            max_blob_bytes: 64 * 1024 * 1024,
        })
    })
    .await
    .map_err(|e| CliError::runtime(e.to_string()))?
    .map_err(|e| {
        CliError::runtime(format!(
            "cannot open cache (use a private, dedicated directory in one process at a time): {e}"
        ))
    })?;
    let opened = RepositoryCache::open(
        Arc::new(blocks.clone()),
        local.clone(),
        scope.clone(),
        IntegrityPolicy::Sha256Prefixed,
        None,
    )
    .await;
    let cache = match opened {
        Ok(cache) => cache,
        Err(error) => {
            local.shutdown().await;
            return Err(error.into());
        }
    };
    let result = async {
        let repository = Repository::open_with(catalog, cache.clone()).await?;
        match action {
            Action::Prefetch {
                reference,
                path,
                range,
            } => {
                return prefetch(
                    &repository,
                    &cache,
                    &local,
                    &scope,
                    &reference,
                    &path,
                    range,
                )
                .await
                .map(Some);
            }
            Action::Cat(name, path) => cat(&repository.view(&name).await?, &path).await?,
            Action::Mount {
                name,
                path,
                read_only,
                transport,
            } => {
                mount(
                    &repository,
                    &storage,
                    &name,
                    &path,
                    read_only,
                    transport,
                    writeback,
                )
                .await?;
            }
            _ => unreachable!("validated cache action"),
        }
        Ok(None)
    }
    .await;
    // Keep the registration alive while pending disk admissions settle, on
    // failures too. Do this before reporting residency to the next process.
    local.shutdown().await;
    if let Some(warm) = result? {
        let metrics = cache.metrics().snapshot();
        let packed = blocks.stats();
        let (memory_bytes, disk_bytes, entries) = local.usage();
        output(&json!({
            "revision": warm.revision, "offset": warm.offset, "length": warm.length,
            "blocks": warm.blocks, "bytes": warm.bytes,
            "local_hits": metrics.local_hits, "backing_fetches": metrics.backing_fetches,
            "pack_gets": packed.pack_gets, "pack_bytes_read": packed.pack_bytes_read,
            "cache_errors": metrics.cache_errors, "maintenance_dropped": metrics.maintenance_dropped,
            "resident": {"memory_bytes":memory_bytes, "disk_bytes":disk_bytes, "entries":entries},
        }))?;
    }
    Ok(())
}

struct Warm {
    revision: u64,
    offset: u64,
    length: u64,
    blocks: usize,
    bytes: u64,
}

async fn prefetch(
    repository: &Repository<RepositoryCache>,
    cache: &RepositoryCache,
    local: &LocalCache,
    scope: &CacheScope,
    reference: &str,
    path: &str,
    range: Option<(u64, u64)>,
) -> Result<Warm, CliError> {
    let pin = repository.view(reference).await?;
    let revision = pin.revision().id;
    let node = pin.file_node(path).await?;
    let (offset, requested) = range.unwrap_or((0, node.stats.size));
    let length = requested.min(node.stats.size.saturating_sub(offset));
    let end = offset + length;
    let mut warm = Warm {
        revision,
        offset,
        length,
        blocks: 0,
        bytes: 0,
    };
    const WINDOW: usize = 8;
    let file = cache.file(
        scope,
        reference,
        node.clone(),
        PrefetchPolicy {
            window_bytes: u64::MAX,
            max_blocks: WINDOW,
            sequential: false,
        },
        {
            let expected_scope = scope.clone();
            let expected_ref = reference.to_owned();
            let expected_node = node.clone();
            move |scope, branch, node| {
                if *scope != expected_scope
                    || branch != expected_ref
                    || pin.revision().id != revision
                    || !std::ptr::eq(node, expected_node.as_ref())
                {
                    return Err(FsError::new(ErrorCode::Eacces));
                }
                Ok(())
            }
        },
    )?;
    let NodeData::File(layout) = &node.data else {
        return Err(CliError::runtime("prefetch requires a regular file"));
    };
    // Walk the selected file's extents in bounded batches. This skips long
    // sparse holes and still reaches the end of a fragmented file.
    let first = layout
        .extents
        .partition_point(|e| e.file_offset + e.length <= offset);
    let limit = layout.extents.partition_point(|e| e.file_offset < end);
    let mut windows = layout.extents[first..limit].chunks(WINDOW).peekable();
    while let Some(window) = windows.next() {
        let start = offset.max(window[0].file_offset);
        let last = &window[window.len() - 1];
        let stop = end.min(last.file_offset + last.length);
        let report = file.prefetch(start, stop - start).await?;
        warm.bytes = warm.bytes.saturating_add(report.bytes);
        warm.blocks += report.blocks;
        if windows.peek().is_some() {
            // LocalCache's drain waits for disk copies without closing the
            // cache. Leave room for the next batch of optional admissions.
            local.shutdown().await;
        }
    }
    Ok(warm)
}

#[cfg(unix)]
fn private_directory(
    path: &Path,
    storage: &[PathBuf],
    action: &Action,
) -> Result<PathBuf, CliError> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};
    let path = expand_path(path);
    let name = path
        .file_name()
        .ok_or_else(|| CliError::usage("expected a dedicated cache directory"))?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()
        .map_err(io_error)?;
    let directory = parent.join(name);
    // LocalCache opens files relative to a directory descriptor. Ensure the
    // path to that descriptor cannot be redirected by an untrusted user.
    let uid = super::super::current_uid();
    for ancestor in parent.ancestors() {
        let meta = ancestor.symlink_metadata().map_err(io_error)?;
        if !meta.is_dir()
            || (meta.uid() != uid && meta.uid() != 0)
            || (meta.mode() & 0o022 != 0 && meta.mode() & 0o1000 == 0)
        {
            return Err(CliError::usage("cache requires a trusted parent directory"));
        }
    }
    let mountpoint = match action {
        Action::Mount { path, .. } => Some(expand_path(path)),
        _ => None,
    };
    for path in storage.iter().chain(mountpoint.iter()) {
        let other = canonical_mountpoint_candidate(path)?;
        if path_is_or_below(&directory, &other) || path_is_or_below(&other, &directory) {
            return Err(CliError::usage(
                "cache must be separate from mounts, catalog, packs and journal",
            ));
        }
    }
    if let Err(error) = std::fs::DirBuilder::new().mode(0o700).create(&directory)
        && error.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(io_error(error));
    }
    let meta = directory.symlink_metadata().map_err(io_error)?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(CliError::usage(
            "cache must be a private directory owned by the current user (mode 0700), not a symlink",
        ));
    }
    Ok(directory)
}

#[cfg(not(unix))]
fn private_directory(_: &Path, _: &[PathBuf], _: &Action) -> Result<PathBuf, CliError> {
    Err(CliError::usage("the local disk cache requires Unix"))
}
