//! Local repository commands. Only an explicit `branch mount` reaches the
//! transport. Short-lived file operations use the same driver and leases.

mod args;
mod cache;
mod direct_read;
mod maintenance;

pub(crate) use args::parse;

use super::{
    CliError, CliOptions, CtrlCHandler, TransportChoice, auto_error,
    canonical_mountpoint_candidate, effective_identity, expand_path, io_error,
    native_mount_options, path_is_or_below, prepare_mountpoints_before_driver, transport_name,
    unique_default_owner, wait_for_shutdown,
};
use crate::watch::{WatchOptions, watch_driver};
use mount_rs_aws_s3::AwsS3Config;
use mount_rs_branches::{
    BranchFs, Checkpoint, LandMode, MergeOptions, Repository, WritebackCheckout,
};
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_core::storage::BlockStore;
use mount_rs_core::{FsDriver, FsError, MkdirOptions};
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use mount_rs_writeback::{Durability, WritebackOptions};
use serde::Serialize;
use serde_json::json;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Parsed repository operation. Parsing performs no filesystem I/O.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchCommand {
    repo: PathBuf,
    action: Action,
    backing: Backing,
    cache: Option<cache::Options>,
    writeback: Option<WritebackOptions>,
}

impl BranchCommand {
    fn help() -> Self {
        Self {
            repo: PathBuf::new(),
            action: Action::Help,
            backing: Backing::Sqlite,
            cache: None,
            writeback: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Backing {
    Sqlite,
    PackedDir(PathBuf, usize),
    PackedS3(AwsS3Config, String, usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChunkPolicy {
    Fixed,
    Sliced,
    FastCdc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Action {
    Help,
    Init {
        policy: ChunkPolicy,
        block_bytes: usize,
    },
    List,
    Status(String),
    History(String, usize),
    HistoryPath(String, String, usize),
    Snapshot(String, String),
    Fork(String, String),
    Delete(String),
    Restore(String, String),
    RestorePath {
        target: String,
        source: String,
        path: String,
        expected_revision: Option<u64>,
    },
    Diff(String, String),
    DiffPath(String, String, String),
    Integrate(String, String, Resolution),
    Gc,
    Sync(Option<String>),
    Checkpoint {
        live: bool,
    },
    RecoverCheckpoint(PathBuf),
    Compact,
    Cat(String, String),
    DirectRead {
        reference: String,
        path: String,
        offset: u64,
        length: u64,
        expires_seconds: u64,
    },
    CacheStatus,
    CacheTrim,
    Prefetch {
        reference: String,
        path: String,
        range: Option<(u64, u64)>,
    },
    Ls(String, String),
    Mutate(String, String, Mutation),
    Overwrite {
        branch: String,
        path: String,
        offset: u64,
        expected_revision: Option<u64>,
    },
    CompactFile {
        target: String,
        path: String,
        offset: u64,
        passes: u8,
        expected_revision: Option<u64>,
    },
    CompactFileWatch {
        target: String,
        path: String,
        seconds: u64,
    },
    Mount {
        name: String,
        path: PathBuf,
        read_only: bool,
        transport: TransportChoice,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Resolution {
    step: IntegrationStep,
    mode: LandMode,
    options: MergeOptions,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum IntegrationStep {
    Preview,
    Report,
    Publish,
    PublishReviewed {
        target_revision: u64,
        source_revision: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Mutation {
    Put,
    PutSparse(PathBuf),
    Mkdir,
    Remove,
    Rmdir,
    Move(String),
}

fn fs_options(policy: ChunkPolicy, block_bytes: usize) -> Result<ChunkedOptions, CliError> {
    const MIB: usize = 1024 * 1024;
    let owner = unique_default_owner();
    let (uid, gid) = effective_identity();
    let options = match policy {
        ChunkPolicy::FastCdc => ChunkedOptions::fastcdc(owner, MIB / 4, MIB, MIB * 4)?,
        ChunkPolicy::Fixed => ChunkedOptions::fixed(owner, block_bytes)?,
        ChunkPolicy::Sliced => ChunkedOptions::fixed_sliced(owner, block_bytes)?,
    };
    Ok(options
        .with_identity(uid, gid, 0o022)
        .with_atime_policy(AtimePolicy::NoAtime))
}

fn output(value: &impl Serialize) -> Result<(), CliError> {
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(&mut out, value)
        .map_err(|e| CliError::runtime(format!("cannot report branch operation: {e}")))?;
    writeln!(out).map_err(io_error)
}

fn read_receipt(path: &Path) -> Result<Checkpoint, CliError> {
    use std::io::Read;
    const MAX_RECEIPT: u64 = 1024 * 1024;
    let path = expand_path(path);
    let file = std::fs::File::open(&path).map_err(io_error)?;
    let mut bytes = Vec::new();
    file.take(MAX_RECEIPT + 1)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() as u64 > MAX_RECEIPT {
        return Err(CliError::usage("checkpoint receipt exceeds 1 MiB"));
    }
    serde_json::from_slice(&bytes).map_err(|e| {
        CliError::usage(format!(
            "invalid checkpoint receipt {}: {e}",
            path.display()
        ))
    })
}

pub(crate) async fn run(command: BranchCommand) -> Result<(), CliError> {
    let BranchCommand {
        repo,
        action,
        backing,
        cache,
        mut writeback,
    } = command;
    if action == Action::Help {
        return print_help();
    }
    let repo = expand_path(&repo);
    if let Action::DirectRead {
        reference,
        path,
        offset,
        length,
        expires_seconds,
    } = action
    {
        return direct_read::run(
            &repo,
            backing,
            &reference,
            &path,
            offset,
            length,
            expires_seconds,
        )
        .await;
    }
    let initial = match action {
        Action::Init {
            policy,
            block_bytes,
        } => Some(fs_options(policy, block_bytes)?),
        _ => None,
    };
    // Reject a malformed receipt before opening the backing store.
    let receipt = match &action {
        Action::RecoverCheckpoint(path) => Some(read_receipt(path)?),
        _ => None,
    };
    let mut storage_paths = vec![repo.clone()];
    if let Some(WritebackOptions {
        durability: Durability::LocalJournal(path),
        ..
    }) = &mut writeback
    {
        *path = expand_path(path);
        storage_paths.push(path.clone());
    }
    let blocks = match backing {
        Backing::Sqlite => {
            let repository = match initial {
                Some(options) => Repository::init(&repo, options).await?,
                None => Repository::open(&repo).await?,
            };
            return execute(&repository, action, writeback, &storage_paths).await;
        }
        Backing::PackedDir(dir, target_bytes) => {
            let dir = expand_path(&dir);
            if initial.is_none() && !dir.is_dir() {
                return Err(CliError::runtime("packed storage directory not found"));
            }
            storage_paths.push(dir.clone());
            PackedBlockStore::open_local(
                dir,
                PackOptions {
                    target_bytes,
                    ..Default::default()
                },
            )?
        }
        Backing::PackedS3(config, prefix, target_bytes) => PackedBlockStore::new(
            config.build_store()?,
            prefix,
            true,
            PackOptions {
                target_bytes,
                ..Default::default()
            },
        )?
        .with_publication_directory(&repo)?,
    };
    if let Some(options) = cache {
        return cache::run(&repo, blocks, options, storage_paths, action, writeback).await;
    }
    if let Some(receipt) = receipt {
        let recovered = Repository::recover_checkpoint(&repo, blocks, &receipt).await?;
        return output(&json!({
            "repository_id": recovered.repository_id(),
            "heads": recovered.list().await?,
        }));
    }
    let repository = match initial {
        Some(options) => Repository::init_with(&repo, blocks, options).await?,
        None => Repository::open_with(&repo, blocks).await?,
    };
    if let Action::Checkpoint { live } = action {
        let receipt = if live {
            repository.checkpoint_published().await?
        } else {
            repository.checkpoint().await?
        };
        return output(&receipt);
    }
    if action == Action::Compact {
        // Repack only indexed data. This repository may not own every
        // logical block in an external store, so never prune to its roots.
        return output(
            &repository
                .exclusive_maintenance(|blocks, _live| async move { blocks.compact().await })
                .await?,
        );
    }
    execute(&repository, action, writeback, &storage_paths).await
}

async fn execute<B: BlockStore + Clone + 'static>(
    repository: &Repository<B>,
    action: Action,
    writeback: Option<WritebackOptions>,
    storage_paths: &[PathBuf],
) -> Result<(), CliError> {
    match action {
        Action::Help
        | Action::Compact
        | Action::Checkpoint { .. }
        | Action::RecoverCheckpoint(_)
        | Action::DirectRead { .. }
        | Action::CacheStatus
        | Action::CacheTrim
        | Action::Prefetch { .. } => {
            unreachable!("handled before dispatch")
        }
        Action::Init { .. } => output(&repository.head("main").await?),
        Action::List => output(&repository.list().await?),
        Action::Status(name) => {
            if name.starts_with('@') {
                return output(
                    &json!({"head":null, "revision": repository.head(&name).await?, "writeback":null}),
                );
            }
            let head = repository.named_head(&name).await?;
            let selector = format!("{}#{}", head.name, head.id);
            let revision = repository.head(&format!("@{}", head.revision)).await?;
            let journal = repository.writeback_status(&selector).await?;
            output(
                &json!({"head":head,"revision":revision,"writeback":journal,"repository_id":repository.repository_id(),"authority":repository.authority().to_hex()}),
            )
        }
        Action::History(name, limit) => output(&repository.history(&name, limit).await?),
        Action::HistoryPath(name, path, limit) => {
            output(&repository.history_path(&name, &path, limit).await?)
        }
        Action::Snapshot(source, name) => output(&repository.snapshot(&source, &name).await?),
        Action::Fork(source, name) => output(&repository.fork(&source, &name).await?),
        Action::Delete(name) => {
            repository.delete(&name).await?;
            output(&json!({ "deleted": name }))
        }
        Action::Restore(target, source) => output(&repository.restore(&target, &source).await?),
        Action::RestorePath {
            target,
            source,
            path,
            expected_revision,
        } => output(
            &repository
                .restore_path(&target, &source, &path, expected_revision)
                .await?,
        ),
        Action::Diff(base, head) => output(&repository.diff(&base, &head).await?),
        Action::DiffPath(base, head, path) => {
            output(&repository.diff_path(&base, &head, &path).await?)
        }
        Action::Integrate(target, source, resolution) => {
            let Resolution {
                step,
                mode,
                options,
            } = resolution;
            let result = match step {
                IntegrationStep::Preview => {
                    return output(
                        &repository
                            .preview_mode(&target, &source, mode, &options)
                            .await?,
                    );
                }
                IntegrationStep::Report => {
                    return output(&repository.review(&target, &source, mode, &options).await?);
                }
                IntegrationStep::Publish => {
                    repository.land(&target, &source, mode, &options).await?
                }
                IntegrationStep::PublishReviewed {
                    target_revision,
                    source_revision,
                } => {
                    repository
                        .land_reviewed(
                            &target,
                            &source,
                            mode,
                            &options,
                            target_revision,
                            source_revision,
                        )
                        .await?
                }
            };
            output(&result)?;
            if !result.conflicts.is_empty() {
                return Err(CliError::runtime("unresolved conflicts, target unchanged"));
            }
            Ok(())
        }
        Action::Gc => output(&repository.gc().await?),
        Action::Sync(None) => {
            repository.sync().await?;
            for head in repository.list().await? {
                if !head.snapshot
                    && repository
                        .writeback_status(&format!("{}#{}", head.name, head.id))
                        .await?
                        .is_some()
                {
                    return Err(CliError::runtime(format!(
                        "{} has a reserved journal. Drain it with sync BRANCH --writeback journal --journal DIR",
                        head.name
                    )));
                }
            }
            output(&json!({ "synced": "backing" }))
        }
        Action::Sync(Some(name)) => {
            let writer = Writer::open(repository, &name, writeback).await?;
            let drained = writer.driver().syncfs().await;
            let closed = writer.shutdown().await;
            drained?;
            output(&json!({"synced":name,"writeback":closed?}))
        }
        Action::Cat(name, path) => cat(&repository.view(&name).await?, &path).await,
        Action::Ls(name, path) => output(&repository.view(&name).await?.readdir(&path).await?),
        Action::Mutate(name, path, operation) => {
            mutate(repository, &name, &path, operation, writeback).await
        }
        Action::Overwrite {
            branch,
            path,
            offset,
            expected_revision,
        } => {
            // Do not acquire a writer while waiting for stdin. The repository
            // checks the selected head and publishes the patch atomically.
            let bytes = read_patch().await?;
            output(
                &repository
                    .overwrite(&branch, &path, offset, &bytes, expected_revision)
                    .await?,
            )
        }
        Action::CompactFile {
            target,
            path,
            offset,
            passes,
            expected_revision,
        } => {
            let mut result = repository
                .compact_file(&target, &path, offset, expected_revision)
                .await?;
            let selector = format!("{}#{}", result.head.name, result.head.id);
            for _ in 1..passes {
                let Some(offset) = result.next_offset else {
                    break;
                };
                let mut next = repository
                    .compact_file(&selector, &path, offset, Some(result.revision.id))
                    .await?;
                next.pages.reads += result.pages.reads;
                next.pages.inserted += result.pages.inserted;
                next.pages.reused += result.pages.reused;
                next.pages.bytes_inserted += result.pages.bytes_inserted;
                next.pages.changed_inodes += result.pages.changed_inodes;
                next.bytes += result.bytes;
                next.extents_before += result.extents_before;
                next.extents_after += result.extents_after;
                result = next;
            }
            output(&result)
        }
        Action::CompactFileWatch {
            target,
            path,
            seconds,
        } => maintenance::watch(repository, &target, &path, Duration::from_secs(seconds)).await,
        Action::Mount {
            name,
            path,
            read_only,
            transport,
        } => {
            mount(
                repository,
                storage_paths,
                &name,
                &path,
                read_only,
                transport,
                writeback,
            )
            .await
        }
    }
}

fn print_help() -> Result<(), CliError> {
    std::io::stdout()
        .lock()
        .write_all(args::HELP.as_bytes())
        .map_err(io_error)
}

enum Writer<B: BlockStore + Clone + 'static> {
    Direct(Arc<BranchFs<B>>),
    Buffered(WritebackCheckout<B>),
}

impl<B: BlockStore + Clone + 'static> Writer<B> {
    async fn open(
        repository: &Repository<B>,
        name: &str,
        writeback: Option<WritebackOptions>,
    ) -> Result<Self, CliError> {
        let options = fs_options(ChunkPolicy::Fixed, 1024 * 1024)?
            .with_read_lease_cache_window(Duration::from_secs(1));
        if let Some(writeback) = writeback {
            let writer = repository
                .checkout_with_writeback(name, options, writeback)
                .await?;
            Ok(Self::Buffered(writer))
        } else {
            Ok(Self::Direct(Arc::new(
                repository.checkout(name, options).await?,
            )))
        }
    }

    fn driver(&self) -> Arc<dyn FsDriver> {
        match self {
            Self::Direct(writer) => writer.clone(),
            Self::Buffered(writer) => Arc::new(writer.filesystem().clone()),
        }
    }

    async fn shutdown(self) -> Result<serde_json::Value, CliError> {
        match self {
            Self::Direct(fs) => {
                fs.shutdown().await?;
                Ok(serde_json::Value::Null)
            }
            Self::Buffered(writer) => {
                let store = writer.block_store();
                writer.shutdown().await?;
                let status = store.status();
                Ok(json!({
                    "pending_bytes": status.pending_bytes, "pending_blocks":status.pending_blocks,
                    "uploaded_bytes":status.uploaded_bytes, "recovered_blocks":status.recovered_blocks,
                    "retries":status.retries, "backpressure_waits":status.backpressure_waits,
                }))
            }
        }
    }
}

async fn mutate<B: BlockStore + Clone + 'static>(
    repository: &Repository<B>,
    name: &str,
    path: &str,
    operation: Mutation,
    writeback: Option<WritebackOptions>,
) -> Result<(), CliError> {
    let writer = Writer::open(repository, name, writeback).await?;
    let fs = writer.driver();
    let result = match operation {
        Mutation::Put => put(fs.as_ref(), path).await,
        Mutation::PutSparse(source) => put_sparse(fs.as_ref(), path, &source).await,
        Mutation::Mkdir => fs.mkdir(path, MkdirOptions::default()).await.map(|_| ()),
        Mutation::Remove => fs.unlink(path).await,
        Mutation::Rmdir => fs.rmdir(path).await,
        Mutation::Move(new) => fs.rename(path, &new).await,
    };
    // Run shutdown unconditionally, even when the mutation failed.
    drop(fs);
    let closed = writer.shutdown().await;
    result?;
    output(&json!({ "branch": name, "path": path, "writeback":closed? }))
}

// Keep a bounded transfer window even for a multi-GiB file. The streamed
// writer holds the replacement private until EOF and a successful commit.
const TRANSFER_BYTES: usize = 1024 * 1024;

async fn read_patch() -> Result<Vec<u8>, CliError> {
    const MAX_PATCH: usize = 64 * 1024 * 1024;
    let mut input = tokio::io::stdin();
    let mut buffer = vec![0; 64 * 1024];
    let mut patch = Vec::with_capacity(buffer.len());
    loop {
        // Probe at most one byte beyond the limit. Never publish a prefix
        // when the caller sent more data than an overwrite can accept.
        let remaining = MAX_PATCH - patch.len();
        let request = buffer.len().min(remaining + 1);
        let n = input.read(&mut buffer[..request]).await.map_err(io_error)?;
        if n == 0 {
            return Ok(patch);
        }
        if n > remaining {
            return Err(CliError::usage("overwrite input exceeds 64 MiB"));
        }
        patch.extend_from_slice(&buffer[..n]);
    }
}

async fn put(driver: &dyn FsDriver, path: &str) -> mount_rs_core::Result<()> {
    let mut replacement = driver
        .begin_file_write(path)
        .await?
        .ok_or_else(|| FsError::enotsup("branch file streaming"))?;
    let mut input = tokio::io::stdin();
    let mut buffer = vec![0; TRANSFER_BYTES];
    loop {
        let n = input
            .read(&mut buffer)
            .await
            .map_err(mount_rs_core::backend_error)?;
        if n == 0 {
            replacement.commit().await?;
            return Ok(());
        }
        replacement.write(&buffer[..n]).await?;
    }
}

#[cfg(target_os = "linux")]
async fn put_sparse(driver: &dyn FsDriver, path: &str, source: &Path) -> mount_rs_core::Result<()> {
    use mount_rs_core::{ErrorCode, backend_error};
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};

    fn seek(file: &std::fs::File, offset: u64, whence: libc::c_int) -> std::io::Result<u64> {
        let offset = libc::off_t::try_from(offset)
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EOVERFLOW))?;
        // SAFETY: the open file owns this descriptor throughout the call.
        let position = unsafe { libc::lseek(file.as_raw_fd(), offset, whence) };
        if position < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(position as u64)
        }
    }

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(source)
        .map_err(backend_error)?;
    let initial = file.metadata().map_err(backend_error)?;
    if !initial.is_file() {
        return Err(
            FsError::new(ErrorCode::Einval).with_message("sparse input must be a regular file")
        );
    }

    let mut replacement = driver
        .begin_file_write(path)
        .await?
        .ok_or_else(|| FsError::enotsup("branch file streaming"))?;
    let size = initial.len();
    let mut offset = 0;
    let mut buffer = vec![0; TRANSFER_BYTES];
    while offset < size {
        let data = match seek(&file, offset, libc::SEEK_DATA) {
            Ok(data) => data.min(size),
            Err(error) if error.raw_os_error() == Some(libc::ENXIO) => size,
            Err(error) => return Err(backend_error(error)),
        };
        if data > offset {
            replacement.write_hole(data - offset).await?;
            offset = data;
        }
        if offset == size {
            break;
        }
        let hole = seek(&file, offset, libc::SEEK_HOLE)
            .map_err(backend_error)?
            .min(size);
        if hole <= offset
            || (offset == 0 && hole == size && initial.blocks().saturating_mul(512) < size)
        {
            return Err(FsError::enotsup(
                "input filesystem does not report sparse ranges",
            ));
        }
        while offset < hole {
            let count = (hole - offset).min(buffer.len() as u64) as usize;
            file.read_exact_at(&mut buffer[..count], offset)
                .map_err(backend_error)?;
            replacement.write(&buffer[..count]).await?;
            offset += count as u64;
        }
    }
    let final_metadata = file.metadata().map_err(backend_error)?;
    if initial.len() != final_metadata.len()
        || initial.modified().map_err(backend_error)?
            != final_metadata.modified().map_err(backend_error)?
        || (initial.ctime(), initial.ctime_nsec())
            != (final_metadata.ctime(), final_metadata.ctime_nsec())
    {
        return Err(
            FsError::new(ErrorCode::Ebusy).with_message("sparse input changed during import")
        );
    }
    replacement.commit().await?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
async fn put_sparse(_: &dyn FsDriver, _: &str, _: &Path) -> mount_rs_core::Result<()> {
    Err(FsError::enotsup("sparse file import requires Linux"))
}

async fn cat(driver: &dyn FsDriver, path: &str) -> Result<(), CliError> {
    let handle = driver.open(path, "r", 0).await?;
    let result = async {
        let mut output = tokio::io::stdout();
        let mut buffer = vec![0; TRANSFER_BYTES];
        loop {
            let n = handle.read(&mut buffer, None).await?;
            if n == 0 {
                return output.flush().await.map_err(io_error);
            }
            output.write_all(&buffer[..n]).await.map_err(io_error)?;
        }
    }
    .await;
    handle.close().await?;
    result
}

async fn mount<B: BlockStore + Clone + 'static>(
    repository: &Repository<B>,
    storage_paths: &[PathBuf],
    name: &str,
    path: &Path,
    read_only: bool,
    transport: TransportChoice,
    writeback: Option<WritebackOptions>,
) -> Result<(), CliError> {
    let mountpoint = expand_path(path);
    let options = CliOptions {
        mountpoint: Some(mountpoint.clone()),
        transport,
        read_only,
        ..CliOptions::default()
    };
    let directories = storage_paths
        .iter()
        .map(|p| canonical_mountpoint_candidate(p))
        .collect::<Result<Vec<_>, _>>()?;
    let check_path = |candidate: &Path| {
        if directories
            .iter()
            .any(|dir| path_is_or_below(dir, candidate) || path_is_or_below(candidate, dir))
        {
            return Err(CliError::usage(
                "mountpoint must be separate from repository, pack, cache and journal directories",
            ));
        }
        Ok(())
    };
    check_path(&canonical_mountpoint_candidate(&mountpoint)?)?;
    // As with ordinary shared SQLite mounts, never detach an existing view.
    prepare_mountpoints_before_driver(&options, std::slice::from_ref(&mountpoint), true).await?;
    check_path(&std::fs::canonicalize(&mountpoint).map_err(io_error)?)?;
    let mut ctrl_c = CtrlCHandler::install().await?;
    let checkout = if read_only {
        None
    } else {
        Some(Writer::open(repository, name, writeback).await?)
    };
    let driver: Arc<dyn FsDriver> = match &checkout {
        Some(writer) => writer.driver(),
        None => Arc::new(repository.view(name).await?),
    };
    let mounted = mount_rs_auto::mount(
        watch_driver(driver, WatchOptions::default()),
        &mountpoint,
        native_mount_options(&options, effective_identity().0),
    )
    .await;
    let result = match mounted {
        Ok(mounted) => {
            // A broken output pipe must not leave the native mount attached.
            let _ = writeln!(
                std::io::stdout().lock(),
                "mounted {} at {} (branch reference {name})",
                transport_name(mounted.transport()),
                mounted.mountpoint().display()
            );
            wait_for_shutdown(&mounted, &mut ctrl_c).await;
            Ok(())
        }
        Err(error) => Err(auto_error(error)),
    };
    if let Some(writer) = checkout {
        writer.shutdown().await?;
    }
    result?;
    let _ = writeln!(
        std::io::stdout().lock(),
        "unmounted {}",
        mountpoint.display()
    );
    Ok(())
}
