//! This parser never opens a repository, creates a directory or reads stdin.

use super::{
    Action, Backing, BranchCommand, ChunkPolicy, IntegrationStep, Mutation, Resolution, cache,
};
use crate::{ParseError, TransportChoice};
use mount_rs_aws_s3::AwsS3Config;
use mount_rs_branches::{LandMode, MergeOptions, MergePolicy};
use mount_rs_writeback::{Durability, WritebackOptions};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;

pub(super) const HELP: &str = r#"Usage
  mount-rs branch --repo DIR ACTION [ARGUMENTS]

Repository and revision operations
  init [--fastcdc | [--sliced-writes] [--block-bytes N]]
  list                               Show branches and snapshots
  status [REF]                       Show the selected revision (default main)
  history REF [--limit COUNT]        List revisions (default 100)
  history REF --path PATH [--limit COUNT]
                                     List first-parent changes to an exact path
  snapshot SOURCE NAME               Pin a read-only revision
  fork SOURCE NAME                   Create a writable branch sharing SOURCE
  delete NAME                        Remove a branch or a snapshot
  restore TARGET SOURCE              Publish SOURCE as a new revision of TARGET
  restore TARGET SOURCE --path PATH [--expected-revision ID]
                                     Restore one regular file from SOURCE
  diff BASE HEAD                     Show changes from BASE to HEAD
  diff BASE HEAD --path PATH          Compare metadata and layout of one exact path
  preview TARGET SOURCE [OPTIONS]    Report merge conflicts without publishing
  merge TARGET SOURCE [OPTIONS]      Integrate SOURCE, keeping both parents
  land TARGET SOURCE [OPTIONS]       Replay changes onto TARGET
  sync                               Flush this repository's backing storage
  sync BRANCH                        Drain a journal using the same writeback options
  sync --remote [--live]             Save a packed checkpoint (live saves published state)
  recover-checkpoint RECEIPT_FILE    Restore from packed storage to a new --repo directory
  compact                            Repack indexed data on packed storage
  compact-file BRANCH PATH [--offset BYTE] [--passes COUNT] [--expected-revision ID]
                                     Compact one bounded batch of file extents
  compact-file-watch BRANCH PATH --interval-seconds SECONDS
                                     Compact idle branches one pass at a time
  gc                                 Reclaim unreachable repository data

Storage options
  --packed-dir PATH                  Local packed objects instead of SQLite blocks
  --packed-s3 s3://BUCKET/PREFIX --region REGION
                                     Packed objects with AWS credentials from the environment
  --pack-size BYTES                  Target size for new packs (default 4194304)
  --cache-dir DIR                    Private cache for packed reads and maintenance
  --cache-layout hybrid|files        Require a format (new disk caches default to hybrid)
  --cache-cluster ID                 Match a standby's cache cluster (default mount-rs-cli)
  --cache-partition ID               Match its cache partition (default local)
  --cache-read-ahead-bytes BYTES     Opt in to sequential read-ahead for cached cat
  --cache-memory-bytes BYTES         Resident bytes (default 67108864, 0 for disk only)
  --cache-disk-bytes BYTES           Persistent disk budget (default 1073741824)
  --writeback memory|journal|remote  Writable mount or file operation
  --journal PATH                     Dedicated local directory for journal mode
  --dirty-bytes BYTES                Maximum dirty block charge
  --upload-concurrency N             Number of background upload workers
  --bytes-per-second N               Limit upload bandwidth

Merge and land options
  --dry-run                          Preview conflicts without changing TARGET
  --report                           Preview conflicts with target, source and base revision IDs
  --reviewed TARGET_REV SOURCE_REV   Publish only if both reviewed revisions are current
  --squash | --ff-only | --rebase    Select a different integration strategy
  --ours | --theirs | --keep-both | --merge-text | --merge-json
  --take-ours PATH | --take-theirs PATH    Override the policy per file
  --merge-extents                    Opt in to combining disjoint extent edits

Files and mounts
  mount REF DIR [--read-only] [--transport auto|fuse|9p|nfs]
  put BRANCH PATH                    Replace one file with bytes from stdin
  put BRANCH PATH --sparse-file FILE  Import a sparse Linux file by its data ranges
  overwrite BRANCH PATH OFFSET [--expected-revision ID]
                                     Patch an existing file from stdin (up to 64 MiB)
  cat REF PATH                       Copy bytes to stdout
  direct-read REF PATH OFFSET LENGTH TTL
                                     Issue signed reads for a packed S3 file range
  prefetch REF PATH [OFFSET LENGTH]  Warm a file or a byte range with --cache-dir
  cache-status                       Show residency in a private --cache-dir
  cache-trim                         Evict all cached copies from a private --cache-dir
  ls REF [PATH]                      List directory entries (default /)
  mkdir BRANCH PATH                  Create a directory
  rm BRANCH PATH                     Remove a file
  rmdir BRANCH PATH                  Remove an empty directory
  mv BRANCH OLD NEW                  Rename an entry

REF can be a branch, a snapshot or @REVISION. A name#ID from list guards
against deletion and reuse of that name. Use --read-only to mount
snapshots or historical revisions. File paths are absolute inside the drive.
All commands except mount and cat return JSON. An unresolved merge or land
exits with status 1 and reports conflicts on stdout. Preview succeeds even
when it finds conflicts. Use --repo once, before or after the action.
"#;

pub(crate) fn parse(args: impl Iterator<Item = OsString>) -> Result<BranchCommand, ParseError> {
    let mut args = args.peekable();
    if args.peek().is_none() {
        return Ok(BranchCommand::help());
    }
    let mut settings = BTreeMap::new();
    let mut words = Vec::new();
    while let Some(arg) = args.next() {
        let word = arg
            .into_string()
            .map_err(|_| usage("expected UTF-8 arguments"))?;
        if matches!(word.as_str(), "-h" | "--help") {
            return Ok(BranchCommand::help());
        }
        let (key, inline) = word
            .split_once('=')
            .map_or((word.as_str(), None), |(k, v)| (k, Some(v)));
        if !matches!(
            key,
            "--repo"
                | "--packed-dir"
                | "--packed-s3"
                | "--region"
                | "--pack-size"
                | "--cache-dir"
                | "--cache-layout"
                | "--cache-cluster"
                | "--cache-partition"
                | "--cache-read-ahead-bytes"
                | "--cache-memory-bytes"
                | "--cache-disk-bytes"
                | "--writeback"
                | "--journal"
                | "--dirty-bytes"
                | "--upload-concurrency"
                | "--bytes-per-second"
        ) {
            words.push(word);
            continue;
        }
        let value = if let Some(value) = inline {
            value.to_owned()
        } else {
            args.next()
                .and_then(|v| v.into_string().ok())
                .filter(|v| !v.starts_with("--"))
                .ok_or_else(|| usage(format!("missing value for {key}")))?
        };
        if value.is_empty() || settings.insert(key.to_owned(), value).is_some() {
            return Err(usage(format!("empty or duplicate {key}")));
        }
    }
    let repo = PathBuf::from(
        settings
            .remove("--repo")
            .ok_or_else(|| usage("missing --repo DIR"))?,
    );
    let (cmd, rest) = words
        .split_first()
        .ok_or_else(|| usage("missing branch action"))?;
    let action = match (cmd.as_str(), rest) {
        ("init", [option]) if option == "--fastcdc" => Action::Init {
            policy: ChunkPolicy::FastCdc,
            block_bytes: 1024 * 1024,
        },
        ("init", flags) => {
            let (policy, flags) = match flags {
                [option, rest @ ..] if option == "--sliced-writes" => (ChunkPolicy::Sliced, rest),
                _ => (ChunkPolicy::Fixed, flags),
            };
            let block_bytes = match flags {
                [] => 1024 * 1024,
                [flag, size] if flag == "--block-bytes" => size
                    .parse::<usize>()
                    .ok()
                    .filter(|n| (4096..=4194304).contains(n) && n.is_power_of_two())
                    .ok_or_else(|| usage("invalid fixed block size"))?,
                _ => return Err(usage("invalid init options")),
            };
            Action::Init {
                policy,
                block_bytes,
            }
        }
        ("list", []) => Action::List,
        ("status", []) => Action::Status("main".into()),
        ("status", [name]) => Action::Status(reference(name)?),
        ("history", [name]) => Action::History(reference(name)?, 100),
        ("history", [name, flag, count]) if flag == "--limit" => {
            Action::History(reference(name)?, revision_limit(count)?)
        }
        ("history", [name, flag, path, tail @ ..]) if flag == "--path" => {
            let limit = match tail {
                [] => 100,
                [flag, count] if flag == "--limit" => revision_limit(count)?,
                _ => return Err(usage("expected --limit COUNT after PATH")),
            };
            Action::HistoryPath(reference(name)?, virtual_path(path)?, limit)
        }
        ("snapshot", [source, name]) => Action::Snapshot(reference(source)?, branch_name(name)?),
        ("fork", [source, name]) => Action::Fork(reference(source)?, branch_name(name)?),
        ("delete", [name]) => Action::Delete(selector(name)?),
        ("restore", [target, source]) => Action::Restore(selector(target)?, reference(source)?),
        ("restore", [target, source, flag, path, tail @ ..]) if flag == "--path" => {
            Action::RestorePath {
                target: selector(target)?,
                source: reference(source)?,
                path: virtual_path(path)?,
                expected_revision: expected_revision(tail)?,
            }
        }
        ("diff", [base, head]) => Action::Diff(reference(base)?, reference(head)?),
        ("diff", [base, head, flag, path]) if flag == "--path" => {
            Action::DiffPath(reference(base)?, reference(head)?, virtual_path(path)?)
        }
        ("merge" | "land" | "preview", [target, source, flags @ ..]) => Action::Integrate(
            selector(target)?,
            reference(source)?,
            resolution(cmd, flags)?,
        ),
        ("gc", []) => Action::Gc,
        ("compact", []) => Action::Compact,
        ("compact-file", [target, path, tail @ ..]) => {
            let (offset, tail) = match tail {
                [flag, offset, tail @ ..] if flag == "--offset" => (
                    offset
                        .parse::<u64>()
                        .map_err(|_| usage("invalid byte offset"))?,
                    tail,
                ),
                _ => (0, tail),
            };
            let (passes, tail) = match tail {
                [flag, count, tail @ ..] if flag == "--passes" => (
                    count
                        .parse::<u8>()
                        .ok()
                        .filter(|count| (1..=32).contains(count))
                        .ok_or_else(|| usage("file compaction requires 1 to 32 passes"))?,
                    tail,
                ),
                _ => (1, tail),
            };
            Action::CompactFile {
                target: selector(target)?,
                path: virtual_path(path)?,
                offset,
                passes,
                expected_revision: expected_revision(tail)?,
            }
        }
        ("compact-file-watch", [target, path, flag, seconds]) if flag == "--interval-seconds" => {
            let seconds = seconds
                .parse::<u64>()
                .ok()
                .filter(|seconds| (1..=86_400).contains(seconds))
                .ok_or_else(|| usage("file compaction interval must be 1 to 86400 seconds"))?;
            Action::CompactFileWatch {
                target: selector(target)?,
                path: virtual_path(path)?,
                seconds,
            }
        }
        ("sync", []) => Action::Sync(None),
        ("sync", [flag]) if flag == "--remote" => Action::Checkpoint { live: false },
        ("sync", [remote, live]) if remote == "--remote" && live == "--live" => {
            Action::Checkpoint { live: true }
        }
        ("sync", [name]) => Action::Sync(Some(selector(name)?)),
        ("recover-checkpoint", [file]) if !file.is_empty() && !file.starts_with('-') => {
            Action::RecoverCheckpoint(PathBuf::from(file))
        }
        ("cat", [name, path]) => Action::Cat(reference(name)?, virtual_path(path)?),
        ("direct-read", [name, path, offset, length, ttl]) => {
            let offset = offset.parse::<u64>().map_err(|_| usage("invalid offset"))?;
            let length = length.parse::<u64>().map_err(|_| usage("invalid length"))?;
            let expires_seconds = ttl.parse().map_err(|_| usage("invalid TTL"))?;
            if !(1..=8 * 1024 * 1024).contains(&length) || offset.checked_add(length).is_none() {
                return Err(usage("direct-read requires an interval of 1 byte to 8 MiB"));
            }
            if !(1..=300).contains(&expires_seconds) {
                return Err(usage("direct-read TTL must be 1–300 seconds"));
            }
            Action::DirectRead {
                reference: reference(name)?,
                path: virtual_path(path)?,
                offset,
                length,
                expires_seconds,
            }
        }
        ("cache-status", []) => Action::CacheStatus,
        ("cache-trim", []) => Action::CacheTrim,
        ("prefetch", [name, path, tail @ ..]) => {
            let range = match tail {
                [] => None,
                [offset, length] => {
                    let start = offset
                        .parse::<u64>()
                        .map_err(|_| usage("invalid prefetch offset"))?;
                    let size = length
                        .parse::<u64>()
                        .map_err(|_| usage("invalid prefetch length"))?;
                    if size == 0 || start.checked_add(size).is_none() {
                        return Err(usage("invalid prefetch byte range"));
                    }
                    Some((start, size))
                }
                _ => return Err(usage("prefetch takes both OFFSET and LENGTH or neither")),
            };
            Action::Prefetch {
                reference: reference(name)?,
                path: virtual_path(path)?,
                range,
            }
        }
        ("ls", [name]) => Action::Ls(reference(name)?, "/".into()),
        ("ls", [name, path]) => Action::Ls(reference(name)?, virtual_path(path)?),
        ("overwrite", [name, path, offset, tail @ ..]) => {
            let offset = offset
                .parse::<u64>()
                .map_err(|_| usage("OFFSET must be a nonnegative byte offset"))?;
            Action::Overwrite {
                branch: selector(name)?,
                path: virtual_path(path)?,
                offset,
                expected_revision: expected_revision(tail)?,
            }
        }
        ("put", [name, path, flag, source]) if flag == "--sparse-file" && !source.is_empty() => {
            Action::Mutate(
                selector(name)?,
                virtual_path(path)?,
                Mutation::PutSparse(source.into()),
            )
        }
        ("put" | "mkdir" | "rm" | "rmdir", [name, path]) => {
            let operation = match cmd.as_str() {
                "put" => Mutation::Put,
                "mkdir" => Mutation::Mkdir,
                "rmdir" => Mutation::Rmdir,
                _ => Mutation::Remove,
            };
            Action::Mutate(selector(name)?, virtual_path(path)?, operation)
        }
        ("mv", [name, old, new]) => Action::Mutate(
            selector(name)?,
            virtual_path(old)?,
            Mutation::Move(virtual_path(new)?),
        ),
        ("mount", [name, path, flags @ ..]) if !path.is_empty() && !path.starts_with('-') => {
            let mut read_only = false;
            let mut transport = None;
            let mut args = flags.iter();
            while let Some(option) = args.next() {
                match option.as_str() {
                    "--read-only" if !read_only => read_only = true,
                    "--transport" if transport.is_none() => {
                        transport = Some(TransportChoice::parse(
                            args.next().ok_or_else(|| usage("missing transport"))?,
                        )?);
                    }
                    _ => return Err(usage("invalid or duplicate mount option")),
                }
            }
            Action::Mount {
                name: if read_only {
                    reference(name)?
                } else {
                    selector(name)?
                },
                path: PathBuf::from(path),
                read_only,
                transport: transport.unwrap_or(TransportChoice::Auto),
            }
        }
        _ => return Err(usage(format!("invalid arguments for branch {cmd}"))),
    };
    let backing = backing(&settings)?;
    if matches!(action, Action::DirectRead { .. }) && !matches!(backing, Backing::PackedS3(..)) {
        return Err(usage("direct-read requires --packed-s3 and --region"));
    }
    if backing == Backing::Sqlite
        && matches!(
            action,
            Action::Compact | Action::Checkpoint { .. } | Action::RecoverCheckpoint(_)
        )
    {
        return Err(usage(format!("{cmd} requires packed storage")));
    }
    let writeback = writeback(&settings, &action)?;
    let cache = cache_options(&settings, &action, &backing)?;
    Ok(BranchCommand {
        repo,
        action,
        backing,
        cache,
        writeback,
    })
}

fn usage(message: impl std::fmt::Display) -> ParseError {
    ParseError::new(format!("{message}. See 'mount-rs branch --help'"))
}

fn branch_name(name: &str) -> Result<String, ParseError> {
    if name.len() > 128
        || !name.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(usage("expected a branch or snapshot name"));
    }
    Ok(name.into())
}

fn validate_id(id: &str) -> Result<u64, ParseError> {
    id.parse::<u64>()
        .ok()
        .filter(|n| *n > 0 && *n <= i64::MAX as u64 && n.to_string() == id)
        .ok_or_else(|| usage("expected a positive revision or branch ID"))
}

fn revision_limit(value: &str) -> Result<usize, ParseError> {
    value
        .parse::<usize>()
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or_else(|| usage("--limit requires a positive integer"))
}

fn expected_revision(args: &[String]) -> Result<Option<u64>, ParseError> {
    match args {
        [] => Ok(None),
        [flag, id] if flag == "--expected-revision" => validate_id(id).map(Some),
        _ => Err(usage("expected --expected-revision ID")),
    }
}

fn selector(name: &str) -> Result<String, ParseError> {
    if let Some((base, id)) = name.split_once('#') {
        branch_name(base)?;
        validate_id(id)?;
        return Ok(name.into());
    }
    branch_name(name)
}

fn reference(name: &str) -> Result<String, ParseError> {
    if let Some(id) = name.strip_prefix('@') {
        validate_id(id)?;
        return Ok(name.into());
    }
    selector(name)
}

type Settings = BTreeMap<String, String>;

fn number<T: std::str::FromStr + PartialEq + Default>(
    settings: &Settings,
    name: &str,
) -> Result<Option<T>, ParseError> {
    settings
        .get(name)
        .map(|raw| {
            raw.parse::<T>()
                .ok()
                .filter(|value| *value != T::default())
                .ok_or_else(|| usage(format!("{name} requires a positive integer")))
        })
        .transpose()
}

fn backing(flags: &Settings) -> Result<Backing, ParseError> {
    let size = number::<usize>(flags, "--pack-size")?
        .unwrap_or(mount_rs_packed_blocks::PackOptions::default().target_bytes);
    if size > 64 * 1024 * 1024 {
        return Err(usage("pack size exceeds 64 MiB"));
    }
    match (
        flags.get("--packed-dir"),
        flags.get("--packed-s3"),
        flags.get("--region"),
    ) {
        (None, None, None) if !flags.contains_key("--pack-size") => Ok(Backing::Sqlite),
        (Some(dir), None, None) => Ok(Backing::PackedDir(dir.into(), size)),
        (None, Some(uri), Some(region)) => {
            let (bucket, prefix) = uri
                .strip_prefix("s3://")
                .and_then(|s| s.split_once('/'))
                .filter(|(_, prefix)| {
                    !prefix.contains(['?', '#'])
                        && prefix.split('/').all(|c| !matches!(c, "" | "." | ".."))
                })
                .ok_or_else(|| {
                    usage("expected s3://BUCKET/PREFIX with a dedicated nonempty prefix")
                })?;
            let config = AwsS3Config {
                bucket: bucket.into(),
                region: region.clone(),
            };
            config
                .validate()
                .map_err(|_| usage("invalid AWS bucket or region"))?;
            Ok(Backing::PackedS3(config, prefix.to_owned(), size))
        }
        _ => Err(usage(
            "select --packed-dir or --packed-s3 with --region to configure packed storage",
        )),
    }
}

fn cache_options(
    flags: &Settings,
    action: &Action,
    backing: &Backing,
) -> Result<Option<cache::Options>, ParseError> {
    let memory = flags
        .get("--cache-memory-bytes")
        .map(|raw| {
            raw.parse::<usize>()
                .map_err(|_| usage("--cache-memory-bytes requires a non-negative integer"))
        })
        .transpose()?;
    let disk = number::<usize>(flags, "--cache-disk-bytes")?;
    let read_ahead_bytes = number::<u64>(flags, "--cache-read-ahead-bytes")?;
    use mount_rs_block_cache::DiskCacheLayout;
    let layout = match flags.get("--cache-layout").map(String::as_str) {
        None => DiskCacheLayout::Auto,
        Some("hybrid") => DiskCacheLayout::Hybrid,
        Some("files") => DiskCacheLayout::Files,
        _ => return Err(usage("--cache-layout must be hybrid or files")),
    };
    let cluster = flags.get("--cache-cluster");
    let partition = flags.get("--cache-partition");
    let maintenance = matches!(action, Action::CacheStatus | Action::CacheTrim);
    let Some(directory) = flags.get("--cache-dir") else {
        if memory.is_some()
            || disk.is_some()
            || layout != DiskCacheLayout::Auto
            || cluster.is_some()
            || partition.is_some()
            || read_ahead_bytes.is_some()
            || maintenance
            || matches!(action, Action::Prefetch { .. })
        {
            return Err(usage("specify --cache-dir for prefetch and cache limits"));
        }
        return Ok(None);
    };
    if *backing == Backing::Sqlite
        || !matches!(
            action,
            Action::Prefetch { .. }
                | Action::Cat(..)
                | Action::Mount { .. }
                | Action::CacheStatus
                | Action::CacheTrim
        )
    {
        return Err(usage(
            "--cache-dir requires packed storage and a cache or read operation",
        ));
    }
    for id in [cluster, partition].into_iter().flatten() {
        if id.len() > 256 || id.chars().any(char::is_control) {
            return Err(usage("invalid cache cluster or partition"));
        }
    }
    if read_ahead_bytes.is_some_and(|bytes| bytes > 64 * 1024 * 1024)
        || (read_ahead_bytes.is_some() && !matches!(action, Action::Cat(..)))
    {
        return Err(usage(
            "cache read-ahead requires cat and a window up to 64 MiB",
        ));
    }
    let options = cache::Options {
        layout,
        directory: directory.into(),
        memory_bytes: memory.unwrap_or(64 * 1024 * 1024),
        disk_bytes: disk.unwrap_or(1024 * 1024 * 1024),
        cluster: cluster.cloned().unwrap_or_else(|| "mount-rs-cli".into()),
        partition: partition.cloned().unwrap_or_else(|| "local".into()),
        read_ahead_bytes,
    };
    if options.memory_bytes > isize::MAX as usize || options.disk_bytes > isize::MAX as usize {
        return Err(usage(
            "cache limit exceeds the platform's maximum allocation",
        ));
    }
    Ok(Some(options))
}

fn writeback(flags: &Settings, action: &Action) -> Result<Option<WritebackOptions>, ParseError> {
    let journal = flags.get("--journal");
    let budget = number::<usize>(flags, "--dirty-bytes")?;
    let workers = number::<usize>(flags, "--upload-concurrency")?;
    let rate = number::<u64>(flags, "--bytes-per-second")?;
    let Some(mode) = flags.get("--writeback") else {
        if journal.is_some()
            || budget.is_some()
            || workers.is_some()
            || rate.is_some()
            || matches!(action, Action::Sync(Some(_)))
        {
            return Err(usage(
                "specify --writeback for a branch drain or writeback settings",
            ));
        }
        return Ok(None);
    };
    if !matches!(
        action,
        Action::Mount {
            read_only: false,
            ..
        } | Action::Mutate(..)
            | Action::Sync(Some(_))
    ) {
        return Err(usage("writeback requires a writable operation"));
    }
    if matches!(action, Action::Sync(Some(_))) && mode != "journal" {
        return Err(usage(
            "only journal mode supports reopening a pending upload",
        ));
    }
    let durability = match (mode.as_str(), journal) {
        ("memory", None) => Durability::Memory,
        ("remote", None) => Durability::Remote,
        ("journal", Some(path)) => Durability::LocalJournal(PathBuf::from(path)),
        _ => {
            return Err(usage(
                "choose --writeback memory, remote, or journal with --journal DIR",
            ));
        }
    };
    let defaults = WritebackOptions::default();
    if workers.is_some_and(|n| n > 128) {
        return Err(usage("at most 128 upload workers are supported"));
    }
    let config = WritebackOptions {
        durability,
        max_dirty_bytes: budget.unwrap_or(defaults.max_dirty_bytes),
        upload_concurrency: workers.unwrap_or(defaults.upload_concurrency),
        bytes_per_second: rate,
        ..defaults
    };
    config
        .validate()
        .map_err(|_| usage("invalid writeback limits"))?;
    Ok(Some(config))
}

fn virtual_path(path: &str) -> Result<String, ParseError> {
    if !path.starts_with('/') || mount_rs_core::path::normalize_path_cow(path) != path {
        return Err(usage("use a canonical absolute path inside the drive"));
    }
    Ok(path.into())
}

fn resolution(cmd: &str, flags: &[String]) -> Result<Resolution, ParseError> {
    let mut dry_run = cmd == "preview";
    let mut report = false;
    let mut reviewed = None;
    let mut mode = None;
    let mut policy = None;
    let mut options = MergeOptions::default();
    let mut args = flags.iter();
    while let Some(flag) = args.next() {
        let value = flag.as_str();
        match value {
            "--dry-run" if !dry_run => dry_run = true,
            "--report" if !report => report = true,
            "--reviewed" if reviewed.is_none() => {
                let target = args
                    .next()
                    .ok_or_else(|| usage("missing reviewed target revision"))?;
                let source = args
                    .next()
                    .ok_or_else(|| usage("missing reviewed source revision"))?;
                reviewed = Some((validate_id(target)?, validate_id(source)?));
            }
            "--merge-extents" if !options.merge_extents => options.merge_extents = true,
            "--squash" | "--ff-only" | "--rebase" if mode.is_none() => {
                mode = Some(match value {
                    "--squash" => LandMode::Squash,
                    "--ff-only" => LandMode::FastForward,
                    _ => LandMode::Rebase,
                });
            }
            "--take-ours" | "--take-theirs" => {
                let path =
                    virtual_path(args.next().ok_or_else(|| usage("missing conflict path"))?)?;
                let choice = if value == "--take-ours" {
                    MergePolicy::Ours
                } else {
                    MergePolicy::Theirs
                };
                if options.paths.insert(path, choice).is_some() {
                    return Err(usage("duplicate conflict path"));
                }
            }
            _ if policy.is_none() => {
                policy = Some(match value {
                    "--ours" => MergePolicy::Ours,
                    "--theirs" => MergePolicy::Theirs,
                    "--keep-both" => MergePolicy::KeepBoth,
                    "--merge-text" => MergePolicy::Text,
                    "--merge-json" => MergePolicy::Json,
                    _ => {
                        return Err(usage(format!(
                            "invalid or duplicate merge option '{value}'"
                        )));
                    }
                });
            }
            _ => {
                return Err(usage(format!(
                    "invalid or duplicate merge option '{value}'"
                )));
            }
        }
    }
    if let Some(policy) = policy {
        options.policy = policy;
    }
    if mode == Some(LandMode::FastForward) && options != MergeOptions::default() {
        return Err(usage("--ff-only does not take conflict resolution options"));
    }
    let mode = mode.unwrap_or(if cmd == "land" {
        LandMode::Rebase
    } else {
        LandMode::Merge
    });
    let step = if let Some((target_revision, source_revision)) = reviewed {
        if dry_run || report {
            return Err(usage("--reviewed cannot be used for a preview or report"));
        }
        IntegrationStep::PublishReviewed {
            target_revision,
            source_revision,
        }
    } else if report {
        IntegrationStep::Report
    } else if dry_run {
        IntegrationStep::Preview
    } else {
        IntegrationStep::Publish
    };
    Ok(Resolution {
        step,
        mode,
        options,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(args: &[&str]) -> Result<BranchCommand, ParseError> {
        parse(
            ["--repo", "project"]
                .into_iter()
                .chain(args.iter().copied())
                .map(Into::into),
        )
    }

    #[test]
    fn file_compaction_watch_requires_a_bounded_interval_and_branch() {
        let parse_watch = |branch, seconds| {
            options(&[
                "compact-file-watch",
                branch,
                "/file",
                "--interval-seconds",
                seconds,
            ])
        };
        assert!(matches!(
            parse_watch("main#1", "60").unwrap().action,
            Action::CompactFileWatch { seconds: 60, .. }
        ));
        assert!(parse_watch("main", "0").is_err());
        assert!(parse_watch("main", "86401").is_err());
        assert!(parse_watch("@1", "60").is_err());
        assert!(options(&["compact-file-watch", "main", "/file"]).is_err());
    }

    #[test]
    fn direct_read_requires_packed_s3_and_a_bounded_interval() {
        let parse_read = |offset, length, expires| {
            options(&[
                "--packed-s3",
                "s3://fixture-bucket/repo",
                "--region",
                "us-east-1",
                "direct-read",
                "@7",
                "/file",
                offset,
                length,
                expires,
            ])
        };
        let accepted = parse_read("4096", "8192", "30").unwrap();
        assert!(matches!(
            accepted.action,
            Action::DirectRead {
                offset: 4096,
                length: 8192,
                expires_seconds: 30,
                ..
            }
        ));
        assert!(parse_read("18446744073709551615", "8192", "30").is_err());
        assert!(parse_read("0", "0", "30").is_err());
        assert!(parse_read("0", "8192", "301").is_err());
        assert!(options(&["direct-read", "@7", "/file", "0", "8192", "30"]).is_err());
    }

    #[test]
    fn validates_aws_storage_offline() {
        let command = options(&[
            "init",
            "--packed-s3",
            "s3://test-bucket/packs/work",
            "--region",
            "ap-southeast-2",
            "--pack-size",
            "4096",
        ])
        .unwrap();
        assert!(
            matches!(command.backing, Backing::PackedS3(config,prefix,4096) if config.region=="ap-southeast-2" && config.bucket=="test-bucket" && prefix=="packs/work")
        );
        for location in [
            "bucket",
            "s3://test-bucket",
            "s3://test-bucket/",
            "s3://test-bucket/../bad",
            "s3://test-bucket/path?bad",
        ] {
            assert!(options(&["init", "--packed-s3", location, "--region", "us-west-2"]).is_err());
        }
    }

    #[test]
    fn storage_options_do_not_silently_change_durability() {
        for args in [
            &["put", "main", "/note", "--writeback", "unknown"][..],
            &[
                "put",
                "main",
                "/note",
                "--packed-dir",
                "d",
                "--writeback",
                "journal",
            ],
            &[
                "put",
                "main",
                "/note",
                "--packed-dir",
                "d",
                "--journal",
                "j",
                "--writeback",
                "memory",
            ],
            &[
                "put",
                "main",
                "/note",
                "--packed-dir",
                "d",
                "--upload-concurrency",
                "4",
            ],
            &[
                "mount",
                "main",
                "view",
                "--packed-dir",
                "d",
                "--read-only",
                "--writeback",
                "memory",
            ],
            &["init", "--pack-size", "0", "--packed-dir", "d"],
            &["init", "--pack-size", "4096"],
            &["sync", "main", "--writeback", "remote", "--packed-dir", "d"],
            &["status", "--packed-dir", "d", "--region", "us-west-2"],
            &["compact"],
            &["fork", "main", "name#1"],
            &["status", "name#0"],
            &["status", "@00"],
        ] {
            assert!(options(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn live_checkpoint_requires_explicit_packed_remote_sync() {
        for (flags, expected) in [
            (vec!["--remote"], false),
            (vec!["--remote", "--live"], true),
        ] {
            let mut args = vec!["sync", "--packed-dir", "packs"];
            args.extend(flags);
            let cmd = options(&args).unwrap();
            assert!(matches!(cmd.action, Action::Checkpoint { live } if live == expected));
        }
        for flags in [
            &["sync", "--remote", "--live"][..],
            &["sync", "--packed-dir", "packs", "--live"][..],
            &[
                "sync",
                "--packed-dir",
                "packs",
                "--remote",
                "--live",
                "--live",
            ][..],
        ] {
            assert!(options(flags).is_err());
        }
    }

    #[test]
    fn integration_modes_and_path_policies_are_distinct() {
        let command = options(&[
            "land",
            "work#2",
            "@1",
            "--merge-text",
            "--take-theirs",
            "/blob",
            "--merge-extents",
        ])
        .unwrap();
        let Action::Integrate(target, source, parsed) = command.action else {
            panic!("expected land")
        };
        assert_eq!(target, "work#2");
        assert_eq!(source, "@1");
        assert_eq!(parsed.mode, LandMode::Rebase);
        assert_eq!(parsed.options.policy, MergePolicy::Text);
        assert_eq!(parsed.options.paths["/blob"], MergePolicy::Theirs);
        assert!(parsed.options.merge_extents);
        assert_eq!(parsed.step, IntegrationStep::Publish);
    }
}
