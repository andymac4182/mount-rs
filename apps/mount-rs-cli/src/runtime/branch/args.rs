//! This parser never opens a repository, creates a directory or reads stdin.

use super::{Action, Backing, BranchCommand, IntegrationStep, Mutation, Resolution, cache};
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
  init [--fastcdc | --block-bytes N]  Create main (fixed power of two, 4096 to 4194304)
  list                               Show branches and snapshots
  status [REF]                       Show the selected revision (default main)
  history REF [--limit COUNT]        List revisions (default 100)
  snapshot SOURCE NAME               Pin a read-only revision
  fork SOURCE NAME                   Create a writable branch sharing SOURCE
  delete NAME                        Remove a branch or a snapshot
  restore TARGET SOURCE              Publish SOURCE as a new revision of TARGET
  diff BASE HEAD                     Show changes from BASE to HEAD
  preview TARGET SOURCE [OPTIONS]    Report merge conflicts without publishing
  merge TARGET SOURCE [OPTIONS]      Integrate SOURCE, keeping both parents
  land TARGET SOURCE [OPTIONS]       Replay changes onto TARGET
  sync                               Flush this repository's backing storage
  sync BRANCH                        Drain a journal using the same writeback options
  sync --remote [--live]             Save a packed checkpoint (live saves published state)
  recover-checkpoint RECEIPT_FILE    Restore from packed storage to a new --repo directory
  compact                            Repack indexed data on packed storage
  gc                                 Reclaim unreachable repository data

Storage options
  --packed-dir PATH                  Local packed objects instead of SQLite blocks
  --packed-s3 s3://BUCKET/PREFIX --region REGION
                                     Packed objects with AWS credentials from the environment
  --pack-size BYTES                  Target size for new packs (default 4194304)
  --cache-dir DIR                    Private cache for packed prefetch, cat and mount
  --cache-memory-bytes BYTES         Resident memory budget (default 67108864)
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
  overwrite BRANCH PATH OFFSET [--expected-revision ID]
                                     Patch an existing file from stdin (up to 64 MiB)
  cat REF PATH                       Copy bytes to stdout
  prefetch REF PATH [OFFSET LENGTH]  Warm a file or a byte range with --cache-dir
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
        ("init", []) => Action::Init {
            fastcdc: false,
            block_bytes: 1024 * 1024,
        },
        ("init", [option]) if option == "--fastcdc" => Action::Init {
            fastcdc: true,
            block_bytes: 1024 * 1024,
        },
        ("init", [flag, size]) if flag == "--block-bytes" => {
            let block_bytes = size
                .parse::<usize>()
                .ok()
                .filter(|n| (4096..=4194304).contains(n) && n.is_power_of_two())
                .ok_or_else(|| usage("invalid fixed block size"))?;
            Action::Init {
                fastcdc: false,
                block_bytes,
            }
        }
        ("list", []) => Action::List,
        ("status", []) => Action::Status("main".into()),
        ("status", [name]) => Action::Status(reference(name)?),
        ("history", [name]) => Action::History(reference(name)?, 100),
        ("history", [name, flag, count]) if flag == "--limit" => {
            let limit = count
                .parse::<usize>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| usage("--limit requires a positive integer"))?;
            Action::History(reference(name)?, limit)
        }
        ("snapshot", [source, name]) => Action::Snapshot(reference(source)?, branch_name(name)?),
        ("fork", [source, name]) => Action::Fork(reference(source)?, branch_name(name)?),
        ("delete", [name]) => Action::Delete(selector(name)?),
        ("restore", [target, source]) => Action::Restore(selector(target)?, reference(source)?),
        ("diff", [base, head]) => Action::Diff(reference(base)?, reference(head)?),
        ("merge" | "land" | "preview", [target, source, flags @ ..]) => Action::Integrate(
            selector(target)?,
            reference(source)?,
            resolution(cmd, flags)?,
        ),
        ("gc", []) => Action::Gc,
        ("compact", []) => Action::Compact,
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
            let expected_revision = match tail {
                [] => None,
                [flag, id] if flag == "--expected-revision" => Some(validate_id(id)?),
                _ => return Err(usage("expected --expected-revision ID after OFFSET")),
            };
            let offset = offset
                .parse::<u64>()
                .map_err(|_| usage("OFFSET must be a nonnegative byte offset"))?;
            Action::Overwrite {
                branch: selector(name)?,
                path: virtual_path(path)?,
                offset,
                expected_revision,
            }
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
    let memory = number::<usize>(flags, "--cache-memory-bytes")?;
    let disk = number::<usize>(flags, "--cache-disk-bytes")?;
    let Some(directory) = flags.get("--cache-dir") else {
        if memory.is_some() || disk.is_some() || matches!(action, Action::Prefetch { .. }) {
            return Err(usage("specify --cache-dir for prefetch and cache limits"));
        }
        return Ok(None);
    };
    if *backing == Backing::Sqlite
        || !matches!(
            action,
            Action::Prefetch { .. } | Action::Cat(..) | Action::Mount { .. }
        )
    {
        return Err(usage(
            "--cache-dir requires packed storage and prefetch, cat or mount",
        ));
    }
    let options = cache::Options {
        directory: directory.into(),
        memory_bytes: memory.unwrap_or(64 * 1024 * 1024),
        disk_bytes: disk.unwrap_or(1024 * 1024 * 1024),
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
