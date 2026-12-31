#[cfg(unix)]
use super::{command, invoke};
use mount_rs_cli::parse_args;
#[cfg(unix)]
use serde_json::Value;

#[test]
fn cache_flags_are_limited_to_packed_reads_and_mounts() {
    let parse = |args: &[&str]| {
        parse_args(
            ["mount-rs", "branch", "--repo", "catalog"]
                .into_iter()
                .chain(args.iter().copied()),
        )
    };
    for args in [
        &["prefetch", "main", "/file"][..],
        &["cache-status"],
        &[
            "cat",
            "main",
            "/file",
            "--packed-dir",
            "packs",
            "--cache-layout",
            "hybrid",
        ],
        &["cache-trim", "--cache-dir", "cache"],
        &["prefetch", "main", "/file", "--cache-dir", "cache"],
        &[
            "cat",
            "main",
            "/file",
            "--packed-dir",
            "packs",
            "--cache-memory-bytes",
            "4096",
        ],
        &[
            "cat",
            "main",
            "/file",
            "--cache-dir",
            "cache",
            "--packed-dir",
            "packs",
            "--cache-disk-bytes",
            "0",
        ],
    ] {
        assert!(parse(args).is_err(), "{args:?}");
    }
    let with_cache = |args: &[&str]| {
        let mut flags = vec!["--packed-dir", "packs", "--cache-dir", "cache"];
        flags.extend_from_slice(args);
        parse(&flags)
    };
    for args in [
        &["compact"][..],
        &["cache-status", "--cache-layout", "other"],
        &["cache-status", "--cache-memory-bytes", "-1"],
        &["cache-status", "--cache-memory-bytes", "many"],
        &["init"],
        &["sync", "--remote"],
        &["recover-checkpoint", "receipt.json"],
        &["prefetch", "main", "/file", "0"],
        &["prefetch", "main", "/file", "0", "0"],
        &["prefetch", "main", "/file", "18446744073709551615", "1"],
        &["prefetch", "main", "/file", "--cache-dir", "duplicate"],
        &["prefetch", "main", "relative"],
        &[
            "prefetch",
            "main",
            "/file",
            "--cache-read-ahead-bytes",
            "4096",
        ],
    ] {
        assert!(with_cache(args).is_err(), "{args:?}");
    }
    with_cache(&["mount", "main", "view", "--writeback", "memory"]).unwrap();
    with_cache(&["cache-status"]).unwrap();
    with_cache(&["cache-status", "--cache-layout", "files"]).unwrap();
    with_cache(&["cache-status", "--cache-layout", "hybrid"]).unwrap();
    with_cache(&["cache-trim"]).unwrap();
    parse(&[
        "--packed-s3",
        "s3://test-bucket/prefix",
        "--region",
        "us-west-2",
        "--cache-dir",
        "cache",
        "prefetch",
        "@3",
        "/file",
    ])
    .unwrap();
}

#[cfg(unix)]
#[test]
fn disk_only_prefetch_round_trips_both_sides_of_the_inline_limit() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    let packs = dir.path().join("packs");
    let cache = dir.path().join("cache");
    let run = |args: &[&str], input: &[u8], cached: bool| {
        let mut flags = vec!["--packed-dir", packs.to_str().unwrap()];
        if cached {
            flags.extend([
                "--cache-dir",
                cache.to_str().unwrap(),
                "--cache-memory-bytes",
                "0",
            ]);
        }
        flags.extend_from_slice(args);
        invoke(&repo, &flags, input, 0).stdout
    };
    run(&["init"], b"", false);
    for size in [16384, 16385] {
        let path = format!("/block-{size}");
        let bytes = vec![0x5a; size];
        run(&["put", "main", &path], &bytes, false);
        let prefetch = || {
            serde_json::from_slice::<Value>(&run(&["prefetch", "main", &path], b"", true)).unwrap()
        };
        assert_eq!(prefetch()["backing_fetches"], 1);
        let warm = prefetch();
        assert_eq!(warm["backing_fetches"], 0);
        assert_eq!(warm["local_hits"], 1);
        assert_eq!(warm["resident"]["hybrid"], true);
        assert_eq!(warm["resident"]["memory_bytes"], 0);
        assert_eq!(run(&["cat", "main", &path], b"", true), bytes);
    }
}

#[cfg(unix)]
#[test]
fn standby_warmup_matches_the_configured_scope_and_can_be_trimmed() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    let packs = dir.path().join("packs");
    let cache = dir.path().join("cache");
    let packed = |args: &[&str], input: &[u8]| {
        let mut flags = vec!["--packed-dir", packs.to_str().unwrap()];
        flags.extend_from_slice(args);
        invoke(&repo, &flags, input, 0).stdout
    };
    let cached = |partition: &str, args: &[&str]| -> Value {
        let mut flags = vec![
            "--cache-dir",
            cache.to_str().unwrap(),
            "--cache-cluster",
            "test-pool",
            "--cache-partition",
            partition,
        ];
        flags.extend_from_slice(args);
        serde_json::from_slice(&packed(&flags, b"")).unwrap()
    };
    packed(&["init"], b"");
    packed(&["put", "main", "/database"], b"SQLite test data");
    let warmup = ["prefetch", "main", "/database"];
    assert_eq!(cached("database", &warmup)["backing_fetches"], 1);
    assert_eq!(cached("database", &warmup)["local_hits"], 1);
    assert_eq!(cached("other", &warmup)["backing_fetches"], 1);
    let status = cached("database", &["cache-status"]);
    assert_eq!(status["resident"]["entries"], 2);
    assert_eq!(status["resident"]["hybrid"], true);
    assert!(cache.join("blocks.sqlite").is_file());
    let legacy = dir.path().join("old");
    let with_layout = |args: &[&str]| {
        let mut flags = vec!["--cache-dir", legacy.to_str().unwrap()];
        flags.extend_from_slice(args);
        flags.extend_from_slice(&warmup);
        serde_json::from_slice::<Value>(&packed(&flags, b"")).unwrap()
    };
    let file = with_layout(&["--cache-layout", "files"]);
    assert_eq!(file["resident"]["hybrid"], false);
    assert!(!legacy.join("blocks.sqlite").exists());
    assert_eq!(with_layout(&[])["local_hits"], 1);
    invoke(
        &repo,
        &[
            "--packed-dir",
            packs.to_str().unwrap(),
            "--cache-dir",
            legacy.to_str().unwrap(),
            "--cache-layout",
            "hybrid",
            "cache-status",
        ],
        b"",
        1,
    );
    assert_eq!(with_layout(&[])["local_hits"], 1);
    assert!(!legacy.join("blocks.sqlite").exists());
    let trimmed = cached("database", &["cache-trim"]);
    assert_eq!(trimmed["before"], status["resident"]);
    assert_eq!(trimmed["resident"]["entries"], 0);
    assert_eq!(cached("database", &warmup)["backing_fetches"], 1);
}

#[cfg(unix)]
#[test]
fn private_sqlite_checkout_supports_journal_and_drain() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("catalog");
    let journal = dir.path().join("journal");
    let journal = journal.to_str().unwrap();
    command(&repo, &["init"]);
    let put = invoke(
        &repo,
        &[
            "put",
            "main",
            "/note",
            "--writeback",
            "journal",
            "--journal",
            journal,
        ],
        b"saved to SQLite",
        0,
    );
    let out: Value = serde_json::from_slice(&put.stdout).unwrap();
    assert_eq!(out["writeback"]["pending_bytes"], 0);
    let drained = command(
        &repo,
        &[
            "sync",
            "main",
            "--writeback",
            "journal",
            "--journal",
            journal,
        ],
    );
    assert_eq!(drained["writeback"]["pending_blocks"], 0);
    assert!(command(&repo, &["status"])["writeback"].is_null());
    assert_eq!(super::cat(&repo, "main", "/note"), b"saved to SQLite");
    for mode in ["memory", "remote"] {
        invoke(
            &repo,
            &["put", "main", "/note", "--writeback", mode],
            mode.as_bytes(),
            0,
        );
        assert_eq!(super::cat(&repo, "main", "/note"), mode.as_bytes());
    }
}

#[cfg(unix)]
#[test]
fn prefetch_warms_a_fork_across_processes_and_isolates_recovered_catalogs() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog");
    let restored = dir.path().join("recovered");
    let receipt = dir.path().join("receipt.json");
    let packs = dir.path().join("packs");
    let cache = dir.path().join("cache");
    let packed = |repo: &std::path::Path, args: &[&str], input: &[u8]| {
        let mut flags = vec!["--packed-dir", packs.to_str().unwrap()];
        flags.extend_from_slice(args);
        invoke(repo, &flags, input, 0).stdout
    };
    let cached = |repo: &std::path::Path, args: &[&str]| {
        let mut flags = vec![
            "--cache-dir",
            cache.to_str().unwrap(),
            "--cache-memory-bytes",
            "2097152",
            "--cache-disk-bytes",
            "4194304",
        ];
        flags.extend_from_slice(args);
        packed(repo, &flags, b"")
    };
    packed(&catalog, &["init"], b"");
    let mut data = vec![b'a'; 1024 * 1024];
    data.extend_from_slice(b"end");
    packed(&catalog, &["put", "main", "/file"], &data);
    packed(&catalog, &["snapshot", "main", "saved"], b"");
    packed(&catalog, &["fork", "saved", "work"], b"");
    let cold: Value = serde_json::from_slice(&cached(
        &catalog,
        &["prefetch", "saved", "/file", "1048575", "2"],
    ))
    .unwrap();
    assert_eq!(
        cache.metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(cold["length"], 2);
    assert_eq!(cold["blocks"], 2);
    assert_eq!(cold["backing_fetches"], 2);
    assert_eq!(cold["pack_bytes_read"], data.len());
    assert_eq!(cold["resident"]["entries"], 2);
    assert_eq!(cold["resident"]["hybrid"], true);
    assert!(cache.join("blocks.sqlite").is_file());
    assert!(std::fs::read_dir(&cache).unwrap().any(|f| {
        f.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".segment-")
    }));
    assert!(cold["resident"]["disk_bytes"].as_u64().unwrap() >= data.len() as u64);
    assert_eq!(cold["maintenance_dropped"], 0);
    let warm: Value =
        serde_json::from_slice(&cached(&catalog, &["prefetch", "work", "/file"])).unwrap();
    assert_eq!(warm["revision"], cold["revision"]);
    assert_eq!(warm["local_hits"], 2);
    assert_eq!(warm["backing_fetches"], 0);
    assert_eq!(warm["pack_gets"], 0);
    assert_eq!(warm["pack_bytes_read"], 0);
    packed(&catalog, &["overwrite", "work", "/file", "0"], b"!");
    let changed: Value =
        serde_json::from_slice(&cached(&catalog, &["prefetch", "work", "/file"])).unwrap();
    assert_eq!(changed["backing_fetches"], 1);
    assert_eq!(changed["local_hits"], 1);
    assert!(cached(&catalog, &["cat", "saved", "/file"]) == data);
    assert!(
        cached(
            &catalog,
            &[
                "cat",
                "saved",
                "/file",
                "--cache-read-ahead-bytes",
                "1048576"
            ],
        ) == data
    );
    data[0] = b'!';
    assert!(cached(&catalog, &["cat", "work", "/file"]) == data);
    // Same physical store, different repository ID. The recovered catalog
    // cannot consume an entry admitted under the original catalog's scope.
    std::fs::write(&receipt, packed(&catalog, &["sync", "--remote"], b"")).unwrap();
    packed(
        &restored,
        &["recover-checkpoint", receipt.to_str().unwrap()],
        b"",
    );
    let fresh: Value =
        serde_json::from_slice(&cached(&restored, &["prefetch", "work", "/file"])).unwrap();
    assert_eq!(fresh["backing_fetches"], 2);
    assert_eq!(fresh["local_hits"], 0);
}

#[cfg(unix)]
#[tokio::test]
async fn cache_directory_is_private_exclusive_and_separate_from_mounts_and_storage() {
    use mount_rs_block_cache::blob::{LocalCache, LocalCacheConfig};
    use std::os::unix::fs::{PermissionsExt, symlink};
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    let packs = root.path().join("packs");
    let cache = root.path().join("cache");
    let packs_path = packs.to_str().unwrap();
    command(&repo, &["--packed-dir", packs_path, "init"]);
    let rejected = |directory: &std::path::Path, args: &[&str], code| {
        let mut flags = vec![
            "--packed-dir",
            packs_path,
            "--cache-dir",
            directory.to_str().unwrap(),
        ];
        flags.extend_from_slice(args);
        invoke(&repo, &flags, b"", code)
    };
    let cat = ["cat", "main", "/missing"];
    rejected(&repo.join("nested"), &cat, 2);
    rejected(&packs.join("nested"), &cat, 2);
    rejected(
        &cache,
        &["mount", "main", cache.to_str().unwrap(), "--read-only"],
        2,
    );
    assert!(!cache.exists());
    let alias = root.path().join("link");
    symlink(&cache, &alias).unwrap();
    rejected(&alias, &cat, 2);
    assert!(!cache.exists());
    std::fs::create_dir(&cache).unwrap();
    std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(0o755)).unwrap();
    rejected(&cache, &cat, 2);
    std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(0o700)).unwrap();
    let active = LocalCache::new(LocalCacheConfig {
        directory: cache.clone(),
        memory_bytes: 4096,
        disk_bytes: 16384,
        max_entries: 4,
        max_blob_bytes: 4096,
    })
    .unwrap();
    let failed = rejected(&cache, &cat, 1);
    assert!(String::from_utf8_lossy(&failed.stderr).contains("cannot open cache"));
    active.shutdown().await;
}
