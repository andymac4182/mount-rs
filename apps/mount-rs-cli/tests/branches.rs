//! Every command runs in its own process. This exercises durable reopening,
//! branch-specific leases, pin retention and cleanup after an operation fails.
//! No test below requests a real mount or requires native mount privileges.
use mount_rs_cli::{Command, parse_args};
#[cfg(unix)]
use serde_json::{Value, json};
use std::io::Write;
use std::path::Path;
use std::process::{Command as Process, Output, Stdio};

#[path = "branches/cache.rs"]
mod cache;
#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
#[path = "branches/load.rs"]
mod load;

fn branch_command(repo: &Path, args: &[&str]) -> Process {
    let mut command = Process::new(env!("CARGO_BIN_EXE_mount-rs"));
    // Parallel tests should not start a full machine's worth of workers per child.
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .args(["branch", "--repo"])
        .arg(repo)
        .args(args);
    command
}

fn invoke(repo: &Path, args: &[&str], input: &[u8], code: i32) -> Output {
    let mut child = branch_command(repo, args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(code),
        "branch {args:?} stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

#[cfg(unix)]
fn command(repo: &Path, args: &[&str]) -> Value {
    serde_json::from_slice(&invoke(repo, args, b"", 0).stdout).unwrap()
}

#[cfg(unix)]
fn put(repo: &Path, branch: &str, path: &str, bytes: &[u8]) {
    let out = invoke(repo, &["put", branch, path], bytes, 0);
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["branch"], branch);
}

#[cfg(unix)]
fn cat(repo: &Path, name: &str, path: &str) -> Vec<u8> {
    invoke(repo, &["cat", name, path], b"", 0).stdout
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
#[test]
fn file_history_diff_and_restore_survive_process_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    command(repo, &["init"]);
    put(repo, "main", "/file", b"original");
    let original = command(repo, &["snapshot", "main", "before"]);
    put(repo, "main", "/unused", b"keep");
    command(repo, &["rm", "main", "/file"]);

    let diff = command(repo, &["diff", "before", "main", "--path", "/file"]);
    assert_eq!(diff["changed"], true);
    assert_eq!(diff["before"]["stats"]["size"], 8);
    assert!(diff["after"].is_null());
    let history = command(
        repo,
        &["history", "main", "--path", "/file", "--limit", "2"],
    );
    let history = history.as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert!(history[0]["after"].is_null());
    assert_eq!(history[1]["revision"]["id"], original["revision"]);

    let stale = original["revision"].as_u64().unwrap().to_string();
    invoke(
        repo,
        &[
            "restore",
            "main",
            "before",
            "--path",
            "/file",
            "--expected-revision",
            &stale,
        ],
        b"",
        1,
    );
    let restored = command(repo, &["restore", "main", "before", "--path", "/file"]);
    assert_eq!(restored["origin"], original["revision"]);
    assert_eq!(cat(repo, "main", "/file"), b"original");
    assert_eq!(cat(repo, "main", "/unused"), b"keep");
    assert_eq!(
        command(repo, &["restore", "main", "before", "--path", "/file"]),
        restored,
    );
}

#[cfg(not(unix))]
#[test]
fn unsupported_private_backing_does_not_leave_a_partial_repository() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("private");
    let out = invoke(&repo, &["init"], b"", 1);
    assert!(String::from_utf8_lossy(&out.stderr).contains("macOS or GNU Linux"));
    assert!(!repo.exists());
}

#[test]
fn incorrect_branch_arguments_and_help_never_open_the_repository() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("missing");
    let help = invoke(&repo, &["--help"], b"", 0);
    assert!(
        String::from_utf8(help.stdout)
            .unwrap()
            .contains("fork SOURCE NAME")
    );
    for args in [
        &["init", "--squash"][..],
        &["init", "--repo", "elsewhere"],
        &["sync", "--remote"],
        &["recover-checkpoint", "receipt.json"],
        &["--packed-dir", "p", "recover-checkpoint"],
        &[
            "--packed-dir",
            "p",
            "sync",
            "--remote",
            "--writeback",
            "memory",
        ],
        &["fork", "main", "../new"],
        &["history", "main", "--limit", "0"],
        &["mount", "main", "view", "--transport", "bogus"],
        &["mount", "@123", "view"],
        &["mv", "main", "/old", "/dir/../new"],
        &["overwrite", "main", "/file", "-1"],
        &["overwrite", "@1", "/file", "0"],
        &[
            "overwrite",
            "main",
            "/file",
            "1",
            "--expected-revision",
            "0",
        ],
        &[
            "overwrite",
            "main",
            "/file",
            "1",
            "--expected-revision",
            "2",
            "--expected-revision",
            "2",
        ],
        &[
            "overwrite",
            "main",
            "/file",
            "1",
            "--packed-dir",
            "packs",
            "--writeback",
            "memory",
        ],
        &["land", "main", "worker", "--ours", "--theirs"],
        &["land", "main", "worker", "--reviewed", "1"],
        &["land", "main", "worker", "--reviewed", "1", "2", "--report"],
        &[
            "merge",
            "main",
            "worker",
            "--dry-run",
            "--reviewed",
            "1",
            "2",
        ],
        &["preview", "main", "worker", "--reviewed", "1", "2"],
        &[
            "merge",
            "main",
            "worker",
            "--take-ours",
            "/x",
            "--take-theirs",
            "/x",
        ],
        &["merge", "main", "worker", "--ff-only", "--merge-text"],
        &["preview", "main", "worker", "--squash", "--ff-only"],
    ] {
        invoke(&repo, args, b"", 2);
        assert!(!repo.exists());
    }
    assert!(matches!(
        parse_args([
            "mount-rs",
            "branch",
            "mount",
            "@12",
            "view",
            "--read-only",
            "--repo=project",
            "--transport",
            "nfs"
        ])
        .unwrap(),
        Command::Branch(_)
    ));
}

#[cfg(unix)]
#[test]
fn overwrite_crosses_a_chunk_boundary_and_checks_the_selected_revision() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    command(repo, &["init"]);
    let boundary = 1024 * 1024;
    let mut bytes = vec![b'x'; boundary + 4];
    put(repo, "main", "/file", &bytes);
    let snapshot = command(repo, &["snapshot", "main", "original"]);
    let worker = command(repo, &["fork", "original", "worker"]);
    let branch = format!("worker#{}", worker["id"]);
    let before = worker["revision"].to_string();
    let offset = (boundary - 1).to_string();
    let args = [
        "overwrite",
        &branch,
        "/file",
        &offset,
        "--expected-revision",
        &before,
    ];
    let result: Value = serde_json::from_slice(&invoke(repo, &args, b"A\0B", 0).stdout).unwrap();
    assert_eq!(result["revision"]["parents"], json!([snapshot["revision"]]));
    assert_eq!(result["pages"]["changed_inodes"], 1);
    assert!(result["pages"]["inserted"].as_u64().unwrap() > 0);
    assert!(cat(repo, "original", "/file") == bytes);
    assert!(cat(repo, "main", "/file") == bytes);
    bytes[boundary - 1..boundary + 2].copy_from_slice(b"A\0B");
    assert!(cat(repo, &branch, "/file") == bytes);

    invoke(repo, &args, b"stale", 1);
    invoke(
        repo,
        &["overwrite", "original", "/file", "0"],
        b"snapshot",
        1,
    );
    invoke(repo, &["overwrite", &branch, "/absent", "0"], b"missing", 1);
    let empty = command(repo, &["overwrite", &branch, "/file", "0"]);
    assert_eq!(empty["revision"], result["revision"]);
    assert_eq!(
        command(repo, &["status", &branch])["revision"],
        result["revision"]
    );
    assert!(cat(repo, &branch, "/file") == bytes);
}

#[cfg(unix)]
#[test]
fn overwrite_allows_sparse_extension_and_rejects_excess_input_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    command(repo, &["init", "--fastcdc"]);
    put(repo, "main", "/note", b"abc");
    let args = ["overwrite", "main", "/note", "5"];
    invoke(repo, &args, b"xyz", 0);
    let before = command(repo, &["status"]);
    assert_eq!(cat(repo, "main", "/note"), b"abc\0\0xyz");

    // A sparse stdin exercises the 64 MiB bound without allocating a second
    // copy in the test process or relying on platform-specific pipes.
    let stdin = tempfile::tempfile().unwrap();
    stdin.set_len(64 * 1024 * 1024 + 1).unwrap();
    let out = branch_command(repo, &args).stdin(stdin).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("64 MiB"));
    assert_eq!(command(repo, &["status"]), before);
    assert_eq!(cat(repo, "main", "/note"), b"abc\0\0xyz");
}

#[cfg(unix)]
#[test]
fn snapshot_fork_land_restore_and_gc_survive_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("project");
    let repo = repo.as_path();
    command(repo, &["init", "--fastcdc"]);
    command(repo, &["mkdir", "main", "/build"]);
    let contents = [b"old\0".as_slice(), &[0xff, b'\n']].concat();
    put(repo, "main", "/build/file", &contents);
    let start = command(repo, &["snapshot", "main", "baseline"]);
    assert_eq!(start["snapshot"], true);
    let fork = command(repo, &["fork", "baseline", "worker"]);
    assert_eq!(fork["revision"], start["revision"]);
    assert_eq!(command(repo, &["list"]).as_array().unwrap().len(), 3);

    // A failed mutation must release the writer before the next invocation.
    invoke(repo, &["rm", "worker", "/missing"], b"", 1);
    put(repo, "worker", "/build/file", b"changed");
    assert_eq!(cat(repo, "main", "/build/file"), contents);
    assert_eq!(cat(repo, "worker", "/build/file"), b"changed");
    assert_eq!(
        command(repo, &["diff", "main", "worker"])[0]["path"],
        "/build/file"
    );
    let before = command(repo, &["status"]);
    assert_eq!(
        command(repo, &["land", "main", "worker", "--dry-run"]),
        json!([])
    );
    assert_eq!(command(repo, &["status"]), before);
    command(repo, &["land", "main", "worker"]);
    assert_eq!(cat(repo, "main", "/build/file"), b"changed");
    command(repo, &["delete", "worker"]);
    command(repo, &["sync"]);
    command(repo, &["gc"]);
    assert_eq!(cat(repo, "baseline", "/build/file"), contents);
    let historical = format!("@{}", start["revision"]);
    assert_eq!(cat(repo, &historical, "/build/file"), contents);
    command(repo, &["restore", "main", "baseline"]);
    assert_eq!(cat(repo, "main", "/build/file"), contents);
    assert_eq!(
        command(repo, &["history", "main", "--limit", "1"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
    command(repo, &["mv", "main", "/build/file", "/build/other"]);
    assert_eq!(command(repo, &["ls", "main", "/build"])[0]["name"], "other");
    command(repo, &["rm", "main", "/build/other"]);
    command(repo, &["rmdir", "main", "/build"]);
    assert_eq!(command(repo, &["ls", "main"]), json!([]));
}

#[cfg(unix)]
#[test]
fn reviewed_integrations_reject_moved_heads_and_keep_preview_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    command(repo, &["init"]);
    let main = command(repo, &["status"]);
    let target = format!("main#{}", main["head"]["id"]);
    let worker = command(repo, &["fork", "main", "worker"]);
    let source = format!("worker#{}", worker["id"]);
    put(repo, &source, "/note", b"first");
    let report = command(repo, &["merge", &target, &source, "--dry-run", "--report"]);
    assert_eq!(report["conflicts"], json!([]));
    assert_eq!(report["target_revision"], main["head"]["revision"]);
    assert_eq!(report["base_revision"], worker["revision"]);
    assert_eq!(command(repo, &["status"]), main);
    let target_revision = report["target_revision"].to_string();
    let source_revision = report["source_revision"].to_string();
    put(repo, &source, "/note", b"second");
    invoke(
        repo,
        &[
            "merge",
            &target,
            &source,
            "--reviewed",
            &target_revision,
            &source_revision,
        ],
        b"",
        1,
    );
    assert_eq!(command(repo, &["status"]), main);

    let report = command(repo, &["land", &target, &source, "--report"]);
    let source_revision = report["source_revision"].to_string();
    put(repo, &target, "/other", b"new target");
    invoke(
        repo,
        &[
            "land",
            &target,
            &source,
            "--reviewed",
            &target_revision,
            &source_revision,
        ],
        b"",
        1,
    );
    let updated = command(repo, &["land", &target, &source, "--report"]);
    let target_revision = updated["target_revision"].to_string();
    command(
        repo,
        &[
            "land",
            &target,
            &source,
            "--reviewed",
            &target_revision,
            &source_revision,
        ],
    );
    assert_eq!(cat(repo, &target, "/note"), b"second");
    assert_eq!(cat(repo, &target, "/other"), b"new target");
}

#[cfg(unix)]
#[test]
fn conflicts_are_machine_readable_and_never_move_the_target_before_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("project");
    let repo = path.as_path();
    command(repo, &["init"]);
    put(repo, "main", "/note", b"initial");
    command(repo, &["fork", "main", "change"]);
    put(repo, "main", "/note", b"ours");
    put(repo, "change", "/note", b"theirs");
    let before = command(repo, &["status"]);
    let preview = command(repo, &["preview", "main", "change"]);
    assert_eq!(preview[0]["path"], "/note");
    let out = invoke(repo, &["merge", "main", "change"], b"", 1);
    let failed: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(failed["conflicts"], preview);
    assert_eq!(command(repo, &["status"]), before);
    let result = command(repo, &["merge", "main", "change", "--take-theirs", "/note"]);
    assert_eq!(result["revision"]["parents"].as_array().unwrap().len(), 2);
    assert_eq!(cat(repo, "main", "/note"), b"theirs");
}

#[cfg(unix)]
#[test]
fn branch_mount_rejects_an_overlapping_directory_without_creating_it() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("project");
    command(&repo, &["init"]);
    let nested = repo.join("view");
    invoke(&repo, &["mount", "main", nested.to_str().unwrap()], b"", 2);
    assert!(!nested.exists());
    invoke(
        &repo,
        &["mount", "main", dir.path().to_str().unwrap()],
        b"",
        2,
    );
}

#[cfg(unix)]
#[test]
fn guarded_incarnation_cannot_write_a_recreated_branch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repository");
    let repo = path.as_path();
    command(repo, &["init"]);
    let first = command(repo, &["fork", "main", "work"]);
    let selector = format!("work#{}", first["id"]);
    command(repo, &["delete", &selector]);
    let second = command(repo, &["fork", "main", "work"]);
    assert_ne!(first["id"], second["id"]);
    invoke(repo, &["put", &selector, "/wrong"], b"stale", 1);
    assert_eq!(command(repo, &["ls", "work"]), json!([]));
}

#[cfg(unix)]
#[test]
fn packed_checkpoint_recovers_the_published_heads_to_a_fresh_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let target = dir.path().join("restored");
    let receipt = dir.path().join("receipt.json");
    let packs = dir.path().join("packs");
    let packed = |repo: &Path, args: &[&str], input: &[u8], code| {
        let mut options = vec!["--packed-dir", packs.to_str().unwrap()];
        options.extend_from_slice(args);
        invoke(repo, &options, input, code).stdout
    };
    let recover = ["recover-checkpoint", receipt.to_str().unwrap()];
    packed(&source, &["init"], b"", 0);
    packed(&source, &["put", "main", "/note"], b"saved", 0);
    packed(&source, &["snapshot", "main", "baseline"], b"", 0);
    packed(&source, &["fork", "main", "worker"], b"", 0);
    packed(&source, &["put", "worker", "/note"], b"work", 0);
    let receipt_bytes = packed(&source, &["sync", "--remote"], b"", 0);
    let saved: Value = serde_json::from_slice(&receipt_bytes).unwrap();
    assert!(saved["repository_id"].is_string());
    assert!(saved["bytes"].as_u64().unwrap() > 0);
    std::fs::write(&receipt, &receipt_bytes).unwrap();
    packed(&source, &["put", "main", "/note"], b"later", 0);
    packed(&source, &["delete", "worker"], b"", 0);
    packed(&source, &["gc"], b"", 0);
    packed(&source, &["compact"], b"", 0);
    // Existing catalogs must never be replaced, even by the same receipt.
    packed(&source, &recover, b"", 1);
    let out: Value = serde_json::from_slice(&packed(&target, &recover, b"", 0)).unwrap();
    assert!(out["repository_id"].is_string());
    assert_ne!(out["repository_id"], saved["repository_id"]);
    assert_eq!(out["heads"].as_array().unwrap().len(), 3);
    assert_eq!(
        packed(&target, &["cat", "worker", "/note"], b"", 0),
        b"work"
    );
    assert_eq!(packed(&target, &["cat", "main", "/note"], b"", 0), b"saved");
    packed(&target, &["put", "main", "/note"], b"restored", 0);
    assert_eq!(
        packed(&target, &["cat", "baseline", "/note"], b"", 0),
        b"saved"
    );
    assert_eq!(packed(&source, &["cat", "main", "/note"], b"", 0), b"later");
}

#[test]
fn invalid_checkpoint_input_never_creates_a_destination() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target");
    let receipt = dir.path().join("bad.json");
    let packs = dir.path().join("packs");
    let args = [
        "--packed-dir",
        packs.to_str().unwrap(),
        "recover-checkpoint",
        receipt.to_str().unwrap(),
    ];
    std::fs::write(&receipt, b"{}").unwrap();
    invoke(&target, &args, b"", 2);
    let file = std::fs::File::create(&receipt).unwrap();
    file.set_len(1024 * 1024 + 1).unwrap();
    drop(file);
    let out = invoke(&target, &args, b"", 2);
    assert!(String::from_utf8_lossy(&out.stderr).contains("1 MiB"));
    assert!(!target.exists());
    assert!(!packs.exists());
}

#[cfg(unix)]
#[test]
fn packed_checkouts_flush_memory_journal_and_remote_modes_across_processes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repository");
    let repo = path.as_path();
    let packs = dir.path().join("packs");
    let journal = dir.path().join("journal");
    let packed = |args: &[&str], input: &[u8], code: i32| {
        let mut options = vec![
            "--packed-dir",
            packs.to_str().unwrap(),
            "--pack-size",
            "65536",
        ];
        options.extend_from_slice(args);
        invoke(repo, &options, input, code).stdout
    };
    let json_out =
        |args: &[&str]| -> Value { serde_json::from_slice(&packed(args, b"", 0)).unwrap() };
    json_out(&["init"]);
    json_out(&["fork", "main", "work"]);
    for mode in ["memory", "journal", "remote"] {
        let mut args = vec![
            "--writeback",
            mode,
            "--dirty-bytes",
            "1048576",
            "--upload-concurrency",
            "2",
            "--bytes-per-second",
            "1048576",
            "put",
            "work",
            "/note",
        ];
        if mode == "journal" {
            args.extend(["--journal", journal.to_str().unwrap()]);
        }
        let out: Value = serde_json::from_slice(&packed(&args, mode.as_bytes(), 0)).unwrap();
        assert_eq!(out["writeback"]["pending_bytes"], 0);
        assert_eq!(out["writeback"]["pending_blocks"], 0);
        assert_eq!(packed(&["cat", "work", "/note"], b"", 0), mode.as_bytes());
        assert_eq!(json_out(&["status", "work"])["writeback"], Value::Null);
    }
    let drained = json_out(&[
        "sync",
        "work",
        "--writeback",
        "journal",
        "--journal",
        journal.to_str().unwrap(),
    ]);
    assert_eq!(drained["synced"], "work");
    json_out(&["merge", "main", "work", "--ff-only"]);
    json_out(&["compact"]);
    assert_eq!(packed(&["cat", "main", "/note"], b"", 0), b"remote");
    // This operation must stop during path validation, before any native mount.
    packed(&["mount", "work", packs.to_str().unwrap()], b"", 2);
    // An external catalog must never silently reopen with local SQLite bytes.
    invoke(repo, &["status"], b"", 1);
}

#[cfg(unix)]
#[test]
fn streamed_replacement_spans_multiple_windows_and_handles_empty_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("project");
    let repo = path.as_path();
    command(repo, &["init", "--fastcdc"]);
    let mut bytes = vec![0; 4 * 1024 * 1024 + 3];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }
    put(repo, "main", "/large", &bytes);
    command(repo, &["snapshot", "main", "original"]);
    put(repo, "main", "/large", b"");
    assert!(cat(repo, "main", "/large").is_empty());
    assert!(cat(repo, "original", "/large") == bytes);
}

#[cfg(unix)]
#[test]
fn text_replay_and_json_squash_preserve_both_sides() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("project");
    let repo = path.as_path();
    command(repo, &["init"]);
    put(repo, "main", "/note", b"one\ntwo\nthree\n");
    command(repo, &["fork", "main", "writer"]);
    put(repo, "main", "/note", b"ours\ntwo\nthree\n");
    put(repo, "writer", "/note", b"one\ntwo\nintermediate\n");
    put(repo, "writer", "/note", b"one\ntwo\ntheirs\n");
    let before = command(repo, &["status"]);
    let plan = command(
        repo,
        &["land", "main", "writer", "--merge-text", "--dry-run"],
    );
    assert_eq!(plan, json!([]));
    assert_eq!(command(repo, &["status"]), before);
    command(repo, &["land", "main", "writer", "--merge-text"]);
    assert_eq!(cat(repo, "main", "/note"), b"ours\ntwo\ntheirs\n");
    assert_eq!(cat(repo, "writer", "/note"), b"one\ntwo\ntheirs\n");

    put(repo, "main", "/settings", br#"{"a":0,"b":0}"#);
    command(repo, &["fork", "main", "settings"]);
    put(repo, "main", "/settings", br#"{"a":1,"b":0}"#);
    put(repo, "settings", "/settings", br#"{"a":0,"b":2}"#);
    let result = command(
        repo,
        &["merge", "main", "settings", "--merge-json", "--squash"],
    );
    assert_eq!(result["revision"]["parents"].as_array().unwrap().len(), 1);
    let merged: Value = serde_json::from_slice(&cat(repo, "main", "/settings")).unwrap();
    assert_eq!(merged, json!({"a":1,"b":2}));
}

#[cfg(unix)]
#[test]
fn separate_processes_land_on_one_target_and_retain_every_file_after_gc() {
    use std::collections::BTreeSet;
    use std::sync::Barrier;
    use std::thread;

    const WORKERS: usize = 4;
    for packed in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let packs = tmp.path().join("packs");
        let args = |operation: &[&str], bytes: &[u8]| {
            let mut args = Vec::new();
            if packed {
                args.extend(["--packed-dir", packs.to_str().unwrap()]);
            }
            args.extend_from_slice(operation);
            invoke(&repo, &args, bytes, 0).stdout
        };
        let control = |operation: &[&str]| -> Value {
            serde_json::from_slice(&args(operation, b"")).unwrap()
        };
        control(&["init"]);
        args(&["put", "main", "/seed"], b"original");
        control(&["snapshot", "main", "base"]);
        // Race processes, not just tasks sharing one queue and one connection.
        let ready = Barrier::new(WORKERS);
        let run = |job: &(dyn Fn(usize) -> u64 + Sync)| {
            thread::scope(|scope| {
                let workers = (0..WORKERS)
                    .map(|i| {
                        let ready = &ready;
                        scope.spawn(move || {
                            ready.wait();
                            job(i)
                        })
                    })
                    .collect::<Vec<_>>();
                workers
                    .into_iter()
                    .map(|w| w.join().unwrap())
                    .collect::<Vec<_>>()
            })
        };
        let sources = run(&|i| {
            let name = format!("agent-{i}");
            control(&["fork", "base", &name]);
            args(&["put", &name, &format!("/{name}")], name.as_bytes());
            control(&["status", &name])["head"]["revision"]
                .as_u64()
                .unwrap()
        });
        let commits = run(&|i| {
            let result = control(&["merge", "main", &format!("agent-{i}")]);
            assert_eq!(result["conflicts"], json!([]));
            assert_eq!(result["revision"]["parents"][1], sources[i]);
            result["revision"]["id"].as_u64().unwrap()
        });
        assert_eq!(commits.into_iter().collect::<BTreeSet<_>>().len(), WORKERS);
        for i in 0..WORKERS {
            control(&["delete", &format!("agent-{i}")]);
        }
        assert_eq!(control(&["gc"])["live_blocks"], WORKERS + 1);
        assert_eq!(args(&["cat", "base", "/seed"], b""), b"original");
        for i in 0..WORKERS {
            let name = format!("agent-{i}");
            assert_eq!(
                args(&["cat", "main", &format!("/{name}")], b""),
                name.as_bytes()
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn reviewed_extent_merge_survives_checkpoint_and_compaction_for_both_layouts() {
    let mut state = 4321_u64;
    let data: Vec<u8> = (0..(3 * 1024 * 1024 + 97))
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    for init in [&["init"][..], &["init", "--fastcdc"]] {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        let packs = dir.path().join("packs");
        let journal = dir.path().join("journal");
        let receipt = dir.path().join("receipt.json");
        let packed = |catalog: &Path, args: &[&str], bytes: &[u8]| {
            let mut flags = vec!["--packed-dir", packs.to_str().unwrap()];
            flags.extend_from_slice(args);
            invoke(catalog, &flags, bytes, 0).stdout
        };
        let run = |args: &[&str], bytes: &[u8]| -> Value {
            serde_json::from_slice(&packed(&repo, args, bytes)).unwrap()
        };
        run(init, b"");
        let saved = run(
            &[
                "put",
                "main",
                "/file",
                "--writeback",
                "journal",
                "--journal",
                journal.to_str().unwrap(),
            ],
            &data,
        );
        assert_eq!(saved["writeback"]["pending_bytes"], 0);
        run(&["snapshot", "main", "before"], b"");
        run(&["fork", "before", "work"], b"");
        let mut expected = data.clone();
        for (name, offset, part) in [("main", 512, b"server"), ("work", 2_289_041, b"worker")] {
            run(&["overwrite", name, "/file", &offset.to_string()], part);
            expected[offset..offset + part.len()].copy_from_slice(part);
        }
        let mut merge = vec!["merge", "main", "work", "--report"];
        let report = run(&merge, b"");
        assert!(!report["conflicts"].as_array().unwrap().is_empty());
        merge.push("--merge-extents");
        let review = run(&merge, b"");
        assert_eq!(review["conflicts"], json!([]));
        let target = review["target_revision"].to_string();
        let source = review["source_revision"].to_string();
        let applied = run(
            &[
                "merge",
                "main",
                "work",
                "--merge-extents",
                "--reviewed",
                &target,
                &source,
            ],
            b"",
        );
        assert_eq!(
            applied["revision"]["parents"],
            json!([review["target_revision"], review["source_revision"]])
        );
        run(&["delete", "work"], b"");
        run(&["gc"], b"");
        std::fs::write(&receipt, packed(&repo, &["sync", "--remote"], b"")).unwrap();
        run(&["compact"], b"");
        let restored = dir.path().join("restored");
        packed(
            &restored,
            &["recover-checkpoint", receipt.to_str().unwrap()],
            b"",
        );
        assert!(packed(&restored, &["cat", "main", "/file"], b"") == expected);
        assert!(packed(&restored, &["cat", "before", "/file"], b"") == data);
    }
}
