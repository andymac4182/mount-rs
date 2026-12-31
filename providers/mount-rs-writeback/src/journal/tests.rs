use super::*;
use mount_rs_core::chunking::{Chunker, FixedSizeChunker};
use mount_rs_core::storage::{
    BlockExtent, DirectoryEntry, FileLayout, NAMESPACE_FORMAT_VERSION, NodeData, NodeMetadata,
};
use mount_rs_core::{S_IFDIR, S_IFREG, Stats};
use std::collections::BTreeMap;
use std::process::Command;

const DATA: &[u8] = b"saved bytes";

fn manifest() -> Namespace {
    let chunker = FixedSizeChunker::new(4096).unwrap().config();
    let directory = NodeMetadata {
        stats: Stats {
            dev: 0,
            ino: 1,
            mode: S_IFDIR | 0o755,
            nlink: 2,
            uid: 0,
            gid: 0,
            rdev: 0,
            size: 0,
            blksize: 4096,
            blocks: 0,
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        },
        data: NodeData::Directory {
            entries: vec![DirectoryEntry {
                name: "file".into(),
                inode: 2,
            }],
        },
    };
    let file = NodeMetadata {
        stats: Stats {
            ino: 2,
            mode: S_IFREG | 0o644,
            nlink: 1,
            size: DATA.len() as u64,
            blocks: 1,
            ..directory.stats.clone()
        },
        data: NodeData::File(FileLayout {
            chunker: chunker.clone(),
            extents: vec![BlockExtent {
                file_offset: 0,
                block: content_id(DATA),
                block_offset: 0,
                length: DATA.len() as u64,
            }],
        }),
    };
    Namespace {
        format_version: NAMESPACE_FORMAT_VERSION,
        root: 1,
        next_inode: 3,
        default_uid: 0,
        default_gid: 0,
        umask: 0o022,
        default_chunker: chunker,
        nodes: BTreeMap::from([(1, directory), (2, file)]).into(),
    }
}

fn backing() -> ConcurrentBackingId {
    ConcurrentBackingId::from_bytes([1; 16]).unwrap()
}

fn open(path: &Path) -> Result<Journal> {
    Journal::open(path, backing(), "branch-1")
}

#[test]
fn process_exit_retains_payload_and_namespace_until_independent_remote_barriers() {
    const CHILD: &str = "MOUNT_RS_WRITEBACK_JOURNAL_EXIT_CHILD";
    const EXIT: i32 = 72;
    if let Some(path) = std::env::var_os(CHILD) {
        let journal = open(Path::new(&path)).unwrap();
        journal.stage(&content_id(DATA), DATA).unwrap();
        journal.stage_namespace(u64::MAX, &manifest()).unwrap();
        // No SQLite close, checkpoint, Rust drops or graceful shutdown.
        std::process::exit(EXIT);
    }

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("journal");
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "journal::tests::process_exit_retains_payload_and_namespace_until_independent_remote_barriers"])
        .env(CHILD, &path)
        .output()
        .unwrap();
    assert_eq!(child.status.code(), Some(EXIT), "{child:?}");

    let journal = open(&path).unwrap();
    let blocks = journal.recover(4096).unwrap();
    assert_eq!(blocks, [(content_id(DATA), DATA.to_vec())]);
    let (revision, candidate) = journal.namespace().unwrap().unwrap();
    assert_eq!(revision, u64::MAX);
    let NodeData::File(file) = &candidate.nodes.get(&2).unwrap().data else {
        panic!("missing recovered file")
    };
    assert_eq!(file.extents[0].block, blocks[0].0);

    journal
        .uploaded_batch(std::slice::from_ref(&blocks[0].0))
        .unwrap();
    drop(journal);
    let journal = open(&path).unwrap();
    assert!(journal.recover(0).unwrap().is_empty());
    assert!(journal.namespace().unwrap().is_some());
    journal.clear_namespace(revision, &candidate).unwrap();
    drop(journal);
    assert!(open(&path).unwrap().namespace().unwrap().is_none());
}

#[test]
fn competing_writers_wrong_scope_and_missing_database_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    let journal = open(&path).unwrap();
    journal.stage(&content_id(DATA), DATA).unwrap();
    assert!(matches!(open(&path), Err(e) if e.code == ErrorCode::Ebusy));
    drop(journal);

    let wrong = ConcurrentBackingId::from_bytes([2; 16]).unwrap();
    assert!(
        matches!(Journal::open(&path, wrong, "branch-1"), Err(e) if e.code == ErrorCode::Exdev)
    );
    assert!(
        matches!(Journal::open(&path, backing(), "branch-2"), Err(e) if e.code == ErrorCode::Exdev)
    );
    assert_eq!(open(&path).unwrap().recover(4096).unwrap().len(), 1);

    fs::rename(path.join(LOCK), path.join("missing-lock")).unwrap();
    assert!(matches!(open(&path), Err(e) if e.code == ErrorCode::Eio));
    assert!(!path.join(LOCK).exists());
    fs::rename(path.join("missing-lock"), path.join(LOCK)).unwrap();

    fs::rename(path.join(DB), path.join("missing")).unwrap();
    assert!(matches!(open(&path), Err(e) if e.code == ErrorCode::Eio));
    assert!(!path.join(DB).exists());
}

#[test]
fn preflight_counts_unique_empty_and_nonempty_payloads_before_reading() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(&dir.path().join("journal")).unwrap();
    let empty = content_id(&[]);
    journal.stage(&empty, &[]).unwrap();
    journal.stage(&empty, &[]).unwrap();
    journal.stage(&content_id(DATA), DATA).unwrap();
    let budget = 1 + ENTRY_CHARGE * 2 + DATA.len();
    assert_eq!(
        journal.recover(budget - 1).unwrap_err().code,
        ErrorCode::Enospc
    );
    assert_eq!(journal.recover(budget).unwrap().len(), 2);
    assert_eq!(
        journal.stage(&empty, DATA).unwrap_err().code,
        ErrorCode::Eio
    );

    journal
        .db()
        .unwrap()
        .execute("UPDATE dirty SET payload = x'00' WHERE id = ?1", [&empty.0])
        .unwrap();
    assert_eq!(
        journal.recover(budget - 1).unwrap_err().code,
        ErrorCode::Enospc
    );
    assert_eq!(journal.recover(budget).unwrap_err().code, ErrorCode::Eio);
    assert_eq!(journal.stage(&empty, &[]).unwrap_err().code, ErrorCode::Eio);
}

#[test]
fn newer_candidate_survives_stale_ack_and_invalid_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(&dir.path().join("journal")).unwrap();
    let original = manifest();
    journal.stage_namespace(19, &original).unwrap();
    let mut next = original.clone();
    next.default_uid = 3;
    journal.stage_namespace(19, &next).unwrap();
    assert_eq!(
        journal.clear_namespace(19, &original).unwrap_err().code,
        ErrorCode::Eagain
    );
    assert_eq!(
        journal.clear_namespace(20, &next).unwrap_err().code,
        ErrorCode::Eagain
    );
    assert_eq!(
        journal.stage_namespace(20, &original).unwrap_err().code,
        ErrorCode::Eagain
    );
    let mut invalid = next.clone();
    invalid.root = 8;
    assert!(journal.stage_namespace(19, &invalid).is_err());
    assert_eq!(journal.namespace().unwrap().unwrap().1.default_uid, 3);
    journal
        .db()
        .unwrap()
        .execute("UPDATE pending SET revision = zeroblob(8)", [])
        .unwrap();
    assert_eq!(journal.namespace().unwrap_err().code, ErrorCode::Eio);
}

#[cfg(unix)]
#[test]
fn aliased_journal_paths_are_rejected() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("journal");
    drop(open(&path).unwrap());
    let symlink = directory.path().join("link");
    std::os::unix::fs::symlink(&path, &symlink).unwrap();
    assert!(open(&symlink).is_err());
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = path.join(format!("{DB}{suffix}"));
        std::os::unix::fs::symlink(path.join(LOCK), &sidecar).unwrap();
        assert!(open(&path).is_err());
        assert!(sidecar.is_symlink());
        fs::remove_file(sidecar).unwrap();
    }
    fs::hard_link(path.join(DB), directory.path().join("alias")).unwrap();
    assert!(open(&path).is_err());
}

#[test]
fn a_reservation_is_single_use_and_seal_fences_late_staging() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("queue");
    let guard = JournalGuard::open(&path, backing(), "repo:branch", None).unwrap();
    let id = guard.id().to_owned();
    assert!(
        guard
            .clone()
            .into_journal(&path, backing(), "wrong")
            .is_err()
    );
    let journal = guard
        .clone()
        .into_journal(&path, backing(), "repo:branch")
        .unwrap();
    assert!(
        guard
            .clone()
            .into_journal(&path, backing(), "repo:branch")
            .is_err()
    );
    journal.stage(&content_id(DATA), DATA).unwrap();
    journal.stage_namespace(9, &manifest()).unwrap();
    assert_eq!(guard.try_seal().unwrap_err().code, ErrorCode::Ebusy);
    assert_eq!(
        guard.pending_counts().unwrap(),
        (1, DATA.len() as u64, true)
    );
    // Model a descriptor that a child can retain between fork and exec.
    #[cfg(unix)]
    let duplicate_owner_fd = journal._owner.0.try_clone().unwrap();
    drop(journal);
    assert!(matches!(
        JournalGuard::open(&path, backing(), "repo:branch", Some(&id)),
        Err(error) if error.code == ErrorCode::Ebusy
    ));
    drop(guard);

    assert!(JournalGuard::open(&path, backing(), "repo:branch", None).is_err());
    assert!(JournalGuard::open(&path, backing(), "repo:branch", Some("wrong")).is_err());
    let guard = JournalGuard::open(&path, backing(), "repo:branch", Some(&id)).unwrap();
    #[cfg(unix)]
    drop(duplicate_owner_fd);
    let journal = guard
        .clone()
        .into_journal(&path, backing(), "repo:branch")
        .unwrap();
    journal.uploaded_batch(&[content_id(DATA)]).unwrap();
    assert_eq!(guard.try_seal().unwrap_err().code, ErrorCode::Ebusy);
    journal.clear_namespace(9, &manifest()).unwrap();
    guard.try_seal().unwrap();
    assert_eq!(
        journal.stage(&content_id(DATA), DATA).unwrap_err().code,
        ErrorCode::Estale
    );
    assert_eq!(
        journal.stage_namespace(10, &manifest()).unwrap_err().code,
        ErrorCode::Estale
    );
    drop(journal);
    drop(guard);

    fs::rename(&path, parent.path().join("displaced")).unwrap();
    assert!(JournalGuard::open(&path, backing(), "repo:branch", Some(&id)).is_err());
    assert!(!path.exists());
}

#[test]
fn interrupted_cleanup_keeps_entire_upload_batch() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(&dir.path().join("journal")).unwrap();
    let blocks = [content_id(DATA), content_id(b"other")];
    journal.stage(&blocks[0], DATA).unwrap();
    journal.stage(&blocks[1], b"other").unwrap();
    journal
        .db()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER fail_last BEFORE DELETE ON dirty
         WHEN (SELECT count(*) FROM dirty) = 1
         BEGIN SELECT RAISE(ABORT, 'failed writeback cleanup'); END;",
        )
        .unwrap();
    assert!(journal.uploaded_batch(&blocks).is_err());
    assert_eq!(journal.recover(4096).unwrap().len(), 2);
    journal
        .db()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_last")
        .unwrap();
    journal.uploaded_batch(&blocks).unwrap();
    assert!(journal.recover(0).unwrap().is_empty());
}
