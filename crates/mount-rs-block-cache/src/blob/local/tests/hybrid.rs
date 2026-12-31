use super::*;
use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};

const SMALL: usize = 16 * 1024;
const LARGE: usize = SMALL + 1;
const POLICY: IntegrityPolicy = IntegrityPolicy::Opaque;

fn config(path: &Path) -> LocalCacheConfig {
    LocalCacheConfig {
        directory: path.to_owned(),
        memory_bytes: 0,
        disk_bytes: 4 * (LARGE + RECORD_HEADER),
        max_entries: 4,
        max_blob_bytes: 2 * LARGE,
    }
}

fn segments(path: &Path) -> Vec<PathBuf> {
    fs::read_dir(path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with(".segment-")
        })
        .collect()
}

#[test]
fn default_uses_one_directory_for_scope_isolated_rows_and_segments() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.memory_bytes = SMALL;
    let cache = LocalCache::new(cfg.clone()).unwrap();
    assert_eq!(cache.layout(), Some(DiskCacheLayout::Hybrid));
    let (a, b) = (scope("one"), scope("two"));
    let id = BlockId("shared".into());
    cache.insert(&a, &id, &[1; SMALL], POLICY).unwrap();
    assert!(segments(dir.path()).is_empty());
    cache.insert(&b, &id, &[2; LARGE], POLICY).unwrap();
    let database = dir.path().join("blocks.sqlite");
    assert!(database.is_file());
    assert_eq!(segments(dir.path()).len(), 1);
    for file in segments(dir.path()).into_iter().chain([database.clone()]) {
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    assert_eq!(cache.usage(), (SMALL, SMALL + LARGE + 2 * RECORD_HEADER, 2));
    assert!(LocalCache::new(cfg.clone()).is_err());
    assert_eq!(cache.get_memory(&a, &id, POLICY).unwrap(), [1; SMALL]);
    assert_eq!(cache.get_memory(&b, &id, POLICY), None);
    audit(&cache, dir.path());
    drop(cache);

    assert!(open_files(cfg.clone()).is_err());
    {
        let db = rusqlite::Connection::open(&database).unwrap();
        let lengths: Vec<usize> = db
            .prepare("SELECT length(v) FROM blocks ORDER BY length(v)")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(|row| row.unwrap())
            .collect();
        assert_eq!(lengths, [32, SMALL + RECORD_HEADER]);
    }
    let cache = LocalCache::new(cfg.clone()).unwrap();
    assert_eq!(cache.usage().0, 0);
    assert_eq!(cache.get(&a, &id, POLICY).unwrap(), [1; SMALL]);
    assert_eq!(cache.get(&b, &id, POLICY).unwrap(), [2; LARGE]);
    assert_eq!(cache.usage().0, SMALL);
    cache.invalidate(&a, &id).unwrap();
    drop(cache);
    let cache = LocalCache::new(cfg.clone()).unwrap();
    assert!(cache.get(&a, &id, POLICY).is_none());
    assert_eq!(cache.get(&b, &id, POLICY).unwrap(), [2; LARGE]);
    cache.trim().unwrap();
    assert!(segments(dir.path()).is_empty());
    assert_eq!(cache.usage(), (0, 0, 0));
    drop(cache);
    assert_eq!(LocalCache::new(cfg).unwrap().usage(), (0, 0, 0));
}

#[test]
fn existing_files_survive_auto_and_conflicting_layouts_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let (s, id) = (scope("old"), BlockId("one".into()));
    let old = open_files(cfg.clone()).unwrap();
    old.insert(&s, &id, b"old", POLICY).unwrap();
    let old_file = old.path_for(&s, &id);
    drop(old);
    assert!(LocalCache::open_with_layout(cfg.clone(), DiskCacheLayout::Hybrid).is_err());
    let cache = LocalCache::new(cfg).unwrap();
    assert_eq!(cache.layout(), Some(DiskCacheLayout::Files));
    assert!(!dir.path().join("blocks.sqlite").exists());
    assert_eq!(cache.get(&s, &id, POLICY).unwrap(), b"old");
    cache.invalidate(&s, &id).unwrap();
    assert!(!old_file.exists());

    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let cache = LocalCache::new(cfg.clone()).unwrap();
    cache.insert(&s, &id, b"new", POLICY).unwrap();
    let path = cache.path_for(&s, &id);
    drop(cache);
    fs::write(&path, b"foreign").unwrap();
    assert!(LocalCache::new(cfg.clone()).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"foreign");
    fs::remove_file(path).unwrap();
    assert_eq!(
        LocalCache::new(cfg).unwrap().get(&s, &id, POLICY).unwrap(),
        b"new"
    );
}

#[test]
fn missing_catalog_does_not_adopt_sidecars_or_reclaim_segments() {
    for name in [
        "blocks.sqlite-wal",
        "blocks.sqlite-shm",
        "blocks.sqlite-journal",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        // A RAM-only open creates the private marker without a catalog.
        drop(
            LocalCache::new(LocalCacheConfig {
                disk_bytes: 0,
                ..cfg.clone()
            })
            .unwrap(),
        );
        let path = dir.path().join(name);
        fs::write(&path, b"orphan").unwrap();
        assert!(LocalCache::new(cfg).is_err());
        assert_eq!(fs::read(path).unwrap(), b"orphan");
        assert!(!dir.path().join(Records::CATALOG).exists());
    }
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let (s, id) = (scope("missing"), BlockId("key".into()));
    let cache = LocalCache::new(cfg.clone()).unwrap();
    cache.insert(&s, &id, &[1; LARGE], POLICY).unwrap();
    drop(cache);
    let path = segments(dir.path()).pop().unwrap();
    let original = fs::read(&path).unwrap();
    fs::remove_file(dir.path().join(Records::CATALOG)).unwrap();
    assert!(LocalCache::new(cfg).is_err());
    assert_eq!(fs::read(path).unwrap(), original);
    assert!(!dir.path().join(Records::CATALOG).exists());
}

#[test]
fn recovery_keeps_only_the_latest_generation_after_interrupted_replacement() {
    for (old, new) in [(SMALL, LARGE), (LARGE, SMALL)] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let (s, id) = (scope("restart"), BlockId("key".into()));
        let cache = LocalCache::new(cfg.clone()).unwrap();
        cache.insert(&s, &id, &vec![1; old], POLICY).unwrap();
        let key = LocalCache::key(&s, &id);
        let generation = cache.disk_read(key).unwrap().generation + 1;
        let name = file_name(&key, generation);
        let bytes = vec![2; new];
        // Crash boundary after publishing the new record, before the
        // previous generation is unlinked.
        cache
            .records
            .as_ref()
            .unwrap()
            .write(&name, &bytes, &Sha256::digest(&bytes).into())
            .unwrap();
        drop(cache);
        let cache = LocalCache::new(cfg.clone()).unwrap();
        assert_eq!(cache.get(&s, &id, POLICY).unwrap(), bytes);
        assert_eq!(cache.usage(), (0, new + RECORD_HEADER, 1));
        audit(&cache, dir.path());
        cache.invalidate(&s, &id).unwrap();
        drop(cache);
        assert!(LocalCache::new(cfg).unwrap().get(&s, &id, POLICY).is_none());
    }
}

#[test]
fn ram_only_has_no_database_and_disk_budget_includes_the_header() {
    for limit in [0, RECORD_HEADER + 2, RECORD_HEADER + 3] {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.memory_bytes = 3;
        cfg.disk_bytes = limit;
        let cache = LocalCache::new(cfg).unwrap();
        let (s, id) = (scope("ram"), BlockId("id".into()));
        cache.insert(&s, &id, b"ram", POLICY).unwrap();
        assert_eq!(cache.get(&s, &id, POLICY).unwrap(), b"ram");
        assert_eq!(
            cache.usage(),
            (3, if limit >= RECORD_HEADER + 3 { limit } else { 0 }, 1)
        );
        assert_eq!(dir.path().join("blocks.sqlite").exists(), limit != 0);
        assert_eq!(cache.layout().is_some(), limit != 0);
        audit(&cache, dir.path());
    }
}

#[test]
fn invalidation_fences_a_queued_fill_even_after_restart() {
    for layout in [DiskCacheLayout::Files, DiskCacheLayout::Hybrid] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let cache = LocalCache::open_with_layout(cfg.clone(), layout).unwrap();
        let (s, id) = (scope("fence"), BlockId("lost".into()));
        for operation in 0..3 {
            let queued = cache.fill_epoch();
            match operation {
                0 => cache.invalidate(&s, &id),
                1 => cache.invalidate_scope(&s),
                _ => cache.trim(),
            }
            .unwrap();
            cache
                .insert_if_current(&s, &id, Arc::from(&b"old"[..]), POLICY, Some(queued))
                .unwrap();
            assert_eq!(cache.usage(), (0, 0, 0));
        }
        drop(cache);
        let cache = LocalCache::new(cfg).unwrap();
        assert!(cache.get(&s, &id, POLICY).is_none());
        cache
            .insert_if_current(
                &s,
                &id,
                Arc::from(&b"new"[..]),
                POLICY,
                Some(cache.fill_epoch()),
            )
            .unwrap();
        assert_eq!(cache.get(&s, &id, POLICY).unwrap(), b"new");
    }
}

#[test]
fn corrupt_rows_and_segments_are_removed_once_without_poisoning_neighbors() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let cache = LocalCache::new(cfg.clone()).unwrap();
    let s = scope("damage");
    let (a, b, c) = (
        BlockId("small".into()),
        BlockId("large".into()),
        BlockId("other".into()),
    );
    cache.insert(&s, &a, b"small", POLICY).unwrap();
    cache.insert(&s, &b, &[5; LARGE], POLICY).unwrap();
    cache.insert(&s, &c, b"intact", POLICY).unwrap();
    drop(cache);
    {
        let db = rusqlite::Connection::open(dir.path().join("blocks.sqlite")).unwrap();
        assert_eq!(
            db.execute(
                "UPDATE blocks SET v=zeroblob(length(v)) WHERE length(v)=?",
                [RECORD_HEADER + 5]
            )
            .unwrap(),
            1
        );
    }
    use std::os::unix::fs::FileExt;
    OpenOptions::new()
        .write(true)
        .open(&segments(dir.path())[0])
        .unwrap()
        .write_all_at(&[0xff], RECORD_HEADER as u64)
        .unwrap();
    let cache = LocalCache::new(cfg.clone()).unwrap();
    for id in [&a, &b, &a, &b] {
        assert!(cache.get(&s, id, POLICY).is_none());
    }
    assert_eq!(cache.disk_integrity_failures(), 2);
    assert_eq!(cache.get(&s, &c, POLICY).unwrap(), b"intact");
    audit(&cache, dir.path());
    drop(cache);
    let cache = LocalCache::new(cfg).unwrap();
    assert_eq!(cache.usage(), (0, RECORD_HEADER + 6, 1));
}

#[tokio::test]
async fn cancelled_inline_read_holds_directory_and_permit_until_worker_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let cache = LocalCache::new(cfg.clone()).unwrap();
    let (s, id) = (scope("queue"), BlockId("small".into()));
    cache.insert(&s, &id, b"data", POLICY).unwrap();
    let resume = cache.records.as_ref().unwrap().pause().await;
    let read = cache.disk_read(LocalCache::key(&s, &id)).unwrap();
    let permits = cache.io_permits.clone();
    let transfers = Arc::new(tokio::sync::Semaphore::new(1));
    let charge = Arc::new(transfers.clone().acquire_owned().await.unwrap());
    let mut request = Box::pin(cache.read_async(read, &id, POLICY, Some(charge)));
    std::future::poll_fn(|cx| {
        assert!(request.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(request);
    assert_eq!(permits.available_permits(), 7);
    assert_eq!(transfers.available_permits(), 0);
    drop(cache);
    assert!(LocalCache::new(cfg.clone()).is_err());
    resume.send(()).unwrap();
    let _transfer = tokio::time::timeout(Duration::from_secs(5), transfers.acquire())
        .await
        .unwrap()
        .unwrap();
    let _all = tokio::time::timeout(Duration::from_secs(5), permits.acquire_many(8))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        LocalCache::new(cfg).unwrap().get(&s, &id, POLICY).unwrap(),
        b"data"
    );
}

#[test]
fn large_blob_reopens_beyond_the_split_store_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.max_blob_bytes = crate::LOCAL_MAX_BLOCK_BYTES + 1;
    cfg.disk_bytes = cfg.max_blob_bytes + RECORD_HEADER;
    let s = scope("large");
    let id = BlockId("large".into());
    let cache = LocalCache::new(cfg.clone()).unwrap();
    let data = vec![9; cfg.max_blob_bytes];
    cache.insert(&s, &id, &data, POLICY).unwrap();
    drop(cache);
    let cache = LocalCache::new(cfg.clone()).unwrap();
    assert_eq!(cache.get(&s, &id, POLICY).unwrap(), data);
    drop(cache);
    cfg.max_blob_bytes -= 1;
    let cache = LocalCache::new(cfg).unwrap();
    assert_eq!(cache.usage(), (0, 0, 0));
}

#[test]
fn compaction_and_smaller_budgets_preserve_only_indexed_generations() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.disk_bytes = 3 * (LARGE + RECORD_HEADER);
    let cache = LocalCache::new(cfg.clone()).unwrap();
    let s = scope("compact");
    for i in 0..24 {
        let id = BlockId(format!("blob-{i}"));
        cache.insert(&s, &id, &[i; LARGE], POLICY).unwrap();
        assert_eq!(cache.get(&s, &id, POLICY).unwrap(), [i; LARGE]);
        audit(&cache, dir.path());
    }
    assert!(segments(dir.path()).len() <= 4);
    drop(cache);
    cfg.max_entries = 1;
    let cache = LocalCache::new(cfg.clone()).unwrap();
    assert_eq!(cache.usage(), (0, LARGE + RECORD_HEADER, 1));
    audit(&cache, dir.path());
    drop(cache);
    assert_eq!(LocalCache::new(cfg).unwrap().usage().2, 1);
}

#[test]
fn a_valid_record_must_still_match_the_requested_provider_identity() {
    let dir = tempfile::tempdir().unwrap();
    let cache = LocalCache::new(config(dir.path())).unwrap();
    let s = scope("verify");
    for size in [SMALL, LARGE] {
        let payload = vec![6; size];
        let digest = hex::encode(Sha256::digest(&payload));
        for (policy, id) in [
            (IntegrityPolicy::Sha256Prefixed, format!("b{digest}")),
            (IntegrityPolicy::Sha256Colon, format!("sha256:{digest}")),
            (
                IntegrityPolicy::ObjectStoreSha256OrOpaque,
                format!("b{digest}"),
            ),
        ] {
            let id = BlockId(id);
            // The header checksum is valid for the wrong bytes. A distinct
            // provider-ID check must still reject them.
            cache.insert(&s, &id, &vec![5; size], POLICY).unwrap();
            assert_eq!(cache.get(&s, &id, policy), None);
            assert_eq!(cache.usage(), (0, 0, 0));
            cache.insert(&s, &id, &payload, policy).unwrap();
            assert_eq!(cache.get(&s, &id, policy).unwrap(), payload);
            cache.invalidate(&s, &id).unwrap();
        }
    }
    assert_eq!(cache.disk_integrity_failures(), 6);
}

#[test]
fn enabling_disk_after_ram_only_uses_hybrid_and_disabling_it_retires_persistent_copies() {
    let dir = tempfile::tempdir().unwrap();
    let disk = config(dir.path());
    let ram = LocalCacheConfig {
        disk_bytes: 0,
        memory_bytes: 4,
        ..disk.clone()
    };
    let id = BlockId("record".into());
    let s = scope("retire");
    let cache = LocalCache::new(ram.clone()).unwrap();
    cache.insert(&s, &id, b"ram", POLICY).unwrap();
    assert_eq!(cache.layout(), None);
    assert!(!dir.path().join("blocks.sqlite").exists());
    drop(cache);
    let cache = LocalCache::new(disk.clone()).unwrap();
    assert_eq!(cache.layout(), Some(DiskCacheLayout::Hybrid));
    cache.insert(&s, &id, b"disk", POLICY).unwrap();
    cache
        .insert(&s, &BlockId("big".into()), &[3; LARGE], POLICY)
        .unwrap();
    drop(cache);
    let cache = LocalCache::new(ram).unwrap();
    assert_eq!(cache.usage(), (0, 0, 0));
    assert_eq!(cache.layout(), None);
    assert!(segments(dir.path()).is_empty());
    drop(cache);
    let cache = LocalCache::new(disk).unwrap();
    assert_eq!(cache.usage(), (0, 0, 0));
    assert!(cache.get(&s, &id, POLICY).is_none());
}
