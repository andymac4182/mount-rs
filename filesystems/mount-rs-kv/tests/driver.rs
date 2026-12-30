use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use mount_rs_core::{ErrorCode, FileType, Loopback, MkdirOptions, OpenFlags};
use mount_rs_kv::{KeyValueMetadata, KeyValueStore, UnstorageOptions, create_unstorage_driver};

#[derive(Clone, Default)]
struct MemoryStore {
    values: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    metadata: Arc<Mutex<HashMap<String, KeyValueMetadata>>>,
    bounded_limits: Arc<Mutex<Vec<usize>>>,
    lexical_listing: Arc<Mutex<bool>>,
    fail_next_set: Arc<Mutex<bool>>,
    fail_next_remove: Arc<std::sync::atomic::AtomicBool>,
    write_permit: Option<Arc<tokio::sync::Semaphore>>,
    held_set: Arc<HeldSet>,
    held_get: Arc<HeldSet>,
    held_list: Arc<HeldSet>,
    held_remove: Arc<HeldSet>,
    dispatched_set: Arc<HeldSet>,
    dispatched_remove: Arc<HeldSet>,
}

/// A one-shot pause before a mutation or after a read has taken its
/// snapshot. Dispatched mutations wait inside an independent task.
#[derive(Default)]
struct HeldSet {
    exercise_runtime: bool,
    armed: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

impl HeldSet {
    fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    async fn pause_if_armed(&self) {
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
            if self.exercise_runtime {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                #[cfg(unix)]
                {
                    let (writer, reader) = tokio::net::UnixStream::pair().unwrap();
                    writer.writable().await.unwrap();
                    assert_eq!(writer.try_write(b"x").unwrap(), 1);
                    reader.readable().await.unwrap();
                    let mut byte = [0];
                    assert_eq!(reader.try_read(&mut byte).unwrap(), 1);
                    assert_eq!(byte, *b"x");
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct StoreError;

impl std::fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("memory store error")
    }
}

#[async_trait]
impl KeyValueStore for MemoryStore {
    type Error = StoreError;

    async fn has_item(&self, key: &str) -> Result<bool, Self::Error> {
        Ok(self.values.lock().expect("values lock").contains_key(key))
    }

    async fn get_item_raw(&self, key: &str) -> Result<Option<Vec<u8>>, Self::Error> {
        let value = self.values.lock().expect("values lock").get(key).cloned();
        self.held_get.pause_if_armed().await;
        Ok(value)
    }

    async fn set_item_raw(&self, key: &str, value: Vec<u8>) -> Result<(), Self::Error> {
        let _permit = match &self.write_permit {
            Some(permit) => Some(permit.acquire().await.unwrap()),
            None => None,
        };
        if self
            .dispatched_set
            .armed
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            // Like a provider callback, this task can commit even after the
            // caller drops the future waiting for its answer.
            let held = self.dispatched_set.clone();
            let values = self.values.clone();
            let key = key.to_owned();
            tokio::spawn(async move {
                held.entered.notify_one();
                held.resume.notified().await;
                values.lock().unwrap().insert(key, value);
            })
            .await
            .unwrap();
            return Ok(());
        }
        self.held_set.pause_if_armed().await;
        let mut fail_next_set = self.fail_next_set.lock().expect("failure lock");
        if *fail_next_set {
            *fail_next_set = false;
            return Err(StoreError);
        }
        drop(fail_next_set);
        self.values
            .lock()
            .expect("values lock")
            .insert(key.to_owned(), value);
        Ok(())
    }

    async fn remove_item(&self, key: &str) -> Result<(), Self::Error> {
        let _permit = match &self.write_permit {
            Some(permit) => Some(permit.acquire().await.unwrap()),
            None => None,
        };
        if self
            .dispatched_remove
            .armed
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            let held = self.dispatched_remove.clone();
            let values = self.values.clone();
            let metadata = self.metadata.clone();
            let key = key.to_owned();
            tokio::spawn(async move {
                held.entered.notify_one();
                held.resume.notified().await;
                values.lock().unwrap().remove(&key);
                metadata.lock().unwrap().remove(&key);
            })
            .await
            .unwrap();
            return Ok(());
        }
        self.held_remove.pause_if_armed().await;
        if self
            .fail_next_remove
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(StoreError);
        }
        self.values.lock().expect("values lock").remove(key);
        self.metadata.lock().expect("metadata lock").remove(key);
        Ok(())
    }

    async fn get_keys(&self, prefix: &str) -> Result<Vec<String>, Self::Error> {
        if *self.lexical_listing.lock().expect("listing mode lock") {
            return Ok(self
                .values
                .lock()
                .expect("values lock")
                .keys()
                .filter(|key| key.starts_with(prefix))
                .cloned()
                .collect());
        }
        let separator = if prefix.is_empty() { "" } else { ":" };
        let prefix = format!("{prefix}{separator}");
        let keys = self
            .values
            .lock()
            .expect("values lock")
            .keys()
            .filter(|key| {
                prefix.is_empty()
                    || key.starts_with(&prefix)
                    || *key == &prefix[..prefix.len().saturating_sub(1)]
            })
            .cloned()
            .collect();
        self.held_list.pause_if_armed().await;
        Ok(keys)
    }

    async fn get_keys_bounded(
        &self,
        prefix: &str,
        max_keys: usize,
    ) -> Result<Option<Vec<String>>, Self::Error> {
        self.bounded_limits
            .lock()
            .expect("bounded limits lock")
            .push(max_keys);
        let mut keys = self.get_keys(prefix).await?;
        keys.sort();
        Ok(Some(
            keys.into_iter().take(max_keys.saturating_add(1)).collect(),
        ))
    }

    async fn get_meta(&self, key: &str) -> Result<KeyValueMetadata, Self::Error> {
        Ok(self
            .metadata
            .lock()
            .expect("metadata lock")
            .get(key)
            .copied()
            .unwrap_or_default())
    }
}

impl MemoryStore {
    fn use_lexical_listing(&self) {
        *self.lexical_listing.lock().expect("listing mode lock") = true;
    }

    fn put(&self, key: &str, value: impl AsRef<[u8]>) {
        self.values
            .lock()
            .expect("values lock")
            .insert(key.to_owned(), value.as_ref().to_vec());
    }

    fn bytes(&self, key: &str) -> Option<Vec<u8>> {
        self.values.lock().expect("values lock").get(key).cloned()
    }

    fn set_metadata(&self, key: &str, metadata: KeyValueMetadata) {
        self.metadata
            .lock()
            .expect("metadata lock")
            .insert(key.to_owned(), metadata);
    }

    fn fail_next_set(&self) {
        *self.fail_next_set.lock().expect("failure lock") = true;
    }
}

fn setup() -> (MemoryStore, Loopback) {
    let store = MemoryStore::default();
    let driver = create_unstorage_driver(store.clone(), UnstorageOptions::default());
    (store, Loopback::new(driver))
}

fn decoded_flags(mask: u8) -> OpenFlags {
    OpenFlags {
        read: mask & 1 != 0,
        write: mask & 2 != 0,
        create: mask & 4 != 0,
        truncate: mask & 8 != 0,
        append: mask & 16 != 0,
        exclusive: mask & 32 != 0,
    }
}

async fn read(fs: &Loopback, path: &str) -> Vec<u8> {
    fs.read_file(path).await.expect("read file")
}

#[tokio::test]
async fn maps_keys_and_synthesizes_directories() {
    let (store, fs) = setup();
    fs.mkdir(
        "/a/b",
        MkdirOptions {
            recursive: true,
            mode: None,
        },
    )
    .await
    .expect("mkdir");
    fs.write_file("/a/b/c", b"hello").await.expect("write");
    assert_eq!(store.bytes("a:b:c"), Some(b"hello".to_vec()));
    let entries = fs.readdir("/a").await.expect("readdir");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].name, "b");
    assert_eq!(entries[0].parent_path, "/a");
    assert_eq!(entries[0].file_type, mount_rs_core::FileType::Directory);
    assert_eq!(read(&fs, "/a/b/c").await, b"hello");
}

#[tokio::test]
async fn rejects_unrepresentable_names_and_hides_metadata_keys() {
    let (store, fs) = setup();
    for path in ["/a:b", "/a?b", "/meta$"] {
        let error = fs.write_file(path, b"x").await.expect_err("invalid key");
        assert_eq!(error.code, ErrorCode::Einval);
        assert_eq!(
            fs.stat(path).await.expect_err("invalid stat").code,
            ErrorCode::Einval
        );
        assert_eq!(
            fs.mkdir(path, Default::default())
                .await
                .expect_err("invalid mkdir")
                .code,
            ErrorCode::Einval
        );
    }
    store.put("note", b"text");
    store.put("note$", b"metadata");
    assert_eq!(fs.readdir("/").await.expect("readdir").len(), 1);
    assert_eq!(fs.stat("/note").await.expect("stat").size, 4);
}

#[tokio::test]
async fn key_wins_over_a_prefix_and_reports_enotdir() {
    let (store, fs) = setup();
    store.put("a", b"file");
    store.put("a:b", b"shadowed");
    assert!(fs.stat("/a").await.expect("stat").is_file());
    assert_eq!(
        fs.readdir("/").await.expect("readdir")[0].file_type,
        mount_rs_core::FileType::File
    );
    assert_eq!(
        fs.stat("/a/b").await.expect_err("shadowed").code,
        ErrorCode::Enotdir
    );
    assert_eq!(
        fs.readdir("/a").await.expect_err("shadowed").code,
        ErrorCode::Enotdir
    );
}

#[tokio::test]
async fn lexical_key_prefixes_do_not_create_directories_from_sibling_keys() {
    for (parent, sibling) in [("a", "ab"), ("é", "éx")] {
        let (store, fs) = setup();
        store.use_lexical_listing();
        store.put(&format!("{sibling}:child"), b"value");
        let path = format!("/./{parent}/");
        assert_eq!(
            fs.stat(&path)
                .await
                .expect_err("sibling must not create a directory")
                .code,
            ErrorCode::Enoent,
            "parent {parent}"
        );
    }
}

#[tokio::test]
async fn native_unrepresentable_keys_do_not_create_directory_entries() {
    let (store, fs) = setup();
    store.put("a:.:child", b"hidden");
    store.put("a:..:child", b"hidden");
    store.put("a::child", b"hidden");
    store.put("a:bad?", b"hidden");
    store.put("a:slash/name", b"hidden");
    store.put("a:meta$", b"metadata");

    assert_eq!(
        fs.stat("/a")
            .await
            .expect_err("no addressable descendants")
            .code,
        ErrorCode::Enoent
    );
    assert!(fs.readdir("/").await.expect("root listing").is_empty());
    assert!(
        fs.readdir_bounded("/", 6)
            .await
            .expect("complete bounded root listing")
            .is_empty()
    );
}

#[tokio::test]
async fn bounded_readdir_enforces_the_provider_limit() {
    let (store, fs) = setup();
    store.put("one", b"1");
    store.put("two", b"2");
    store.put("three", b"3");

    assert_eq!(
        fs.readdir_bounded("/", 2)
            .await
            .expect_err("bounded listing must overflow")
            .code,
        ErrorCode::Eoverflow
    );
    assert_eq!(
        fs.readdir_bounded("/", 3)
            .await
            .expect("bounded listing")
            .len(),
        3
    );
    assert_eq!(
        *store.bounded_limits.lock().expect("bounded limits lock"),
        vec![2, 3],
        "the adapter must request the caller's exact provider bound"
    );
}

#[tokio::test]
async fn bounded_readdir_reports_truncated_provider_pages_even_when_metadata_is_filtered() {
    let (store, fs) = setup();
    store.put("a$", b"metadata");
    store.put("b", b"one");
    store.put("c", b"two");

    assert_eq!(
        fs.readdir_bounded("/", 1)
            .await
            .expect_err("provider page contains an overflow signal")
            .code,
        ErrorCode::Eoverflow
    );
}

#[tokio::test]
async fn small_keyspaces_preserve_immediate_children_and_fail_closed_bounds() {
    const KEYS: [&str; 6] = [
        "a:direct",
        "a:direct:grand",
        "a:unicode:深",
        "a:雪",
        "ab:sibling",
        "a:meta$",
    ];
    for mask in 0..(1_u8 << KEYS.len()) {
        let (store, fs) = setup();
        fs.mkdir("/a", Default::default())
            .await
            .expect("local directory");
        store.use_lexical_listing();
        for (index, key) in KEYS.iter().enumerate() {
            if mask & (1 << index) != 0 {
                store.put(key, b"value");
            }
        }

        let mut expected = Vec::new();
        if mask & 1 != 0 {
            expected.push(("direct".to_owned(), FileType::File));
        } else if mask & 2 != 0 {
            expected.push(("direct".to_owned(), FileType::Directory));
        }
        if mask & 4 != 0 {
            expected.push(("unicode".to_owned(), FileType::Directory));
        }
        if mask & 8 != 0 {
            expected.push(("雪".to_owned(), FileType::File));
        }
        expected.sort_by(|left, right| left.0.cmp(&right.0));

        let mut entries = fs
            .readdir("/a/./")
            .await
            .expect("unbounded normalized listing")
            .into_iter()
            .map(|entry| (entry.name, entry.file_type))
            .collect::<Vec<_>>();
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(entries, expected, "mask {mask}");

        let raw_key_count = mask.count_ones() as usize;
        for bound in 1..=KEYS.len() {
            let bounded = fs.readdir_bounded("/a/./", bound).await;
            if raw_key_count > bound {
                assert_eq!(
                    bounded.expect_err("provider page overflow").code,
                    ErrorCode::Eoverflow,
                    "mask {mask}, bound {bound}"
                );
            } else {
                let mut entries = bounded
                    .expect("complete bounded listing")
                    .into_iter()
                    .map(|entry| (entry.name, entry.file_type))
                    .collect::<Vec<_>>();
                entries.sort_by(|left, right| left.0.cmp(&right.0));
                assert_eq!(entries, expected, "mask {mask}, bound {bound}");
            }
        }
    }
}

#[tokio::test]
async fn local_directories_share_the_entry_limit_with_distinct_provider_names() {
    let (store, fs) = setup();
    for path in ["/a", "/a/c", "/a/c/child", "/a/z", "/a/b"] {
        fs.mkdir(path, Default::default()).await.expect("mkdir");
    }
    store.put("a:z", b"direct");
    store.put("a:b:child", b"descendant");

    assert_eq!(
        fs.readdir_bounded("/a", 2)
            .await
            .expect_err("local c overflows the provider's two entries")
            .code,
        ErrorCode::Eoverflow
    );
    let entries = fs.readdir_bounded("/a", 3).await.expect("exact bound");
    assert_eq!(
        entries
            .iter()
            .map(|e| (e.name.as_str(), e.file_type))
            .collect::<Vec<_>>(),
        [
            ("b", FileType::Directory),
            ("z", FileType::File),
            ("c", FileType::Directory)
        ]
    );
    assert!(entries.iter().all(|entry| entry.parent_path == "/a"));
    let entries = fs.readdir("/a").await.expect("unbounded listing");
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[2].name, "c");
}

#[tokio::test]
async fn empty_directories_are_process_local() {
    let (store, fs) = setup();
    fs.mkdir("/empty", Default::default()).await.expect("mkdir");
    assert!(fs.stat("/empty").await.expect("stat").is_directory());
    let other = Loopback::new(create_unstorage_driver(store, UnstorageOptions::default()));
    assert_eq!(
        other.stat("/empty").await.expect_err("fresh driver").code,
        ErrorCode::Enoent
    );
}

#[tokio::test]
async fn handles_share_buffers_and_flush_on_sync_or_close() {
    let (store, fs) = setup();
    fs.write_file("/f", b"aaaa").await.expect("write");
    let writer = fs.open("/f", "r+", 0).await.expect("open writer");
    let reader = fs.open("/f", "r", 0).await.expect("open reader");
    writer.write(b"bb", Some(0)).await.expect("write handle");
    assert_eq!(read_handle(&reader, 4).await, b"bbaa");
    assert_eq!(store.bytes("f"), Some(b"aaaa".to_vec()));
    writer.sync().await.expect("sync");
    assert_eq!(store.bytes("f"), Some(b"bbaa".to_vec()));
    writer.close().await.expect("close writer");
    reader.close().await.expect("close reader");
}

#[tokio::test]
async fn stat_sees_unflushed_growth_and_zero_length_positioned_writes_extend() {
    let (store, fs) = setup();
    fs.write_file("/f", b"a").await.expect("write");
    let handle = fs.open("/f", "r+", 0).await.expect("open");
    handle.write(b"bc", Some(3)).await.expect("sparse write");
    assert_eq!(fs.stat("/f").await.expect("stat").size, 5);
    assert_eq!(store.bytes("f"), Some(b"a".to_vec()));
    handle.close().await.expect("close");
    assert_eq!(store.bytes("f"), Some(b"a\0\0bc".to_vec()));

    let zero = fs.open("/f", "r+", 0).await.expect("reopen");
    zero.write(b"", Some(7)).await.expect("zero-length write");
    assert_eq!(fs.stat("/f").await.expect("stat extension").size, 7);
    zero.close().await.expect("close extension");
    assert_eq!(store.bytes("f"), Some(b"a\0\0bc\0\0".to_vec()));
}

#[tokio::test]
async fn failed_close_keeps_dirty_buffer_for_retry_and_path_truncate() {
    let (store, fs) = setup();
    fs.write_file("/f", b"aaaa").await.expect("write");
    let handle = fs.open("/f", "r+", 0).await.expect("open");
    handle.write(b"bbbb", Some(0)).await.expect("write handle");
    store.fail_next_set();
    assert_eq!(
        handle.close().await.expect_err("failed close").code,
        ErrorCode::Eio
    );
    assert_eq!(store.bytes("f"), Some(b"aaaa".to_vec()));

    fs.truncate("/f", 2).await.expect("truncate dirty buffer");
    assert_eq!(store.bytes("f"), Some(b"bb".to_vec()));
    let retry = fs.open("/f", "r", 0).await.expect("fresh open");
    assert_eq!(read_handle(&retry, 4).await, b"bb");
    retry.close().await.expect("close fresh");
}

#[tokio::test]
async fn unlink_and_rename_preserve_open_handle_rules() {
    let (store, fs) = setup();
    fs.write_file("/doomed", b"still here")
        .await
        .expect("write");
    let doomed = fs.open("/doomed", "r+", 0).await.expect("open");
    fs.unlink("/doomed").await.expect("unlink");
    doomed.write(b"x", Some(0)).await.expect("write orphan");
    assert_eq!(read_handle(&doomed, 10).await, b"xtill here");
    doomed.close().await.expect("close orphan");
    assert_eq!(store.bytes("doomed"), None);

    fs.write_file("/from", b"aaaa").await.expect("write source");
    let handle = fs.open("/from", "r+", 0).await.expect("open source");
    handle.write(b"bb", Some(0)).await.expect("write source");
    fs.rename("/from", "/to").await.expect("rename");
    handle.write(b"cc", Some(2)).await.expect("write renamed");
    handle.close().await.expect("close renamed");
    assert_eq!(store.bytes("from"), None);
    assert_eq!(store.bytes("to"), Some(b"bbcc".to_vec()));

    fs.write_file("/source", b"source")
        .await
        .expect("write source");
    fs.write_file("/target", b"target")
        .await
        .expect("write target");
    let replaced = fs.open("/target", "r+", 0).await.expect("open target");
    fs.rename("/source", "/target")
        .await
        .expect("replace target");
    replaced
        .write(b"zzzzzz", Some(0))
        .await
        .expect("write replaced handle");
    replaced.close().await.expect("close replaced handle");
    assert_eq!(store.bytes("source"), None);
    assert_eq!(read(&fs, "/target").await, b"source");
}

#[tokio::test]
async fn directory_rename_moves_nested_keys_and_open_handles() {
    let (store, fs) = setup();
    fs.mkdir(
        "/from/inner",
        MkdirOptions {
            recursive: true,
            mode: None,
        },
    )
    .await
    .expect("mkdir");
    fs.write_file("/from/inner/file", b"aaaa")
        .await
        .expect("write");
    let handle = fs.open("/from/inner/file", "r+", 0).await.expect("open");
    handle.write(b"bb", Some(0)).await.expect("write open file");
    fs.rename("/from", "/to").await.expect("rename directory");
    handle
        .write(b"cc", Some(2))
        .await
        .expect("write renamed file");
    handle.close().await.expect("close renamed file");
    assert_eq!(store.bytes("from:inner:file"), None);
    assert_eq!(store.bytes("to:inner:file"), Some(b"bbcc".to_vec()));
    assert_eq!(read(&fs, "/to/inner/file").await, b"bbcc");
    assert_eq!(
        fs.stat("/from").await.expect_err("old directory").code,
        ErrorCode::Enoent
    );
}

async fn read_handle(handle: &Arc<dyn mount_rs_core::FileHandle>, length: usize) -> Vec<u8> {
    let mut data = vec![0; length];
    let count = handle.read(&mut data, Some(0)).await.expect("read handle");
    data.truncate(count);
    data
}

#[tokio::test]
async fn open_flags_and_truncate_avoid_unneeded_reads() {
    let (store, fs) = setup();
    fs.write_file("/f", b"abcdef").await.expect("write");
    fs.open("/f", "w", 0)
        .await
        .expect("truncate open")
        .close()
        .await
        .expect("close");
    assert_eq!(store.bytes("f"), Some(Vec::new()));
    fs.write_file("/f", b"abcdef").await.expect("write again");
    fs.truncate("/f", 0).await.expect("truncate");
    assert_eq!(store.bytes("f"), Some(Vec::new()));
    let flags = OpenFlags {
        read: true,
        write: true,
        create: true,
        truncate: false,
        append: true,
        exclusive: false,
    };
    let handle = fs.open_flags("/f", flags, 0).await.expect("decoded flags");
    handle.write(b"z", None).await.expect("append");
    handle.close().await.expect("close");
    assert_eq!(read(&fs, "/f").await, b"z");
}

#[tokio::test]
async fn every_decoded_flag_combination_checks_truncation_before_mutating() {
    for mask in 0..64_u8 {
        let (store, fs) = setup();
        store.put("f", b"keep");
        let flags = decoded_flags(mask);
        let outcome = match fs.open_flags("/f", flags, 0).await {
            Ok(handle) => {
                handle.close().await.expect("close");
                Ok(())
            }
            Err(error) => Err(error.code),
        };
        let expected_outcome = if flags.truncate && !flags.write {
            Err(ErrorCode::Einval)
        } else if flags.exclusive {
            Err(ErrorCode::Eexist)
        } else {
            Ok(())
        };
        let expected_bytes: &[u8] = if flags.truncate && flags.write && !flags.exclusive {
            b""
        } else {
            b"keep"
        };
        assert_eq!(
            store.bytes("f"),
            Some(expected_bytes.to_vec()),
            "mask {mask}"
        );
        assert_eq!(outcome, expected_outcome, "mask {mask}");
    }
}

#[tokio::test]
async fn read_only_driver_preserves_bytes_for_every_decoded_flag_combination() {
    for mask in 0..64_u8 {
        let store = MemoryStore::default();
        store.put("f", b"keep");
        let fs = Loopback::new(create_unstorage_driver(
            store.clone(),
            UnstorageOptions {
                read_only: true,
                ..Default::default()
            },
        ));
        let flags = decoded_flags(mask);
        let outcome = match fs.open_flags("/f", flags, 0).await {
            Ok(handle) => {
                handle.close().await.expect("close");
                Ok(())
            }
            Err(error) => Err(error.code),
        };
        let expected_outcome = if flags.truncate && !flags.write {
            Err(ErrorCode::Einval)
        } else if flags.write || flags.create || flags.truncate {
            Err(ErrorCode::Erofs)
        } else if flags.exclusive {
            Err(ErrorCode::Eexist)
        } else {
            Ok(())
        };
        assert_eq!(store.bytes("f"), Some(b"keep".to_vec()), "mask {mask}");
        assert_eq!(outcome, expected_outcome, "mask {mask}");
    }
}

#[tokio::test]
async fn metadata_overlay_and_read_only_capabilities() {
    let (store, fs) = setup();
    store.put("f", b"four");
    store.set_metadata(
        "f",
        KeyValueMetadata {
            size: Some(1234),
            atime_ms: Some(1_699_999_999_000),
            mtime_ms: Some(1_700_000_000_000),
            ctime_ms: Some(1_700_000_000_500),
            birthtime_ms: Some(1_699_999_998_000),
        },
    );
    let stats = fs.stat("/f").await.expect("stat");
    assert_eq!(stats.size, 1234);
    assert_eq!(stats.atime_ms, 1_699_999_999_000);
    assert_eq!(stats.mtime_ms, 1_700_000_000_000);
    assert_eq!(stats.ctime_ms, 1_700_000_000_500);
    assert_eq!(stats.birthtime_ms, 1_699_999_998_000);
    fs.chmod("/f", 0o600).await.expect("chmod");
    fs.utimes("/f", 1000, 2000).await.expect("utimes");
    let stats = fs.stat("/f").await.expect("stat overlay");
    assert_eq!(stats.mode & 0o777, 0o600);
    assert_eq!(stats.mtime_ms, 2000);

    let read_only = Loopback::new(create_unstorage_driver(
        store,
        UnstorageOptions {
            read_only: true,
            ..Default::default()
        },
    ));
    assert!(read_only.capabilities.read_only);
    let error = match read_only.open("/f", "w", 0).await {
        Ok(_) => panic!("read-only open unexpectedly succeeded"),
        Err(error) => error,
    };
    assert_eq!(error.code, ErrorCode::Erofs);
    assert_eq!(
        read_only.unlink("/f").await.expect_err("read-only").code,
        ErrorCode::Erofs
    );
}

#[tokio::test]
async fn keeps_special_node_mknod_explicitly_unsupported() {
    let (store, fs) = setup();
    assert!(!fs.capabilities.mknod);

    let cases = [
        ("fifo", 0o010644, 0),
        ("socket", 0o140600, 0),
        ("character", 0o020666, (1 << 8) | 3),
        ("block", 0o060660, 7 << 8),
    ];
    for (name, mode, dev) in cases {
        let path = format!("/{name}");
        let error = fs
            .mknod(&path, mode, dev)
            .await
            .expect_err("special node unexpectedly created");
        assert_eq!(error.code, ErrorCode::Enosys);
        assert_eq!(error.syscall.as_deref(), Some("mknod"));
        assert_eq!(error.path, None);
        assert_eq!(store.bytes(name), None);
    }
}

#[tokio::test]
async fn missing_rename_payload_does_not_replace_destination_with_empty_bytes() {
    let (store, fs) = setup();
    store.put("source", b"source");
    store.put("target", b"target");
    let handle = fs.open("/source", "r", 0).await.unwrap();
    // The open entry still satisfies lookup after the backing key disappears.
    store.remove_item("source").await.unwrap();
    let err = fs.rename("/source", "/target").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Enoent);
    assert_eq!(store.bytes("target").unwrap(), b"target");
    handle.close().await.unwrap();
}

async fn assert_pending_once<F: Future>(mut future: std::pin::Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn directory_rename_protects_the_empty_destination_until_children_have_moved() {
    let (store, fs) = setup();
    fs.mkdir("/from", Default::default()).await.unwrap();
    fs.mkdir("/to", Default::default()).await.unwrap();
    store.put("from:child", b"original");

    // Both directory names are local. The first listing is the check for
    // children of /to. Pause after it has returned an empty snapshot.
    store.held_list.arm();
    let mut moving = std::pin::pin!(fs.rename("/from", "/to"));
    assert_pending_once(moving.as_mut()).await;
    store.held_list.entered.notified().await;
    let mut create = std::pin::pin!(fs.open("/to/child", "wx", 0));
    assert_pending_once(create.as_mut()).await;
    store.held_list.resume.notify_one();
    moving.await.unwrap();
    let Err(error) = create.await else {
        panic!("exclusive creation succeeded on a moved child");
    };
    assert_eq!(error.code, ErrorCode::Eexist);
    assert_eq!(store.bytes("to:child").unwrap(), b"original");
    assert_eq!(store.bytes("from:child"), None);
}

#[tokio::test]
async fn cancelled_directory_rename_keeps_metadata_with_each_completed_child() {
    let (store, fs) = setup();
    for name in ["a", "b"] {
        store.put(&format!("from:{name}"), name.as_bytes());
        fs.chmod(&format!("/from/{name}"), 0o600).await.unwrap();
    }
    // Do not depend on enumeration order. Pause at the first removal,
    // then cancel during the second copy, leaving one key on each side.
    store.held_remove.arm();
    {
        let mut moving = std::pin::pin!(fs.rename("/from", "/to"));
        assert_pending_once(moving.as_mut()).await;
        store.held_remove.entered.notified().await;
        store.held_set.arm();
        store.held_remove.resume.notify_one();
        assert_pending_once(moving.as_mut()).await;
        store.held_set.entered.notified().await;
    }
    let mut moved = 0;
    for name in ["a", "b"] {
        let parent = if store.bytes(&format!("to:{name}")).is_some() {
            moved += 1;
            assert_eq!(store.bytes(&format!("from:{name}")), None);
            "to"
        } else {
            "from"
        };
        let path = format!("/{parent}/{name}");
        assert_eq!(fs.stat(&path).await.unwrap().mode & 0o777, 0o600);
        assert_eq!(read(&fs, &path).await, name.as_bytes());
    }
    assert_eq!(moved, 1);
}

#[tokio::test]
async fn metadata_update_cannot_land_on_a_recreated_source_name() {
    let (store, fs) = setup();
    store.put("source", b"original");
    store.held_get.arm();
    let mut chown = std::pin::pin!(fs.chown("/source", 1234, 5678));
    assert_pending_once(chown.as_mut()).await;
    store.held_get.entered.notified().await;
    let mut moving = std::pin::pin!(fs.rename("/source", "/target"));
    assert_pending_once(moving.as_mut()).await;
    store.held_get.resume.notify_one();
    chown.await.unwrap();
    moving.await.unwrap();
    let stats = fs.stat("/target").await.unwrap();
    assert_eq!((stats.uid, stats.gid), (1234, 5678));
    fs.write_file("/source", b"other").await.unwrap();
    let replacement = fs.stat("/source").await.unwrap();
    let defaults = UnstorageOptions::default();
    assert_eq!(
        (replacement.uid, replacement.gid),
        (defaults.uid, defaults.gid)
    );
}

#[tokio::test]
async fn orphan_writes_and_truncates_leave_replacement_timestamps_untouched() {
    for replace in [false, true] {
        let (store, fs) = setup();
        store.put("target", b"old");
        let handle = fs.open("/target", "r+", 0).await.unwrap();
        if replace {
            store.put("source", b"replacement");
            fs.rename("/source", "/target").await.unwrap();
        } else {
            fs.unlink("/target").await.unwrap();
            fs.write_file("/target", b"replacement").await.unwrap();
        }
        fs.utimes("/target", 1000, 2000).await.unwrap();
        let before = fs.stat("/target").await.unwrap();
        handle.write(b"x", Some(0)).await.unwrap();
        handle.truncate(1).await.unwrap();
        handle.close().await.unwrap();
        let after = fs.stat("/target").await.unwrap();
        assert_eq!(
            (after.mtime_ms, after.ctime_ms),
            (before.mtime_ms, before.ctime_ms)
        );
        assert_eq!(store.bytes("target").unwrap(), b"replacement");
    }
}

#[tokio::test]
async fn rename_carries_unsaved_bytes_after_a_cancelled_last_close() {
    let (store, fs) = setup();
    store.put("source", b"old");
    {
        let handle = fs.open("/source", "r+", 0).await.unwrap();
        handle.write(b"new", Some(0)).await.unwrap();
        store.held_set.arm();
        let mut close = std::pin::pin!(handle.close());
        assert_pending_once(close.as_mut()).await;
        store.held_set.entered.notified().await;
    }
    assert_eq!(store.bytes("source").unwrap(), b"old");
    // The cancelled save eventually fails. Fail the first copy too:
    // neither error may clear the only remaining dirty bit.
    store.fail_next_set();
    store.held_set.resume.notify_one();
    store.held_get.arm();
    let (first, ()) = tokio::join!(fs.rename("/source", "/target"), async {
        store.held_get.entered.notified().await;
        store.fail_next_set();
        store.held_get.resume.notify_one();
    });
    first.unwrap_err();
    fs.rename("/source", "/target").await.unwrap();
    assert_eq!(store.bytes("source"), None);
    assert_eq!(store.bytes("target").unwrap(), b"new");
}

#[tokio::test]
async fn rename_invalidates_source_open_and_truncate_without_recreating_the_key() {
    let (store, fs) = setup();
    store.put("source", b"original");
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut rename = std::pin::pin!(fs.rename("/source", "/target"));
    assert_pending_once(rename.as_mut()).await;
    store.held_set.entered.notified().await;

    // Each operation saw the old source but still needs to publish a buffer.
    let mut opening = std::pin::pin!(fs.open("/source", "r+", 0));
    let mut zero = std::pin::pin!(fs.truncate("/source", 0));
    let mut shorten = std::pin::pin!(fs.truncate("/source", 2));
    assert_pending_once(opening.as_mut()).await;
    assert_pending_once(zero.as_mut()).await;
    assert_pending_once(shorten.as_mut()).await;
    store.held_set.resume.notify_one();
    rename.await.unwrap();
    let (opened, zeroed, shortened) = tokio::join!(opening, zero, shorten);
    let Err(error) = opened else {
        panic!("open published a buffer for the removed source");
    };
    assert_eq!(error.code, ErrorCode::Enoent);
    assert_eq!(zeroed.unwrap_err().code, ErrorCode::Enoent);
    assert_eq!(shortened.unwrap_err().code, ErrorCode::Enoent);
    assert_eq!(
        fs.stat("/source").await.unwrap_err().code,
        ErrorCode::Enoent
    );
    assert_eq!(store.bytes("source"), None);
    assert_eq!(store.bytes("target").unwrap(), b"original");
}

#[tokio::test]
async fn unlink_drains_an_inflight_save_before_removing_the_key() {
    let (store, fs) = setup();
    store.put("file", b"old");
    let handle = fs.open("/file", "r+", 0).await.unwrap();
    handle.write(b"new", Some(0)).await.unwrap();
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut sync = std::pin::pin!(handle.sync());
    assert_pending_once(sync.as_mut()).await;
    store.held_set.entered.notified().await;
    let mut unlink = std::pin::pin!(fs.unlink("/file"));
    assert_pending_once(unlink.as_mut()).await;
    store.held_set.resume.notify_one();
    sync.await.unwrap();
    unlink.await.unwrap();
    handle.write(b"orphan", Some(0)).await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(store.bytes("file"), None);
}

#[tokio::test]
async fn exclusive_create_waits_for_rename_before_testing_absence() {
    let (store, fs) = setup();
    store.put("source", b"replacement");
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut rename = std::pin::pin!(fs.rename("/source", "/target"));
    assert_pending_once(rename.as_mut()).await;
    store.held_set.entered.notified().await;

    let mut create = std::pin::pin!(fs.open("/target", "wx", 0));
    assert_pending_once(create.as_mut()).await;
    assert_eq!(store.bytes("target"), None);
    store.held_set.resume.notify_one();
    rename.await.unwrap();
    let Err(error) = create.await else {
        panic!("exclusive create replaced the renamed file");
    };
    assert_eq!(error.code, ErrorCode::Eexist);
    assert_eq!(read(&fs, "/target").await, b"replacement");
    assert_eq!(store.bytes("source"), None);
}

#[tokio::test]
async fn cancelled_source_close_retries_after_rename_and_during_save() {
    let (store, fs) = setup();
    store.put("source", b"old");
    let source = fs.open("/source", "r+", 0).await.unwrap();
    source.write(b"new", Some(0)).await.unwrap();
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut rename = std::pin::pin!(fs.rename("/source", "/target"));
    assert_pending_once(rename.as_mut()).await;
    store.held_set.entered.notified().await;
    {
        let mut close = std::pin::pin!(source.close());
        assert_pending_once(close.as_mut()).await;
    }
    store.held_set.resume.notify_one();
    rename.await.unwrap();
    assert_eq!(store.bytes("target").unwrap(), b"old");

    // Cancel the retry after it has taken the save turn and submitted I/O.
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    {
        let mut close = std::pin::pin!(source.close());
        assert_pending_once(close.as_mut()).await;
        store.held_set.entered.notified().await;
    }
    let mut retry = std::pin::pin!(source.close());
    assert_pending_once(retry.as_mut()).await;
    store.held_set.resume.notify_one();
    retry.await.unwrap();
    assert_eq!(store.bytes("target").unwrap(), b"new");
    assert_eq!(store.bytes("source"), None);
}

#[tokio::test]
async fn rename_invalidates_a_destination_open_started_during_replacement() {
    let (store, fs) = setup();
    store.put("source", b"replacement");
    store.put("target", b"old");
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut rename = std::pin::pin!(fs.rename("/source", "/target"));
    assert_pending_once(rename.as_mut()).await;
    store.held_set.entered.notified().await;

    // With no destination handle, this reads the old bytes but cannot
    // install them in a writable buffer while the copy is suspended.
    let mut opening = std::pin::pin!(fs.open("/target", "r+", 0));
    assert_pending_once(opening.as_mut()).await;
    store.held_set.resume.notify_one();
    rename.await.unwrap();
    let handle = opening.await.unwrap();
    assert_eq!(read_handle(&handle, 32).await, b"replacement");
    handle.write(b"R", Some(0)).await.unwrap();
    handle.sync().await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(store.bytes("target").unwrap(), b"Replacement");
    assert_eq!(store.bytes("source"), None);
}

#[tokio::test]
async fn rename_orders_source_close_behind_a_pending_destination_save() {
    let (store, fs) = setup();
    store.put("source", b"old");
    store.put("target", b"target");
    let source = fs.open("/source", "r+", 0).await.unwrap();
    let target = fs.open("/target", "r+", 0).await.unwrap();
    source.write(b"new", Some(0)).await.unwrap();
    target.write(b"dirty!", Some(0)).await.unwrap();
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut sync = std::pin::pin!(target.sync());
    assert_pending_once(sync.as_mut()).await;
    store.held_set.entered.notified().await;

    let mut rename = std::pin::pin!(fs.rename("/source", "/target"));
    assert_pending_once(rename.as_mut()).await;
    let mut close = std::pin::pin!(source.close());
    assert_pending_once(close.as_mut()).await;
    store.held_set.resume.notify_one();
    sync.await.unwrap();
    rename.await.unwrap();
    close.await.unwrap();
    target.close().await.unwrap();
    assert_eq!(store.bytes("source"), None);
    assert_eq!(store.bytes("target").unwrap(), b"new");
}

#[tokio::test]
async fn rename_serializes_replacement_with_destination_sync_in_both_orders() {
    for sync_first in [true, false] {
        let (store, fs) = setup();
        store.put("source", b"replacement");
        store.put("target", b"old");
        let handle = fs.open("/target", "r+", 0).await.unwrap();
        handle.write(b"dirty", Some(0)).await.unwrap();
        store
            .held_set
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let mut sync = std::pin::pin!(handle.sync());
        let mut rename = std::pin::pin!(fs.rename("/source", "/target"));
        // Poll the first operation up to the suspended store write, then
        // drive the other once. Neither may complete before the release.
        if sync_first {
            assert_pending_once(sync.as_mut()).await;
            store.held_set.entered.notified().await;
            assert_pending_once(rename.as_mut()).await;
        } else {
            assert_pending_once(rename.as_mut()).await;
            store.held_set.entered.notified().await;
            assert_pending_once(sync.as_mut()).await;
        }
        assert_eq!(store.bytes("target").unwrap(), b"old");
        store.held_set.resume.notify_one();
        tokio::try_join!(sync, rename).unwrap();
        handle.close().await.unwrap();
        assert_eq!(store.bytes("source"), None);
        assert_eq!(store.bytes("target").unwrap(), b"replacement");
    }
}

#[tokio::test]
async fn interrupted_rename_preserves_dirty_destination_until_copy_succeeds() {
    for cancel in [false, true] {
        let (store, fs) = setup();
        fs.write_file("/source", b"source").await.unwrap();
        fs.write_file("/target", b"old").await.unwrap();
        let handle = fs.open("/target", "r+", 0).await.unwrap();
        handle.write(b"new", Some(0)).await.unwrap();
        let ino = fs.stat("/target").await.unwrap().ino;
        if cancel {
            store
                .held_set
                .armed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            tokio::select! {
                _ = store.held_set.entered.notified() => {}
                result = fs.rename("/source", "/target") => panic!("unexpected rename: {result:?}"),
            }
            // The interrupted copy eventually rejects the write.
            store.fail_next_set();
            store.held_set.resume.notify_one();
        } else {
            store.fail_next_set();
            fs.rename("/source", "/target").await.unwrap_err();
        }
        handle.close().await.unwrap();
        assert_eq!(store.bytes("target").unwrap(), b"new");
        assert_eq!(store.bytes("source").unwrap(), b"source");
        assert_eq!(fs.stat("/target").await.unwrap().ino, ino);
    }
}

#[tokio::test]
async fn directory_move_waits_for_a_dispatched_child_create_before_listing() {
    let (store, fs) = setup();
    fs.mkdir("/dir", Default::default()).await.unwrap();
    store.dispatched_set.arm();
    {
        let mut create = std::pin::pin!(fs.open("/dir/child", "wx", 0));
        assert_pending_once(create.as_mut()).await;
        store.dispatched_set.entered.notified().await;
    }
    // Cancel a waiter that already owns both directory gates. Its drop
    // must release the gates without dropping the child callback.
    {
        let mut first = std::pin::pin!(fs.rename("/dir", "/moved"));
        assert_pending_once(first.as_mut()).await;
    }
    fs.write_file("/dir/sibling", b"independent").await.unwrap();
    let mut moving = std::pin::pin!(fs.rename("/dir", "/moved"));
    assert_pending_once(moving.as_mut()).await;
    store.dispatched_set.resume.notify_one();
    moving.await.unwrap();
    assert_eq!(store.bytes("dir:child"), None);
    assert_eq!(store.bytes("moved:child"), Some(Vec::new()));
    assert_eq!(store.bytes("moved:sibling").unwrap(), b"independent");
    assert_eq!(fs.stat("/dir").await.unwrap_err().code, ErrorCode::Enoent);
}

#[tokio::test]
async fn interrupted_create_copy_and_remove_cannot_clobber_a_later_replacement() {
    for operation in ["create", "copy", "unlink", "source removal"] {
        let (store, fs) = setup();
        store.put("winner", b"kept");
        store.put("source", b"copy");
        if operation != "create" {
            store.put("target", b"old");
        }
        let callback = if matches!(operation, "create" | "copy") {
            &store.dispatched_set
        } else {
            &store.dispatched_remove
        };
        callback.arm();
        {
            let mut first = std::pin::pin!(async {
                match operation {
                    "create" => fs.open("/target", "wx", 0).await.map(drop),
                    "copy" => fs.rename("/source", "/target").await,
                    "unlink" => fs.unlink("/target").await,
                    _ => fs.rename("/target", "/elsewhere").await,
                }
            });
            assert_pending_once(first.as_mut()).await;
            callback.entered.notified().await;
        }
        // An unrelated name must not have to finish the interrupted call.
        fs.write_file("/other", b"independent").await.unwrap();
        let mut replacement = std::pin::pin!(fs.rename("/winner", "/target"));
        assert_pending_once(replacement.as_mut()).await;
        callback.resume.notify_one();
        replacement.await.unwrap();
        assert_eq!(store.bytes("target").unwrap(), b"kept");
        assert_eq!(store.bytes("winner"), None);
    }
}

#[tokio::test]
async fn cancelled_unlink_orphans_dirty_handle_before_rmdir_or_save() {
    for directory_first in [true, false] {
        let (store, fs) = setup();
        fs.mkdir("/dir", Default::default()).await.unwrap();
        store.put("dir:file", b"old");
        let handle = fs.open("/dir/file", "r+", 0).await.unwrap();
        let ino = fs.stat("/dir/file").await.unwrap().ino;
        handle.write(b"new", Some(0)).await.unwrap();
        store.dispatched_remove.arm();
        {
            let mut unlink = std::pin::pin!(fs.unlink("/dir/file"));
            assert_pending_once(unlink.as_mut()).await;
            store.dispatched_remove.entered.notified().await;
        }
        let mut first = std::pin::pin!(async {
            if directory_first {
                fs.rmdir("/dir").await
            } else {
                handle.sync().await
            }
        });
        assert_pending_once(first.as_mut()).await;
        let mut open = std::pin::pin!(fs.open("/dir/file", "r+", 0));
        assert_pending_once(open.as_mut()).await;
        store.dispatched_remove.resume.notify_one();
        first.await.unwrap();
        let Err(error) = open.await else {
            panic!("opened the unlinked buffer");
        };
        assert_eq!(error.code, ErrorCode::Enoent);
        if !directory_first {
            fs.rmdir("/dir").await.unwrap();
        }
        assert_eq!(read_handle(&handle, 3).await, b"new");
        handle.close().await.unwrap();
        assert_eq!(store.bytes("dir:file"), None);
        assert_eq!(fs.stat("/dir").await.unwrap_err().code, ErrorCode::Enoent);
        fs.mkdir("/dir", Default::default()).await.unwrap();
        fs.write_file("/dir/file", b"fresh").await.unwrap();
        assert_ne!(fs.stat("/dir/file").await.unwrap().ino, ino);
    }
}

#[tokio::test]
async fn cancelled_unlink_that_fails_keeps_dirty_bytes_and_metadata() {
    let (store, fs) = setup();
    store.put("file", b"old");
    let handle = fs.open("/file", "r+", 0).await.unwrap();
    handle.write(b"new", Some(0)).await.unwrap();
    let ino = fs.stat("/file").await.unwrap().ino;
    store.held_remove.arm();
    {
        let mut unlink = std::pin::pin!(fs.unlink("/file"));
        assert_pending_once(unlink.as_mut()).await;
        store.held_remove.entered.notified().await;
    }
    store
        .fail_next_remove
        .store(true, std::sync::atomic::Ordering::SeqCst);
    store.held_remove.resume.notify_one();
    handle.close().await.unwrap();
    assert_eq!(store.bytes("file").unwrap(), b"new");
    assert_eq!(fs.stat("/file").await.unwrap().ino, ino);
}

#[tokio::test]
async fn cancelled_rename_removal_moves_dirty_source_before_close_or_destination_open() {
    let (store, fs) = setup();
    store.put("from", b"old");
    let handle = fs.open("/from", "r+", 0).await.unwrap();
    handle.write(b"new", Some(0)).await.unwrap();
    let ino = fs.stat("/from").await.unwrap().ino;
    store.dispatched_remove.arm();
    {
        let mut moving = std::pin::pin!(fs.rename("/from", "/to"));
        assert_pending_once(moving.as_mut()).await;
        store.dispatched_remove.entered.notified().await;
    }
    let mut destination = std::pin::pin!(fs.open("/to", "r", 0));
    assert_pending_once(destination.as_mut()).await;
    let mut close = std::pin::pin!(handle.close());
    assert_pending_once(close.as_mut()).await;
    store.dispatched_remove.resume.notify_one();
    let (destination, ()) = tokio::try_join!(destination, close).unwrap();
    assert_eq!(read_handle(&destination, 3).await, b"new");
    destination.close().await.unwrap();
    assert_eq!(store.bytes("from"), None);
    assert_eq!(store.bytes("to").unwrap(), b"new");
    assert_eq!(fs.stat("/to").await.unwrap().ino, ino);
}

#[tokio::test]
async fn failed_cancelled_source_removal_keeps_a_closed_dirty_source_retryable() {
    let (store, fs) = setup();
    store.put("from", b"old");
    let handle = fs.open("/from", "r+", 0).await.unwrap();
    handle.write(b"new", Some(0)).await.unwrap();
    let ino = fs.stat("/from").await.unwrap().ino;
    store.fail_next_set();
    handle.close().await.unwrap_err();

    store.held_remove.arm();
    {
        let mut moving = std::pin::pin!(fs.rename("/from", "/to"));
        assert_pending_once(moving.as_mut()).await;
        store.held_remove.entered.notified().await;
    }
    // Only the copy has committed. The source still owes a save.
    assert_eq!(store.bytes("to").unwrap(), b"new");
    assert_eq!(store.bytes("from").unwrap(), b"old");
    store
        .fail_next_remove
        .store(true, std::sync::atomic::Ordering::SeqCst);
    store.held_remove.resume.notify_one();
    handle.close().await.unwrap();
    assert_eq!(store.bytes("from").unwrap(), b"new");
    assert_eq!(fs.stat("/from").await.unwrap().ino, ino);
    assert_ne!(fs.stat("/to").await.unwrap().ino, ino);
}

#[tokio::test]
async fn cancelled_rename_copy_orphans_old_destination_only_on_success() {
    let (store, fs) = setup();
    store.put("from", b"source");
    store.put("to", b"old");
    let handle = fs.open("/to", "r+", 0).await.unwrap();
    handle.write(b"new", Some(0)).await.unwrap();
    store.dispatched_set.arm();
    {
        let mut moving = std::pin::pin!(fs.rename("/from", "/to"));
        assert_pending_once(moving.as_mut()).await;
        store.dispatched_set.entered.notified().await;
    }
    let mut close = std::pin::pin!(handle.close());
    assert_pending_once(close.as_mut()).await;
    store.dispatched_set.resume.notify_one();
    close.await.unwrap();
    // The copy committed, but cancellation never dispatched source removal.
    assert_eq!(store.bytes("from").unwrap(), b"source");
    assert_eq!(store.bytes("to").unwrap(), b"source");
}

#[test]
fn cancelled_save_drains_while_the_origin_runtime_is_alive_but_idle() {
    check_idle_origin(DelayedMutation::InlineSave, false);
}

#[test]
fn cancelled_dispatched_save_drains_while_the_origin_runtime_is_alive_but_idle() {
    // Spawn both on the first poll and after an earlier suspension.
    check_idle_origin(DelayedMutation::DispatchedSave, false);
    check_idle_origin(DelayedMutation::DispatchedSave, true);
}

#[test]
fn cancelled_dispatched_unlink_drains_while_the_origin_runtime_is_alive_but_idle() {
    check_idle_origin(DelayedMutation::DispatchedUnlink, false);
}

enum DelayedMutation {
    InlineSave,
    DispatchedSave,
    DispatchedUnlink,
}

fn check_idle_origin(mutation: DelayedMutation, wait_for_permit: bool) {
    let permit = Arc::new(tokio::sync::Semaphore::new(1));
    let store = MemoryStore {
        write_permit: Some(permit.clone()),
        ..Default::default()
    };
    let fs = Loopback::new(create_unstorage_driver(store.clone(), Default::default()));
    store.put("file", b"old");
    let unlink = matches!(mutation, DelayedMutation::DispatchedUnlink);
    let callback = match mutation {
        DelayedMutation::InlineSave => &store.held_set,
        DelayedMutation::DispatchedSave => &store.dispatched_set,
        DelayedMutation::DispatchedUnlink => &store.dispatched_remove,
    };
    let origin = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let handle = origin.block_on(async {
        let handle = fs.open("/file", "r+", 0).await.unwrap();
        handle.write(b"new", Some(0)).await.unwrap();
        callback.arm();
        {
            let busy = wait_for_permit.then(|| permit.try_acquire().unwrap());
            let mut operation = std::pin::pin!(async {
                if unlink {
                    fs.unlink("/file").await
                } else {
                    handle.sync().await
                }
            });
            assert_pending_once(operation.as_mut()).await;
            if let Some(busy) = busy {
                drop(busy);
                assert_pending_once(operation.as_mut()).await;
            }
            // The child itself signals entry. Cancellation must happen
            // after dispatch and before its externally controlled release.
            callback.entered.notified().await;
        }
        handle
    });
    assert_eq!(permit.available_permits(), 0);

    // Do not enter, poll or shut down the originating runtime. Its queue
    // cannot make progress while both operations run on this executor.
    let other = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    other.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let mut retry = std::pin::pin!(handle.sync());
            let mut sibling = std::pin::pin!(fs.write_file("/other", b"next"));
            assert_pending_once(retry.as_mut()).await;
            assert_pending_once(sibling.as_mut()).await;
            callback.resume.notify_one();
            tokio::try_join!(retry, sibling).unwrap();
            handle.close().await.unwrap();
        })
        .await
        .expect("cleanup depended on the idle origin runtime");
    });
    if unlink {
        assert_eq!(store.bytes("file"), None);
    } else {
        assert_eq!(store.bytes("file").unwrap(), b"new");
    }
    assert_eq!(store.bytes("other").unwrap(), b"next");
    assert_eq!(permit.available_permits(), 1);
    drop(origin);
}

#[test]
fn cancelled_provider_can_start_a_timer_and_io_after_handoff() {
    let permit = Arc::new(tokio::sync::Semaphore::new(1));
    let store = MemoryStore {
        write_permit: Some(permit.clone()),
        held_set: Arc::new(HeldSet {
            exercise_runtime: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let fs = Loopback::new(create_unstorage_driver(store.clone(), Default::default()));
    store.held_set.arm();
    {
        // Poll and abandon the caller with no runtime entered. All timer
        // and socket operations must be created by the cleanup worker.
        let mut create = std::pin::pin!(fs.open("/timed", "wx", 0o600));
        assert!(
            create
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
    }
    assert_eq!(permit.available_permits(), 0);
    store.held_set.resume.notify_one();
    let observer = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    observer.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let _released = permit.acquire().await.unwrap();
            // A panicked provider could also release its permit. Verify
            // that it committed the value and the driver applied the mode.
            assert_eq!(store.bytes("timed"), Some(Vec::new()));
            let handle = fs.open("/timed", "r", 0).await.unwrap();
            assert_eq!(handle.stat().await.unwrap().mode & 0o777, 0o600);
            handle.close().await.unwrap();
        })
        .await
        .expect("cleanup retained the provider permit");
    });
    assert_eq!(permit.available_permits(), 1);
}

#[tokio::test]
async fn cancelled_provider_call_releases_its_permit_even_with_a_parked_waiter() {
    let permit = Arc::new(tokio::sync::Semaphore::new(1));
    let store = MemoryStore {
        write_permit: Some(permit.clone()),
        ..Default::default()
    };
    let fs = Loopback::new(create_unstorage_driver(store.clone(), Default::default()));
    store.put("file", b"old");
    let handle = fs.open("/file", "r+", 0).await.unwrap();
    handle.write(b"new", Some(0)).await.unwrap();
    store.dispatched_set.arm();
    {
        let mut sync = std::pin::pin!(handle.sync());
        assert_pending_once(sync.as_mut()).await;
        store.dispatched_set.entered.notified().await;
    }
    assert_eq!(permit.available_permits(), 0);
    // Park a matching waiter while the callback is suspended. Leave it
    // unpolled until after an unrelated write completes.
    let mut retry = std::pin::pin!(handle.datasync());
    assert_pending_once(retry.as_mut()).await;
    let mut sibling = std::pin::pin!(fs.write_file("/other", b"next"));
    assert_pending_once(sibling.as_mut()).await;
    store.dispatched_set.resume.notify_one();
    sibling.await.unwrap();
    assert_eq!(store.bytes("file").unwrap(), b"new");
    assert_eq!(store.bytes("other").unwrap(), b"next");
    assert_eq!(permit.available_permits(), 1);
    retry.await.unwrap();
    handle.close().await.unwrap();
}

#[tokio::test]
async fn successful_cancelled_last_close_releases_its_buffer_without_a_retry() {
    let (store, fs) = setup();
    store.put("file", b"old");
    let handle = fs.open("/file", "r+", 0).await.unwrap();
    handle.write(b"new", Some(0)).await.unwrap();
    store.held_set.arm();
    {
        let mut closing = std::pin::pin!(handle.close());
        assert_pending_once(closing.as_mut()).await;
        store.held_set.entered.notified().await;
    }
    store.held_set.resume.notify_one();
    // A metadata operation fences the callback without opening the file.
    fs.chmod("/file", 0o600).await.unwrap();
    assert_eq!(store.bytes("file").unwrap(), b"new");
    store.held_get.arm();
    let mut reopening = std::pin::pin!(fs.open("/file", "r", 0));
    assert_pending_once(reopening.as_mut()).await;
    store.held_get.entered.notified().await;
    store.held_get.resume.notify_one();
    let again = reopening.await.unwrap();
    assert_eq!(read_handle(&again, 3).await, b"new");
    // An acknowledged write must not be submitted again by either close.
    store.fail_next_set();
    again.close().await.unwrap();
    handle.close().await.unwrap();
}

#[tokio::test]
async fn dropping_the_driver_releases_an_unresolved_provider_call() {
    let permit = Arc::new(tokio::sync::Semaphore::new(1));
    let store = MemoryStore {
        write_permit: Some(permit.clone()),
        ..Default::default()
    };
    store.held_set.arm();
    {
        let fs = Loopback::new(create_unstorage_driver(store.clone(), Default::default()));
        {
            let mut create = std::pin::pin!(fs.open("/file", "wx", 0));
            assert_pending_once(create.as_mut()).await;
            store.held_set.entered.notified().await;
        }
        assert_eq!(permit.available_permits(), 0);
    }
    // The provider is never resumed. The driver must release its future.
    let _released = permit.acquire().await.unwrap();
    assert_eq!(store.bytes("file"), None);
}

#[tokio::test]
async fn cancelled_dispatched_save_cannot_overtake_rename_unlink_or_a_newer_save() {
    for operation in ["replace", "move", "unlink", "save"] {
        let (store, fs) = setup();
        store.put("file", b"init");
        store.put("other", b"replacement");
        let handle = fs.open("/file", "r+", 0).await.unwrap();
        handle.write(b"late", Some(0)).await.unwrap();
        store.dispatched_set.arm();
        {
            let mut sync = std::pin::pin!(handle.sync());
            assert_pending_once(sync.as_mut()).await;
            store.dispatched_set.entered.notified().await;
        }
        // Cancelling a second waiter must not drop the retained callback.
        {
            let mut retry = std::pin::pin!(handle.datasync());
            assert_pending_once(retry.as_mut()).await;
        }
        if operation == "save" {
            handle.write(b"last", Some(0)).await.unwrap();
        }
        let mut pending = std::pin::pin!(async {
            match operation {
                "replace" => fs.rename("/other", "/file").await,
                "move" => fs.rename("/file", "/moved").await,
                "unlink" => fs.unlink("/file").await,
                _ => handle.sync().await,
            }
        });
        assert_pending_once(pending.as_mut()).await;
        assert_eq!(store.bytes("file").unwrap(), b"init");
        store.dispatched_set.resume.notify_one();
        pending.await.unwrap();
        handle.close().await.unwrap();
        match operation {
            "replace" => {
                assert_eq!(store.bytes("file").unwrap(), b"replacement");
                assert_eq!(store.bytes("other"), None);
            }
            "move" => {
                assert_eq!(store.bytes("file"), None);
                assert_eq!(store.bytes("moved").unwrap(), b"late");
            }
            "unlink" => assert_eq!(store.bytes("file"), None),
            _ => assert_eq!(store.bytes("file").unwrap(), b"last"),
        }
    }
}

#[tokio::test]
async fn cancelled_save_keeps_the_current_buffer_for_sync_and_last_close() {
    use std::sync::atomic::Ordering;

    for sync_again in [false, true] {
        let (store, fs) = setup();
        fs.write_file("/f", b"old").await.unwrap();
        let handle = fs.open("/f", "r+", 0).await.unwrap();
        handle.write(b"new", Some(0)).await.unwrap();
        store.held_set.armed.store(true, Ordering::SeqCst);
        let writer = handle.clone();
        let pending = tokio::spawn(async move { writer.sync().await });
        store.held_set.entered.notified().await;
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        assert_eq!(store.bytes("f").unwrap(), b"old");
        store.held_set.resume.notify_one();
        if sync_again {
            handle.sync().await.unwrap();
            assert_eq!(store.bytes("f").unwrap(), b"new");
        }
        handle.close().await.unwrap();
        assert_eq!(store.bytes("f").unwrap(), b"new");
    }
}

#[tokio::test]
async fn overlapping_flushes_of_one_file_reach_the_store_in_order() {
    let (store, fs) = setup();
    fs.write_file("/f", b"....").await.expect("write");
    let first = fs.open("/f", "r+", 0).await.expect("open first");
    let second = fs.open("/f", "r+", 0).await.expect("open second");
    first.write(b"old.", Some(0)).await.expect("older write");

    // The older save is on its way to the store when the newer one starts.
    store
        .held_set
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let syncing = first.clone();
    let older = tokio::spawn(async move { syncing.sync().await });
    store.held_set.entered.notified().await;
    second.write(b"new!", Some(0)).await.expect("newer write");
    let syncing = second.clone();
    let newer = tokio::spawn(async move { syncing.sync().await });
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    // The newer save has not overtaken the older one.
    assert_eq!(store.bytes("f"), Some(b"....".to_vec()));
    assert!(!newer.is_finished());
    store.held_set.resume.notify_one();
    older.await.expect("join older").expect("older sync");
    newer.await.expect("join newer").expect("newer sync");
    // Both syncs succeeded, so the store holds the latest contents.
    assert_eq!(store.bytes("f"), Some(b"new!".to_vec()));
    first.close().await.expect("close first");
    second.close().await.expect("close second");
    assert_eq!(store.bytes("f"), Some(b"new!".to_vec()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opens_racing_the_last_close_share_one_buffer_and_lose_no_write() {
    const TASKS: usize = 4;
    const ROUNDS: usize = 4000;
    let (store, fs) = setup();
    let fs = Arc::new(fs);
    fs.write_file("/f", &vec![0; TASKS * ROUNDS])
        .await
        .expect("write");
    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let fs = Arc::clone(&fs);
        tasks.push(tokio::spawn(async move {
            for round in 0..ROUNDS {
                // Each open may find the buffer another task is closing.
                let handle = fs.open("/f", "r+", 0).await.expect("open");
                let offset = (round * TASKS + task) as u64;
                handle.write(&[1], Some(offset)).await.expect("write");
                handle.close().await.expect("close");
            }
        }));
    }
    for task in tasks {
        task.await.expect("join");
    }
    let stored = store.bytes("f").expect("stored");
    let lost = stored.iter().filter(|byte| **byte == 0).count();
    assert_eq!(lost, 0, "{lost} acknowledged writes are missing");
    assert_eq!(read(&fs, "/f").await, stored);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_never_lands_on_a_buffer_the_last_close_dropped() {
    const TASKS: usize = 3;
    const ROUNDS: usize = 40;
    // Many short trials: the tasks collide most when they start together.
    for trial in 0..800 {
        let (_store, fs) = setup();
        let fs = Arc::new(fs);
        fs.write_file("/f", &[0; TASKS]).await.expect("write");
        let start = Arc::new(tokio::sync::Barrier::new(TASKS));
        let mut tasks = Vec::new();
        for task in 0..TASKS {
            let (fs, start) = (Arc::clone(&fs), Arc::clone(&start));
            tasks.push(tokio::spawn(async move {
                start.wait().await;
                for round in 0..ROUNDS {
                    // This open may find the buffer another task is closing.
                    let writer = fs.open("/f", "r+", 0).await.expect("open");
                    let tag = [round as u8 + 1];
                    writer.write(&tag, Some(task as u64)).await.expect("write");
                    // While it is open, every other open shares its buffer
                    // and so sees the write before any save.
                    let reader = fs.open("/f", "r", 0).await.expect("open again");
                    let mut seen = [0];
                    reader
                        .read(&mut seen, Some(task as u64))
                        .await
                        .expect("read");
                    assert_eq!(
                        seen, tag,
                        "trial {trial} round {round}: a second buffer for one file"
                    );
                    reader.close().await.expect("close reader");
                    writer.close().await.expect("close writer");
                }
            }));
        }
        for task in tasks {
            task.await.expect("join");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_first_stats_agree_on_one_inode_per_path() {
    const TASKS: usize = 8;
    const PATHS: usize = 200;
    let (store, fs) = setup();
    for index in 0..PATHS {
        store.put(&format!("f{index}"), b"x");
    }
    let fs = Arc::new(fs);
    let start = Arc::new(tokio::sync::Barrier::new(TASKS));
    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let (fs, start) = (Arc::clone(&fs), Arc::clone(&start));
        tasks.push(tokio::spawn(async move {
            start.wait().await;
            let mut seen = vec![0; PATHS];
            // Every task meets the others on a different path first.
            for step in 0..PATHS {
                let index = (step + task * PATHS / TASKS) % PATHS;
                seen[index] = fs.stat(&format!("/f{index}")).await.expect("stat").ino;
            }
            seen
        }));
    }
    let mut seen = Vec::new();
    for task in tasks {
        seen.push(task.await.expect("join"));
    }
    for other in &seen[1..] {
        assert_eq!(other, &seen[0], "two inode numbers for one path");
    }
    let distinct = seen[0]
        .iter()
        .collect::<std::collections::HashSet<_>>()
        .len();
    assert_eq!(distinct, PATHS, "one inode number for two paths");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_attribute_updates_are_applied_whole_and_none_is_lost() {
    const ROUNDS: i64 = 20_000;
    let (store, fs) = setup();
    store.put("f", b"x");
    let fs = Arc::new(fs);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // One task sets both times to one value, another only the mode.
    let times = {
        let fs = Arc::clone(&fs);
        tokio::spawn(async move {
            for round in 1..=ROUNDS {
                fs.utimes("/f", round, round).await.expect("utimes");
                // Only this task sets the times: a mode change working
                // from an older copy must not put the old ones back.
                let stats = fs.stat("/f").await.expect("stat");
                assert_eq!((stats.atime_ms, stats.mtime_ms), (round, round));
            }
        })
    };
    let modes = {
        let fs = Arc::clone(&fs);
        tokio::spawn(async move {
            for round in 1..=ROUNDS {
                let mode = 0o400 | (round as u32 % 0o100);
                fs.chmod("/f", mode).await.expect("chmod");
                // Only this task sets the mode.
                let stats = fs.stat("/f").await.expect("stat");
                assert_eq!(stats.mode & 0o777, mode, "a mode change was lost");
            }
        })
    };
    let reader = {
        let (fs, done) = (Arc::clone(&fs), Arc::clone(&done));
        tokio::spawn(async move {
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let stats = fs.stat("/f").await.expect("stat");
                assert_eq!(
                    stats.atime_ms, stats.mtime_ms,
                    "a stat saw half of one utimes"
                );
                tokio::task::yield_now().await;
            }
        })
    };
    let times = times.await;
    let modes = modes.await;
    // Stop the reader before reporting, or a failure would leave it
    // running.
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    reader.await.expect("join reader");
    times.expect("join times");
    modes.expect("join modes");

    // Neither task's last update was overwritten by the other's.
    let stats = fs.stat("/f").await.expect("stat");
    assert_eq!((stats.atime_ms, stats.mtime_ms), (ROUNDS, ROUNDS));
    assert_eq!(stats.mode & 0o777, 0o400 | (ROUNDS as u32 % 0o100));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renames_racing_other_table_changes_lose_nothing() {
    const NESTED: usize = 20;
    const CHURN_TASKS: usize = 3;
    const CHURN: usize = 300;
    const RENAMES: usize = 100;
    let (store, fs) = setup();
    let fs = Arc::new(fs);
    fs.mkdir("/a", Default::default()).await.expect("mkdir");
    let mut before = Vec::new();
    for index in 0..NESTED {
        let path = format!("/a/n{index}");
        let mode = 0o700 | index as u32;
        fs.mkdir(
            &path,
            MkdirOptions {
                recursive: false,
                mode: Some(mode),
            },
        )
        .await
        .expect("mkdir nested");
        before.push((fs.stat(&path).await.expect("stat nested").ino, mode));
    }
    fs.write_file("/a/file", b"1234").await.expect("write");
    let handle = fs.open("/a/file", "r+", 0).await.expect("open");
    handle.write(b"56", Some(4)).await.expect("grow");

    let mut tasks = Vec::new();
    {
        let fs = Arc::clone(&fs);
        tasks.push(tokio::spawn(async move {
            for _ in 0..RENAMES {
                fs.rename("/a", "/b").await.expect("rename there");
                fs.rename("/b", "/a").await.expect("rename back");
            }
        }));
    }
    for task in 0..CHURN_TASKS {
        let fs = Arc::clone(&fs);
        tasks.push(tokio::spawn(async move {
            for index in 0..CHURN {
                // Each of these changes a table the rename is moving
                // paths in.
                let directory = format!("/other{task}x{index}");
                let mode = 0o500 | (index as u32 % 0o100);
                fs.mkdir(
                    &directory,
                    MkdirOptions {
                        recursive: false,
                        mode: Some(mode),
                    },
                )
                .await
                .expect("mkdir other");
                let file = format!("/file{task}x{index}");
                let handle = fs.open(&file, "w", 0o640).await.expect("create");
                handle.write(b"x", None).await.expect("write");
                handle.close().await.expect("close");
                if index % 3 == 0 {
                    fs.unlink(&file).await.expect("unlink");
                }
            }
        }));
    }
    for task in tasks {
        task.await.expect("join");
    }

    for task in 0..CHURN_TASKS {
        for index in 0..CHURN {
            let stats = fs
                .stat(&format!("/other{task}x{index}"))
                .await
                .expect("a directory made during the renames is gone");
            assert_eq!(stats.mode & 0o777, 0o500 | (index as u32 % 0o100));
            let file = fs.stat(&format!("/file{task}x{index}")).await;
            if index % 3 == 0 {
                assert_eq!(file.expect_err("unlinked").code, ErrorCode::Enoent);
            } else {
                assert_eq!(file.expect("file").mode & 0o777, 0o640);
            }
        }
    }
    // The renamed tree kept its inode numbers and modes under its name.
    for (index, (ino, mode)) in before.into_iter().enumerate() {
        let stats = fs.stat(&format!("/a/n{index}")).await.expect("nested");
        assert_eq!((stats.ino, stats.mode & 0o777), (ino, mode));
    }
    assert_eq!(
        fs.stat("/b").await.expect_err("old name").code,
        ErrorCode::Enoent
    );
    // The open file followed every rename with its unsaved bytes.
    assert_eq!(fs.stat("/a/file").await.expect("stat open").size, 6);
    handle.close().await.expect("close");
    assert_eq!(store.bytes("a:file"), Some(b"123456".to_vec()));
    assert_eq!(store.bytes("b:file"), None);
}

#[tokio::test]
async fn rename_preserves_inodes_across_a_large_prefix_range() {
    let (_, fs) = setup();
    fs.mkdir("/dir", Default::default()).await.unwrap();
    let mut expected = Vec::new();
    for i in (0..97).rev() {
        let path = format!("/dir/d{i:02}");
        fs.mkdir(&path, Default::default()).await.unwrap();
        expected.push((i, fs.stat(&path).await.unwrap().ino));
    }
    fs.rename("/dir", "/renamed").await.unwrap();
    for (i, ino) in expected {
        let old = format!("/dir/d{i:02}");
        assert_eq!(fs.stat(&old).await.unwrap_err().code, ErrorCode::Enoent);
        let new = format!("/renamed/d{i:02}");
        assert_eq!(fs.stat(&new).await.unwrap().ino, ino, "{new}");
    }
}

#[tokio::test]
async fn rename_moves_what_is_inside_and_leaves_lookalike_siblings() {
    let (_store, fs) = setup();
    let mut inodes = HashMap::new();
    for path in [
        "/a", "/a/x", "/a/x/y", "/a-x", "/a.x", "/a0", "/ab", "/ab/x",
    ] {
        fs.mkdir(path, Default::default()).await.expect("mkdir");
        inodes.insert(path, fs.stat(path).await.expect("stat").ino);
    }
    fs.rename("/a", "/z").await.expect("rename");
    for (old, new) in [("/a", "/z"), ("/a/x", "/z/x"), ("/a/x/y", "/z/x/y")] {
        assert_eq!(
            fs.stat(old).await.expect_err("moved away").code,
            ErrorCode::Enoent
        );
        let stats = fs.stat(new).await.expect("moved");
        assert!(stats.is_directory());
        assert_eq!(stats.ino, inodes[old], "{old} was renumbered");
    }
    for sibling in ["/a-x", "/a.x", "/a0", "/ab", "/ab/x"] {
        let stats = fs.stat(sibling).await.expect("sibling stays");
        assert!(stats.is_directory());
        assert_eq!(stats.ino, inodes[sibling], "{sibling} was renumbered");
    }
    let mut names = fs
        .readdir("/")
        .await
        .expect("readdir")
        .into_iter()
        .map(|entry| entry.name)
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, ["a-x", "a.x", "a0", "ab", "z"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_files_open_at_once_each_keep_one_buffer() {
    const TASKS: usize = 4;
    // More files than the open-file table has buckets.
    const FILES: usize = 600;
    let (store, fs) = setup();
    let fs = Arc::new(fs);
    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let fs = Arc::clone(&fs);
        tasks.push(tokio::spawn(async move {
            let mut handles = Vec::new();
            for index in 0..FILES {
                let path = format!("/t{task}x{index}");
                let handle = fs.open(&path, "w+", 0o644).await.expect("create");
                let tag = format!("{task}:{index}");
                handle.write(tag.as_bytes(), Some(0)).await.expect("write");
                handles.push((path, tag, handle));
            }
            for (path, tag, handle) in handles {
                // A second open shares the buffer, so it reads bytes the
                // store has not been given.
                let again = fs.open(&path, "r", 0).await.expect("open again");
                assert_eq!(read_handle(&again, tag.len()).await, tag.as_bytes());
                again.close().await.expect("close again");
                handle.close().await.expect("close");
            }
        }));
    }
    for task in tasks {
        task.await.expect("join");
    }
    for task in 0..TASKS {
        for index in 0..FILES {
            assert_eq!(
                store.bytes(&format!("t{task}x{index}")),
                Some(format!("{task}:{index}").into_bytes())
            );
        }
    }
}

#[tokio::test]
async fn writes_through_a_handle_stamp_the_file_under_its_current_name() {
    let (_store, fs) = setup();
    fs.write_file("/f", b"aaaa").await.expect("write");
    let ino = fs.stat("/f").await.expect("stat").ino;
    let handle = fs.open("/f", "r+", 0).await.expect("open");
    handle.write(b"b", Some(0)).await.expect("first write");

    // Attributes set by path are the ones the handle keeps stamping.
    fs.chmod("/f", 0o600).await.expect("chmod");
    fs.utimes("/f", 1000, 2000).await.expect("utimes");
    handle.write(b"c", Some(1)).await.expect("second write");
    let stats = fs.stat("/f").await.expect("stat");
    assert_eq!((stats.ino, stats.mode & 0o777), (ino, 0o600));
    assert_eq!(stats.atime_ms, 1000);
    assert!(stats.mtime_ms > 2000 && stats.ctime_ms == stats.mtime_ms);

    // After a rename the handle stamps the new name, not the old one.
    fs.rename("/f", "/g").await.expect("rename");
    fs.utimes("/g", 3000, 4000).await.expect("utimes renamed");
    handle.write(b"d", Some(2)).await.expect("third write");
    let stats = fs.stat("/g").await.expect("stat renamed");
    assert_eq!((stats.ino, stats.mode & 0o777), (ino, 0o600));
    assert_eq!(stats.atime_ms, 3000);
    assert!(stats.mtime_ms > 4000);
    assert_eq!(
        fs.stat("/f").await.expect_err("old name").code,
        ErrorCode::Enoent
    );

    // A file created over an unlinked name starts with its own attributes.
    fs.unlink("/g").await.expect("unlink");
    fs.write_file("/g", b"new").await.expect("recreate");
    let recreated = fs.stat("/g").await.expect("stat recreated");
    assert_ne!(recreated.ino, ino);
    assert_ne!(recreated.mode & 0o777, 0o600);
    handle.close().await.expect("close");
}

#[tokio::test]
async fn an_open_does_not_keep_contents_read_before_another_buffer_was_saved() {
    let (store, fs) = setup();
    let fs = Arc::new(fs);
    fs.write_file("/f", &[0, 0]).await.expect("write");

    // The first open finds no buffer and reads the store; its answer is
    // on the way back.
    store
        .held_get
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let opening = {
        let fs = Arc::clone(&fs);
        tokio::spawn(async move { fs.open("/f", "r+", 0).await })
    };
    store.held_get.entered.notified().await;

    // Meanwhile the file is opened, written, saved and closed: its buffer
    // has come and gone.
    let other = fs.open("/f", "r+", 0).await.expect("open other");
    other.write(&[1], Some(0)).await.expect("write other");
    other.close().await.expect("close other");
    assert_eq!(store.bytes("f"), Some(vec![1, 0]));

    // The first open must not build its buffer from what it read.
    store.held_get.resume.notify_one();
    let first = opening.await.expect("join").expect("open first");
    first.write(&[1], Some(1)).await.expect("write first");
    first.close().await.expect("close first");
    assert_eq!(
        store.bytes("f"),
        Some(vec![1, 1]),
        "a saved write was undone"
    );
}

/// A write that is told Ok must be in the store once the handle's close
/// has returned, however the two race: the close either waits for the
/// write and saves it, or the write finds the handle closed. The losing
/// order needs a write to be descheduled between two adjacent statements
/// while a whole close runs, so this run guards the property without being
/// able to promise it would catch the fault.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_acknowledged_while_the_handle_closes_is_saved() {
    let (store, fs) = setup();
    let fs = Arc::new(fs);
    for round in 0..3000_u32 {
        fs.write_file("/f", &[0]).await.expect("seed");
        let handle = fs.open("/f", "r+", 0).await.expect("open");
        let start = Arc::new(tokio::sync::Barrier::new(2));
        let writer = {
            let (handle, start) = (Arc::clone(&handle), Arc::clone(&start));
            tokio::spawn(async move {
                start.wait().await;
                let mut acknowledged = 0_u8;
                for value in 1..=40_u8 {
                    match handle.write(&[value], Some(0)).await {
                        Ok(_) => acknowledged = value,
                        Err(error) => {
                            assert_eq!(error.code, ErrorCode::Ebadf);
                            break;
                        }
                    }
                    if value % 8 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
                acknowledged
            })
        };
        let closer = {
            let (handle, start) = (Arc::clone(&handle), Arc::clone(&start));
            tokio::spawn(async move {
                start.wait().await;
                for _ in 0..round % 7 {
                    std::hint::spin_loop();
                }
                handle.close().await.expect("close");
            })
        };
        let acknowledged = writer.await.expect("writer");
        closer.await.expect("closer");
        assert_eq!(
            store.bytes("f"),
            Some(vec![acknowledged]),
            "round {round}: an acknowledged write is not in the store"
        );
    }
}

/// Two calls on one handle that both write at the handle's cursor must
/// land one after the other: each loads the cursor, writes there and
/// advances it inside the entry's lock. There is no seam inside that
/// section (it never calls the store), so this is a stress run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cursor_writes_racing_on_one_handle_each_land_at_their_own_offset() {
    const TASKS: usize = 4;
    const WRITES: usize = 2000;
    let (store, fs) = setup();
    // Already full length, so the writes only fill it in and a missing
    // one shows as a byte left at zero.
    fs.write_file("/f", &vec![0; TASKS * WRITES])
        .await
        .expect("seed");
    let handle = fs.open("/f", "r+", 0).await.expect("open");
    let start = Arc::new(tokio::sync::Barrier::new(TASKS));
    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let (handle, start) = (Arc::clone(&handle), Arc::clone(&start));
        tasks.push(tokio::spawn(async move {
            start.wait().await;
            for _ in 0..WRITES {
                handle.write(&[task as u8 + 1], None).await.expect("write");
            }
        }));
    }
    for task in tasks {
        task.await.expect("join");
    }
    handle.close().await.expect("close");
    let stored = store.bytes("f").expect("stored");
    assert_eq!(
        stored.len(),
        TASKS * WRITES,
        "cursor writes landed on top of each other"
    );
    for task in 0..TASKS {
        let landed = stored
            .iter()
            .filter(|byte| **byte == task as u8 + 1)
            .count();
        assert_eq!(landed, WRITES, "task {task} lost cursor writes");
    }
}

/// Measures an in-memory provider, key filtering and directory construction.
/// Seeding is outside the timed region.
///
/// `./scripts/cargo-shared test --locked --release -p mount-rs-kv --test driver benchmark_directory_listing -- --ignored --nocapture`
#[tokio::test]
#[ignore = "benchmark: wide and nested key listings"]
async fn benchmark_directory_listing() {
    for (shape, count, nested) in [
        ("small", 8, false),
        ("wide", 1_000, false),
        ("wide", 10_000, false),
        ("nested", 10_000, true),
    ] {
        let (store, fs) = setup();
        for index in 0..count {
            let name = if nested {
                format!("sub:leaf{index:05}")
            } else {
                format!("file{index:05}")
            };
            store.put(&name, b"x");
        }

        for bounded in [false, true] {
            let mut samples = Vec::new();
            let batch = if count < 100 { 1_000 } else { 1 };
            for run in 0..10 {
                let start = std::time::Instant::now();
                for _ in 0..batch {
                    let entries = if bounded {
                        fs.readdir_bounded("/", count).await
                    } else {
                        fs.readdir("/").await
                    }
                    .expect("listing");
                    assert_eq!(entries.len(), if nested { 1 } else { count });
                    std::hint::black_box(entries);
                }
                if run != 0 {
                    samples.push(start.elapsed() / batch);
                }
            }
            samples.sort_unstable();
            println!(
                "{shape} keys={count} bounded={bounded} median={:?}",
                samples[samples.len() / 2]
            );
        }
    }
}
