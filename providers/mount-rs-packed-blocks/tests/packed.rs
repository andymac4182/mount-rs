use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt;
use mount_rs_core::ErrorCode;
use mount_rs_core::storage::{BlockId, BlockInput, BlockRead, BlockStore, SharedBlockWriter};
use mount_rs_object_store_blocks::ObjectStoreBlockStore;
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};

fn open(backend: Arc<dyn ObjectStore>) -> PackedBlockStore {
    PackedBlockStore::new(backend, "test", false, PackOptions::default()).unwrap()
}

#[tokio::test]
async fn staging_flush_reopen_identity_and_dedup() {
    let backend = Arc::new(InMemory::new());
    let writer = open(backend.clone());
    let raw = ObjectStoreBlockStore::new(backend.clone(), "raw", false).unwrap();
    let id = writer.put(b"immutable").await.unwrap();
    assert_eq!(id, raw.put(b"immutable").await.unwrap());
    assert!(writer.uses_sha256_block_ids());
    assert!(!writer.durable());
    assert!(!writer.put_includes_flush_barrier());
    assert_eq!(writer.clone().get(&id).await.unwrap(), b"immutable");
    assert_eq!(
        writer.get_for_migration(&id).await.unwrap_err().code,
        ErrorCode::Enoent
    );
    assert_eq!(writer.stats().pending_bytes, 9);
    assert_eq!(writer.stats().pack_puts, 0);
    let empty = writer.put(b"").await.unwrap();
    let again = writer.put(b"immutable").await.unwrap();
    assert_eq!(again, id);
    assert_eq!(writer.stats().pending_blocks, 2);
    writer.flush().await.unwrap();
    let binding = writer.prepare_concurrent_backing().await.unwrap();
    let reader = open(backend.clone());
    reader.verify_concurrent_backing(binding).await.unwrap();
    assert_eq!(reader.get(&empty).await.unwrap(), Vec::<u8>::new());
    assert_eq!(reader.get_for_migration(&id).await.unwrap(), b"immutable");
    assert_eq!(writer.stats().pack_puts, 1);
    assert_eq!(writer.stats().pending_bytes, 0);
    writer.put(b"immutable").await.unwrap();
    writer.flush().await.unwrap();
    assert_eq!(writer.stats().pack_puts, 1);
    assert_eq!(writer.stats().deduplicated, 2);
    let other =
        PackedBlockStore::new(backend.clone(), "new", false, PackOptions::default()).unwrap();
    assert_eq!(
        other
            .verify_concurrent_backing(binding)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    assert_eq!(other.stats().index_puts, 0);
    assert_ne!(other.prepare_concurrent_backing().await.unwrap(), binding);
    assert_eq!(
        other
            .verify_concurrent_backing(binding)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
}

#[tokio::test]
async fn boundary_limits_and_grouped_put_order() {
    let backend = Arc::new(InMemory::new());
    let store = PackedBlockStore::new(
        backend.clone(),
        "test",
        false,
        PackOptions {
            target_bytes: 8,
            max_members: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let inputs = [
        b"1".as_slice(),
        b"22",
        b"333",
        b"44444",
        b"oversized",
        b"final",
    ];
    let borrowed = inputs.map(BlockInput::Borrowed);
    let ids = store.try_put_batch(&borrowed).await.unwrap().unwrap();
    assert_eq!(store.stats().pending_bytes, 0);
    assert_eq!(store.stats().pack_puts, 4);
    let reader = open(backend);
    for (id, input) in ids.iter().zip(inputs) {
        assert_eq!(reader.get(id).await.unwrap(), input);
    }
    let too_many = (0..4097)
        .map(|_| BlockInput::Borrowed(b""))
        .collect::<Vec<_>>();
    assert!(store.try_put_batch(&too_many).await.unwrap().is_none());
    assert_eq!(store.stats().pending_blocks, 0);
}

#[tokio::test]
async fn coalesces_neighboring_complete_verified_blocks_and_scattered_slices() {
    let backend = Arc::new(InMemory::new());
    let store = open(backend.clone());
    let a = store.put(b"abcd").await.unwrap();
    let gap = store.put(b"-").await.unwrap();
    let b = store.put(b"efgh").await.unwrap();
    let far = store.put(&vec![0xff; 8192]).await.unwrap();
    let c = store.put(b"ijkl").await.unwrap();
    store.flush().await.unwrap();
    let reader = open(backend);
    let staged = reader.put(b"pending").await.unwrap();
    let (mut one, mut two, mut three, mut four, mut five) =
        ([0; 2], [0; 2], [0; 2], [0; 1], [0; 1]);
    reader
        .read_batch(&mut [
            BlockRead {
                id: &b,
                offset: 1,
                buffer: &mut one,
            },
            BlockRead {
                id: &a,
                offset: 0,
                buffer: &mut two,
            },
            BlockRead {
                id: &c,
                offset: 2,
                buffer: &mut three,
            },
            BlockRead {
                id: &b,
                offset: 3,
                buffer: &mut four,
            },
            BlockRead {
                id: &staged,
                offset: 0,
                buffer: &mut five,
            },
        ])
        .await
        .unwrap();
    assert_eq!(
        (&one, &two, &three, &four, &five),
        (b"fg", b"ab", b"kl", b"h", b"p")
    );
    assert_eq!(reader.stats().pack_gets, 2);
    assert_eq!(reader.stats().pack_bytes_read, 4 + 1 + 4 + 4);
    assert_eq!(reader.stats().index_gets, 1);
    assert_eq!(
        reader
            .read_into(&gap, usize::MAX, &mut one)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eio
    );
    assert_eq!(
        reader
            .read_into(&far, 8191, &mut two)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eio
    );
}

#[tokio::test]
async fn spill_page_survives_reopen_and_selective_reclamation() {
    let backend = Arc::new(InMemory::new());
    let store = open(backend.clone());
    let mut ids = Vec::new();
    for i in 0..1030_u32 {
        ids.push(store.put(&i.to_le_bytes()).await.unwrap());
    }
    store.flush().await.unwrap();
    let identity = store.prepare_concurrent_backing().await.unwrap();
    let check = open(backend.clone());
    check.verify_concurrent_backing(identity).await.unwrap();
    assert_eq!(check.stats().index_gets, 1);
    assert_eq!(check.stats().pack_gets, 0);
    let reader = open(backend.clone());
    assert_eq!(reader.get(&ids[10]).await.unwrap(), 10_u32.to_le_bytes());
    assert_eq!(reader.stats().index_gets, 2);
    assert_eq!(
        reader.get(&ids[1029]).await.unwrap(),
        1029_u32.to_le_bytes()
    );
    assert_eq!(reader.stats().index_gets, 3);
    store.delete(&ids[10]).await.unwrap();
    assert_eq!(
        reader.get(&ids[10]).await.unwrap_err().code,
        ErrorCode::Enoent
    );
    let compact = store.compact().await.unwrap();
    assert_eq!(compact.packs_removed, 1);
    assert_eq!(compact.packs_written, 1);
    assert_eq!(compact.bytes_removed - compact.bytes_written, 4);
    assert!(compact.index_pages_removed >= 1);
    let reopened = open(backend.clone());
    assert_eq!(
        reopened.get(&ids[1000]).await.unwrap(),
        1000_u32.to_le_bytes()
    );
    assert_eq!(reader.get(&ids[9]).await.unwrap(), 9_u32.to_le_bytes());
    assert_eq!(
        reader.get(&ids[10]).await.unwrap_err().code,
        ErrorCode::Enoent
    );
    assert_eq!(reopened.get(&ids[11]).await.unwrap(), 11_u32.to_le_bytes());
    assert_eq!(store.compact().await.unwrap().packs_removed, 0);

    let page = backend
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .find(|meta| meta.location.as_ref().contains("/pages/"))
        .unwrap();
    backend
        .put(&page.location, b"damaged page".as_slice().into())
        .await
        .unwrap();
    assert_eq!(
        reopened.get_for_migration(&ids[11]).await.unwrap_err().code,
        ErrorCode::Eio
    );
    assert_eq!(store.compact().await.unwrap_err().code, ErrorCode::Eio);
}

#[tokio::test]
async fn rejects_invalid_scopes_limits_ids_and_corrupt_bytes() {
    let backend = Arc::new(InMemory::new());
    for prefix in ["", "/", "../bad", "no//empty", "bad/./dir", "bad\0name"] {
        assert!(
            PackedBlockStore::new(backend.clone(), prefix, false, PackOptions::default()).is_err()
        );
    }
    for target_bytes in [0, (64 << 20) + 1, usize::MAX] {
        assert!(
            PackedBlockStore::new(
                backend.clone(),
                "test",
                false,
                PackOptions {
                    target_bytes,
                    ..Default::default()
                }
            )
            .is_err()
        );
    }
    let store = open(backend.clone());
    assert_eq!(
        store
            .get(&BlockId("../catalog".into()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Einval
    );
    assert_eq!(store.stats().index_gets, 0);
    let id = store.put(b"content").await.unwrap();
    store.flush().await.unwrap();
    let objects = backend.list(None).try_collect::<Vec<_>>().await.unwrap();
    let data = &objects
        .iter()
        .find(|object| object.location.as_ref().contains("/data/"))
        .unwrap()
        .location;
    backend
        .put(data, b"MRP1contEnt".as_slice().into())
        .await
        .unwrap();
    let mut byte = [0];
    // The corrupt byte is outside the requested subrange.
    assert_eq!(
        store.read_into(&id, 0, &mut byte).await.unwrap_err().code,
        ErrorCode::Eio
    );
    store.put(b"content").await.unwrap();
    assert_eq!(store.flush().await.unwrap_err().code, ErrorCode::Eio);
    assert_eq!(store.stats().pending_bytes, 7);
    let catalog = &objects
        .iter()
        .find(|object| object.location.filename() == Some("catalog"))
        .unwrap()
        .location;
    backend
        .put(catalog, b"bad root".as_slice().into())
        .await
        .unwrap();
    assert_eq!(
        open(backend.clone()).get(&id).await.unwrap_err().code,
        ErrorCode::Eio
    );
    backend.delete(catalog).await.unwrap();
    assert_eq!(
        store.prepare_concurrent_backing().await.unwrap_err().code,
        ErrorCode::Estale
    );
}

#[tokio::test]
async fn reconciliation_requires_grace_and_all_live_roots() {
    let backend = Arc::new(InMemory::new());
    let store = open(backend.clone());
    let a = store.put(b"a").await.unwrap();
    let b = store.put(b"b").await.unwrap();
    store.flush().await.unwrap();
    let live = BTreeSet::from([a.clone()]);
    assert_eq!(
        store
            .reconcile(&live, Duration::ZERO)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Einval
    );
    let recent = store
        .reconcile(&live, Duration::from_secs(300))
        .await
        .unwrap();
    assert_eq!((recent.protected, recent.recent, recent.deleted), (1, 1, 0));
    let unknown = BTreeSet::from([BlockId(format!("b{}", "f".repeat(64)))]);
    assert_eq!(
        store
            .reconcile(&unknown, Duration::from_secs(1))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eio
    );
    assert_eq!(store.get(&b).await.unwrap(), b"b");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_local_openers_preserve_competing_publications_and_durable_identity() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("nested").join("storage");
    let open = || PackedBlockStore::open_local(&root, PackOptions::default()).unwrap();
    let first = open();
    let second = open();
    assert!(first.durable());
    let (a, b) = tokio::join!(
        first.prepare_concurrent_backing(),
        second.prepare_concurrent_backing()
    );
    let identity = a.unwrap();
    assert_eq!(identity, b.unwrap());
    let one = first.put(b"immutable A").await.unwrap();
    let two = second.put(b"immutable B").await.unwrap();
    let (a, b) = tokio::join!(first.flush(), second.flush());
    a.unwrap();
    b.unwrap();
    drop((first, second));
    let reopened = open();
    reopened.verify_concurrent_backing(identity).await.unwrap();
    assert_eq!(reopened.get(&one).await.unwrap(), b"immutable A");
    assert_eq!(reopened.get(&two).await.unwrap(), b"immutable B");
    assert_eq!(reopened.compact().await.unwrap().packs_written, 1);
    assert_eq!(open().get(&two).await.unwrap(), b"immutable B");
}

#[cfg(unix)]
#[test]
fn independent_local_writers_upload_each_pack_once_with_one_blocking_worker() {
    // The current publisher needs this worker to perform local object I/O.
    // Other clients must not occupy it waiting for the publication lock.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let open = || PackedBlockStore::open_local(dir.path(), PackOptions::default()).unwrap();
        open().prepare_concurrent_backing().await.unwrap();
        let stores = (0..8).map(|_| open()).collect::<Vec<_>>();
        let writers = stores.iter().enumerate().map(|(index, store)| async move {
            let mut ids = Vec::new();
            for round in 0..4 {
                let data = [index as u8, round];
                let id = store.put(&data).await.unwrap();
                store.flush().await.unwrap();
                ids.push((id, data));
            }
            ids
        });
        let outputs = tokio::time::timeout(
            Duration::from_secs(20),
            futures_util::future::join_all(writers),
        )
        .await
        .expect("publication waiters must leave the blocking worker available");
        for store in stores {
            let stats = store.stats();
            assert_eq!(
                (stats.pack_puts, stats.conflicts, stats.pending_blocks),
                (4, 0, 0)
            );
        }
        let reader = open();
        for (id, data) in outputs.into_iter().flatten() {
            assert_eq!(reader.get(&id).await.unwrap(), data);
        }
    });
}

#[tokio::test]
async fn grouped_small_blocks_reduce_total_requests_including_all_index_operations() {
    const COUNT: usize = 128;
    let backend = Arc::new(InMemory::new());
    let raw = ObjectStoreBlockStore::new(backend.clone(), "raw", false).unwrap();
    let packed = open(backend.clone());
    let mut ids = Vec::new();
    for i in 0..COUNT {
        let bytes = vec![i as u8; 4096];
        let id = raw.put(&bytes).await.unwrap();
        assert_eq!(packed.put(&bytes).await.unwrap(), id);
        ids.push(id);
    }
    packed.flush().await.unwrap();
    raw.flush().await.unwrap();
    let raw_puts = raw.stats().puts;
    assert_eq!(raw_puts, COUNT as u64);
    let write = packed.stats();
    assert!(write.pack_puts + write.pack_gets + write.index_puts + write.index_gets < raw_puts);
    let raw_reader = ObjectStoreBlockStore::new(backend.clone(), "raw", false).unwrap();
    let packed_reader = open(backend);
    let mut bytes = vec![vec![0_u8; 4096]; COUNT];
    for store in [
        &raw_reader as &dyn BlockStore,
        &packed_reader as &dyn BlockStore,
    ] {
        let mut ranges = bytes
            .iter_mut()
            .zip(&ids)
            .map(|(buffer, id)| BlockRead {
                id,
                buffer,
                offset: 0,
            })
            .collect::<Vec<_>>();
        store.read_batch(&mut ranges).await.unwrap();
        for (i, data) in bytes.iter_mut().enumerate() {
            assert!(data.iter().all(|byte| *byte == i as u8));
            data.fill(0xff);
        }
    }
    let read = packed_reader.stats();
    assert_eq!(read.pack_gets, 1);
    assert_eq!(read.index_gets, 1);
    assert!(read.pack_gets + read.index_gets < raw_reader.stats().gets);
}

#[tokio::test]
async fn compaction_leaves_member_bound_packs_intact() {
    let backend = Arc::new(InMemory::new());
    let store = PackedBlockStore::new(
        backend,
        "test",
        false,
        PackOptions {
            max_members: 2,
            ..Default::default()
        },
    )
    .unwrap();
    for data in [b"a", b"b", b"c", b"d"] {
        store.put(data).await.unwrap();
    }
    assert_eq!(store.stats().pack_puts, 2);
    assert_eq!(store.compact().await.unwrap().packs_written, 0);
    assert_eq!(store.stats().pack_puts, 2);
}
