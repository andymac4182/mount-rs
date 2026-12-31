use super::*;

#[tokio::test]
async fn reclaim_waits_for_a_flush_that_already_took_the_pending_batch() {
    let backing = Backing::new();
    let (_dir, cache, store) = fixture(backing.clone());
    store.prepare_concurrent_backing().await.unwrap();
    let id = store.put(b"pending").await.unwrap();
    let (resume, parked) = tokio::sync::oneshot::channel();
    let mut flush = Box::pin(store.flush_covering(async {
        parked.await.unwrap();
        backing.flush().await
    }));
    let mut delete = store.delete(&id);
    std::future::poll_fn(|cx| {
        assert!(flush.as_mut().poll(cx).is_pending());
        assert!(delete.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert!(backing.bytes.lock().unwrap().contains_key(&id));
    resume.send(()).unwrap();
    flush.await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), delete)
        .await
        .unwrap()
        .unwrap();
    cache.shutdown().await;
    assert_eq!(cache.usage(), (0, 0, 0));
    assert!(store.get(&id).await.is_err());
}

#[tokio::test]
async fn reclaim_covers_a_put_visible_before_its_acknowledgement() {
    let backing = ParkingBacking::new(true);
    let (_dir, cache, store) = parking_fixture(backing.clone());
    store.prepare_concurrent_backing().await.unwrap();
    let mut put = store.put(b"late");
    // ParkingBacking yields both before and after making the bytes
    // visible. Stop polling the put as soon as the provider contains it.
    while backing.inner.bytes.lock().unwrap().is_empty() {
        poll_read(&mut put).await;
    }
    let id = backing
        .inner
        .bytes
        .lock()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    assert!(store.publication.try_write().is_none());
    let mut delete = store.delete(&id);
    poll_read(&mut delete).await;
    assert_eq!(put.await.unwrap(), id);
    delete.await.unwrap();
    store.flush().await.unwrap();
    cache.shutdown().await;
    assert_eq!(cache.usage(), (0, 0, 0));
    assert!(store.get(&id).await.is_err());
}

#[tokio::test]
async fn failed_catalog_removal_does_not_delete_the_authoritative_copy() {
    let backing = Backing::new();
    let (dir, cache, store) = fixture(backing.clone());
    store.prepare_concurrent_backing().await.unwrap();
    let id = backing.put(b"durable").await.unwrap();
    let scope = store.current().unwrap();
    cache.insert(&scope, &id, b"durable", store.policy).unwrap();
    drop(store);
    drop(cache);
    let config = LocalCacheConfig {
        directory: dir.path().join("cache"),
        memory_bytes: 0,
        disk_bytes: 16384,
        max_entries: 128,
        max_blob_bytes: 4096,
    };
    let path = config.directory.join("blocks.sqlite");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER stop BEFORE DELETE ON blocks BEGIN SELECT RAISE(ABORT, 'test'); END;",
        )
        .unwrap();
    let open = || {
        let local = LocalCache::new(config.clone()).unwrap();
        CachedBlockStore::new(
            backing.clone(),
            local,
            scope.identity.clone(),
            IntegrityPolicy::Sha256Prefixed,
        )
    };
    let store = open();
    store.prepare_concurrent_backing().await.unwrap();
    assert!(store.delete(&id).await.is_err());
    assert_eq!(store.cache.usage(), (0, 7 + 80, 1));
    assert_eq!(backing.get(&id).await.unwrap(), b"durable");
    drop(store);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER stop")
        .unwrap();
    let store = open();
    store.prepare_concurrent_backing().await.unwrap();
    store.delete(&id).await.unwrap();
    assert!(backing.get(&id).await.is_err());
    drop(store);
    assert_eq!(open().cache.usage(), (0, 0, 0));
}

#[tokio::test]
async fn a_damaged_inline_record_is_fetched_again_then_served_locally() {
    let backing = Backing::new();
    let (dir, cache, store) = fixture_with_memory(backing.clone(), 0);
    store.prepare_concurrent_backing().await.unwrap();
    let id = backing.put(b"refetch").await.unwrap();
    let scope = store.current().unwrap();
    cache.insert(&scope, &id, b"refetch", store.policy).unwrap();
    drop(store);
    drop(cache);
    let config = LocalCacheConfig {
        directory: dir.path().join("cache"),
        memory_bytes: 0,
        disk_bytes: 16384,
        max_entries: 128,
        max_blob_bytes: 4096,
    };
    rusqlite::Connection::open(config.directory.join("blocks.sqlite"))
        .unwrap()
        .execute_batch("UPDATE blocks SET v=zeroblob(length(v))")
        .unwrap();
    let local = LocalCache::new(config).unwrap();
    let store = CachedBlockStore::new(
        backing.clone(),
        local.clone(),
        scope.identity.clone(),
        IntegrityPolicy::Sha256Prefixed,
    );
    store.prepare_concurrent_backing().await.unwrap();
    assert_eq!(store.get(&id).await.unwrap(), b"refetch");
    local.shutdown().await;
    assert_eq!(store.get(&id).await.unwrap(), b"refetch");
    assert_eq!(local.disk_integrity_failures(), 1);
    assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
    assert_eq!(store.metrics().snapshot().local_hits, 1);
}
