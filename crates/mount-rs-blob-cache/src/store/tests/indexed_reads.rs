use super::*;

#[tokio::test]
#[ignore = "requires MOUNT_RS_CACHE_REDIS_ADDRESS pointing to an isolated Redis fixture"]
async fn indexed_reads_only_remote_skips_redis_unless_the_list_is_clipped() {
    let config = RedisConfig {
        address: std::env::var("MOUNT_RS_CACHE_REDIS_ADDRESS").unwrap(),
        username: None,
        password: None,
        namespace: format!("pair-read-{}", std::process::id()),
        ttl: Duration::from_secs(30),
        deadline: Duration::from_secs(3),
        max_reply_bytes: 1024,
        tls: None,
    };
    let backing = Backing::new();
    let id = backing.put(b"original").await.unwrap();
    let (_dir, cache, store) = fixture(backing);
    store.prepare_concurrent_backing().await.unwrap();
    let scope = store.current().unwrap();
    // Choose local to be last in the fallback order. A clipped list
    // can only suppress transport if the live Redis hint was honored.
    let peers = FixedDiscovery::new(vec![PeerId("east".into()), PeerId("west".into())], 2)
        .unwrap()
        .locate(&scope, &id)
        .await
        .unwrap();
    let local = peers[1].clone();
    let directory = |limit| {
        RedisDiscovery::new(
            config.clone(),
            peers.clone(),
            limit,
            DiscoveryMode::Directory,
        )
        .unwrap()
    };
    let writer = directory(2);
    writer.heartbeat(&local).await.unwrap();
    for limit in [2, 1] {
        writer.advertise(&scope, &id, &local).await.unwrap();
        let reader = directory(limit);
        let peer = Arc::new(TestPeer {
            bytes: Some(b"original".to_vec()),
            calls: AtomicU64::new(0),
        });
        let runtime = DistributedRuntime::new(
            reader.clone(),
            peer.clone(),
            local.clone(),
            DistributedConfig {
                max_peer_queries: limit,
                deadline: config.deadline,
                ..Default::default()
            },
        )
        .unwrap();
        // Isolate reads from the maintenance task's first heartbeat.
        let worker = runtime.worker.swap(None).and_then(Arc::into_inner).unwrap();
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        assert!(!reader.has_owner());
        let hit = store.peer_read(&runtime, &scope, &id).await;
        assert_eq!(hit.is_some(), limit == 2);
        assert_eq!(peer.calls.load(Ordering::Relaxed), u64::from(limit == 2));
        assert_eq!(reader.has_owner(), limit == 1);
        assert_eq!(reader.locate(&scope, &id).await.unwrap()[0], local);
        assert!(reader.has_owner());
        writer.withdraw(&scope, &id, &local).await.unwrap();
        // The freshly missing hint must restore the remote-first fallback.
        assert!(store.peer_read(&runtime, &scope, &id).await.is_some());
        assert_eq!(
            peer.calls.load(Ordering::Relaxed),
            u64::from(limit == 2) + 1
        );
        runtime.shutdown().await;
    }
    cache.shutdown().await;
}

#[tokio::test]
async fn indexed_reads_only_remote_fetch_leaves_redis_unstarted() {
    let local = PeerId("self".into());
    let discovery = RedisDiscovery::new(
        RedisConfig {
            address: "invalid".into(),
            username: None,
            password: None,
            namespace: "dir".into(),
            ttl: Duration::from_secs(30),
            deadline: Duration::from_secs(2),
            max_reply_bytes: 1024,
            tls: None,
        },
        vec![local.clone(), PeerId("peer".into())],
        2,
        DiscoveryMode::Directory,
    )
    .unwrap();
    let backing = Backing::new();
    let payload = vec![42; 4096];
    let id = backing.put(&payload).await.unwrap();
    let other = backing.put(b"other").await.unwrap();
    let (_dir, cache, mut store) = fixture(backing.clone());
    let peer = Arc::new(TestPeer {
        bytes: Some(payload.clone()),
        calls: AtomicU64::new(0),
    });
    let mut runtime = DistributedRuntime::new(
        discovery.clone(),
        peer.clone(),
        local,
        DistributedConfig {
            max_peer_queries: 1,
            deadline: Duration::from_secs(5),
            ..Default::default()
        },
    )
    .unwrap();
    // On this current-thread runtime the worker hasn't been polled.
    // Pause its independent heartbeat and observe both queues ourselves.
    let worker = runtime.worker.swap(None).and_then(Arc::into_inner).unwrap();
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let (ads, mut hints) = mpsc::channel(2);
    let (placements, pending) = mpsc::channel(2);
    let settings = Arc::get_mut(&mut runtime).unwrap();
    settings.advertisements = ads;
    settings.queue = placements;
    Arc::get_mut(&mut store).unwrap().distributed = Some(runtime.clone());
    store.prepare_concurrent_backing().await.unwrap();
    let (scope, hash) = store.current_hashed().unwrap();
    let key = LocalCache::key_hashed(&hash, &id);
    let _charge = cache.reserve_pending(payload.len()).unwrap();

    // A first Redis request always installs its owner before any dial.
    assert!(!discovery.has_owner());
    let op = PeerRead {
        store: &store,
        d: &runtime,
        scope: &scope,
        id: &id,
    };
    let candidate = runtime
        .read_source
        .as_ref()
        .unwrap()
        .only_remote(&runtime.local)
        .unwrap();
    assert!(
        op.try_peers(tokio::time::Instant::now(), std::iter::once(candidate))
            .await
            .is_err()
    );
    assert_eq!(peer.calls.load(Ordering::Relaxed), 0);
    assert!(store.peer_read(&runtime, &scope, &other).await.is_none());
    assert_eq!(store.metrics.cache_errors.load(Ordering::Relaxed), 1);
    assert_eq!(peer.calls.load(Ordering::Relaxed), 1);
    assert!(!discovery.has_owner());
    assert!(hints.is_empty() && pending.is_empty());

    let result = store
        .fetch(&scope, &id, &key, |bytes| {
            assert!(matches!(bytes, Cow::Borrowed(_)));
            Ok(bytes.into_owned())
        })
        .await
        .unwrap();
    assert_eq!(result, payload);
    assert_eq!(peer.calls.load(Ordering::Relaxed), 2);
    assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
    assert!(!discovery.has_owner());
    assert!(pending.is_empty());
    // The new local copy still earns its ordinary maintenance hint.
    assert_eq!(hints.try_recv().unwrap(), (scope, id));
    assert!(hints.is_empty());
    runtime.shutdown().await;
    cache.shutdown().await;
}

#[tokio::test]
async fn indexed_reads_only_remote_releases_the_table_on_cancellation() {
    struct Blocked(tokio::sync::Notify);
    #[async_trait]
    impl PeerTransport for Blocked {
        async fn get(&self, peer: &PeerId, _: &CacheScope, _: &BlockId) -> Result<Option<Vec<u8>>> {
            assert_eq!(peer.0, "remote");
            self.0.notify_one();
            std::future::pending().await
        }
        async fn put(&self, _: &PeerId, _: &CacheScope, _: &BlockId, _: &[u8]) -> Result<()> {
            unreachable!()
        }
    }
    let (_dir, cache, store) = fixture(Backing::new());
    store.prepare_concurrent_backing().await.unwrap();
    let scope = store.current().unwrap();
    let id = BlockId("unavailable".into());
    for started in [false, true] {
        let local = PeerId("local".into());
        let table = FixedDiscovery::new(vec![local.clone(), PeerId("remote".into())], 2).unwrap();
        let weak = Arc::downgrade(&table);
        let peer = Arc::new(Blocked(tokio::sync::Notify::new()));
        let runtime = DistributedRuntime::new(
            table,
            peer.clone(),
            local,
            DistributedConfig {
                deadline: Duration::from_secs(30),
                ..Default::default()
            },
        )
        .unwrap();
        let before = weak.strong_count();
        let mut read = Box::pin(store.peer_read(&runtime, &scope, &id));
        poll_read(&mut read).await;
        assert_eq!(weak.strong_count(), before + 1);
        if started {
            timeout(Duration::from_secs(2), peer.0.notified())
                .await
                .unwrap();
        }
        drop(read);
        runtime.shutdown().await;
        drop(runtime);
        // A detached pending peer would retain its table indefinitely.
        timeout(Duration::from_secs(2), async {
            while weak.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    cache.shutdown().await;
}
