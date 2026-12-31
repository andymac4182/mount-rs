use super::*;

#[tokio::test]
async fn indexed_reads_drain_cancelled_rows_before_releasing_the_next_mask() {
    let config = loopback("127.0.0.1:1".into(), Duration::from_secs(5));
    let redis = RedisDiscovery::new(
        config,
        vec![PeerId("a".into()), PeerId("b".into())],
        1,
        DiscoveryMode::Directory,
    )
    .unwrap();
    let mut directory = Directory::new(redis.fallback.clone());
    let mut reads = VecDeque::new();
    let mut scratch = Vec::new();
    let (client, mut server) = tokio::io::duplex(8192);
    let stream: Connection = BufReader::with_capacity(7, Box::new(client));
    let deadline = Instant::now() + redis.config.deadline;
    let [gone, second, third, fourth] = GROUP.map(|block| {
        let pair = Directory::lookup_pair(&scope(), &BlockId(block.into())).0;
        let request = if reads.len() == 2 {
            Request::Lookup(pair)
        } else {
            Request::Indexed(pair)
        };
        let (reply, rx) = oneshot::channel();
        reads.push_back(Exchange {
            request,
            deadline,
            reply,
        });
        rx
    });
    let expected = expected_group(&redis, &GROUP);
    let run = lookup_window(
        &redis.config,
        stream,
        &mut directory,
        &mut reads,
        &mut scratch,
    );
    let reply = async move {
        let mut saw = vec![0; expected.len()];
        server.read_exact(&mut saw).await.unwrap();
        assert_eq!(saw, expected);
        // Both leases are live. Cancel only after the complete request
        // has been sent and the first holder response is incomplete.
        server
            .write_all(b"*10\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\na")
            .await
            .unwrap();
        tokio::task::yield_now().await;
        drop(gone);
        server
            .write_all(
                concat!(
                    "\r\n$-1\r\n",            // cancelled first row
                    "$-1\r\n$1\r\nb\r\n",     // second row only b
                    "$1\r\na\r\n$-1\r\n",     // public third row only a
                    "$1\r\na\r\n$1\r\nb\r\n", // both valid in the last row
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    };
    let (stream, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(biased;run,reply)
    })
    .await
    .unwrap();
    assert!(stream.is_some());
    assert!(reads.is_empty());
    assert!(matches!(second.await.unwrap(), Ok(Reply::Indexed(2))));
    expect_holder(third, "a").await;
    assert!(matches!(fourth.await.unwrap(), Ok(Reply::Indexed(3))));
}

#[tokio::test]
async fn indexed_reads_keep_only_launched_candidates_alive() {
    use std::borrow::Borrow;
    let scope = scope();
    let id = BlockId("block".into());
    let local = PeerId("elsewhere".into());
    let fixed = FixedDiscovery::new(vec![PeerId("a".into()), PeerId("b".into())], 1).unwrap();
    let weak = Arc::downgrade(&fixed);
    let source = fixed.read_source().unwrap();
    let first = source
        .for_read(|| (&scope, &id, &local))
        .await
        .next()
        .unwrap();
    drop(source);
    assert_eq!(weak.strong_count(), 1);
    let peer: &PeerId = first.borrow();
    assert!(matches!(peer.0.as_str(), "a" | "b"));
    drop(first);
    assert_eq!(weak.strong_count(), 0);
}

#[test]
fn indexed_reads_keep_the_exact_scope_digest_across_cold_and_stale_fallbacks() {
    let mut current = scope();
    let mut seen = std::collections::BTreeSet::new();
    for partition in ["east", "west", "east", "α", "a\0b"] {
        current.identity.partition = partition.to_owned();
        let id = BlockId("known".into());
        let (pair, raw) = Directory::lookup_key(&current, &id);
        let (public, hex) = Directory::lookup_pair(&current, &id);
        assert_eq!(*pair, *public);
        assert_eq!(raw, LocalCache::scope_hash(&current));
        assert_eq!(crate::blob::local::hex_key_bytes(&raw), hex);
        assert_eq!(pair[0].as_slice(), current.digest().as_bytes());
        seen.insert(raw);
    }
    assert_eq!(seen.len(), 4);
}

#[test]
fn indexed_reads_preserve_rank_limit_and_original_peer_storage() {
    use std::borrow::Borrow;
    let id = BlockId("different-scope".into());
    let scope = scope();
    let hash = crate::blob::local::hex_key_bytes(&LocalCache::scope_hash(&scope));
    for count in [2, 5, 64] {
        let table = FixedDiscovery::new(
            (0..count).map(|i| PeerId(format!("p-{i:02}"))).collect(),
            count,
        )
        .unwrap();
        let masks: Vec<_> = if count == 64 {
            vec![0, 1, 1_u64 << 63, 0x8100_0000_0000_0001, u64::MAX]
        } else {
            (0..1_u64 << count).collect()
        };
        let ranked: Vec<_> = table.ordered(&hash, &id).cloned().collect();
        for mask in masks {
            for limit in [1, 2, count, count + 1] {
                let holders = table
                    .peers
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1_u64 << i) != 0)
                    .map(|(_, p)| p.clone())
                    .take(limit)
                    .collect::<Vec<_>>();
                let mut ranked_result = holders.clone();
                for p in &ranked {
                    if ranked_result.len() == limit {
                        break;
                    }
                    if !holders.contains(p) {
                        ranked_result.push(p.clone());
                    }
                }
                for local in [
                    &table.peers[0],
                    &table.peers[count - 1],
                    &PeerId("absent".into()),
                ] {
                    for attempts in [1, count] {
                        let expected = unique(ranked_result.clone(), local, attempts);
                        let before = Arc::strong_count(&table);
                        let inputs = (&scope, &id, local);
                        let cursor =
                            table.select(|| inputs, mask, limit, LocalCache::scope_hash(&scope));
                        #[cfg(target_pointer_width = "64")]
                        assert!(size_of_val(&cursor) <= 80);
                        let got = cursor.take(attempts).collect::<Vec<_>>();
                        assert_eq!(Arc::strong_count(&table), before + got.len());
                        assert_eq!(got.len(), expected.len());
                        for (shared, want) in got.iter().zip(&expected) {
                            let name: &PeerId = shared.borrow();
                            assert_eq!(name, want);
                            assert!(std::ptr::eq(
                                name,
                                &table.peers[table.peers.binary_search(want).unwrap()]
                            ));
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn indexed_reads_bound_retained_storage_after_dedup_and_truncation() {
    for (slots, bytes, expected) in [(128, 1024, true), (129, 1, false), (2, 1025, false)] {
        // Recreate the oversized storage each time. Cloning shrinks it.
        let entries = || {
            let mut name = "a".repeat(bytes);
            name.truncate(1);
            let mut peers = Vec::with_capacity(slots);
            peers.push(PeerId(name));
            peers.resize(slots, PeerId("b".into()));
            peers
        };
        let table = FixedDiscovery::new(entries(), 2).unwrap();
        assert_eq!(table.peers.len(), 2);
        assert_eq!(table.peers.capacity(), slots);
        assert_eq!(table.peers[0].0.capacity(), bytes);
        assert_eq!(table.clone().read_source().is_some(), expected);
        assert_eq!(
            table
                .locate(&scope(), &BlockId("id".into()))
                .await
                .unwrap()
                .len(),
            2
        );
        let directory = RedisDiscovery::new(
            loopback("invalid".into(), Duration::from_secs(1)),
            entries(),
            2,
            DiscoveryMode::Directory,
        )
        .unwrap();
        assert_eq!(directory.clone().read_source().is_some(), expected);
        assert!(directory.owner.load().is_none());
    }
}

#[tokio::test]
async fn indexed_reads_only_remote_matches_public_order_and_clipping() {
    use std::borrow::Borrow;
    let scope = scope();
    let id = BlockId("two".into());
    let a = PeerId("a".into());
    let b = PeerId("b".into());
    let c = PeerId("c".into());
    let pair = vec![b.clone(), a.clone(), b.clone()];
    for max in [1, 2, 64] {
        let d = RedisDiscovery::new(
            loopback("invalid".into(), Duration::from_secs(1)),
            pair.clone(),
            max,
            DiscoveryMode::Directory,
        )
        .unwrap();
        let source = d.clone().read_source().unwrap();
        let (tx, mut jobs) = mpsc::channel(1);
        d.owner.store(Some(Arc::new(tx)));
        for mask in 0u8..4 {
            // Observe the reference through the real public request queue,
            // with sorted, clipped holders exactly as the owner would send.
            let (reference, ()) = tokio::join!(biased;
                d.locate(&scope,&id),
                async {
                    let job=jobs.try_recv().unwrap();
                    assert!(matches!(job.request,Request::Lookup(_)));
                    let holders=d.fallback.peers.iter().enumerate()
                        .filter(|(i,_)|mask & (1u8 << *i) != 0)
                        .take(max).map(|(_,p)|p.clone()).collect();
                    job.reply.send(Ok(Reply::Holders(holders))).unwrap();
                }
            );
            let reference = reference.unwrap();
            for local in [&a, &b, &c] {
                let fast = source.only_remote(local);
                assert_eq!(fast.is_some(), max >= 2 && local != &c);
                if let Some(fast) = fast {
                    let remote: &PeerId = fast.borrow();
                    for attempts in [1, 2, 256] {
                        assert_eq!(
                            unique(reference.clone(), local, attempts),
                            std::slice::from_ref(remote)
                        );
                    }
                } else if mask == 1 && local == &a && max == 1 {
                    assert!(unique(reference.clone(), local, 2).is_empty());
                }
                assert!(jobs.is_empty());
            }
        }
        for mode in [
            DiscoveryMode::Directory,
            DiscoveryMode::PeerQuery,
            DiscoveryMode::Deterministic,
        ] {
            let table = FixedDiscovery::new_with_mode(pair.clone(), max, mode).unwrap();
            let fast = table.clone().read_source().unwrap();
            for local in [&a, &b, &c] {
                let peer = fast.only_remote(local);
                assert_eq!(peer.is_some(), max >= 2 && local != &c);
                if let Some(peer) = peer {
                    let name: &PeerId = peer.borrow();
                    assert_eq!(
                        unique(table.locate(&scope, &id).await.unwrap(), local, 2),
                        std::slice::from_ref(name)
                    );
                }
            }
        }
    }
    let larger = FixedDiscovery::new(vec![a.clone(), b, c], 2)
        .unwrap()
        .read_source()
        .unwrap();
    assert!(larger.only_remote(&a).is_none());
}

#[tokio::test]
async fn indexed_reads_ask_again_for_every_scope_and_discard_failed_slots() {
    use std::borrow::Borrow;
    let mut scope = scope();
    let local = PeerId("elsewhere".into());
    let id = BlockId("id".into());
    let config = loopback("127.0.0.1:1".into(), Duration::from_secs(3));
    let redis = RedisDiscovery::new(
        config,
        vec![PeerId("a".into()), PeerId("b".into())],
        1,
        DiscoveryMode::Directory,
    )
    .unwrap();
    let (owner, mut jobs) = mpsc::channel(1);
    redis.owner.store(Some(Arc::new(owner)));
    let source = redis.clone().read_source().unwrap();
    for (partition, mask) in [
        ("first", Some(1_u64)),
        ("second", Some(2)),
        ("second", Some(1)),
        ("first", None),
    ] {
        scope.identity.partition = partition.into();
        let (mut candidates, ()) = tokio::join!(biased;
            source.for_read(||(&scope,&id,&local)),
            async {
                let job = jobs.try_recv().unwrap();
                let Request::Indexed(pair) = job.request else {panic!("missing compact request")};
                assert_eq!(pair, Directory::lookup_pair(&scope,&id).0);
                if let Some(mask) = mask { job.reply.send(Ok(Reply::Indexed(mask))).unwrap(); }
            }
        );
        let expected = match mask {
            Some(1) => PeerId("a".into()),
            Some(2) => PeerId("b".into()),
            _ => redis.fallback.candidates(&scope, &id, 1).remove(0),
        };
        let candidate = candidates.next().unwrap();
        let name: &PeerId = candidate.borrow();
        assert_eq!(name, &expected);
        assert!(candidates.next().is_none());
    }
    for n in [1, 2, 64, 65] {
        let fixed =
            FixedDiscovery::new((0..n).map(|i| PeerId(format!("peer{i}"))).collect(), 8).unwrap();
        let compact = fixed.clone().read_source();
        assert_eq!(compact.is_some(), (2..=64).contains(&n));
        if let Some(compact) = compact {
            let expected = fixed.locate(&scope, &id).await.unwrap();
            let actual = compact
                .for_read(|| (&scope, &id, &local))
                .await
                .map(|p| {
                    let peer: &PeerId = p.borrow();
                    peer.clone()
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
    }
}

#[tokio::test]
async fn indexed_reads_validate_short_and_invalid_reply_tails() {
    let table = FixedDiscovery::new(vec![PeerId("a".into()), PeerId("b".into())], 1).unwrap();
    let mut directory = Directory::new(table);
    for capacity in [1, 7, 1024] {
        for (frame, expected) in [(HIT_A, 1), (HIT_B, 2)] {
            let mut stream = BufReader::with_capacity(capacity, frame);
            assert!(
                matches!(read_holders(&mut stream,frame.len(),&mut directory,true).await,
                Ok(Reply::Indexed(mask)) if mask==expected)
            );
            let mut short = frame;
            assert!(
                read_holders(&mut short, frame.len() - 1, &mut directory, true)
                    .await
                    .is_err()
            );
        }
        let invalid: &[u8] = b"*4\r\n$1\r\na\r\n$1\r\na\r\n$1\r\nb\r\n-ERR broken\r\n";
        assert!(
            read_holders(
                &mut BufReader::with_capacity(capacity, invalid),
                invalid.len(),
                &mut directory,
                true
            )
            .await
            .is_err()
        );
    }
}

#[tokio::test]
async fn indexed_reads_mix_with_public_lookups_without_changing_wire_or_order() {
    let config = loopback("127.0.0.1:1".into(), Duration::from_secs(3));
    let redis = RedisDiscovery::new(
        config,
        vec![PeerId("a".into()), PeerId("b".into())],
        2,
        DiscoveryMode::Directory,
    )
    .unwrap();
    let mut directory = Directory::new(redis.fallback.clone());
    let mut reads = VecDeque::new();
    let mut scratch = Vec::new();
    let (client, mut server) = tokio::io::duplex(8192);
    let stream: Connection = BufReader::new(Box::new(client));
    let deadline = Instant::now() + redis.config.deadline;
    let mut i = 0;
    let [one, two, three, four] = GROUP.map(|block| {
        let pair = Directory::lookup_pair(&scope(), &BlockId(block.into())).0;
        i += 1;
        let request = if i % 2 == 1 {
            Request::Indexed(pair)
        } else {
            Request::Lookup(pair)
        };
        let (reply, rx) = oneshot::channel();
        reads.push_back(Exchange {
            request,
            deadline,
            reply,
        });
        rx
    });
    // Both names claim block one but only a has a live lease.
    server.write_all(b"*10\r\n$1\r\na\r\n$-1\r\n$1\r\na\r\n$1\r\nb\r\n$-1\r\n$1\r\nb\r\n$-1\r\n$1\r\nb\r\n$1\r\na\r\n$-1\r\n").await.unwrap();
    let stream = lookup_window(
        &redis.config,
        stream,
        &mut directory,
        &mut reads,
        &mut scratch,
    )
    .await
    .unwrap();
    drop(stream);
    let mut saw = Vec::new();
    server.read_to_end(&mut saw).await.unwrap();
    assert_eq!(saw, expected_group(&redis, &GROUP));
    assert!(matches!(one.await.unwrap(), Ok(Reply::Indexed(1))));
    assert!(matches!(two.await.unwrap(),Ok(Reply::Holders(peers)) if peers.is_empty()));
    assert!(matches!(three.await.unwrap(), Ok(Reply::Indexed(0))));
    expect_holder(four, "a").await;
}

fn indexed_names(iter: impl Iterator<Item = SharedPeer>) -> Vec<PeerId> {
    use std::borrow::Borrow;
    iter.map(|p| {
        let id: &PeerId = p.borrow();
        id.clone()
    })
    .collect()
}

#[tokio::test]
async fn indexed_reads_match_fixed_modes_after_dedup_and_local_clipping() {
    let scope = scope();
    let id = BlockId("cold".into());
    for n in [0, 1, 2, 5, 9, 64, 65] {
        let mut source: Vec<_> = (0..n)
            .rev()
            .map(|i| PeerId(format!("member-{i}")))
            .collect();
        // Eligibility and local position are determined after sorting and dedup.
        source.extend_from_within(..);
        for mode in [
            DiscoveryMode::Deterministic,
            DiscoveryMode::PeerQuery,
            DiscoveryMode::Directory,
        ] {
            for max in [1, 2, 3, 70] {
                let table = FixedDiscovery::new_with_mode(source.clone(), max, mode).unwrap();
                let old = table.locate(&scope, &id).await.unwrap();
                let limit = if matches!(mode, DiscoveryMode::Deterministic) {
                    max.min(2)
                } else {
                    max
                };
                assert_eq!(old.len(), limit.min(n));
                let fast = table.clone().read_source();
                assert_eq!(fast.is_some(), (2..=64).contains(&n));
                let Some(fast) = fast else { continue };
                let absent = PeerId("absent".into());
                for local in [&old[0], old.last().unwrap(), &absent] {
                    for attempts in [1, 2, 3, 256] {
                        let expected = unique(old.clone(), local, attempts);
                        let got = fast.for_read(|| (&scope, &id, local)).await;
                        assert_eq!(indexed_names(got.take(attempts)), expected);
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn indexed_reads_fall_back_after_lost_or_saturated_slots() {
    let config = loopback("127.0.0.1:1".into(), Duration::from_secs(5));
    let d = RedisDiscovery::new(
        config,
        vec![PeerId("a".into()), PeerId("b".into()), PeerId("c".into())],
        2,
        DiscoveryMode::Directory,
    )
    .unwrap();
    let source = d.clone().read_source().unwrap();
    let (tx, mut jobs) = mpsc::channel(2);
    d.owner.store(Some(Arc::new(tx)));
    let scope = scope();
    let id = BlockId("a".into());
    let local = PeerId("a".into());
    let expected = unique(d.fallback.candidates(&scope, &id, 2), &local, 2);
    for explicit in [false, true] {
        let (regular, masked, ()) = tokio::join!(biased;
            d.locate(&scope,&id),
            source.for_read(||(&scope,&id,&local)),
            async {
                let public=jobs.try_recv().unwrap();
                let indexed=jobs.try_recv().unwrap();
                assert!(matches!(public.request,Request::Lookup(_)));
                assert!(matches!(indexed.request,Request::Indexed(_)));
                if explicit {
                    public.reply.send(Err(WireError)).unwrap();
                    indexed.reply.send(Err(WireError)).unwrap();
                }
            }
        );
        assert_eq!(unique(regular.unwrap(), &local, 2), expected);
        assert_eq!(indexed_names(masked), expected);
    }
    let held = std::array::from_fn::<_, 2, _>(|_| {
        let (reply, rx) = oneshot::channel();
        d.submit(Exchange {
            request: Request::Indexed(Directory::lookup_pair(&scope, &id).0),
            deadline: Instant::now() + d.config.deadline,
            reply,
        });
        rx
    });
    assert_eq!(jobs.len(), 2);
    assert_eq!(
        unique(d.locate(&scope, &id).await.unwrap(), &local, 2),
        expected
    );
    assert_eq!(
        indexed_names(source.for_read(|| (&scope, &id, &local)).await),
        expected
    );
    assert_eq!(jobs.len(), 2);
    drop(held);
}

#[tokio::test]
async fn indexed_reads_discard_a_poisoned_row_and_retry_only_the_unsatisfied_tail() {
    for capacity in [1, 7, 1024] {
        let config = loopback("127.0.0.1:1".into(), Duration::from_secs(5));
        let d = RedisDiscovery::new(
            config,
            vec![PeerId("a".into()), PeerId("b".into())],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        let mut directory = Directory::new(d.fallback.clone());
        let mut scratch = Vec::new();
        let mut reads = VecDeque::new();
        let deadline = Instant::now() + d.config.deadline;
        let [one, two, three, four] = GROUP.map(|block| {
            let (reply, rx) = oneshot::channel();
            let pair = Directory::lookup_pair(&scope(), &BlockId(block.into())).0;
            let request = if reads.len() == 2 {
                Request::Lookup(pair)
            } else {
                Request::Indexed(pair)
            };
            reads.push_back(Exchange {
                request,
                deadline,
                reply,
            });
            rx
        });
        let (client, mut bad) = tokio::io::duplex(8192);
        let stream: Connection = BufReader::with_capacity(capacity, Box::new(client));
        bad.write_all(
            concat!(
                "*10\r\n$1\r\na\r\n$1\r\nb\r\n",
                "$-1\r\n$1\r\nb\r\n",
                "$1\r\na\r\n-ERR bad tail\r\n",
                "$1\r\na\r\n$-1\r\n$-1\r\n$1\r\nb\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let outcome =
            lookup_window(&d.config, stream, &mut directory, &mut reads, &mut scratch).await;
        assert!(outcome.is_none());
        assert_eq!(reads.len(), 2);
        assert!(reads.iter().all(|job| job.deadline == deadline));
        assert!(matches!(one.await.unwrap(), Ok(Reply::Indexed(2))));
        assert!(two.await.is_err(), "partial holder must never escape");
        let (client, mut good) = tokio::io::duplex(8192);
        let stream: Connection = BufReader::with_capacity(capacity, Box::new(client));
        // The discarded stream's remaining two rows claim the opposite peers.
        good.write_all(HIT_B).await.unwrap();
        good.write_all(HIT_A).await.unwrap();
        let outcome =
            lookup_window(&d.config, stream, &mut directory, &mut reads, &mut scratch).await;
        assert!(outcome.is_some());
        assert!(reads.is_empty());
        expect_holder(three, "b").await;
        assert!(matches!(four.await.unwrap(), Ok(Reply::Indexed(1))));
    }
}

#[tokio::test]
async fn indexed_reads_expired_slot_cannot_consume_a_live_response() {
    let config = loopback("127.0.0.1:1".into(), Duration::from_secs(5));
    let d = RedisDiscovery::new(
        config,
        vec![PeerId("a".into()), PeerId("b".into())],
        1,
        DiscoveryMode::Directory,
    )
    .unwrap();
    let mut directory = Directory::new(d.fallback.clone());
    let mut scratch = Vec::new();
    let mut reads = VecDeque::new();
    let [expired, live] = ["expired", "live"].map(|block| {
        let (reply, rx) = oneshot::channel();
        let pair = Directory::lookup_pair(&scope(), &BlockId(block.into())).0;
        let deadline = if block == "expired" {
            Instant::now()
        } else {
            Instant::now() + d.config.deadline
        };
        reads.push_back(Exchange {
            request: Request::Indexed(pair),
            deadline,
            reply,
        });
        rx
    });
    let (client, mut server) = tokio::io::duplex(8192);
    let stream: Connection = BufReader::new(Box::new(client));
    server.write_all(HIT_B).await.unwrap();
    let outcome = lookup_window(&d.config, stream, &mut directory, &mut reads, &mut scratch).await;
    assert!(outcome.is_some());
    assert!(reads.is_empty());
    assert!(expired.await.is_err());
    assert!(matches!(live.await.unwrap(), Ok(Reply::Indexed(2))));
}

#[tokio::test]
async fn indexed_reads_a_candidate_does_not_pin_the_redis_owner() {
    let config = loopback("127.0.0.1:1".into(), Duration::from_secs(5));
    let d = RedisDiscovery::new(
        config,
        vec![PeerId("a".into()), PeerId("b".into())],
        2,
        DiscoveryMode::Directory,
    )
    .unwrap();
    let weak = Arc::downgrade(&d);
    let table = Arc::downgrade(&d.fallback);
    let source = d.clone().read_source().unwrap();
    let (tx, mut jobs) = mpsc::channel(1);
    d.owner.store(Some(Arc::new(tx)));
    let scope = scope();
    let id = BlockId("key".into());
    let local = PeerId("offsite".into());
    let (mut found, ()) = tokio::join!(biased;
        source.for_read(||(&scope,&id,&local)),
        async {jobs.try_recv().unwrap().reply.send(Ok(Reply::Indexed(1))).unwrap();}
    );
    let first = found.next().unwrap();
    drop(found);
    drop(source);
    drop(d);
    assert_eq!(weak.strong_count(), 0);
    assert!(jobs.is_closed());
    assert_eq!(table.strong_count(), 1);
    drop(first);
    assert_eq!(table.strong_count(), 0);
}
