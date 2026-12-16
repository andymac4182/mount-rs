use super::*;
use mount_rs_core::storage::BlockRead;
use tokio::sync::Semaphore;

const BYTES: usize = 16 * 1024;

async fn fixture(
    count: usize,
    gate: bool,
    delay: Duration,
) -> (ObjectStoreBlockStore, Arc<InterceptStore>, Vec<BlockId>) {
    let mut remote = InterceptStore::new(0);
    remote.get_delay = delay;
    remote.get_gate = gate.then(|| Semaphore::new(0));
    let remote = Arc::new(remote);
    let blocks = ObjectStoreBlockStore::new(remote.clone(), "volume/blocks", true).unwrap();
    let mut ids = Vec::new();
    for index in 0..count {
        let payload = vec![index as u8; BYTES];
        let id = BlockId(block_id(&payload));
        remote
            .inner
            .put(&blocks.object_path(&id).unwrap(), payload.into())
            .await
            .unwrap();
        ids.push(id);
    }
    (blocks, remote, ids)
}

async fn verify_ranges(blocks: &ObjectStoreBlockStore, ids: &[BlockId], buffers: &mut [Vec<u8>]) {
    let mut requests: Vec<_> = ids
        .iter()
        .zip(buffers.iter_mut())
        .enumerate()
        .map(|(index, (id, buffer))| BlockRead {
            id,
            offset: (index * 197) % (BYTES - buffer.len()),
            buffer,
        })
        .collect();
    blocks.read_batch(&mut requests).await.unwrap();
    for (index, buffer) in buffers.iter().enumerate() {
        assert!(buffer.iter().all(|&b| b == index as u8));
    }
}

#[tokio::test]
#[ignore = "local object reads with injected GET delay"]
async fn object_read_latency() {
    use futures_util::future::join_all;
    const RANGES: usize = 16;
    let (blocks, remote, ids) = fixture(RANGES, false, Duration::from_millis(4)).await;
    let mut output = vec![vec![255; 4096]; RANGES];
    for (case, trials) in [("cold", 8), ("same", 8), ("cached", 4)] {
        for trial in 1..=trials {
            if case != "cached" {
                for id in &ids {
                    blocks.cache.remove(&id.0);
                }
            } else {
                verify_ranges(&blocks, &ids, &mut output).await;
            }
            remote.get_calls.store(0, Ordering::SeqCst);
            let start = Instant::now();
            let ranges = match case {
                "cold" => {
                    verify_ranges(&blocks, &ids, &mut output).await;
                    RANGES
                }
                "same" => {
                    join_all((0..32).map(|reader| {
                        let blocks = &blocks;
                        let id = &ids[1];
                        async move {
                            let mut bytes = vec![0; 4096];
                            blocks
                                .read_into(id, reader * 257, &mut bytes)
                                .await
                                .unwrap();
                            assert_eq!(bytes, [1; 4096]);
                        }
                    }))
                    .await;
                    32
                }
                _ => {
                    for _ in 0..2048 {
                        verify_ranges(&blocks, &ids, &mut output).await;
                    }
                    RANGES * 2048
                }
            };
            let ns = start.elapsed().as_nanos();
            let gets = remote.get_calls.load(Ordering::SeqCst);
            println!("OBJECT_READ {case} {trial} {ranges} {gets} {ns}");
        }
    }
}
fn calls(remote: &InterceptStore) -> usize {
    remote.get_calls.load(Ordering::SeqCst)
}

fn release(remote: &InterceptStore) {
    remote.get_gate.as_ref().unwrap().add_permits(100);
}

#[tokio::test]
async fn overlapping_ranges_share_bytes_but_check_offsets_independently() {
    let (blocks, remote, ids) = fixture(2, true, Duration::ZERO).await;
    let mut valid = [0; 16];
    let mut invalid = [7; 16];
    let mut full = blocks.get(&ids[1]);
    let mut partial = blocks.read_into(&ids[1], BYTES - 16, &mut valid);
    let mut overflow = blocks.read_into(&ids[1], usize::MAX, &mut invalid);
    assert!(futures_util::poll!(&mut full).is_pending());
    assert!(futures_util::poll!(&mut partial).is_pending());
    assert!(futures_util::poll!(&mut overflow).is_pending());
    assert_eq!(calls(&remote), 1);
    release(&remote);
    assert_eq!(full.await.unwrap(), vec![1; BYTES]);
    partial.await.unwrap();
    assert_eq!(valid, [1; 16]);
    assert!(overflow.await.unwrap_err().is(ErrorCode::Eio));
    assert_eq!(invalid, [7; 16]);
    assert_eq!(blocks.get(&ids[1]).await.unwrap(), vec![1; BYTES]);
    assert_eq!(calls(&remote), 1);
    assert_eq!(blocks.stats().cache_hits, 1);
}

#[tokio::test]
async fn cancelled_download_allows_another_reader_to_finish() {
    let (blocks, remote, ids) = fixture(1, true, Duration::ZERO).await;
    let mut first = blocks.get(&ids[0]);
    let mut second = blocks.get(&ids[0]);
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(calls(&remote), 1);
    drop(first);
    release(&remote);
    let bytes = tokio::time::timeout(Duration::from_secs(2), second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, vec![0; BYTES]);
    assert_eq!(calls(&remote), 2);
    blocks.cache.remove(&ids[0].0);
    assert_eq!(blocks.get(&ids[0]).await.unwrap(), bytes);
    assert_eq!(calls(&remote), 3);
}

#[tokio::test]
async fn late_download_cannot_repopulate_a_deleted_block() {
    let (blocks, remote, ids) = fixture(1, true, Duration::ZERO).await;
    let id = &ids[0];
    let mut old = blocks.get(id);
    assert!(futures_util::poll!(&mut old).is_pending());
    // The provider has a snapshot of the bytes and has not replied yet.
    blocks.delete(id).await.unwrap();
    release(&remote);
    assert_eq!(old.await.unwrap(), vec![0; BYTES]);
    assert!(blocks.get(id).await.unwrap_err().is(ErrorCode::Enoent));
    assert_eq!(calls(&remote), 2);
}

#[tokio::test]
async fn digest_failure_reaches_all_readers_and_does_not_poison_later_gets() {
    let (blocks, remote, ids) = fixture(1, true, Duration::ZERO).await;
    let id = &ids[0];
    let path = blocks.object_path(id).unwrap();
    remote
        .inner
        .put(&path, vec![9; BYTES].into())
        .await
        .unwrap();
    let mut a = blocks.get(id);
    let mut b = blocks.get(id);
    assert!(futures_util::poll!(&mut a).is_pending());
    assert!(futures_util::poll!(&mut b).is_pending());
    release(&remote);
    assert!(a.await.unwrap_err().is(ErrorCode::Eio));
    assert!(b.await.unwrap_err().is(ErrorCode::Eio));
    assert_eq!(calls(&remote), 1);
    assert_eq!(blocks.stats().errors, 2);
    remote
        .inner
        .put(&path, vec![0; BYTES].into())
        .await
        .unwrap();
    assert_eq!(blocks.get(id).await.unwrap(), vec![0; BYTES]);
    assert_eq!(calls(&remote), 2);
}

#[tokio::test]
async fn cold_ranges_overlap_in_bounded_groups() {
    let (blocks, remote, ids) = fixture(17, true, Duration::ZERO).await;
    let mut output = vec![vec![91; 4096]; ids.len()];
    let mut read = Box::pin(verify_ranges(&blocks, &ids, &mut output));
    assert!(futures_util::poll!(&mut read).is_pending());
    assert_eq!(calls(&remote), 8);
    // Cancelling the entire read returns its credits. With the spare
    // credits occupied, the next read must still start one provider GET.
    drop(read);
    let busy = EXTRA_READS.try_acquire_many(32).unwrap();
    remote.get_calls.store(0, Ordering::SeqCst);
    let mut read = Box::pin(verify_ranges(&blocks, &ids, &mut output));
    assert!(futures_util::poll!(&mut read).is_pending());
    assert_eq!(calls(&remote), 1);
    drop(busy);
    release(&remote);
    read.await;
    assert_eq!(calls(&remote), ids.len());
    verify_ranges(&blocks, &ids, &mut output).await;
    assert_eq!(calls(&remote), ids.len());
}

#[tokio::test]
async fn deleting_a_missing_remote_object_invalidates_the_local_copy() {
    let (blocks, remote, ids) = fixture(1, false, Duration::ZERO).await;
    let id = &ids[0];
    assert_eq!(blocks.get(id).await.unwrap(), vec![0; BYTES]);
    remote
        .inner
        .delete(&blocks.object_path(id).unwrap())
        .await
        .unwrap();
    assert!(blocks.delete(id).await.unwrap_err().is(ErrorCode::Enoent));
    assert!(blocks.get(id).await.unwrap_err().is(ErrorCode::Enoent));
}
