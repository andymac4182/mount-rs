use super::*;
use mount_rs_core::{
    S_IFDIR, S_IFREG, Stats,
    chunking::{Chunker, FixedSizeChunker},
    storage::{
        BlockExtent, BlockId, BlockStore, DirectoryEntry, FileLayout, MetadataStore, Namespace,
        NodeData, NodeMetadata,
    },
};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{FileExt, PermissionsExt, symlink},
    time::Duration,
};
use tempfile::tempdir;

const TTL: Duration = Duration::from_secs(30);

#[tokio::test]
async fn replacement_preparations_overlap_only_on_uncapped_volumes() {
    for limit in [None, Some(3 * PAGE), Some(u64::MAX)] {
        for reuse in [false, true] {
            let temp = tempdir().unwrap();
            let dir = temp.path().join("volume");
            if reuse {
                let (_metadata, blocks, _reuse) =
                    open_with_reuse(&dir, limit, None, PAGE).await.unwrap();
                assert_eq!(
                    blocks.shared_writer().unwrap().overlap_replacements(),
                    limit.is_none()
                );
            } else {
                let (_metadata, blocks) = open(&dir, limit).await.unwrap();
                assert_eq!(
                    blocks.shared_writer().unwrap().overlap_replacements(),
                    limit.is_none()
                );
            }
        }
    }
}

#[test]
fn a_host_file_limit_is_storage_exhaustion_even_for_small_requests() {
    assert_eq!(
        disk::io(std::io::Error::from(std::io::ErrorKind::FileTooLarge)).code,
        ErrorCode::Enospc
    );
    assert_eq!(
        disk::io(std::io::Error::from(std::io::ErrorKind::QuotaExceeded)).code,
        ErrorCode::Edquot
    );
}

#[tokio::test]
async fn reuse_protects_the_committed_revision_and_live_pins_and_rejects_retired_ids() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("v");
    let limit = 4 * PAGE;
    assert!(open_with_reuse(&dir, None, None, PAGE - 1).await.is_err());
    assert!(!dir.exists());
    let (m, b, mut reuse) = open_with_reuse(&dir, Some(limit), None, PAGE * 2)
        .await
        .unwrap();
    let lease = m.acquire_writer("owner", TTL).await.unwrap();
    let old = b.put(b"old").await.unwrap();
    assert!(reuse.requests.try_recv().is_err());
    let pin = b.put(&vec![1; 4097]).await.unwrap();
    reuse.requests.try_recv().unwrap();
    m.publish(0, &lease, namespace(Some(&old))).await.unwrap();
    let keep = || [old.clone(), pin.clone()].into_iter().collect();
    let scan = &reuse.reclaimer;
    assert!(scan.apply(&lease, 0, keep()).is_err());
    assert!(scan.apply(&lease, 1, [pin.clone()].into()).is_err());
    let next = m.renew_writer(&lease, TTL * 2).await.unwrap();
    assert_eq!(
        scan.apply(&lease, 1, keep()).unwrap_err().code,
        ErrorCode::Estale
    );
    scan.apply(&next, 1, keep()).unwrap();
    assert_eq!(b.put(b"x").await.unwrap_err().code, ErrorCode::Enospc);
    reuse.requests.try_recv().unwrap();
    m.publish(1, &next, namespace(None)).await.unwrap();
    scan.apply(&next, 2, [pin.clone()].into()).unwrap();
    assert!(scan.apply(&next, 2, keep()).is_err());
    let new = b.put(b"new").await.unwrap();
    assert_eq!(&old.0[..57], &new.0[..57]);
    assert_ne!(old, new);
    assert!(b.get(&old).await.is_err());
    assert!(m.publish(2, &next, namespace(Some(&old))).await.is_err());
    m.publish(2, &next, namespace(Some(&new))).await.unwrap();
    assert_eq!(b.get(&pin).await.unwrap(), vec![1; 4097]);
    m.release_writer(&next).await.unwrap();
    drop((m, b));
    let (m, b, _) = open_with_reuse(&dir, Some(limit), None, PAGE)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(m.load().await.unwrap().namespace).unwrap(),
        serde_json::to_value(namespace(Some(&new))).unwrap()
    );
    let x = b.put(&vec![3; 4096]).await.unwrap();
    let y = b.put(&vec![4; 4096]).await.unwrap();
    assert_eq!(fs::metadata(dir.join("blocks.pack")).unwrap().len(), limit);
    assert_eq!(b.get(&new).await.unwrap(), b"new");
    assert_eq!(b.get(&x).await.unwrap(), vec![3; 4096]);
    assert_eq!(b.get(&y).await.unwrap(), vec![4; 4096]);
}

#[tokio::test]
async fn interrupted_reuse_does_not_change_the_last_acknowledged_block() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("v");
    let (m, b) = open(&dir, None).await.unwrap();
    let lease = m.acquire_writer("owner", TTL).await.unwrap();
    let stale = b.put(&vec![1; 6500]).await.unwrap();
    let live = b.put(&vec![2; 4096]).await.unwrap();
    m.publish(0, &lease, namespace(Some(&stale))).await.unwrap();
    m.publish(1, &lease, namespace(Some(&live))).await.unwrap();
    m.release_writer(&lease).await.unwrap();
    drop((m, b));
    let id = offline::volume_id(&dir).unwrap();
    let (m, b, _) = open_with_reuse(&dir, Some(4 * PAGE), Some(id), PAGE)
        .await
        .unwrap();
    let lease = m.acquire_writer("new", TTL).await.unwrap();
    let log = dir.join("metadata.log");
    let prior = fs::metadata(&log).unwrap().len();
    let replacement = b.put(&vec![3; 8192]).await.unwrap();
    assert_eq!(&replacement.0[33..49], &stale.0[33..49]);
    m.publish(2, &lease, namespace(Some(&replacement)))
        .await
        .unwrap();
    drop((m, b));
    // Simulate process loss during the final metadata write.
    OpenOptions::new()
        .write(true)
        .open(&log)
        .unwrap()
        .set_len(prior + 41)
        .unwrap();
    let (m, b, _) = open_with_reuse(&dir, Some(4 * PAGE), Some(id), PAGE)
        .await
        .unwrap();
    let recovered = m.load().await.unwrap();
    assert_eq!(recovered.revision, 2);
    assert_eq!(
        serde_json::to_value(recovered.namespace).unwrap(),
        serde_json::to_value(namespace(Some(&live))).unwrap()
    );
    assert_eq!(b.get(&live).await.unwrap(), vec![2; 4096]);
    assert_eq!(fs::metadata(log).unwrap().len(), prior);
    // Tightening the cap may reuse only pages below it.
    m.release_writer(&lease).await.unwrap();
    drop((m, b));
    let (_, b, _) = open_with_reuse(&dir, Some(2 * PAGE), Some(id), PAGE)
        .await
        .unwrap();
    b.put(b"abc").await.unwrap();
    assert_eq!(b.put(b"def").await.unwrap_err().code, ErrorCode::Enospc);
    assert_eq!(b.get(&live).await.unwrap(), vec![2; 4096]);
}

pub(super) fn namespace(block: Option<&BlockId>) -> Namespace {
    let dir = Stats {
        dev: 1,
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
    };
    let chunker = FixedSizeChunker::new(4096).unwrap().config();
    let mut nodes = BTreeMap::new();
    let mut entries = vec![];
    if let Some(id) = block {
        entries.push(DirectoryEntry {
            name: "a".into(),
            inode: 2,
        });
        nodes.insert(
            2,
            NodeMetadata {
                stats: Stats {
                    ino: 2,
                    mode: S_IFREG | 0o600,
                    nlink: 1,
                    size: 3,
                    blocks: 1,
                    ..dir.clone()
                },
                data: NodeData::File(FileLayout {
                    chunker: chunker.clone(),
                    extents: vec![BlockExtent {
                        file_offset: 0,
                        block: id.clone(),
                        block_offset: 0,
                        length: 3,
                    }],
                }),
            },
        );
    }
    nodes.insert(
        1,
        NodeMetadata {
            stats: dir,
            data: NodeData::Directory { entries },
        },
    );
    Namespace {
        format_version: 1,
        root: 1,
        next_inode: 3,
        default_uid: 0,
        default_gid: 0,
        umask: 0o022,
        default_chunker: chunker,
        nodes: nodes.into(),
    }
}

#[tokio::test]
async fn content_validation_cannot_skip_structural_errors_or_reject_a_chmod() {
    let root = tempdir().unwrap();
    let dir = root.path().join("drive");
    let (m, b) = open(&dir, None).await.unwrap();
    let lease = m.acquire_writer("owner", TTL).await.unwrap();
    let old = b.put(b"old").await.unwrap();
    let new = b.put(b"new").await.unwrap();
    let mut ns = namespace(Some(&old));
    m.publish(0, &lease, ns.clone()).await.unwrap();
    let file = ns.nodes.get_mut(&2).unwrap();
    let NodeData::File(layout) = &mut file.data else {
        unreachable!()
    };
    layout.extents[0].block = new;
    for kind in 0..10 {
        let mut invalid = ns.clone();
        match kind {
            0 => invalid.root = 2,
            1 => invalid.next_inode = 2,
            2 => invalid.format_version = u32::MAX,
            3 => invalid.nodes.get_mut(&2).unwrap().stats.nlink = 2,
            4 => invalid.nodes.get_mut(&2).unwrap().stats.ino = 3,
            5 => invalid.nodes.get_mut(&2).unwrap().stats.size = 2,
            6 => invalid.nodes.get_mut(&2).unwrap().stats.mode = S_IFDIR,
            7 => invalid.nodes.get_mut(&1).unwrap().stats.nlink = 0,
            8 => {
                invalid.nodes.remove(&2);
            }
            _ => {
                let parent = invalid.nodes.get_mut(&1).unwrap();
                let NodeData::Directory { entries } = &mut parent.data else {
                    unreachable!()
                };
                entries.clear();
            }
        }
        let err = invalid.validate().unwrap_err();
        assert_eq!(
            m.publish(1, &lease, invalid).await.unwrap_err().code,
            err.code
        );
        assert_eq!(m.load().await.unwrap().revision, 1);
    }
    m.publish(1, &lease, ns.clone()).await.unwrap();
    // A valid permission change must still publish.
    ns.nodes.get_mut(&2).unwrap().stats.mode ^= 0o200;
    m.publish(2, &lease, ns.clone()).await.unwrap();
    m.release_writer(&lease).await.unwrap();
    drop((m, b));
    let (m, _) = open(&dir, None).await.unwrap();
    let state = m.load().await.unwrap();
    assert_eq!(state.revision, 3);
    assert_eq!(
        serde_json::to_value(state.namespace).unwrap(),
        serde_json::to_value(ns).unwrap()
    );
}

#[tokio::test]
async fn a_delta_checks_every_changed_extent_and_still_checks_the_pack() {
    let root = tempdir().unwrap();
    let dir = root.path().join("drive");
    let (m, b, recycling) = open_with_reuse(&dir, None, None, 8192).await.unwrap();
    let lease = m.acquire_writer("owner", TTL).await.unwrap();
    let first = b.put(b"one").await.unwrap();
    let discarded = b.put(b"two").await.unwrap();
    let mut ns = namespace(Some(&first));
    // Cross many branches of the persistent node map. All the unchanged
    // inodes share a single live block, including across a page scan.
    for key in 3..=130 {
        let mut node = ns.nodes.get(&2).unwrap().clone();
        node.stats.ino = key;
        ns.nodes.insert(key, node);
        let NodeData::Directory { entries } = &mut ns.nodes.get_mut(&1).unwrap().data else {
            unreachable!()
        };
        entries.push(DirectoryEntry {
            name: format!("file-{key:03}"),
            inode: key,
        });
    }
    ns.next_inode = 131;
    m.publish(0, &lease, ns.clone()).await.unwrap();
    recycling
        .reclaimer
        .apply(&lease, 1, [first.clone()].into())
        .unwrap();
    let replacement = b.put(b"new").await.unwrap();
    assert_eq!(&replacement.0[..57], &discarded.0[..57]);
    for key in [2, 32, 63, 64, 128, 130] {
        for (id, offset) in [(&discarded, 0), (&replacement, 1)] {
            let mut next = ns.clone();
            let NodeData::File(layout) = &mut next.nodes.get_mut(&key).unwrap().data else {
                unreachable!()
            };
            layout.extents[0].block = id.clone();
            layout.extents[0].block_offset = offset;
            next.validate().unwrap();
            assert!(m.publish(1, &lease, next).await.is_err());
        }
    }
    assert_eq!(m.load().await.unwrap().revision, 1);
    let NodeData::File(layout) = &mut ns.nodes.get_mut(&130).unwrap().data else {
        unreachable!()
    };
    layout.extents[0].block = replacement.clone();
    m.publish(1, &lease, ns.clone()).await.unwrap();
    m.release_writer(&lease).await.unwrap();
    drop((m, b));
    let (m, b, _) = open_with_reuse(&dir, None, None, 8192).await.unwrap();
    let live = m.load().await.unwrap().namespace.unwrap();
    assert_eq!(
        serde_json::to_value(&live).unwrap(),
        serde_json::to_value(&ns).unwrap()
    );
    assert_eq!(b.get(&first).await.unwrap(), b"one");
    assert_eq!(b.get(&replacement).await.unwrap(), b"new");
    let lease = m.acquire_writer("next", TTL).await.unwrap();
    // No nodes differ, but a disappeared pack must still stop a publish.
    fs::rename(dir.join("blocks.pack"), dir.join("moved")).unwrap();
    assert!(m.publish(2, &lease, live).await.is_err());
    assert_eq!(m.load().await.unwrap().revision, 2);
}

#[tokio::test]
async fn fragmented_reuse_never_overwrites_a_live_page() {
    let root = tempdir().unwrap();
    let dir = root.path().join("v");
    let limit = 48 * PAGE;
    let (metadata, blocks, reuse) = open_with_reuse(&dir, Some(limit), None, u64::MAX)
        .await
        .unwrap();
    let lease = metadata.acquire_writer("owner", TTL).await.unwrap();
    let mut live = BTreeMap::<BlockId, Vec<u8>>::new();
    let mut seed = 37_u32;
    let mut random = || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        seed as usize
    };
    let mut writes = 0;
    let mut full = 0;
    for step in 1u32..=512 {
        if !live.is_empty() && (step % 3 == 0 || live.len() > 9) {
            let id: BlockId = live.keys().nth(random() % live.len()).unwrap().clone();
            live.remove(&id);
        }
        if step % 5 == 0 {
            reuse
                .reclaimer
                .apply(&lease, 0, live.keys().cloned().collect())
                .unwrap();
        }
        let len = [0, 1, 4095, 4096, 4097, 8192, 8193, 16384, 23501][(random() >> 8) % 9];
        let mut data = vec![step as u8; len];
        for (dest, byte) in data.iter_mut().zip(step.to_le_bytes()) {
            *dest = byte;
        }
        match blocks.put(&data).await {
            Ok(id) => {
                assert!(live.insert(id, data).is_none());
                writes += 1;
            }
            Err(error) if error.code == ErrorCode::Enospc => full += 1,
            Err(error) => panic!("{error:?}"),
        }
        if step % 8 == 0 {
            for (id, data) in &live {
                assert_eq!(&blocks.get(id).await.unwrap(), data);
            }
        }
    }
    assert!(writes > 240 && full > 0);
    assert!(fs::metadata(dir.join("blocks.pack")).unwrap().len() <= limit);
}

#[tokio::test]
async fn fenced_flush_persists_without_rewriting_a_live_lease() {
    for paired in [false, true] {
        let temp = tempdir().unwrap();
        let dir = temp.path().join("volume");
        let (mut metadata, blocks) = open(&dir, None).await.unwrap();
        if paired {
            metadata.enable_paired_checkpoints().await;
        }
        let held = metadata.acquire_writer("owner", TTL).await.unwrap();
        let id = blocks.put(b"abc").await.unwrap();
        let expected = namespace(Some(&id));
        metadata.publish(0, &held, expected.clone()).await.unwrap();
        let before = fs::read(dir.join(disk::METADATA)).unwrap();
        let barrier = metadata.fenced_flush().unwrap();
        for field in 0..3 {
            let mut wrong = held.clone();
            match field {
                0 => wrong.owner = "other".to_string(),
                1 => wrong.fence += 1,
                _ => wrong.expires_at_ms += 1,
            }
            assert!(
                !barrier
                    .flush_pair_if_current(Arc::new(wrong.clone()), blocks.flush_target().unwrap())
                    .await
                    .unwrap()
            );
            assert!(!barrier.flush_if_current(Arc::new(wrong)).await.unwrap());
        }
        blocks.flush().await.unwrap();
        for _ in 0..3 {
            assert!(
                barrier
                    .flush_pair_if_current(Arc::new(held.clone()), blocks.flush_target().unwrap())
                    .await
                    .unwrap()
            );
            assert!(
                barrier
                    .flush_if_current(Arc::new(held.clone()))
                    .await
                    .unwrap()
            );
        }
        assert_eq!(fs::read(dir.join(disk::METADATA)).unwrap(), before);
        let next = metadata.renew_writer(&held, TTL * 2).await.unwrap();
        assert!(!barrier.flush_if_current(Arc::new(held)).await.unwrap());
        assert!(
            barrier
                .flush_if_current(Arc::new(next.clone()))
                .await
                .unwrap()
        );
        metadata.release_writer(&next).await.unwrap();
        assert!(!barrier.flush_if_current(Arc::new(next)).await.unwrap());
        drop(metadata);
        drop(blocks);
        let (metadata, blocks) = open(&dir, None).await.unwrap();
        let loaded = metadata.load().await.unwrap();
        assert_eq!(loaded.revision, 1);
        assert_eq!(
            serde_json::to_value(loaded.namespace.unwrap()).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert_eq!(blocks.get(&id).await.unwrap(), b"abc");
    }
}

#[tokio::test]
async fn paired_barrier_requires_the_exact_block_store_and_both_live_files() {
    for component in [disk::BLOCKS, disk::METADATA] {
        let root = tempdir().unwrap();
        let dir = root.path().join("drive");
        let (metadata, blocks) = open(&dir, None).await.unwrap();
        let (_other, unrelated) = open(root.path().join("second"), None).await.unwrap();
        let lease = Arc::new(metadata.acquire_writer("owner", TTL).await.unwrap());
        let barrier = metadata.fenced_flush().unwrap();
        assert!(
            !barrier
                .flush_pair_if_current(lease.clone(), unrelated.flush_target().unwrap())
                .await
                .unwrap()
        );
        assert!(
            barrier
                .flush_pair_if_current(lease.clone(), blocks.flush_target().unwrap())
                .await
                .unwrap()
        );
        let path = dir.join(component);
        let moved = dir.join("original");
        fs::rename(&path, &moved).unwrap();
        fs::copy(&moved, &path).unwrap();
        assert_eq!(
            barrier
                .flush_pair_if_current(lease, blocks.flush_target().unwrap())
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        assert_eq!(fs::read(&path).unwrap(), fs::read(&moved).unwrap());
        if component == disk::BLOCKS {
            assert!(blocks.flush().await.is_err());
        } else {
            assert!(metadata.flush().await.is_err());
        }
        unrelated.flush().await.unwrap();
    }
}

#[tokio::test]
async fn fenced_flush_rejects_replaced_files_even_with_a_valid_lease() {
    for component in [disk::BLOCKS, disk::METADATA] {
        let root = tempdir().unwrap();
        let dir = root.path().join("drive");
        let (metadata, _) = open(&dir, None).await.unwrap();
        let lease = metadata.acquire_writer("owner", TTL).await.unwrap();
        let path = dir.join(component);
        let moved = dir.join("moved");
        fs::rename(&path, &moved).unwrap();
        fs::copy(&moved, &path).unwrap();
        let barrier = metadata.fenced_flush().unwrap();
        assert_eq!(
            barrier
                .flush_if_current(Arc::new(lease))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eio,
        );
        assert_eq!(fs::read(&path).unwrap(), fs::read(&moved).unwrap());
    }
}

#[tokio::test]
async fn lock_covers_both_halves_and_owner_survives_reopen() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let (m, b) = open(&dir, None).await.unwrap();
    assert!(m.durable() && m.publish_includes_flush_barrier());
    assert!(b.durable() && b.put_includes_flush_barrier());
    assert_eq!(m.load().await.unwrap().revision, 0);
    let first = m.acquire_writer("owner", TTL).await.unwrap();
    let key = b.put(b"abc").await.unwrap();
    let ns = namespace(Some(&key));
    assert_eq!(m.publish(0, &first, ns.clone()).await.unwrap(), 1);
    assert_eq!(
        m.publish(0, &first, ns.clone()).await.unwrap_err().code,
        ErrorCode::Eagain
    );
    drop(b);
    assert_eq!(open(&dir, None).await.err().unwrap().code, ErrorCode::Ebusy);
    drop(m);
    let (m, b) = open(&dir, None).await.unwrap();
    assert_eq!(m.load().await.unwrap().revision, 1);
    assert_eq!(b.get(&key).await.unwrap(), b"abc");
    assert_eq!(
        m.acquire_writer("owner", TTL).await.unwrap_err().code,
        ErrorCode::Eagain
    );
    let renewed = m.renew_writer(&first, TTL * 2).await.unwrap();
    assert_eq!(
        m.publish(1, &first, ns.clone()).await.unwrap_err().code,
        ErrorCode::Estale
    );
    assert_eq!(
        m.release_writer(&first).await.unwrap_err().code,
        ErrorCode::Estale
    );
    m.release_writer(&renewed).await.unwrap();
    drop(m);
    assert_eq!(open(&dir, None).await.err().unwrap().code, ErrorCode::Ebusy);
    drop(b);
    let (m, _) = open(&dir, None).await.unwrap();
    let next = m.acquire_writer("owner", TTL).await.unwrap();
    assert_eq!(next.fence, first.fence + 1);
    assert_eq!(
        m.publish(1, &renewed, ns).await.unwrap_err().code,
        ErrorCode::Estale
    );
    assert_eq!(m.publish(1, &next, namespace(None)).await.unwrap(), 2);
    drop(m);
    let (m, b) = open(&dir, None).await.unwrap();
    assert_eq!(m.load().await.unwrap().namespace.unwrap().nodes.len(), 1);
    assert_eq!(b.get(&key).await.unwrap(), b"abc");
}

#[tokio::test]
async fn expired_writer_cannot_publish_renew_or_release() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let (m, _) = open(&dir, None).await.unwrap();
    assert_eq!(
        m.acquire_writer("", TTL).await.unwrap_err().code,
        ErrorCode::Einval
    );
    assert_eq!(
        m.acquire_writer("a", Duration::ZERO)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Einval
    );
    let first = m
        .acquire_writer("a", Duration::from_millis(250))
        .await
        .unwrap();
    drop(m);
    tokio::time::sleep(Duration::from_millis(260)).await;
    let (m, _) = open(&dir, None).await.unwrap();
    assert!(
        !m.fenced_flush()
            .unwrap()
            .flush_if_current(Arc::new(first.clone()))
            .await
            .unwrap()
    );
    assert_eq!(
        m.publish(0, &first, namespace(None))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    assert_eq!(
        m.renew_writer(&first, TTL).await.unwrap_err().code,
        ErrorCode::Estale
    );
    assert_eq!(
        m.release_writer(&first).await.unwrap_err().code,
        ErrorCode::Estale
    );
    let new = m.acquire_writer("a", TTL).await.unwrap();
    assert_eq!(new.fence, first.fence + 1);
}

#[tokio::test]
async fn recovery_discards_only_a_short_tail_after_a_verified_frame() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let path = dir.join(disk::METADATA);
    let (m, _) = open(&dir, None).await.unwrap();
    let lease = m.acquire_writer("a", TTL).await.unwrap();
    m.publish(0, &lease, namespace(None)).await.unwrap();
    let committed = path.metadata().unwrap().len();
    m.publish(1, &lease, namespace(None)).await.unwrap();
    drop(m);
    let bytes = fs::read(&path).unwrap();
    for n in [1, 39, 40, 512, PAGE as usize - 1] {
        fs::write(&path, &bytes[..committed as usize + n]).unwrap();
        let (m, _) = open(&dir, None).await.unwrap();
        assert_eq!(m.load().await.unwrap().revision, 1);
        assert_eq!(path.metadata().unwrap().len(), committed);
    }
    for at in [
        0,
        32,
        64,
        committed as usize + 16,
        committed as usize + 40,
        bytes.len() - 1,
    ] {
        let mut broken = bytes.clone();
        broken[at] ^= 1;
        fs::write(&path, &broken).unwrap();
        assert_eq!(open(&dir, None).await.err().unwrap().code, ErrorCode::Eio);
        assert_eq!(fs::read(&path).unwrap(), broken);
    }
    fs::write(&path, &bytes[..100]).unwrap();
    assert!(open(&dir, None).await.is_err());
    fs::write(&path, &bytes).unwrap();
    assert_eq!(
        open(&dir, None)
            .await
            .unwrap()
            .0
            .load()
            .await
            .unwrap()
            .revision,
        2
    );
}

#[tokio::test]
async fn checkpoint_preserves_revisions_fencing_and_later_deltas() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let (m, b) = open(&dir, None).await.unwrap();
    let lease = m.acquire_writer("a", TTL).await.unwrap();
    let id = b.put(b"abc").await.unwrap();
    for rev in 0..270 {
        let mut ns = namespace((rev % 2 == 0).then_some(&id));
        ns.default_uid = rev as u32;
        assert_eq!(m.publish(rev, &lease, ns).await.unwrap(), rev + 1);
    }
    let path = dir.join(disk::METADATA);
    assert!(path.metadata().unwrap().len() < PAGE * 32);
    drop((m, b));
    let (m, _) = open(&dir, None).await.unwrap();
    let value = m.load().await.unwrap();
    assert_eq!(value.revision, 270);
    let ns = value.namespace.unwrap();
    assert_eq!(ns.default_uid, 269);
    assert_eq!(ns.nodes.len(), 1);
    m.release_writer(&lease).await.unwrap();
    drop(m);
    let (m, _) = open(&dir, None).await.unwrap();
    assert_eq!(
        m.acquire_writer("a", TTL).await.unwrap().fence,
        lease.fence + 1
    );
}

#[tokio::test]
async fn only_an_installed_checkpoint_can_release_the_writer_lease() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let path = dir.join(disk::METADATA);
    let pending = dir.join(".checkpoint-00112233445566778899aabbccddeeff");
    let held = temp.path().join("held");
    let (metadata, _) = open(&dir, None).await.unwrap();
    let first = metadata.acquire_writer("first", TTL).await.unwrap();
    // Enough to fold on a clean release, well below a normal checkpoint.
    for rev in 0..20 {
        metadata
            .publish(rev, &first, namespace(None))
            .await
            .unwrap();
    }
    let old_size = fs::copy(&path, &held).unwrap();
    metadata.release_writer(&first).await.unwrap();
    drop(metadata);
    let released = fs::read(&path).unwrap();
    assert!((released.len() as u64) < old_size);

    // Model a crash just before the rename. Even a fully valid checkpoint
    // with the same identity and revision has no authority at this name.
    fs::rename(&path, &pending).unwrap();
    fs::rename(held, &path).unwrap();
    let (metadata, _) = open(&dir, None).await.unwrap();
    assert_eq!(metadata.load().await.unwrap().revision, 20);
    assert_eq!(
        metadata
            .acquire_writer("second", TTL)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eagain
    );
    drop(metadata);
    assert_eq!(path.metadata().unwrap().len(), old_size);
    assert_eq!(fs::read(&pending).unwrap(), released);

    // A damaged active checkpoint must not trigger speculative recovery
    // from a scratch file, even when the latter happens to be complete.
    fs::write(&path, &released[..40]).unwrap();
    assert_eq!(open(&dir, None).await.err().unwrap().code, ErrorCode::Eio);
    assert_eq!(fs::read(&pending).unwrap(), released);
    fs::rename(pending, &path).unwrap();
    let (metadata, _) = open(&dir, None).await.unwrap();
    assert_eq!(metadata.load().await.unwrap().revision, 20);
    let second = metadata.acquire_writer("second", TTL).await.unwrap();
    assert_eq!(second.fence, first.fence + 1);
    metadata.release_writer(&second).await.unwrap();
}

#[tokio::test]
async fn a_cold_copy_preserves_authority_and_rejects_dirty_sources() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("source");
    let copy = temp.path().join("copy");
    assert!(offline::compact(&dir, &copy).is_err());
    assert!(!dir.exists() && !copy.exists());
    let (meta, blocks) = open(&dir, None).await.unwrap();
    let lease = meta.acquire_writer("old", TTL).await.unwrap();
    let lost = blocks.put(b"unreferenced").await.unwrap();
    let kept = blocks.put(b"new").await.unwrap();
    meta.publish(0, &lease, namespace(Some(&lost)))
        .await
        .unwrap();
    meta.publish(1, &lease, namespace(Some(&kept)))
        .await
        .unwrap();
    assert_eq!(
        offline::compact(&dir, &copy).unwrap_err().code,
        ErrorCode::Ebusy
    );
    drop((meta, blocks));
    assert_eq!(
        offline::compact(&dir, &copy).unwrap_err().code,
        ErrorCode::Ebusy
    );
    let (meta, _) = open(&dir, None).await.unwrap();
    meta.release_writer(&lease).await.unwrap();
    drop(meta);

    let src = dir.join(disk::METADATA);
    let data = dir.join(disk::BLOCKS);
    let good = fs::read(&src).unwrap();
    let payload = fs::read(&data).unwrap();
    OpenOptions::new()
        .append(true)
        .open(&src)
        .unwrap()
        .write_all(b"torn")
        .unwrap();
    let torn = fs::read(&src).unwrap();
    assert!(offline::compact(&dir, &copy).is_err());
    assert_eq!(fs::read(&src).unwrap(), torn);
    assert!(!copy.exists());
    drop(open(&dir, None).await.unwrap());
    assert_eq!(fs::read(&src).unwrap(), good);
    assert!(offline::compact(&dir, &dir.join("child")).is_err());
    assert!(!dir.join("child").exists());
    let report = offline::compact(&dir, &copy).unwrap();
    assert_eq!(fs::read(&src).unwrap(), good);
    assert_eq!(fs::read(&data).unwrap(), payload);
    assert_eq!(report.revision, 2);
    assert_eq!(report.fence, lease.fence);
    assert_eq!((report.blocks, report.payload_bytes), (1, 3));
    assert_eq!(copy.join(disk::BLOCKS).metadata().unwrap().len(), PAGE + 3);
    assert_eq!(
        offline::compact(&dir, &copy).unwrap_err().code,
        ErrorCode::Eexist
    );
    let (meta, blocks) = open(&copy, None).await.unwrap();
    let loaded = meta.load().await.unwrap();
    assert_eq!(loaded.revision, 2);
    let ns = loaded.namespace.unwrap();
    let NodeData::File(layout) = &ns.nodes.get(&2).unwrap().data else {
        panic!()
    };
    assert_eq!(blocks.get(&layout.extents[0].block).await.unwrap(), b"new");
    assert!(blocks.get(&kept).await.is_err());
    let next = meta.acquire_writer("old", TTL).await.unwrap();
    assert_eq!(next.fence, lease.fence + 1);
    assert_eq!(
        meta.publish(2, &lease, ns.clone()).await.unwrap_err().code,
        ErrorCode::Estale
    );
    assert_eq!(meta.publish(2, &next, ns).await.unwrap(), 3);
    meta.release_writer(&next).await.unwrap();
    OpenOptions::new()
        .write(true)
        .open(&data)
        .unwrap()
        .write_all_at(b"bad", 2 * PAGE)
        .unwrap();
    assert!(offline::compact(&dir, &temp.path().join("bad")).is_err());
}

#[test]
fn import_checks_extent_lengths_and_compares_every_copied_block() {
    let temp = tempdir().unwrap();
    let loaded = mount_rs_core::storage::LoadedMetadata {
        revision: 2,
        namespace: Some(namespace(Some(&BlockId("old".into())))),
    };
    let path = temp.path().join("short");
    assert!(offline::import(&path, loaded.clone(), 3, |_| Ok(b"ab".to_vec())).is_err());
    assert_eq!(path.join(disk::METADATA).metadata().unwrap().len(), 0);
    let mut calls = 0;
    let result = offline::import(&temp.path().join("changed"), loaded, 3, |_| {
        calls += 1;
        Ok(vec![calls; 3])
    });
    assert_eq!(result.unwrap_err().code, ErrorCode::Eio);
    assert_eq!(calls, 2);
}

#[tokio::test]
async fn block_limits_verification_and_foreign_ids() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("a");
    assert!(open(&dir, Some(PAGE)).await.is_err());
    assert!(!dir.exists());
    let (m, b) = open(&dir, Some(PAGE * 3)).await.unwrap();
    let key = b.put(b"abc").await.unwrap();
    assert_eq!(
        b.put(&vec![8; PAGE as usize + 1]).await.unwrap_err().code,
        ErrorCode::Enospc
    );
    let empty = b.put(&[]).await.unwrap();
    assert_eq!(b.get(&empty).await.unwrap(), Vec::<u8>::new());
    assert_eq!(b.put(b"x").await.unwrap_err().code, ErrorCode::Enospc);
    assert_eq!(b.get(&key).await.unwrap(), b"abc");
    assert!(
        b.get(&BlockId(format!("j{}", "é".repeat(60))))
            .await
            .is_err()
    );
    let (other, other_blocks) = open(temp.path().join("b"), None).await.unwrap();
    let foreign = other_blocks.put(b"abc").await.unwrap();
    assert_ne!(key, foreign);
    assert!(b.get(&foreign).await.is_err());
    let lease = m.acquire_writer("owner", TTL).await.unwrap();
    assert!(
        m.publish(0, &lease, namespace(Some(&foreign)))
            .await
            .is_err()
    );
    assert!(m.publish(0, &lease, namespace(Some(&empty))).await.is_err());
    assert_eq!(
        m.publish(0, &lease, namespace(Some(&key))).await.unwrap(),
        1
    );
    let path = dir.join(disk::BLOCKS);
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(b"x", PAGE)
        .unwrap();
    assert_eq!(b.get(&key).await.unwrap_err().code, ErrorCode::Eio);
    drop((other, other_blocks, m, b));
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(PAGE)
        .unwrap();
    assert!(open(&dir, None).await.is_err());
}

#[tokio::test]
async fn wrong_identity_cannot_create_or_repair_another_volume() {
    let tmp = tempdir().unwrap();
    let first = tmp.path().join("first");
    let other = tmp.path().join("other");
    drop(open(&first, None).await.unwrap());
    let id = offline::volume_id(&first).unwrap();
    assert!(open_existing(&other, None, id).await.is_err());
    assert!(!other.exists());
    drop(open(&other, None).await.unwrap());
    let second = offline::volume_id(&other).unwrap();
    assert_ne!(id, second);
    let path = other.join(disk::METADATA);
    let original = fs::read(&path).unwrap();
    let mut partial = original.clone();
    partial.extend_from_slice(b"MRMETA");
    fs::write(&path, &partial).unwrap();
    assert!(open_existing(&other, None, id).await.is_err());
    assert_eq!(fs::read(&path).unwrap(), partial);
    drop(open_existing(&other, None, second).await.unwrap());
    assert_eq!(fs::read(&path).unwrap(), original);
    let active = open_existing(&first, None, id).await.unwrap();
    assert!(offline::volume_id(&first).is_err());
    drop(active);
    assert_eq!(offline::volume_id(&first).unwrap(), id);
}

#[tokio::test]
async fn partial_swapped_and_aliased_volumes_fail_closed() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("a");
    let dir_b = temp.path().join("b");
    let missing = temp.path().join("empty");
    fs::create_dir(&missing).unwrap();
    fs::set_permissions(&missing, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(open(&missing, None).await.is_err());
    drop(open(&dir, None).await.unwrap());
    drop(open(&dir_b, None).await.unwrap());
    let path = dir.join(disk::METADATA);
    let other = dir_b.join(disk::METADATA);
    let saved = dir.join("saved");
    fs::rename(&path, &saved).unwrap();
    assert!(open(&dir, None).await.is_err());
    fs::copy(&other, &path).unwrap();
    assert!(open(&dir, None).await.is_err());
    fs::remove_file(&path).unwrap();
    symlink(&saved, &path).unwrap();
    assert!(open(&dir, None).await.is_err());
    fs::remove_file(&path).unwrap();
    fs::hard_link(&saved, &path).unwrap();
    assert!(open(&dir, None).await.is_err());
    fs::remove_file(&path).unwrap();
    fs::rename(&saved, &path).unwrap();
    let alias = temp.path().join("alias");
    symlink(&dir, &alias).unwrap();
    assert!(open(&alias, None).await.is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(open(&dir, None).await.is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    drop(open(&dir, None).await.unwrap());
    let mut header = OpenOptions::new()
        .write(true)
        .open(dir.join(disk::BLOCKS))
        .unwrap();
    header.write_all(b"bad").unwrap();
    assert!(open(&dir, None).await.is_err());
}

#[tokio::test]
async fn the_block_id_names_exactly_the_sha256_of_the_payload() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path().join("drive");
    let bytes = vec![b'a'; 1_000_000];
    // Include both sides of the checksum scheduling thresholds.
    // Keep the format independent of the hashing implementation.
    let (_, blocks) = open(&dir, None).await.unwrap();
    for (body, digest) in [
        (
            &b""[..],
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
        (
            &b"abc"[..],
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
        (
            &bytes[..32_767],
            "e3ab7df365190d116dd32400a57dd4a1506ac167156b8aa770d29b086cc1cfb4",
        ),
        (
            &bytes[..32_768],
            "b217b65e6f205f41b3fb8ef90cf7c44da93f630ca03965273485bbb21a5cccf5",
        ),
        (
            &bytes[..65_536],
            "bf718b6f653bebc184e1479f1935b8da974d701b893afcf49e701f3e2f9f9c5a",
        ),
        (
            &bytes[..65_537],
            "008ffc88d3c96a9f307524eb361e47c5222a887fc45fa0c1fb8d429c5c23b430",
        ),
        (
            &bytes[..],
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
        ),
    ] {
        let id = blocks.put(body).await.unwrap();
        assert_eq!(&id.0[57..], digest);
        assert_eq!(blocks.get(&id).await.unwrap(), body);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_puts_return_distinct_durable_blocks() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("a");
    let (_, b) = open(&dir, None).await.unwrap();
    let blocks = Arc::new(b);
    let mut work = tokio::task::JoinSet::new();
    for n in 0..128u8 {
        let b = blocks.clone();
        work.spawn(async move {
            let bytes = vec![n; n as usize * 100 + 1];
            (n, b.put(&bytes).await.unwrap())
        });
    }
    let mut found = BTreeMap::new();
    while let Some(res) = work.join_next().await {
        let (n, id) = res.unwrap();
        assert!(found.insert(id, n).is_none());
    }
    assert_eq!(found.len(), 128);
    blocks.flush().await.unwrap();
    drop(blocks);
    let (_, b) = open(&dir, None).await.unwrap();
    for (id, n) in found {
        assert_eq!(b.get(&id).await.unwrap(), vec![n; n as usize * 100 + 1]);
    }
}

#[tokio::test]
async fn a_replacement_of_the_same_size_cannot_receive_a_commit_or_flush() {
    for component in [disk::BLOCKS, disk::METADATA] {
        let root = tempdir().unwrap();
        let dir = root.path().join("drive");
        let (m, b) = open(&dir, None).await.unwrap();
        let lease = m.acquire_writer("writer", TTL).await.unwrap();
        let id = b.put(b"abc").await.unwrap();
        let path = dir.join(component);
        let moved = dir.join("moved");
        fs::rename(&path, &moved).unwrap();
        fs::copy(&moved, &path).unwrap();
        let bytes = fs::read(&path).unwrap();
        // No intervening block put. A replacement must be caught even
        // when the only operation to follow is a metadata publication.
        assert_eq!(
            m.publish(0, &lease, namespace(Some(&id)))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        if component == disk::BLOCKS {
            assert!(b.flush().await.is_err());
            assert!(b.put(b"def").await.is_err());
        } else {
            assert!(m.flush().await.is_err());
        }
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(fs::read(&moved).unwrap(), bytes);
    }
}

#[tokio::test]
async fn a_lost_pack_or_directory_stops_lease_changes_before_the_next_write() {
    for whole_directory in [false, true] {
        for held in [false, true] {
            let root = tempdir().unwrap();
            let dir = root.path().join("drive");
            let (metadata, blocks) = open(&dir, None).await.unwrap();
            let lease = if held {
                Some(metadata.acquire_writer("writer", TTL).await.unwrap())
            } else {
                None
            };
            let moved = if whole_directory {
                dir.clone()
            } else {
                dir.join(disk::BLOCKS)
            };
            let saved = root.path().join("detached");
            let log = fs::read(dir.join(disk::METADATA)).unwrap();
            fs::rename(&moved, &saved).unwrap();
            if whole_directory {
                // Relative opens through the retained descriptor still work.
                symlink(&saved, &moved).unwrap();
            }
            let result = if let Some(lease) = lease {
                metadata.renew_writer(&lease, TTL).await
            } else {
                metadata.acquire_writer("replacement", TTL).await
            };
            assert_eq!(result.unwrap_err().code, ErrorCode::Eio);
            assert_eq!(fs::read(dir.join(disk::METADATA)).unwrap(), log);
            if whole_directory {
                fs::remove_file(&moved).unwrap();
            }
            fs::rename(&saved, &moved).unwrap();
            // Routing must not resume on an owner that lost its storage.
            assert!(blocks.put(b"new").await.is_err());
        }
    }
}

#[tokio::test]
async fn removing_or_truncating_an_open_file_stops_publication() {
    for component in [disk::METADATA, disk::BLOCKS] {
        for truncate in [true, false] {
            let root = tempdir().unwrap();
            let path = root.path().join("volume");
            let (metadata, blocks) = open(&path, None).await.unwrap();
            let lease = metadata.acquire_writer("owner", TTL).await.unwrap();
            let id = blocks.put(b"abc").await.unwrap();
            let file = path.join(component);
            if truncate {
                OpenOptions::new()
                    .write(true)
                    .open(&file)
                    .unwrap()
                    .set_len(17)
                    .unwrap();
            } else {
                fs::remove_file(&file).unwrap();
            }
            if component == disk::BLOCKS {
                assert_eq!(blocks.put(b"xyz").await.unwrap_err().code, ErrorCode::Eio);
                assert!(blocks.flush().await.is_err());
            }
            assert_eq!(
                metadata
                    .publish(0, &lease, namespace(Some(&id)))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::Eio
            );
            assert!(metadata.publish(0, &lease, namespace(None)).await.is_err());
            if truncate {
                assert_eq!(file.metadata().unwrap().len(), 17);
            }
        }
    }
}

#[tokio::test]
async fn commit_rechecks_links_and_permissions_after_checkpoint() {
    use std::os::unix::fs::MetadataExt;

    for component in [disk::BLOCKS, disk::METADATA] {
        for alias in [false, true] {
            let root = tempdir().unwrap();
            let dir = root.path().join("volume");
            let (metadata, blocks) = open(&dir, None).await.unwrap();
            let log = dir.join(disk::METADATA);
            let path = dir.join(component);
            let original = log.metadata().unwrap().ino();
            let first = metadata.acquire_writer("first", TTL).await.unwrap();
            let id = blocks.put(b"abc").await.unwrap();
            for rev in 0..20 {
                metadata
                    .publish(rev, &first, namespace(Some(&id)))
                    .await
                    .unwrap();
            }
            // The replacement is authoritative on this same live handle.
            metadata.release_writer(&first).await.unwrap();
            assert_ne!(log.metadata().unwrap().ino(), original);
            let second = metadata.acquire_writer("second", TTL).await.unwrap();
            let before = fs::read(&log).unwrap();
            if alias {
                fs::hard_link(&path, dir.join("alias")).unwrap();
            } else {
                fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
            }
            let error = metadata
                .publish(20, &second, namespace(None))
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Eio);
            assert_eq!(fs::read(&log).unwrap(), before);
            // Repairing the path does not reactivate an uncertain owner.
            if alias {
                fs::remove_file(dir.join("alias")).unwrap();
            } else {
                fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            }
            assert!(metadata.renew_writer(&second, TTL).await.is_err());
            drop((metadata, blocks));
            let (metadata, blocks) = open(&dir, None).await.unwrap();
            assert_eq!(metadata.load().await.unwrap().revision, 20);
            assert_eq!(blocks.get(&id).await.unwrap(), b"abc");
            metadata.release_writer(&second).await.unwrap();
        }
    }
}

#[tokio::test]
async fn paired_checkpoints_alternate_recover_and_return_to_the_ordinary_log() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let path = dir.join(disk::METADATA);
    let (mut m, mut b) = open(&dir, None).await.unwrap();
    m.enable_paired_checkpoints().await;
    let lease = m.acquire_writer("writer", TTL).await.unwrap();
    let id = b.put(b"abc").await.unwrap();
    for revision in 0..22 {
        let old = fs::read(&path).unwrap();
        let mut ns = namespace(Some(&id));
        ns.default_uid = revision as u32;
        m.publish(revision, &lease, ns).await.unwrap();
        let current = fs::read(&path).unwrap();
        assert_eq!(current.len(), 56 * 1024);
        let seq = (revision + 2) as usize;
        let region = (seq / 4) % 2;
        let standby = (1 - region) * 28 * 1024;
        let active = region * 28 * 1024 + [0, 16, 20, 24][seq % 4] * 1024;
        assert_eq!(
            &current[active + 24..active + 32],
            &(seq as u64).to_le_bytes()
        );
        assert_eq!(&current[active..active + 8], b"MRPAIR01");
        assert_ne!(&current[active..active + 4096], &old[active..active + 4096]);
        assert_eq!(
            &current[standby..standby + 28 * 1024],
            &old[standby..standby + 28 * 1024]
        );
        // Drop a live lease without a clean shutdown. Exercise
        // every slot, including multiple trips around both regions.
        drop((m, b));
        (m, b) = open(&dir, None).await.unwrap();
        let loaded = m.load().await.unwrap();
        assert_eq!(loaded.revision, revision + 1);
        assert_eq!(loaded.namespace.unwrap().default_uid, revision as u32);
        assert_eq!(b.get(&id).await.unwrap(), b"abc");
        assert!(m.acquire_writer("other", TTL).await.is_err());
        m.enable_paired_checkpoints().await;
    }
    let renewed = m.renew_writer(&lease, TTL * 2).await.unwrap();
    drop((m, b));
    let (m, _) = open(&dir, None).await.unwrap();
    assert_eq!(
        m.release_writer(&lease).await.unwrap_err().code,
        ErrorCode::Estale
    );
    m.release_writer(&renewed).await.unwrap();
    assert_eq!(&fs::read(&path).unwrap()[..8], b"MRMETA01");
    drop(m);
    let (m, _) = open(&dir, None).await.unwrap();
    assert_eq!(m.load().await.unwrap().revision, 22);
    let next = m.acquire_writer("other", TTL).await.unwrap();
    assert!(next.fence > lease.fence);
    m.publish(22, &next, namespace(None)).await.unwrap();
}

#[tokio::test]
async fn bad_slots_never_fall_back_to_an_older_revision() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let path = dir.join(disk::METADATA);
    let (mut m, _) = open(&dir, None).await.unwrap();
    m.enable_paired_checkpoints().await;
    let lease = m.acquire_writer("writer", TTL).await.unwrap();
    m.publish(0, &lease, namespace(None)).await.unwrap();
    let first = fs::read(&path).unwrap();
    for revision in 1..20 {
        m.publish(revision, &lease, namespace(None)).await.unwrap();
    }
    drop(m);
    let intact = fs::read(&path).unwrap();
    let mut old_slot = intact.clone();
    old_slot[..16384].copy_from_slice(&first[..16384]);
    let mut swapped = intact.clone();
    swapped.rotate_left(28 * 1024);
    let mut cases = vec![
        old_slot,
        swapped,
        intact[..16384].to_vec(),
        intact[..intact.len() - 1].to_vec(),
    ];
    for index in [
        0,
        24,
        48,
        4095,
        16384,
        16408,
        16432,
        20479,
        28 * 1024,
        44 * 1024 + 100,
        56 * 1024 - 1,
    ] {
        let mut changed = intact.clone();
        changed[index] ^= 1;
        cases.push(changed);
    }
    for data in cases {
        fs::write(&path, &data).unwrap();
        assert!(open(&dir, None).await.is_err());
        assert_eq!(fs::read(&path).unwrap(), data);
    }
    fs::write(&path, &intact).unwrap();
    let (m, _) = open(&dir, None).await.unwrap();
    assert_eq!(m.load().await.unwrap().revision, 20);
    m.publish(20, &lease, namespace(None)).await.unwrap();
    assert_eq!(&fs::read(&path).unwrap()[..8], b"MRMETA01");
}

#[tokio::test]
async fn oversized_paired_publication_can_continue_with_deltas_and_restart() {
    // Overflow either the last delta or the next full checkpoint.
    for small in [1, 2] {
        let temp = tempdir().unwrap();
        let dir = temp.path().join("volume");
        let path = dir.join(disk::METADATA);
        let (mut m, b) = open(&dir, None).await.unwrap();
        m.enable_paired_checkpoints().await;
        let lease = m.acquire_writer("writer", TTL).await.unwrap();
        let id = b.put(b"abc").await.unwrap();
        let mut ns = namespace(Some(&id));
        for rev in 0..small {
            m.publish(rev, &lease, ns.clone()).await.unwrap();
        }
        let mut directory = ns.nodes.get(&1).unwrap().clone();
        let NodeData::Directory { entries } = &mut directory.data else {
            unreachable!()
        };
        for inode in 3..103 {
            let mut file = ns.nodes.get(&2).unwrap().clone();
            file.stats.ino = inode;
            entries.push(DirectoryEntry {
                name: format!("file-{inode:03}"),
                inode,
            });
            ns.nodes.insert(inode, file);
        }
        ns.nodes.insert(1, directory);
        ns.next_inode = 103;
        m.publish(small, &lease, ns.clone()).await.unwrap();
        let checkpoint = fs::read(&path).unwrap();
        assert_eq!(&checkpoint[..8], b"MRMETA01");
        assert!(checkpoint.len() > 16384);
        ns.default_uid = 42;
        m.publish(small + 1, &lease, ns).await.unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().len(),
            checkpoint.len() as u64 + PAGE
        );
        drop((m, b));
        let (mut m, b) = open(&dir, None).await.unwrap();
        m.enable_paired_checkpoints().await;
        let v = m.load().await.unwrap();
        assert_eq!(v.revision, small + 2);
        let ns = v.namespace.unwrap();
        assert_eq!(ns.default_uid, 42);
        assert_eq!(ns.nodes.len(), 102);
        assert_eq!(b.get(&id).await.unwrap(), b"abc");
        // Although the new state fits, the previous snapshot cannot seed a pair.
        m.publish(small + 2, &lease, namespace(None)).await.unwrap();
        assert_eq!(&fs::read(&path).unwrap()[..8], b"MRMETA01");
        drop((m, b));
        let (m, _) = open(&dir, None).await.unwrap();
        assert_eq!(m.load().await.unwrap().revision, small + 3);
    }
}

#[tokio::test]
async fn retired_pages_in_older_slots_are_not_recovered_as_live_blocks() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    let (mut m, b, reuse) = open_with_reuse(&dir, Some(PAGE * 2), None, PAGE)
        .await
        .unwrap();
    m.enable_paired_checkpoints().await;
    let lease = m.acquire_writer("single", TTL).await.unwrap();
    let old = b.put(b"old").await.unwrap();
    m.publish(0, &lease, namespace(Some(&old))).await.unwrap();
    m.publish(1, &lease, namespace(None)).await.unwrap();
    reuse
        .reclaimer
        .apply(&lease, 2, Default::default())
        .unwrap();
    let new = b.put(b"new").await.unwrap();
    assert_eq!(&new.0[..57], &old.0[..57]);
    assert!(b.get(&old).await.is_err());
    m.publish(2, &lease, namespace(Some(&new))).await.unwrap();
    drop((m, b, reuse));
    let (m, b, _) = open_with_reuse(&dir, Some(PAGE * 2), None, PAGE)
        .await
        .unwrap();
    assert_eq!(m.load().await.unwrap().revision, 3);
    assert_eq!(b.get(&new).await.unwrap(), b"new");
    assert!(b.get(&old).await.is_err());
    m.release_writer(&lease).await.unwrap();
}
