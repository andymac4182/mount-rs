use super::*;
use mount_rs_core::chunking::{Chunker, FixedSizeChunker};
use mount_rs_core::storage::NAMESPACE_FORMAT_VERSION;
use mount_rs_core::{S_IFDIR, S_IFREG};

fn database() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    init(&db).unwrap();
    db
}

fn stats(ino: u64, mode: u32, nlink: u64, size: u64) -> Stats {
    Stats {
        dev: 1,
        ino,
        mode,
        nlink,
        uid: 42,
        gid: 10,
        rdev: 0,
        size,
        blksize: 4096,
        blocks: size.div_ceil(512),
        atime_ms: 0,
        mtime_ms: 0,
        ctime_ms: 0,
        birthtime_ms: 0,
    }
}

fn extent(i: u64) -> BlockExtent {
    BlockExtent {
        file_offset: i * 16,
        block: BlockId(format!("block-{i}")),
        block_offset: 3,
        length: 8,
    }
}

fn fixture(files: u64, extents: u64) -> Namespace {
    let chunker = FixedSizeChunker::new(4096).unwrap().config();
    let mut nodes = NodeMap::new();
    let mut entries = vec![];
    for ino in 2..files + 2 {
        let rows = if ino == 2 { extents } else { 0 };
        nodes.insert(
            ino,
            NodeMetadata {
                stats: stats(ino, S_IFREG | 0o644, 1, rows * 16),
                data: NodeData::File(FileLayout {
                    chunker: chunker.clone(),
                    extents: (0..rows).map(extent).collect(),
                }),
            },
        );
        entries.push(DirectoryEntry {
            name: format!("file-{ino}"),
            inode: ino,
        });
    }
    nodes.insert(
        1,
        NodeMetadata {
            stats: stats(1, S_IFDIR | 0o755, 2, 0),
            data: NodeData::Directory { entries },
        },
    );
    Namespace {
        format_version: NAMESPACE_FORMAT_VERSION,
        root: 1,
        next_inode: files + 2,
        default_uid: 42,
        default_gid: 10,
        umask: 0o022,
        default_chunker: chunker,
        nodes,
    }
}

fn extents_mut(ns: &mut Namespace) -> &mut Vec<BlockExtent> {
    let NodeData::File(layout) = &mut ns.nodes.get_mut(&2).unwrap().data else {
        unreachable!()
    };
    &mut layout.extents
}

fn dir(ns: &mut Namespace) -> &mut Vec<DirectoryEntry> {
    let NodeData::Directory { entries } = &mut ns.nodes.get_mut(&1).unwrap().data else {
        unreachable!()
    };
    entries
}

fn assert_round_trip(db: &Connection, id: &str, ns: &Namespace) {
    let actual = load(db, id).unwrap();
    assert_eq!(VolumeRecord::from(&actual), VolumeRecord::from(ns));
    assert_eq!(actual.nodes, ns.nodes);
}

fn count(db: &Connection) -> u64 {
    db.query_row("SELECT COUNT(*) FROM branch_pages", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn page_cost_tracks_tree_height_not_volume_size() {
    // Three inode levels, three extent levels plus header and inode.
    // Check actual rows and counters as well as the externally visible result.
    let mut db = database();
    let tx = db.transaction().unwrap();
    let before = fixture(4096, 8192);
    let (old, initial) = store_measured(&tx, &before, None).unwrap();
    let rows = count(&tx);
    assert_eq!(rows, initial.inserted);
    assert!(rows > 4096);
    let mut after = before.clone();
    extents_mut(&mut after)[4096].block = BlockId("updated".to_owned());
    let (new, changes) = store_measured(&tx, &after, Some((&old, &before))).unwrap();
    assert_ne!(old, new);
    assert_eq!(changes.changed_inodes, 1);
    assert_eq!(count(&tx), rows + changes.inserted);
    assert!(changes.inserted <= 8 && changes.reads <= 8, "{changes:?}");
    let (slice, reads) = range_measured(&tx, &new, 2, 65537, 2).unwrap();
    assert_eq!(
        slice,
        vec![BlockExtent {
            file_offset: 65537,
            block: BlockId("updated".into()),
            block_offset: 4,
            length: 2,
        }]
    );
    assert!(reads.reads <= 8, "{reads:?}");
    assert_eq!(range(&tx, &old, 2, 65536, 8).unwrap(), [extent(4096)]);
    let (same, unchanged) = store_measured(&tx, &after, Some((&new, &after))).unwrap();
    assert_eq!(same, new);
    assert_eq!(unchanged.changed_inodes, 0);
    assert_eq!(unchanged.inserted, 0);
    assert!(unchanged.reads <= 2);
    let pages = Pages::new(&tx);
    let names = pages.dir(&new, 1).unwrap().names.unwrap();
    assert_eq!(pages.find_name(names, "file-4097").unwrap(), Some(4097));
    let name_reads = pages.io.get().reads;
    assert!(name_reads < 12);
    eprintln!(
        "4097 inodes, 8192 extents: initial={initial:?}, update={changes:?}, range={reads:?}, name lookup reads={name_reads}"
    );
    tx.commit().unwrap();
}

#[test]
fn lazy_ranges_clip_edges_and_handle_holes_and_overflow() {
    let db = database();
    let mut ns = fixture(2, 128);
    let mut tail = extent(0);
    tail.file_offset = u64::MAX - 8;
    extents_mut(&mut ns).push(tail.clone());
    ns.nodes.get_mut(&2).unwrap().stats.size = u64::MAX;
    let root = store(&db, &ns, None).unwrap();
    assert_eq!(
        range(&db, &root, 2, 6, 14).unwrap(),
        [
            BlockExtent {
                file_offset: 6,
                block_offset: 9,
                length: 2,
                ..extent(0)
            },
            BlockExtent {
                length: 4,
                ..extent(1)
            },
        ]
    );
    assert_eq!(range(&db, &root, 2, tail.file_offset, 900).unwrap(), [tail]);
    assert!(range(&db, &root, 2, 8, 8).unwrap().is_empty());
    assert!(range(&db, &root, 2, 1, 0).unwrap().is_empty());
    assert!(range(&db, &root, 2, u64::MAX, 100).unwrap().is_empty());
    assert!(range(&db, &root, 3, 0, u64::MAX).unwrap().is_empty());
    assert_eq!(
        range(&db, &root, 1, 0, 1).unwrap_err().code,
        ErrorCode::Eisdir
    );
    assert_eq!(
        range(&db, &root, 65, 0, 1).unwrap_err().code,
        ErrorCode::Enoent
    );
    assert_eq!(
        stat(&db, &root, 2).unwrap(),
        Some(ns.nodes[&2].stats.clone())
    );
    assert_eq!(stat(&db, &root, 66).unwrap(), None);
    assert_eq!(lookup(&db, &root, 2).unwrap().as_ref(), ns.nodes.get(&2));
    assert_round_trip(&db, &root, &ns);
}

#[test]
fn names_preserve_order_and_follow_renames_across_page_boundaries() {
    let db = database();
    let mut before = fixture(140, 0);
    let a = store(&db, &before, None).unwrap();
    assert_eq!(root_inode(&db, &a).unwrap(), 1);
    assert_eq!(totals(&db, &a).unwrap(), (141, 0));
    assert_eq!(
        directory_entries(&db, &a, 1, 139).unwrap_err().code,
        ErrorCode::Eoverflow
    );
    assert_eq!(
        directory_entries(&db, &a, 1, 140).unwrap(),
        *dir(&mut before)
    );
    assert_eq!(
        directory(&db, &a, 1, 44, 87).unwrap(),
        dir(&mut before)[44..131]
    );
    assert_eq!(
        directory(&db, &a, 2, 0, 10).unwrap_err().code,
        ErrorCode::Enotdir
    );
    assert!(directory(&db, &a, 1, u64::MAX, 10).unwrap().is_empty());
    let mut after = before.clone();
    dir(&mut after).rotate_left(62);
    dir(&mut after)[0].name = "different".into();
    let b = store(&db, &after, Some((&a, &before))).unwrap();
    assert_eq!(child(&db, &a, 1, "different").unwrap(), None);
    assert_eq!(child(&db, &a, 1, "file-64").unwrap(), Some(64));
    assert_eq!(child(&db, &b, 1, "file-64").unwrap(), None);
    assert_eq!(child(&db, &b, 1, "different").unwrap(), Some(64));
    for entry in dir(&mut after) {
        assert_eq!(child(&db, &b, 1, &entry.name).unwrap(), Some(entry.inode));
    }
    let mut reduced = after.clone();
    for entry in dir(&mut reduced).split_off(16) {
        reduced.nodes.remove(&entry.inode);
    }
    let c = store(&db, &reduced, Some((&b, &after))).unwrap();
    assert_eq!(child(&db, &c, 1, "different").unwrap(), Some(64));
    assert_eq!(child(&db, &c, 1, "file-2").unwrap(), None);
    assert_eq!(totals(&db, &c).unwrap(), (17, 0));
    assert_round_trip(&db, &c, &reduced);
    let d = store(&db, &after, Some((&c, &reduced))).unwrap();
    assert_round_trip(&db, &d, &after);
    assert_eq!(child(&db, &d, 1, "file-2").unwrap(), Some(2));
}

#[test]
fn inode_radix_grows_and_shrinks_without_truncating_high_keys() {
    let db = database();
    let small = fixture(1, 3);
    let old = store(&db, &small, None).unwrap();
    let mut large = small.clone();
    for high in [64, 4098, 1 << 59, u64::MAX - 1] {
        let mut node = small.nodes[&2].clone();
        node.stats.ino = high;
        large.nodes.insert(high, node);
        dir(&mut large).push(DirectoryEntry {
            name: high.to_string(),
            inode: high,
        });
    }
    large.next_inode = u64::MAX;
    let new = store(&db, &large, Some((&old, &small))).unwrap();
    assert_round_trip(&db, &new, &large);
    assert_eq!(totals(&db, &new).unwrap(), (6, 5));
    let mut shrunk = small.clone();
    shrunk.next_inode = u64::MAX;
    extents_mut(&mut shrunk)[0].block = BlockId("changed".into());
    let newest = store(&db, &shrunk, Some((&new, &large))).unwrap();
    assert_round_trip(&db, &newest, &shrunk);
    assert_eq!(totals(&db, &newest).unwrap(), (2, 1));
    assert_round_trip(&db, &old, &small);
}

#[test]
fn spliced_extent_trees_keep_unchanged_suffixes_and_old_roots() {
    let db = database();
    let mut ns = fixture(1, 5000);
    let mut root = store(&db, &ns, None).unwrap();
    let original = root.clone();
    let mut bigger = ns.clone();
    extents_mut(&mut bigger).insert(
        1,
        BlockExtent {
            file_offset: 8,
            ..extent(0)
        },
    );
    let (split, io) = store_measured(&db, &bigger, Some((&root, &ns))).unwrap();
    assert!(io.inserted <= 10, "{io:?}");
    assert_round_trip(&db, &split, &bigger);
    root = split;
    ns = bigger;
    // Exercise multi-level edits, including a cut across internal pages,
    // a reduction to a single leaf, and growing from a fully sparse file.
    for (start, count) in [
        (300, 3700),
        (0, 1),
        (400, 600),
        (64, 550),
        (1, 47),
        (0, 103),
    ] {
        let mut next = ns.clone();
        let rows = extents_mut(&mut next);
        let end = (start + count).min(rows.len());
        rows.drain(start..end);
        root = store(&db, &next, Some((&root, &ns))).unwrap();
        assert_round_trip(&db, &root, &next);
        ns = next;
    }
    assert!(extents_mut(&mut ns).is_empty());
    let mut restored = ns.clone();
    *extents_mut(&mut restored) = (0..5000).map(extent).collect();
    let recovered = store(&db, &restored, Some((&root, &ns))).unwrap();
    assert_eq!(recovered, original);
    assert_round_trip(&db, &original, &restored);
}

#[test]
fn sweep_retains_shared_pages_through_last_root_and_fails_closed() {
    let mut db = database();
    let a = fixture(4, 150);
    let mut b = a.clone();
    extents_mut(&mut b)[32].block = BlockId("new".into());
    let old = store(&db, &a, None).unwrap();
    let new = store(&db, &b, Some((&old, &a))).unwrap();
    let roots = [old.clone(), new.clone(), old.clone()];
    let live = live_blocks(&db, &roots).unwrap();
    assert_eq!(live.len(), 151);
    assert!(live.contains(&extent(32).block));
    assert!(live.contains(&BlockId("new".into())));
    assert_eq!(sweep(&db, &roots).unwrap_err().code, ErrorCode::Einval);
    let tx = db.transaction().unwrap();
    assert_eq!(sweep(&tx, &roots).unwrap(), 0);
    let (removed, kept) = sweep_with_blocks(&tx, std::slice::from_ref(&new)).unwrap();
    assert!(removed > 0);
    assert_round_trip(&tx, &new, &b);
    assert!(load(&tx, &old).is_err());
    let surviving = live_blocks(&tx, std::slice::from_ref(&new)).unwrap();
    assert_eq!(surviving, kept);
    assert_eq!(surviving.len(), 150);
    assert!(!surviving.contains(&extent(32).block));
    tx.rollback().unwrap();
    assert_round_trip(&db, &old, &a);
    let tx = db.transaction().unwrap();
    let pages = Pages::new(&tx);
    let target = pages.find(&new, 2).unwrap().unwrap().contents.unwrap();
    tx.execute(
        "UPDATE branch_pages SET data = X'00' WHERE id=?1",
        [target.id],
    )
    .unwrap();
    assert!(range(&tx, &new, 2, 0, 8).is_err());
    // The stat path never touches the corrupt extent page.
    assert!(stat(&tx, &new, 2).unwrap().is_some());
    let before = count(&tx);
    assert!(sweep(&tx, std::slice::from_ref(&new)).is_err());
    assert_eq!(count(&tx), before);
    assert!(live_blocks(&tx, &roots).is_err());
    tx.rollback().unwrap();
}

#[test]
fn invalid_deltas_and_unmatched_base_are_rejected() {
    let db = database();
    let ns = fixture(3, 1);
    let root = store(&db, &ns, None).unwrap();
    let mut damaged = ns.clone();
    damaged.nodes.get_mut(&2).unwrap().stats.nlink = 4;
    assert!(store(&db, &damaged, Some((&root, &ns))).is_err());
    let mut stale = ns.clone();
    stale.default_uid = 100;
    assert_eq!(
        store(&db, &ns, Some((&root, &stale))).unwrap_err().code,
        ErrorCode::Estale
    );
    let mut bad = ns.clone();
    extents_mut(&mut bad)[0].length = 17;
    assert!(store(&db, &bad, Some((&root, &ns))).is_err());
    let mut bad = ns.clone();
    bad.nodes.get_mut(&2).unwrap().stats.ino = 3;
    assert!(store(&db, &bad, Some((&root, &ns))).is_err());
    assert_round_trip(&db, &root, &ns);
}

#[test]
fn review_certifies_disjoint_file_edits_without_reading_file_layouts() {
    let db = database();
    let base = fixture(512, 1024);
    let old = store(&db, &base, None).unwrap();
    let mut target = base.clone();
    target.nodes.get_mut(&201).unwrap().stats.gid = 7;
    let target_root = store(&db, &target, Some((&old, &base))).unwrap();
    let mut source = base.clone();
    source.nodes.get_mut(&301).unwrap().stats.gid = 9;
    let source_root = store(&db, &source, Some((&old, &base))).unwrap();
    let pages = Pages::new(&db);
    assert!(
        pages
            .disjoint_file_edits(&old, &target_root, &source_root)
            .unwrap()
    );
    assert!(pages.io.get().reads <= 16, "{:?}", pages.io.get());

    source.nodes.get_mut(&201).unwrap().stats.gid = 11;
    let overlap = store(&db, &source, Some((&old, &base))).unwrap();
    assert!(
        !pages
            .disjoint_file_edits(&old, &target_root, &overlap)
            .unwrap()
    );

    let mut moved = base.clone();
    dir(&mut moved)[0].name = "moved".into();
    let moved_root = store(&db, &moved, Some((&old, &base))).unwrap();
    assert!(
        !pages
            .disjoint_file_edits(&old, &target_root, &moved_root)
            .unwrap()
    );
}

#[test]
fn landing_reuses_incoming_extent_pages_and_leaves_other_subtrees_untouched() {
    let db = database();
    let base = fixture(4096, 8192);
    let old = store(&db, &base, None).unwrap();
    let mut target = base.clone();
    target.nodes.get_mut(&201).unwrap().stats.gid = 7;
    let target_root = store(&db, &target, Some((&old, &base))).unwrap();
    let mut source = base.clone();
    let stats = &mut source.nodes.get_mut(&2).unwrap().stats;
    stats.size += 16;
    stats.blocks = stats.size.div_ceil(512);
    extents_mut(&mut source).push(extent(8192));
    source.nodes.get_mut(&3).unwrap().stats.gid = 12;
    let source_root = store(&db, &source, Some((&old, &base))).unwrap();

    let pages = Pages::new(&db);
    let plan = pages
        .plan_file_merge(&old, &target_root, &source_root)
        .unwrap()
        .unwrap();
    let planning = pages.io.get();
    assert!(
        planning.reads <= 21 && planning.inserted == 0,
        "{planning:?}"
    );
    let floor = 1 << 30;
    let result = pages.apply_file_merge(plan, floor, 2 * floor).unwrap();
    let io = pages.io.get();
    // The three target index levels are read once. The rewritten leaf
    // matches an existing source index page, so put verifies its bytes.
    assert!(io.reads - planning.reads <= 3 + io.reused, "{io:?}");
    assert!(io.inserted + io.reused <= 4, "{io:?}");
    target
        .nodes
        .replace_from_snapshot(source.nodes.snapshot_node(&2).unwrap());
    target.nodes.get_mut(&3).unwrap().stats.gid = 12;
    target.next_inode = floor;
    assert_round_trip(&db, &result, &target);
    assert_eq!(
        totals(&db, &result).unwrap().1,
        source.nodes[&2].stats.blocks
    );
    let incoming = pages
        .find(&source_root, 2)
        .unwrap()
        .unwrap()
        .contents
        .unwrap();
    let landed = pages.find(&result, 2).unwrap().unwrap().contents.unwrap();
    assert_eq!(landed.id, incoming.id);
    assert_round_trip(&db, &source_root, &source);
}

#[test]
fn relative_load_and_diff_skip_shared_paths_even_across_height_changes() {
    let db = database();
    let before = fixture(512, 1024);
    let old = store(&db, &before, None).unwrap();
    let mut after = before.clone();
    after.nodes.get_mut(&201).unwrap().stats.gid = 7;
    let new = store(&db, &after, Some((&old, &before))).unwrap();
    let pages = Pages::new(&db);
    let loaded = pages.relative(&new, &old, &before).unwrap();
    assert!(pages.io.get().reads <= 7, "{:?}", pages.io.get());
    assert_eq!(loaded.nodes, after.nodes);
    let mut reported = Vec::new();
    before.nodes.differences(&loaded.nodes, |id, _, _| {
        reported.push(id);
        true
    });
    assert_eq!(reported, [201]);
    assert_eq!(changed_inodes(&db, &old, &new).unwrap(), [201]);
    assert!(changed_inodes(&db, &old, &old).unwrap().is_empty());
    let mut larger = after.clone();
    let high = (1 << 56) + 2;
    let mut extra = after.nodes[&3].clone();
    extra.stats.ino = high;
    larger.nodes.insert(high, extra);
    larger.next_inode = high + 1;
    dir(&mut larger).push(DirectoryEntry {
        name: "high".into(),
        inode: high,
    });
    let tall = store(&db, &larger, Some((&new, &after))).unwrap();
    assert_eq!(changed_inodes(&db, &old, &tall).unwrap(), [1, 201, high]);
    assert_eq!(changed_inodes(&db, &tall, &new).unwrap(), [1, high]);
    assert_eq!(
        load_relative(&db, &tall, &old, &before).unwrap().nodes,
        larger.nodes
    );
    assert_eq!(
        load_relative(&db, &new, &tall, &larger).unwrap().nodes,
        after.nodes
    );
}

#[test]
fn disjoint_overwrites_skip_undisturbed_extent_pages() {
    let db = database();
    let old = fixture(2, 5000);
    let first = store(&db, &old, None).unwrap();
    let mut next = old.clone();
    extents_mut(&mut next)[0].block = BlockId("first".into());
    extents_mut(&mut next)[4999].block = BlockId("last".into());
    let (second, work) = store_measured(&db, &next, Some((&first, &old))).unwrap();
    assert!(work.inserted <= 8 && work.reads <= 7, "{work:?}");
    assert_round_trip(&db, &second, &next);
    assert_round_trip(&db, &first, &old);
}

#[test]
fn different_physical_partitions_are_not_semantic_changes() {
    let db = database();
    let base = fixture(1, 128);
    let root = store(&db, &base, None).unwrap();
    let mut inserted = base.clone();
    extents_mut(&mut inserted).insert(
        1,
        BlockExtent {
            file_offset: 8,
            ..extent(0)
        },
    );
    let middle = store(&db, &inserted, Some((&root, &base))).unwrap();
    let restored = store(&db, &base, Some((&middle, &inserted))).unwrap();
    assert_ne!(root, restored);
    assert!(changed_inodes(&db, &root, &restored).unwrap().is_empty());
    assert_round_trip(&db, &restored, &base);
}

#[test]
fn reopened_snapshots_match_flat_layout_after_repeated_edits() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("pages.db");
    let mut db = Connection::open(&path).unwrap();
    init(&db).unwrap();
    let mut ns = fixture(1, 257);
    let first = store(&db, &ns, None).unwrap();
    let mut previous = first.clone();
    let tx = db.transaction().unwrap();
    for round in 0..48_u64 {
        let mut next = ns.clone();
        // Include holes, splits and mixed insertions with a deterministic
        // ordering. Compare the immutable tree against the flat Vec oracle.
        for i in 0..(round % 5 + 1) {
            let slot = (round * 37 + i * 113) % 257;
            let rows = extents_mut(&mut next);
            match rows.binary_search_by_key(&(slot * 16), |row| row.file_offset) {
                Ok(index) if round % 3 == 0 => {
                    rows[index].block = BlockId(format!("{round}-{i}"));
                }
                Ok(index) => {
                    rows.remove(index);
                }
                Err(index) => rows.insert(index, extent(slot)),
            }
        }
        let id = store(&tx, &next, Some((&previous, &ns))).unwrap();
        let actual = range(&tx, &id, 2, 0, u64::MAX).unwrap();
        assert_eq!(actual, *extents_mut(&mut next), "round {round}");
        previous = id;
        ns = next;
    }
    tx.commit().unwrap();
    drop(db);
    let mut reopened = Connection::open(path).unwrap();
    init(&reopened).unwrap();
    assert_round_trip(&reopened, &first, &fixture(1, 257));
    assert_round_trip(&reopened, &previous, &ns);
    let tx = reopened.transaction().unwrap();
    assert!(sweep(&tx, &[first, previous.clone()]).unwrap() > 0);
    assert_round_trip(&tx, &previous, &ns);
    tx.commit().unwrap();
}

#[test]
fn lazy_single_file_edit_reads_and_writes_only_the_selected_spine() {
    for (files, bound) in [(8, 4), (4097, 6)] {
        let mut db = database();
        let mut ns = fixture(files, 4);
        ns.nodes.get_mut(&2).unwrap().stats.nlink = 2;
        dir(&mut ns).push(DirectoryEntry {
            name: "alias".into(),
            inode: 2,
        });
        let old = store(&db, &ns, None).unwrap();
        let original_rows = count(&db);
        let tx = db.transaction().unwrap();

        // Make the immediately adjacent file and root directory listing
        // unreadable. Even a read-only scan of unrelated pages would fail.
        let pages = Pages::new(&tx);
        let other = pages.find(&old, 3).unwrap().unwrap();
        let other_id = digest(&serde_json::to_vec(&Page::Inode(other)).unwrap());
        let listing = pages.dir(&old, 1).unwrap().contents.unwrap();
        assert_eq!(
            tx.execute(
                "UPDATE branch_pages SET data = X'00' WHERE id IN (?1, ?2)",
                params![other_id, listing.id]
            )
            .unwrap(),
            2
        );
        assert!(lookup(&tx, &old, 3).is_err());
        assert!(directory(&tx, &old, 1, 0, 1).is_err());

        let (mut value, reads) = file(&tx, &old, 2).unwrap();
        assert_eq!(value, ns.nodes[&2]);
        assert_eq!(reads.reads, bound);
        let (unchanged, noop) = replace_file(&tx, &old, 2, &value).unwrap();
        assert_eq!(unchanged, old);
        assert_eq!(noop.changed_inodes, 0);
        assert_eq!(noop.inserted, 0);

        value.stats.size = 1024;
        value.stats.blocks = 2;
        let NodeData::File(layout) = &mut value.data else {
            unreachable!()
        };
        layout.extents[1].block = BlockId("other".into());
        let (next, edit) = replace_file(&tx, &old, 2, &value).unwrap();
        assert_eq!(edit.changed_inodes, 1);
        assert_eq!(edit.reads, bound);
        assert_eq!(edit.inserted, bound);
        assert_eq!(count(&tx) - original_rows, bound);
        assert_eq!(changed_inodes(&tx, &old, &next).unwrap(), [2]);
        assert_eq!(totals(&tx, &old).unwrap(), (files + 1, 1));
        assert_eq!(totals(&tx, &next).unwrap(), (files + 1, 2));
        assert_eq!(file(&tx, &next, 2).unwrap().0, value);
        assert_eq!(file(&tx, &old, 2).unwrap().0, ns.nodes[&2]);
        eprintln!("{files} files: hydrate={reads:?}, edit={edit:?}");
        tx.rollback().unwrap();

        assert_eq!(count(&db), original_rows);
        assert!(stat(&db, &next, 2).is_err());
        let tx = db.transaction().unwrap();
        let committed = replace_file(&tx, &old, 2, &value).unwrap().0;
        assert_eq!(next, committed);
        tx.commit().unwrap();
        assert_eq!(child(&db, &next, 1, "alias").unwrap(), Some(2));
        assert_eq!(child(&db, &next, 1, "file-2").unwrap(), Some(2));
        assert_eq!(stat(&db, &old, 3).unwrap(), stat(&db, &next, 3).unwrap());
        ns.nodes.insert(2, value);
        assert_round_trip(&db, &next, &ns);
    }
}

#[test]
fn lazy_single_file_edit_rejects_invalid_layout_identity_and_nonfiles() {
    let mut db = database();
    let mut ns = fixture(2, 2);
    let link = ns.nodes.get_mut(&3).unwrap();
    link.stats.mode = mount_rs_core::S_IFLNK | 0o777;
    link.data = NodeData::Symlink {
        target: "file-2".into(),
    };
    let id = store(&db, &ns, None).unwrap();
    let tx = db.transaction().unwrap();
    let rows = count(&tx);
    let original = &ns.nodes[&2];
    for (ino, expected) in [
        (1, ErrorCode::Eisdir),
        (3, ErrorCode::Einval),
        (4, ErrorCode::Enoent),
        (66, ErrorCode::Enoent),
    ] {
        assert_eq!(file(&tx, &id, ino).unwrap_err().code, expected);
        assert_eq!(
            replace_file(&tx, &id, ino, original).unwrap_err().code,
            expected
        );
    }
    let reject = |value: &NodeMetadata| {
        assert_eq!(
            replace_file(&tx, &id, 2, value).unwrap_err().code,
            ErrorCode::Einval
        );
    };
    let mut wrong = original.clone();
    wrong.stats.ino = 66;
    reject(&wrong);
    wrong = original.clone();
    wrong.stats.nlink = 0;
    reject(&wrong);
    wrong = original.clone();
    wrong.stats.uid = 123;
    reject(&wrong);
    wrong = original.clone();
    wrong.stats.dev = 2;
    reject(&wrong);
    wrong = original.clone();
    wrong.stats.size = 1;
    reject(&wrong);
    wrong = original.clone();
    wrong.stats.mode = S_IFDIR | 0o755;
    reject(&wrong);
    wrong = original.clone();
    wrong.data = ns.nodes[&3].data.clone();
    wrong.stats.mode = ns.nodes[&3].stats.mode;
    reject(&wrong);
    wrong = original.clone();
    let NodeData::File(layout) = &mut wrong.data else {
        unreachable!()
    };
    layout.chunker = FixedSizeChunker::new(1024).unwrap().config();
    reject(&wrong);
    assert_eq!(count(&tx), rows);
    assert_round_trip(&tx, &id, &ns);
}
