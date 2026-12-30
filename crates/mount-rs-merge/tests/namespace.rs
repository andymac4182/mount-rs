use mount_rs_core::chunking::{Chunker, FixedSizeChunker};
use mount_rs_core::storage::{
    BlockExtent, BlockId, BlockStore, DirectoryEntry, FileLayout, NAMESPACE_FORMAT_VERSION,
    Namespace, NodeData, NodeMetadata,
};
use mount_rs_core::{ErrorCode, Result, S_IFDIR, S_IFREG, Stats};
use mount_rs_memory::MemoryBlockStore;
use mount_rs_merge::content::ContentMerge;
use mount_rs_merge::{
    ChangeKind, Conflict, ConflictKind, MergeOptions, MergePolicy, diff, merge, merge_with_blocks,
    merge_with_handler, preview_with_blocks,
};

fn record(ino: u64, data: NodeData) -> NodeMetadata {
    let directory = matches!(data, NodeData::Directory { .. });
    let size = if let NodeData::File(layout) = &data {
        layout
            .extents
            .last()
            .map_or(0, |e| e.file_offset + e.length)
    } else {
        0
    };
    NodeMetadata {
        stats: Stats {
            dev: 1,
            ino,
            mode: if directory {
                S_IFDIR | 0o755
            } else {
                S_IFREG | 0o644
            },
            nlink: if directory { 2 } else { 1 },
            uid: 0,
            gid: 0,
            rdev: 0,
            size,
            blksize: 4096,
            blocks: size.div_ceil(512),
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        },
        data,
    }
}

fn directory() -> NodeData {
    NodeData::Directory { entries: vec![] }
}

fn extent(file_offset: u64, block: &str, block_offset: u64, length: u64) -> BlockExtent {
    BlockExtent {
        file_offset,
        block: BlockId(block.to_owned()),
        block_offset,
        length,
    }
}

fn file(extents: Vec<BlockExtent>) -> NodeData {
    NodeData::File(FileLayout {
        chunker: FixedSizeChunker::new(4096).unwrap().config(),
        extents,
    })
}

fn block(id: &str) -> NodeData {
    file(vec![extent(0, id, 0, 1)])
}

fn empty() -> Namespace {
    let mut ns = Namespace {
        format_version: NAMESPACE_FORMAT_VERSION,
        root: 1,
        next_inode: 2,
        default_uid: 0,
        default_gid: 0,
        umask: 0o022,
        default_chunker: FixedSizeChunker::new(4096).unwrap().config(),
        nodes: Default::default(),
    };
    ns.nodes.insert(1, record(1, directory()));
    ns
}

fn entries(ns: &mut Namespace, dir: u64) -> &mut Vec<DirectoryEntry> {
    let NodeData::Directory { entries } = &mut ns.nodes.get_mut(&dir).unwrap().data else {
        panic!()
    };
    entries
}

fn name(ns: &Namespace, dir: u64, name: &str) -> u64 {
    let NodeData::Directory { entries } = &ns.nodes[&dir].data else {
        panic!()
    };
    entries.iter().find(|e| e.name == name).unwrap().inode
}

fn add(ns: &mut Namespace, parent: u64, name: &str, data: NodeData) -> u64 {
    let id = ns.next_inode;
    ns.next_inode += 1;
    if matches!(data, NodeData::Directory { .. }) {
        ns.nodes.get_mut(&parent).unwrap().stats.nlink += 1;
    }
    ns.nodes.insert(id, record(id, data));
    entries(ns, parent).push(DirectoryEntry {
        name: name.to_owned(),
        inode: id,
    });
    id
}

fn link(ns: &mut Namespace, parent: u64, name: &str, id: u64) {
    entries(ns, parent).push(DirectoryEntry {
        name: name.to_owned(),
        inode: id,
    });
    ns.nodes.get_mut(&id).unwrap().stats.nlink += 1;
}

fn opts(policy: MergePolicy) -> MergeOptions {
    MergeOptions {
        policy,
        ..Default::default()
    }
}

fn merged(base: &Namespace, target: &Namespace, source: &Namespace) -> Namespace {
    let result = merge(base, target, source, &MergeOptions::default()).unwrap();
    assert!(result.conflicts.is_empty(), "{:?}", result.conflicts);
    result.namespace.unwrap()
}

fn conflict(
    base: &Namespace,
    target: &Namespace,
    source: &Namespace,
    path: &str,
    kind: ConflictKind,
) {
    let outcome = merge(base, target, source, &MergeOptions::default()).unwrap();
    assert!(outcome.namespace.is_none());
    assert_eq!(
        outcome.conflicts,
        [Conflict {
            path: path.into(),
            kind
        }]
    );
}

#[test]
fn colliding_allocations_rewrite_parents_and_aliases_without_touching_target() {
    let base = empty();
    let mut ours = base.clone();
    let mut theirs = base.clone();
    let od = add(&mut ours, 1, "ours", directory());
    let td = add(&mut theirs, 1, "theirs", directory());
    let a = add(&mut ours, od, "a", block("a"));
    let b = add(&mut theirs, td, "b", block("b"));
    link(&mut theirs, 1, "alias", b);
    let outcome = merge(&base, &ours, &theirs, &MergeOptions::default()).unwrap();
    let result = outcome.namespace.unwrap();
    let dir = name(&result, 1, "theirs");
    let mapped = name(&result, dir, "b");
    assert_ne!(dir, od);
    assert_eq!(outcome.remapped[&td], dir);
    assert_eq!(outcome.remapped[&b], mapped);
    assert_eq!(name(&result, 1, "alias"), mapped);
    assert_eq!(result.nodes[&mapped].stats.nlink, 2);
    assert_eq!(result.nodes[&mapped].data, block("b"));
    assert_eq!(result.nodes[&a].data, block("a"));
    assert_eq!(result.nodes[&1].stats.nlink, 4);
    assert_eq!(name(&theirs, 1, "alias"), b);
    assert_eq!(ours.nodes.len(), 3);
}

#[test]
fn matching_new_directories_merge_children_and_identical_files_collapse() {
    let base = empty();
    let mut ours = empty();
    let mut theirs = empty();
    let ours_dir = add(&mut ours, 1, "dir", directory());
    add(&mut ours, ours_dir, "a", block("a"));
    add(&mut ours, ours_dir, "same", block("same"));
    let theirs_dir = add(&mut theirs, 1, "dir", directory());
    add(&mut theirs, theirs_dir, "same", block("same"));
    add(&mut theirs, theirs_dir, "b", block("b"));
    let mut result = merged(&base, &ours, &theirs);
    assert_eq!(result.nodes.len(), 5);
    assert_eq!(
        entries(&mut result, ours_dir)
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "same", "b"]
    );
}

#[test]
fn rename_carries_content_and_permission_edits_across_hard_links() {
    let mut base = empty();
    let dir = add(&mut base, 1, "old", directory());
    let id = add(&mut base, dir, "x", block("initial"));
    link(&mut base, 1, "y", id);
    let mut ours = base.clone();
    entries(&mut ours, 1)[0].name = "new".into();
    ours.nodes.get_mut(&id).unwrap().stats.mode = S_IFREG | 0o600;
    let mut theirs = base.clone();
    theirs.nodes.get_mut(&id).unwrap().data = block("edited");
    link(&mut theirs, dir, "z", id);
    let result = merged(&base, &ours, &theirs);
    assert_eq!(name(&result, 1, "new"), dir);
    assert_eq!(name(&result, dir, "x"), id);
    assert_eq!(name(&result, dir, "z"), id);
    assert_eq!(result.nodes[&id].stats.nlink, 3);
    assert_eq!(result.nodes[&id].stats.mode, S_IFREG | 0o600);
    assert_eq!(result.nodes[&id].data, block("edited"));
    let changes = diff(&base, &result).unwrap();
    assert_eq!(changes.len(), 3);
    assert_eq!(changes[0].kind, ChangeKind::Renamed);
    assert_eq!(changes[0].from.as_deref(), Some("/old"));
    assert_eq!(changes[0].path, "/new");
    assert_eq!(changes[1].path, "/new/z");
    assert_eq!(changes[1].kind, ChangeKind::Added);
    assert_eq!(changes[2].path, "/y");
    assert_eq!(changes[2].kind, ChangeKind::Modified);
}

#[test]
fn divergent_renames_require_explicit_resolution() {
    let mut base = empty();
    let id = add(&mut base, 1, "old", block("data"));
    let mut ours = base.clone();
    let mut theirs = base.clone();
    entries(&mut ours, 1)[0].name = "a".into();
    entries(&mut theirs, 1)[0].name = "b".into();
    conflict(&base, &ours, &theirs, "/old", ConflictKind::RenameRename);
    let mut options = MergeOptions::default();
    options.paths.insert("/old".into(), MergePolicy::Theirs);
    let result = merge(&base, &ours, &theirs, &options)
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(name(&result, 1, "b"), id);
    assert_eq!(result.nodes[&id].stats.nlink, 1);
}

#[test]
fn competing_moves_to_one_name_do_not_drop_the_losing_file() {
    let mut base = empty();
    let a = add(&mut base, 1, "a", block("a"));
    let b = add(&mut base, 1, "b", block("b"));
    let mut ours = base.clone();
    let mut theirs = base.clone();
    entries(&mut ours, 1)[0].name = "x".into();
    entries(&mut theirs, 1)[1].name = "x".into();
    conflict(&base, &ours, &theirs, "/x", ConflictKind::NameCollision);
    let result = merge(&base, &ours, &theirs, &opts(MergePolicy::Ours))
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(name(&result, 1, "x"), a);
    assert_eq!(name(&result, 1, "b"), b);
}

#[test]
fn opposed_directory_moves_do_not_manufacture_an_unreachable_cycle() {
    let mut base = empty();
    let a = add(&mut base, 1, "a", directory());
    let b = add(&mut base, 1, "b", directory());
    let mut ours = base.clone();
    let mut theirs = base.clone();
    for (ns, index, parent) in [(&mut ours, 0, b), (&mut theirs, 1, a)] {
        let child = entries(ns, 1).remove(index);
        entries(ns, parent).push(child);
        ns.nodes.get_mut(&1).unwrap().stats.nlink -= 1;
        ns.nodes.get_mut(&parent).unwrap().stats.nlink += 1;
    }
    conflict(&base, &ours, &theirs, "/", ConflictKind::Topology);
}

#[test]
fn subtree_deletion_conflicts_at_root_and_resolution_restores_unchanged_siblings() {
    let mut base = empty();
    let dir = add(&mut base, 1, "d", directory());
    let sub = add(&mut base, dir, "sub", directory());
    let id = add(&mut base, sub, "old", block("old"));
    let sibling = add(&mut base, sub, "unchanged", block("still here"));
    let ours = empty();
    let mut theirs = base.clone();
    theirs.nodes.get_mut(&id).unwrap().data = block("changed");
    add(&mut theirs, sub, "new", block("new"));
    conflict(&base, &ours, &theirs, "/d", ConflictKind::DeleteModify);
    conflict(&base, &theirs, &ours, "/d", ConflictKind::DeleteModify);
    let mut options = MergeOptions::default();
    options.paths.insert("/d".into(), MergePolicy::Theirs);
    let result = merge(&base, &ours, &theirs, &options)
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(name(&result, sub, "unchanged"), sibling);
    assert!(diff(&result, &theirs).unwrap().is_empty());
    let deleted = merge(&base, &ours, &theirs, &opts(MergePolicy::Ours))
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(deleted.nodes.len(), 1);
    assert_eq!(merged(&base, &ours, &base).nodes.len(), 1);
}

#[test]
fn keep_both_uses_unique_sibling_and_preserves_source_contents() {
    for created in [false, true] {
        let mut base = empty();
        add(&mut base, 1, "f.source", block("unrelated"));
        if !created {
            add(&mut base, 1, "f", block("base"));
        }
        let mut ours = base.clone();
        let mut theirs = base.clone();
        for (ns, value) in [(&mut ours, "ours"), (&mut theirs, "theirs")] {
            if created {
                add(ns, 1, "f", block(value));
            } else {
                ns.nodes.get_mut(&3).unwrap().data = block(value);
            }
        }
        conflict(
            &base,
            &ours,
            &theirs,
            "/f",
            if created {
                ConflictKind::NameCollision
            } else {
                ConflictKind::Content
            },
        );
        let result = merge(&base, &ours, &theirs, &opts(MergePolicy::KeepBoth))
            .unwrap()
            .namespace
            .unwrap();
        for (path, content) in [
            ("f", "ours"),
            ("f.source", "unrelated"),
            ("f.source.1", "theirs"),
        ] {
            assert_eq!(result.nodes[&name(&result, 1, path)].data, block(content));
        }
    }
}

#[test]
fn per_path_resolutions_combine_and_validation_rejects_ambiguous_names() {
    let mut base = empty();
    let a = add(&mut base, 1, "a", block("old"));
    let b = add(&mut base, 1, "b", block("old"));
    let mut ours = base.clone();
    let mut theirs = base.clone();
    for id in [a, b] {
        ours.nodes.get_mut(&id).unwrap().data = block("ours");
        theirs.nodes.get_mut(&id).unwrap().data = block("theirs");
    }
    let mut options = opts(MergePolicy::Ours);
    options.paths.insert("/a".into(), MergePolicy::Theirs);
    let result = merge(&base, &ours, &theirs, &options)
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(result.nodes[&a].data, block("theirs"));
    assert_eq!(result.nodes[&b].data, block("ours"));
    options.paths.insert("/b/../a".into(), MergePolicy::Ours);
    assert_eq!(
        merge(&base, &ours, &theirs, &options).unwrap_err().code,
        ErrorCode::Einval
    );
}

#[test]
fn sparse_extent_merge_is_opt_in_handles_offsets_and_rejects_overlapping_changes() {
    let mut base = empty();
    let end = u64::MAX - 8;
    let id = add(
        &mut base,
        1,
        "sparse",
        file(vec![extent(0, "base", 3, 8), extent(end, "tail", 0, 8)]),
    );
    let mut ours = base.clone();
    let mut theirs = base.clone();
    ours.nodes.get_mut(&id).unwrap().data = file(vec![
        extent(0, "ours", 0, 2),
        extent(2, "base", 5, 6),
        extent(end, "tail", 0, 8),
    ]);
    theirs.nodes.get_mut(&id).unwrap().data = file(vec![
        extent(0, "base", 3, 6),
        extent(10, "new", 1, 2),
        extent(end, "theirs", 0, 8),
    ]);
    conflict(&base, &ours, &theirs, "/sparse", ConflictKind::Content);
    let options = MergeOptions {
        merge_extents: true,
        ..Default::default()
    };
    let result = merge(&base, &ours, &theirs, &options)
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(
        result.nodes[&id].data,
        file(vec![
            extent(0, "ours", 0, 2),
            extent(2, "base", 5, 4),
            extent(10, "new", 1, 2),
            extent(end, "theirs", 0, 8)
        ])
    );
    theirs.nodes.get_mut(&id).unwrap().data = block("overlap");
    assert!(
        merge(&base, &ours, &theirs, &options)
            .unwrap()
            .namespace
            .is_none()
    );
    theirs.nodes.get_mut(&id).unwrap().stats.size = 1;
    assert!(
        merge(&base, &ours, &theirs, &options)
            .unwrap()
            .namespace
            .is_none()
    );
}

#[test]
fn orphaned_handles_are_private_and_inode_reservations_propagate() {
    let base = empty();
    let mut ours = empty();
    let mut theirs = empty();
    let a = add(&mut ours, 1, "a", block("orphan ours"));
    entries(&mut ours, 1).clear();
    ours.nodes.get_mut(&a).unwrap().stats.nlink = 0;
    let b = add(&mut theirs, 1, "b", block("orphan theirs"));
    entries(&mut theirs, 1).clear();
    theirs.nodes.get_mut(&b).unwrap().stats.nlink = 0;
    theirs.next_inode = 1 << 48;
    add(&mut theirs, 1, "c", block("live"));
    let result = merged(&base, &ours, &theirs);
    assert_eq!(result.nodes[&a].data, block("orphan ours"));
    assert_eq!(result.next_inode, (1 << 48) + 1);
    assert_eq!(result.nodes.len(), 3);
}

#[test]
fn inode_exhaustion_is_reported_before_publication() {
    let base = empty();
    let mut ours = empty();
    let mut theirs = empty();
    add(&mut ours, 1, "a", block("a"));
    add(&mut theirs, 1, "b", block("b"));
    theirs.next_inode = u64::MAX;
    assert_eq!(
        merge(&base, &ours, &theirs, &MergeOptions::default())
            .unwrap_err()
            .code,
        ErrorCode::Eoverflow
    );
}

struct Custom;
impl ContentMerge for Custom {
    fn merge(
        &self,
        path: &str,
        base: &[u8],
        target: &[u8],
        source: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        assert_eq!(path, "/doc");
        assert_eq!(base, b"a\nb\n");
        assert_eq!(target, b"A\nb\n");
        assert_eq!(source, b"a\nB\n");
        Ok(Some(b"custom".to_vec()))
    }
}

#[tokio::test]
async fn content_resolution_uses_selected_handler_and_previews_without_publishing() {
    let blocks = MemoryBlockStore::new();
    let mut revisions = Vec::new();
    for data in [b"a\nb\n", b"A\nb\n", b"a\nB\n"] {
        let mut ns = empty();
        let id = blocks.put(data).await.unwrap();
        add(&mut ns, 1, "doc", file(vec![extent(0, &id.0, 0, 4)]));
        revisions.push(ns);
    }
    let [base, ours, theirs] = revisions.as_slice() else {
        unreachable!()
    };
    let options = opts(MergePolicy::Text);
    assert!(
        merge(base, ours, theirs, &options)
            .unwrap()
            .namespace
            .is_none()
    );
    assert!(
        preview_with_blocks(base, ours, theirs, &options, &blocks)
            .await
            .unwrap()
            .is_empty()
    );
    for (outcome, expected) in [
        (
            merge_with_blocks(base, ours, theirs, &options, &blocks)
                .await
                .unwrap(),
            b"A\nB\n".as_slice(),
        ),
        (
            merge_with_handler(
                base,
                ours,
                theirs,
                &MergeOptions::default(),
                &blocks,
                &Custom,
            )
            .await
            .unwrap(),
            b"custom".as_slice(),
        ),
    ] {
        let ns = outcome.namespace.unwrap();
        let NodeData::File(layout) = &ns.nodes[&2].data else {
            panic!()
        };
        assert_eq!(ns.nodes[&2].stats.size, expected.len() as u64);
        assert_eq!(
            blocks.get(&layout.extents[0].block).await.unwrap(),
            expected
        );
    }
}

#[test]
fn resolving_deleted_parent_restores_all_aliases_of_modified_file() {
    let mut base = empty();
    let dir = add(&mut base, 1, "d", directory());
    let f = add(&mut base, dir, "a", block("old"));
    link(&mut base, dir, "b", f);
    let mut theirs = base.clone();
    theirs.nodes.get_mut(&f).unwrap().data = block("changed");
    conflict(&base, &empty(), &theirs, "/d", ConflictKind::DeleteModify);
    let result = merge(&base, &empty(), &theirs, &opts(MergePolicy::Theirs))
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(result.nodes[&f].stats.nlink, 2);
    assert_eq!(result.nodes[&f].data, block("changed"));
}

#[test]
fn resolving_new_directory_collision_preserves_old_file_moved_into_it() {
    let mut base = empty();
    let f = add(&mut base, 1, "file", block("old"));
    let mut ours = base.clone();
    let mut theirs = base.clone();
    add(&mut ours, 1, "new", block("ours"));
    let d = add(&mut theirs, 1, "new", directory());
    let file = entries(&mut theirs, 1).remove(0);
    entries(&mut theirs, d).push(file);
    conflict(&base, &ours, &theirs, "/new", ConflictKind::NameCollision);
    let result = merge(&base, &ours, &theirs, &opts(MergePolicy::Ours))
        .unwrap()
        .namespace
        .unwrap();
    assert_eq!(name(&result, 1, "file"), f);
    assert_eq!(result.nodes[&f].data, block("old"));
}

#[test]
fn concurrent_attribute_changes_merge_by_field_and_conflict_on_same_field() {
    let mut base = empty();
    let id = add(&mut base, 1, "f", block("first"));
    let mut ours = base.clone();
    let mut theirs = base.clone();
    ours.nodes.get_mut(&id).unwrap().stats.uid = 4;
    theirs.nodes.get_mut(&id).unwrap().stats.gid = 5;
    theirs.nodes.get_mut(&id).unwrap().stats.mtime_ms = 7;
    let ns = merged(&base, &ours, &theirs);
    assert_eq!(ns.nodes[&id].stats.uid, 4);
    assert_eq!(ns.nodes[&id].stats.gid, 5);
    assert_eq!(ns.nodes[&id].stats.mtime_ms, 7);
    theirs.nodes.get_mut(&id).unwrap().stats.uid = 6;
    conflict(&base, &ours, &theirs, "/f", ConflictKind::Metadata);
}

#[test]
fn small_change_matrix_preserves_one_sided_edits_and_never_publishes_invalid_graphs() {
    let mut base = empty();
    let a = add(&mut base, 1, "a", block("a"));
    let b = add(&mut base, 1, "b", block("b"));
    let mut variants = vec![base.clone()];
    for (pos, id, path) in [(0, a, "a"), (1, b, "b")] {
        let mut edited = base.clone();
        edited.nodes.get_mut(&id).unwrap().data = block("changed");
        variants.push(edited);
        let mut renamed = base.clone();
        entries(&mut renamed, 1)[pos].name = "z".into();
        variants.push(renamed);
        let mut linked = base.clone();
        link(&mut linked, 1, "z", id);
        variants.push(linked);
        let mut unlinked = base.clone();
        entries(&mut unlinked, 1).remove(pos);
        unlinked.nodes.remove(&id);
        variants.push(unlinked.clone());
        add(&mut unlinked, 1, path, block("replacement"));
        variants.push(unlinked);
        let mut moved = base.clone();
        let dir = add(&mut moved, 1, "z", directory());
        let moved_entry = entries(&mut moved, 1).remove(pos);
        entries(&mut moved, dir).push(moved_entry);
        variants.push(moved);
    }
    let mut swapped = base.clone();
    entries(&mut swapped, 1)[0].inode = b;
    entries(&mut swapped, 1)[1].inode = a;
    variants.push(swapped);
    for first in &variants {
        for ns in [
            merged(&base, first, first),
            merged(&base, &base, first),
            merged(&base, first, &base),
        ] {
            assert!(diff(first, &ns).unwrap().is_empty());
        }
        for second in &variants {
            for policy in [
                MergePolicy::Fail,
                MergePolicy::Ours,
                MergePolicy::Theirs,
                MergePolicy::KeepBoth,
            ] {
                let outcome = merge(&base, first, second, &opts(policy)).unwrap();
                assert_eq!(outcome.namespace.is_some(), outcome.conflicts.is_empty());
                if let Some(ns) = outcome.namespace {
                    ns.validate().unwrap();
                }
            }
        }
    }
}

#[tokio::test]
async fn atomic_editor_saves_merge_only_unambiguous_regular_files() {
    let store = MemoryBlockStore::new();
    let old = store.put(b"a\nb\n").await.unwrap();
    let left = store.put(b"A\nb\n").await.unwrap();
    let right = store.put(b"a\nB\n").await.unwrap();
    let mut base = empty();
    let old_id = add(&mut base, 1, "doc", file(vec![extent(0, &old.0, 0, 4)]));
    for (replace_left, replace_right) in [(false, true), (true, false), (true, true)] {
        let mut ours = base.clone();
        let mut theirs = base.clone();
        for (ns, replace, bytes) in [
            (&mut ours, replace_left, &left),
            (&mut theirs, replace_right, &right),
        ] {
            let data = file(vec![extent(0, &bytes.0, 0, 4)]);
            if replace {
                entries(ns, 1).clear();
                ns.nodes.remove(&old_id);
                add(ns, 1, "doc", data);
            } else {
                ns.nodes.get_mut(&old_id).unwrap().data = data;
            }
        }
        let options = opts(MergePolicy::Text);
        let result = merge_with_blocks(&base, &ours, &theirs, &options, &store)
            .await
            .unwrap();
        assert!(result.conflicts.is_empty(), "{:?}", result.conflicts);
        let ns = result.namespace.unwrap();
        let doc = name(&ns, 1, "doc");
        let NodeData::File(layout) = &ns.nodes[&doc].data else {
            panic!()
        };
        assert_eq!(
            store.get(&layout.extents[0].block).await.unwrap(),
            b"A\nB\n"
        );
        let sibling = merge(&base, &ours, &theirs, &opts(MergePolicy::KeepBoth))
            .unwrap()
            .namespace
            .unwrap();
        assert_eq!(
            sibling.nodes[&name(&sibling, 1, "doc.source")].data,
            file(vec![extent(0, &right.0, 0, 4)])
        );
        let src = name(&theirs, 1, "doc");
        link(&mut theirs, 1, "alias", src);
        assert!(
            !preview_with_blocks(&base, &ours, &theirs, &options, &store)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn removing_disjoint_aliases_can_unlink_the_last_name_but_cannot_lose_edits() {
    let mut base = empty();
    let f = add(&mut base, 1, "a", block("file"));
    link(&mut base, 1, "b", f);
    let mut ours = base.clone();
    let mut theirs = base.clone();
    for (ns, position) in [(&mut ours, 0), (&mut theirs, 1)] {
        entries(ns, 1).remove(position);
        ns.nodes.get_mut(&f).unwrap().stats.nlink -= 1;
    }
    assert_eq!(merged(&base, &ours, &theirs).nodes.len(), 1);
    theirs.nodes.get_mut(&f).unwrap().data = block("new");
    assert!(
        merge(&base, &ours, &theirs, &MergeOptions::default())
            .unwrap()
            .namespace
            .is_none()
    );
}

#[test]
fn an_orphans_inode_must_not_be_reused_for_unrelated_new_names() {
    let mut base = empty();
    let f = add(&mut base, 1, "f", block("deleted"));
    entries(&mut base, 1).clear();
    base.nodes.get_mut(&f).unwrap().stats.nlink = 0;
    let mut source = base.clone();
    link(&mut source, 1, "other", f);
    conflict(&base, &base, &source, "/other", ConflictKind::Identity);
}

#[test]
fn equivalent_reference_splits_do_not_create_false_conflicts() {
    let mut base = empty();
    let id = add(&mut base, 1, "video", file(vec![extent(0, "old", 0, 8)]));
    let mut ours = base.clone();
    let mut theirs = base.clone();
    ours.nodes.get_mut(&id).unwrap().data = file(vec![extent(0, "edited", 17, 8)]);
    theirs.nodes.get_mut(&id).unwrap().data =
        file(vec![extent(0, "edited", 17, 4), extent(4, "edited", 21, 4)]);
    assert!(diff(&ours, &theirs).unwrap().is_empty());
    let result = merged(&base, &ours, &theirs);
    assert_eq!(result.nodes[&id].data, ours.nodes[&id].data);
}
