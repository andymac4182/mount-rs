//! Validate small file edits against the journal's last validated revision.
//! Recovery and initial publication always check the complete namespace.
//! This check is only sufficient while the directory graph stays unchanged.
use mount_rs_core::{
    Result,
    storage::{
        DirectoryEntry, InodeId, Namespace, NodeData, NodeMetadata, records::VolumeRecord,
        validate_entry_name, validate_node_kind,
    },
};

pub(super) fn validate_update(previous: Option<&Namespace>, next: &Namespace) -> Result<()> {
    if previous.is_some_and(|base| valid_file_edits(base, next)) {
        return Ok(());
    }
    // Use the ordinary validator for all other shapes and all diagnostics.
    next.validate()
}

fn valid_file_edits(base: &Namespace, next: &Namespace) -> bool {
    // A new file may advance the allocator. Existing keys were already
    // below the old limit, and every changed key is checked below.
    let mut header = VolumeRecord::borrowed(base);
    if next.next_inode < header.next_inode {
        return false;
    }
    header.next_inode = next.next_inode;
    if header != VolumeRecord::borrowed(next) {
        return false;
    }
    let mut links = LinkChanges::default();
    let complete = base.nodes.differences(&next.nodes, |ino, old, new| {
        if ino == 0 || ino >= next.next_inode {
            return false;
        }
        if let Some(node) = new
            && (node.stats.ino != ino || validate_node_kind(node).is_err())
        {
            return false;
        }
        if let (Some(a), Some(b)) = (old, new)
            && let NodeData::Directory { entries: before } = &a.data
            && let NodeData::Directory { entries: after } = &b.data
        {
            return a.stats.nlink == b.stats.nlink && links.directory(base, next, before, after);
        }
        let file = |node: &NodeMetadata| matches!(node.data, NodeData::File(_));
        if !old.is_none_or(file) || !new.is_none_or(file) {
            return false;
        }
        let count = |node: &NodeMetadata| i128::from(node.stats.nlink);
        links.adjust(ino, old.map_or(0, count) - new.map_or(0, count))
    });
    complete && links.0.iter().all(|&(_, delta)| delta == 0)
}

// For each regular file, old nlink + inserted names - removed names must
// equal new nlink. This includes open orphans (zero links), renames and
// overwriting one name of a multiply linked file. Four distinct IDs cover
// ordinary single operations. Wider batches fall back to full validation.
#[derive(Default)]
struct LinkChanges([(InodeId, i128); 4]);

impl LinkChanges {
    fn adjust(&mut self, ino: InodeId, delta: i128) -> bool {
        if delta == 0 {
            return true;
        }
        // Zero is reserved and never a valid target.
        let Some((id, balance)) = self.0.iter_mut().find(|(id, _)| *id == ino || *id == 0) else {
            return false;
        };
        *id = ino;
        *balance += delta;
        true
    }

    fn directory(
        &mut self,
        base: &Namespace,
        next: &Namespace,
        before: &[DirectoryEntry],
        after: &[DirectoryEntry],
    ) -> bool {
        // ChunkedFs preserves the order of surviving names and appends
        // a new name at the end. Match that subsequence, so survivors
        // inherit uniqueness and validity. Never add or drop a directory.
        let regular = |ns: &Namespace, entry: &DirectoryEntry| {
            ns.nodes
                .get(&entry.inode)
                .is_some_and(|node| matches!(node.data, NodeData::File(_)))
        };
        let mut rest = after;
        for entry in before {
            if let Some((first, tail)) = rest.split_first()
                && first == entry
            {
                rest = tail;
            } else if !regular(base, entry) || !self.adjust(entry.inode, -1) {
                return false;
            }
        }
        match rest {
            [] => true,
            [added] => {
                validate_entry_name(&added.name).is_ok()
                    && !after[..after.len() - 1]
                        .iter()
                        .any(|e| e.name == added.name)
                    && regular(next, added)
                    && self.adjust(added.inode, 1)
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::namespace;
    use mount_rs_core::storage::BlockId;

    fn entry(name: &str, inode: InodeId) -> DirectoryEntry {
        DirectoryEntry {
            name: name.into(),
            inode,
        }
    }

    fn names(ns: &mut Namespace, ino: InodeId) -> &mut Vec<DirectoryEntry> {
        let NodeData::Directory { entries } = &mut ns.nodes.get_mut(&ino).unwrap().data else {
            panic!("expected a directory")
        };
        entries
    }

    fn seed() -> Namespace {
        let mut base = namespace(Some(&BlockId("data".into())));
        let mut dir = base.nodes[&1].clone();
        dir.stats.ino = 3;
        dir.data = NodeData::Directory {
            entries: vec![entry("b", 4)],
        };
        let mut file = base.nodes[&2].clone();
        file.stats.ino = 4;
        base.nodes.insert(3, dir);
        base.nodes.insert(4, file);
        base.next_inode = 5;
        base.nodes.get_mut(&1).unwrap().stats.nlink = 3;
        names(&mut base, 1).push(entry("dir", 3));
        base.validate().unwrap();
        base
    }

    fn accepts(base: &Namespace, next: &Namespace) {
        next.validate().unwrap();
        assert!(valid_file_edits(base, next));
    }

    #[test]
    fn creation_cross_directory_rename_orphan_and_hard_link() {
        let base = seed();
        let mut created = base.clone();
        let mut file = base.nodes[&2].clone();
        file.stats.ino = 5;
        created.nodes.insert(5, file);
        created.next_inode = 6;
        names(&mut created, 1).push(entry("temp", 5));
        accepts(&base, &created);

        let mut replaced = created.clone();
        names(&mut replaced, 1).pop();
        *names(&mut replaced, 3) = vec![entry("b", 5)];
        replaced.nodes.get_mut(&4).unwrap().stats.nlink = 0;
        accepts(&created, &replaced);

        let mut closed = replaced.clone();
        closed.nodes.remove(&4);
        accepts(&replaced, &closed);
        accepts(&created, &closed);

        let mut linked = closed.clone();
        names(&mut linked, 1).push(entry("alias", 5));
        linked.nodes.get_mut(&5).unwrap().stats.nlink += 1;
        accepts(&closed, &linked);
        accepts(&linked, &closed);
        let mut invalid = linked.clone();
        invalid.nodes.remove(&5);
        assert!(!valid_file_edits(&linked, &invalid));
        assert!(validate_update(Some(&linked), &invalid).is_err());
    }

    #[test]
    fn file_edit_decisions_agree_with_full_validation() {
        let base = seed();
        // Independently vary the targets in the two directories, missing
        // files, hard links, orphans, duplicate names and links to directories.
        for first in 0..=5 {
            for second in 0..=5 {
                for last in 0..=5 {
                    for a in 0..=4 {
                        for b in 0..=4 {
                            let mut next = base.clone();
                            let root = names(&mut next, 1);
                            root.remove(0);
                            if first != 0 {
                                root.push(entry("a", first));
                            }
                            if second != 0 {
                                root.push(entry("a", second));
                            }
                            let sub = names(&mut next, 3);
                            sub.clear();
                            if last != 0 {
                                sub.push(entry("b", last));
                            }
                            for (ino, count) in [(2, a), (4, b)] {
                                if count == 4 {
                                    next.nodes.remove(&ino);
                                } else {
                                    next.nodes.get_mut(&ino).unwrap().stats.nlink = count;
                                }
                            }
                            let full = next.validate().map_err(|e| e.code);
                            assert_eq!(
                                validate_update(Some(&base), &next).map_err(|e| e.code),
                                full
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn invalid_names_and_directory_changes_go_through_full_validation() {
        let base = seed();
        for name in ["", ".", "..", "a/b", "a\0b", "a", "dir"] {
            let mut bad = base.clone();
            names(&mut bad, 1).push(entry(name, 2));
            bad.nodes.get_mut(&2).unwrap().stats.nlink += 1;
            assert!(bad.validate().is_err());
            assert!(!valid_file_edits(&base, &bad));
        }
        let mut renamed = base.clone();
        names(&mut renamed, 1)[1].name = "second".into();
        assert!(!valid_file_edits(&base, &renamed));
        validate_update(Some(&base), &renamed).unwrap();
        let mut cycle = base.clone();
        names(&mut cycle, 1).pop();
        cycle.nodes.get_mut(&1).unwrap().stats.nlink -= 1;
        names(&mut cycle, 3).push(entry("cycle", 3));
        cycle.nodes.get_mut(&3).unwrap().stats.nlink += 1;
        assert!(validate_update(Some(&base), &cycle).is_err());
    }

    #[test]
    fn an_edit_larger_than_the_link_table_still_uses_the_full_validation_result() {
        let mut base = seed();
        let ids = 5..10;
        for id in ids.clone() {
            let mut file = base.nodes[&2].clone();
            file.stats.ino = id;
            base.nodes.insert(id, file);
            names(&mut base, 1).push(entry(&id.to_string(), id));
        }
        base.next_inode = ids.end;
        base.validate().unwrap();

        let mut removed = base.clone();
        names(&mut removed, 1).truncate(2);
        for id in ids {
            removed.nodes.remove(&id);
        }
        assert!(!valid_file_edits(&base, &removed));
        validate_update(Some(&base), &removed).unwrap();
        names(&mut removed, 1).push(entry("dangling", 8));
        let expected = removed.validate().unwrap_err().code;
        assert_eq!(
            validate_update(Some(&base), &removed).unwrap_err().code,
            expected
        );
    }

    #[test]
    fn first_publication_and_rejected_edits_check_the_whole_tree() {
        let base = seed();
        for edit in 0..7 {
            let mut next = base.clone();
            match edit {
                0 => next.root = 2,
                1 => next.nodes.get_mut(&1).unwrap().stats.nlink = 2,
                2 => next.nodes.get_mut(&4).unwrap().stats.ino = 3,
                3 => next.next_inode = 4,
                4 => next.nodes.get_mut(&2).unwrap().stats.mode = 0,
                5 => {
                    next.nodes.remove(&1);
                }
                _ => {
                    names(&mut next, 1).pop();
                }
            }
            let expected = next.validate().unwrap_err().code;
            assert!(!valid_file_edits(&base, &next));
            for prev in [Some(&base), None] {
                assert_eq!(validate_update(prev, &next).unwrap_err().code, expected);
            }
        }
    }

    // Use a release test with --ignored --nocapture. This measures only
    // metadata validation. Building the tree, committing and fsync are separate.
    #[test]
    #[ignore = "manual journal publication microbenchmark"]
    fn measure_file_edits() {
        use std::hint::black_box;
        use std::time::Instant;

        for count in [8_u64, 1000, 8192, 32000] {
            let mut base = seed();
            // Keep one directory small and give the root a wide listing
            // so we can time both kinds of parent.
            for i in 2..count {
                let mut file = base.nodes[&2].clone();
                let id = base.next_inode;
                base.next_inode += 1;
                file.stats.ino = id;
                base.nodes.insert(id, file);
                names(&mut base, 1).push(entry(&i.to_string(), id));
            }
            base.validate().unwrap();
            for parent in [3, 1] {
                let mut next = base.clone();
                let id = next.next_inode;
                next.next_inode += 1;
                let mut file = base.nodes[&2].clone();
                file.stats.ino = id;
                next.nodes.insert(id, file);
                names(&mut next, parent).push(entry("new", id));
                accepts(&base, &next);
                for trial in 0..4 {
                    for full in [trial % 2 == 0, trial % 2 != 0] {
                        let iterations = if full {
                            (120_000 / count).max(5)
                        } else if parent == 1 {
                            (2_000_000 / count).min(25_000)
                        } else {
                            25_000
                        };
                        let start = Instant::now();
                        for _ in 0..iterations {
                            if full {
                                black_box(&next).validate().unwrap();
                            } else {
                                validate_update(Some(black_box(&base)), black_box(&next)).unwrap();
                            }
                        }
                        let ns = start.elapsed().as_nanos() / u128::from(iterations);
                        println!(
                            "files={count} parent={parent} trial={trial} full={full} iterations={iterations} ns={ns}"
                        );
                    }
                }
            }
        }
    }
}
