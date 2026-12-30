use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use mount_rs_core::storage::{InodeId, Namespace, NodeData, NodeMetadata};
use mount_rs_core::{ErrorCode, FsError, Result};

use super::{Change, ChangeKind};

/// Store the parent identity, not its path. Moving a directory does not
/// implicitly rename every descendant and does not invalidate child edits.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Link {
    pub parent: InodeId,
    pub name: Arc<str>,
}

pub(super) type Links = BTreeSet<Link>;

pub(super) struct Index<'a> {
    pub ns: &'a Namespace,
    pub links: BTreeMap<InodeId, Links>,
    pub names: BTreeMap<Link, InodeId>,
}

impl<'a> Index<'a> {
    pub fn new(ns: &'a Namespace) -> Result<Self> {
        ns.validate()?;
        let mut links = BTreeMap::from([(ns.root, Links::new())]);
        let mut names = BTreeMap::new();
        for (&parent, dir) in &ns.nodes {
            if let NodeData::Directory { entries } = &dir.data {
                for entry in entries {
                    let link = Link {
                        parent,
                        name: Arc::from(entry.name.as_str()),
                    };
                    names.insert(link.clone(), entry.inode);
                    links.entry(entry.inode).or_default().insert(link);
                }
            }
        }
        Ok(Self { ns, links, names })
    }

    pub fn node(&self, id: InodeId) -> Option<&'a NodeMetadata> {
        self.links.contains_key(&id).then(|| &self.ns.nodes[&id])
    }

    pub fn path(&self, id: InodeId) -> String {
        self.links[&id]
            .first()
            .map_or_else(|| "/".to_owned(), |link| self.link_path(link))
    }

    pub fn link_path(&self, link: &Link) -> String {
        let mut parts = vec![link.name.as_ref()];
        let mut dir = link.parent;
        while dir != self.ns.root {
            let parent = self.links[&dir]
                .first()
                .expect("validated non-root directory has parent");
            parts.push(parent.name.as_ref());
            dir = parent.parent;
        }
        parts.reverse();
        format!("/{}", parts.join("/"))
    }
}

pub(super) fn same_content(a: &NodeMetadata, b: &NodeMetadata) -> bool {
    if a.stats.is_directory() && b.stats.is_directory() {
        // Directory contents are compared as individual links.
        true
    } else if a.stats.size != b.stats.size {
        false
    } else if let (NodeData::File(left), NodeData::File(right)) = (&a.data, &b.data) {
        super::extents::equivalent(left, right, a.stats.size)
    } else {
        a.data == b.data
    }
}

pub(super) fn same_node(a: &NodeMetadata, b: &NodeMetadata) -> bool {
    let x = &a.stats;
    let y = &b.stats;
    (x.mode, x.uid, x.gid, x.rdev) == (y.mode, y.uid, y.gid, y.rdev) && same_content(a, b)
}

/// Compare names, layout references and user-visible attributes. Access
/// times, derived counters, and directory timestamps are omitted. A moved
/// directory is reported once. Edits to descendants use their new paths.
pub fn diff(base: &Namespace, head: &Namespace) -> Result<Vec<Change>> {
    let old = Index::new(base)?;
    let new = Index::new(head)?;
    if base.root != head.root {
        return Err(FsError::new(ErrorCode::Exdev).with_message("diff requires a shared root"));
    }
    let mut changes = Vec::new();
    let ids: BTreeSet<_> = old.links.keys().chain(new.links.keys()).copied().collect();
    let empty = Links::new();
    for inode in ids {
        let before = old.links.get(&inode).unwrap_or(&empty);
        let after = new.links.get(&inode).unwrap_or(&empty);
        if before != after {
            let removed: Vec<_> = before.difference(after).collect();
            let added: Vec<_> = after.difference(before).collect();
            if let ([from], [to]) = (removed.as_slice(), added.as_slice()) {
                changes.push(Change {
                    path: new.link_path(to),
                    from: Some(old.link_path(from)),
                    kind: ChangeKind::Renamed,
                    inode,
                });
            } else {
                for link in removed {
                    changes.push(Change {
                        path: old.link_path(link),
                        kind: ChangeKind::Removed,
                        from: None,
                        inode,
                    });
                }
                for link in added {
                    changes.push(Change {
                        path: new.link_path(link),
                        kind: ChangeKind::Added,
                        from: None,
                        inode,
                    });
                }
            }
        }
        if let (Some(b), Some(h)) = (old.node(inode), new.node(inode))
            && (!same_node(b, h)
                || (!b.stats.is_directory() && b.stats.mtime_ms != h.stats.mtime_ms))
        {
            changes.push(Change {
                path: new.path(inode),
                kind: ChangeKind::Modified,
                from: None,
                inode,
            });
        }
    }
    changes.sort();
    Ok(changes)
}

pub(super) fn allocate(next: &mut InodeId) -> Result<InodeId> {
    let value = *next;
    *next = value.checked_add(1).ok_or_else(|| {
        FsError::new(ErrorCode::Eoverflow).with_message("no inode available for merge")
    })?;
    Ok(value)
}

/// Two branches may each allocate the same next inode after a fork. Match
/// equivalent new nodes only if all their incoming links match, including
/// hard links. Otherwise move colliding source allocations to fresh numbers.
/// Directories are considered parent first so all child links are translated.
pub(super) fn translate(
    base: &Index<'_>,
    target: &Index<'_>,
    source: &Index<'_>,
    next: &mut InodeId,
) -> Result<(Namespace, BTreeMap<InodeId, InodeId>)> {
    let mut remap = BTreeMap::new();
    let mut dirs = vec![source.ns.root];
    let mut order = Vec::new();
    while let Some(id) = dirs.pop() {
        if let NodeData::Directory { entries } = &source.ns.nodes[&id].data {
            dirs.extend(entries.iter().filter_map(|e| {
                source.ns.nodes[&e.inode]
                    .stats
                    .is_directory()
                    .then_some(e.inode)
            }));
        }
        order.push(id);
    }
    order.extend(
        source
            .links
            .keys()
            .copied()
            .filter(|id| !source.ns.nodes[id].stats.is_directory()),
    );
    for id in order {
        if base.ns.nodes.contains_key(&id) {
            continue;
        }
        let links: Links = source.links[&id]
            .iter()
            .map(|link| Link {
                parent: remap.get(&link.parent).copied().unwrap_or(link.parent),
                name: link.name.clone(),
            })
            .collect();
        let equivalent = links
            .first()
            .and_then(|link| target.names.get(link))
            .copied()
            .filter(|candidate| {
                !base.ns.nodes.contains_key(candidate)
                    && target.links[candidate] == links
                    && same_node(&target.ns.nodes[candidate], &source.ns.nodes[&id])
            });
        let assigned = if let Some(candidate) = equivalent {
            candidate
        } else if target.ns.nodes.contains_key(&id) {
            allocate(next)?
        } else {
            id
        };
        if assigned != id {
            remap.insert(id, assigned);
        }
    }
    let mut out = source.ns.clone();
    if !remap.is_empty() {
        // Remove first for permutations such as source a=3,b=2 and target a=2,b=3.
        for &id in remap.keys() {
            out.nodes.remove_snapshot(&id);
        }
        for (&id, node) in &source.ns.nodes {
            if !source.links.contains_key(&id) {
                continue;
            }
            let new_id = remap.get(&id).copied().unwrap_or(id);
            let rewrite = matches!(&node.data, NodeData::Directory { entries }
                if entries.iter().any(|e| remap.contains_key(&e.inode)));
            if id != new_id || rewrite {
                let mut translated = node.clone();
                translated.stats.ino = new_id;
                if let NodeData::Directory { entries } = &mut translated.data {
                    for entry in entries {
                        if let Some(&new) = remap.get(&entry.inode) {
                            entry.inode = new;
                        }
                    }
                }
                out.nodes.insert(new_id, translated);
            }
        }
        out.next_inode = *next;
    }
    Ok((out, remap))
}
