use std::collections::{BTreeMap, BTreeSet};

use mount_rs_core::node_map::NodeSnapshot;
use mount_rs_core::path::normalize_path_cow;
use mount_rs_core::storage::{DirectoryEntry, InodeId, Namespace, NodeData, NodeMetadata};
use mount_rs_core::{ErrorCode, FsError, Result};

use super::index::{Index, Link, Links, allocate, same_content, same_node, translate};
use super::{Conflict, ConflictKind, MergeOptions, MergeOutcome, MergePolicy, extents};

pub(super) struct Job {
    pub path: String,
    pub inode: InodeId,
    pub policy: MergePolicy,
    pub files: [NodeSnapshot; 3],
}

pub(super) struct Plan {
    pub namespace: Namespace,
    pub conflicts: Vec<Conflict>,
    pub jobs: Vec<Job>,
    remapped: BTreeMap<InodeId, InodeId>,
    siblings: Vec<(Link, InodeId)>,
}

impl Plan {
    pub fn finish(mut self) -> Result<MergeOutcome> {
        self.conflicts.sort();
        self.conflicts.dedup();
        let namespace = if self.conflicts.is_empty() {
            self.namespace.validate()?;
            Some(self.namespace)
        } else {
            None
        };
        Ok(MergeOutcome {
            namespace,
            conflicts: self.conflicts,
            remapped: self.remapped,
        })
    }

    fn conflict(&mut self, path: String, kind: ConflictKind) {
        self.conflicts.push(Conflict { path, kind });
    }

    fn copy_node(&mut self, view: &Index<'_>, id: InodeId) {
        let node = view.ns.nodes.snapshot_node(&id).expect("indexed node");
        if !self.namespace.nodes.replace_from_snapshot(node) {
            self.namespace.nodes.insert(id, view.ns.nodes[&id].clone());
        }
    }
}

struct Inputs<'a> {
    base: Index<'a>,
    target: Index<'a>,
    source: Index<'a>,
    options: &'a MergeOptions,
    custom: bool,
}

pub(super) fn plan(
    base: &Namespace,
    target: &Namespace,
    source: &Namespace,
    options: &MergeOptions,
    custom: bool,
) -> Result<Plan> {
    if base.root != target.root || base.root != source.root {
        return Err(FsError::new(ErrorCode::Exdev).with_message("merge requires a shared root"));
    }
    for path in options.paths.keys() {
        if path.contains('\0') || normalize_path_cow(path) != path.as_str() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("merge policies require canonical absolute paths"));
        }
    }
    let mut namespace = target.clone();
    namespace.next_inode = base
        .next_inode
        .max(source.next_inode)
        .max(target.next_inode);
    let base = Index::new(base)?;
    let target = Index::new(target)?;
    let incoming = Index::new(source)?;
    let (translated, remapped) = translate(&base, &target, &incoming, &mut namespace.next_inode)?;
    let source = if remapped.is_empty() {
        incoming
    } else {
        drop(incoming);
        Index::new(&translated)?
    };
    let views = Inputs {
        base,
        target,
        source,
        options,
        custom,
    };
    let mut plan = Plan {
        namespace,
        remapped,
        conflicts: Vec::new(),
        jobs: Vec::new(),
        siblings: Vec::new(),
    };
    views.merge_defaults(&mut plan);
    let links = views.merge_nodes(&mut plan)?;
    let names = views.place(&mut plan, links);
    views.assemble(&mut plan, names);
    Ok(plan)
}

fn pick<'a, T: PartialEq>(base: &T, target: &'a T, source: &'a T) -> Option<&'a T> {
    if source == base || source == target {
        Some(target)
    } else if target == base {
        Some(source)
    } else {
        None
    }
}

/// An inode may have multiple incoming links. Treat simultaneous moves of the
/// same old name to different destinations as a conflict, not two hard links.
fn merge_links(base: &Links, target: &Links, source: &Links) -> Option<Links> {
    if let Some(chosen) = pick(base, target, source) {
        return Some(chosen.clone());
    }
    if base
        .iter()
        .any(|link| !target.contains(link) && !source.contains(link))
        && !target.difference(base).eq(source.difference(base))
    {
        return None;
    }
    let mut merged: Links = target.intersection(source).cloned().collect();
    merged.extend(target.difference(base).cloned());
    merged.extend(source.difference(base).cloned());
    (!merged.is_empty()).then_some(merged)
}

impl Inputs<'_> {
    fn policy(&self, path: &str) -> MergePolicy {
        self.options
            .paths
            .get(path)
            .copied()
            .unwrap_or(self.options.policy)
    }

    fn use_content(&self, path: &str, policy: MergePolicy) -> bool {
        matches!(policy, MergePolicy::Text | MergePolicy::Json)
            || (self.custom
                && policy == MergePolicy::Fail
                && !self.options.paths.contains_key(path))
    }

    fn job(&self, path: String, policy: MergePolicy, [b, t, s]: [InodeId; 3]) -> Job {
        Job {
            path,
            policy,
            inode: t,
            files: [
                self.base.ns.nodes.snapshot_node(&b).expect("base file"),
                self.target.ns.nodes.snapshot_node(&t).expect("target file"),
                self.source.ns.nodes.snapshot_node(&s).expect("source file"),
            ],
        }
    }

    /// Many editors replace a file by renaming a fresh inode over its
    /// previous name. Only allow path-based content resolution if all three
    /// files have a single link, every replacement is a new allocation,
    /// and the old file was not moved elsewhere.
    fn replacement(&self, link: &Link) -> Option<[InodeId; 3]> {
        let old = *self.base.names.get(link)?;
        let t = *self.target.names.get(link)?;
        let s = *self.source.names.get(link)?;
        for (view, id) in [(&self.base, old), (&self.target, t), (&self.source, s)] {
            if view.links[&id].len() != 1 || !view.ns.nodes[&id].stats.is_file() {
                return None;
            }
            if id != old && (self.base.ns.nodes.contains_key(&id) || view.links.contains_key(&old))
            {
                return None;
            }
        }
        Some([old, t, s])
    }

    fn merge_defaults(&self, out: &mut Plan) {
        let (b, t, s) = (self.base.ns, self.target.ns, self.source.ns);
        macro_rules! field {
            ($name:ident) => {
                if let Some(v) = pick(&b.$name, &t.$name, &s.$name) {
                    out.namespace.$name = v.clone();
                } else {
                    match self.policy("/") {
                        MergePolicy::Ours => {}
                        MergePolicy::Theirs => out.namespace.$name = s.$name.clone(),
                        _ => out.conflict("/".into(), ConflictKind::Metadata),
                    }
                }
            };
        }
        field!(default_chunker);
        field!(default_uid);
        field!(default_gid);
        field!(umask);
    }

    /// Group descendants of an entirely removed directory. Choosing the
    /// surviving subtree must restore unchanged children too. If a child
    /// survives a move in both branches its separate identity remains live.
    fn deletions(&self, out: &mut Plan, target_deleted: bool) -> BTreeSet<InodeId> {
        let (removed, survivor) = if target_deleted {
            (&self.target, &self.source)
        } else {
            (&self.source, &self.target)
        };
        let mut groups = BTreeMap::<InodeId, Vec<InodeId>>::new();
        let mut touched = BTreeSet::new();
        let mut roots = BTreeMap::new();
        for (&id, links) in &self.base.links {
            if removed.links.contains_key(&id) || !survivor.links.contains_key(&id) {
                continue;
            }
            let old = &self.base.ns.nodes[&id];
            let live = &survivor.ns.nodes[&id];
            let created_child = match &live.data {
                NodeData::Directory { entries } => entries.iter().any(|e| {
                    let link = Link {
                        parent: id,
                        name: e.name.as_str().into(),
                    };
                    self.base.names.get(&link) != Some(&e.inode)
                }),
                _ => false,
            };
            let changed = created_child
                || !same_node(old, live)
                || (!old.stats.is_directory() && old.stats.mtime_ms != live.stats.mtime_ms)
                || !survivor.links[&id].is_subset(links);
            // An inode can have several hard links under the same deleted
            // subtree, or aliases across separately removed subtrees. A
            // decision must cover every removed ancestor of the file.
            for link in links {
                let mut top = id;
                let mut parent = link.parent;
                let mut walk = Vec::new();
                while !removed.links.contains_key(&parent) && survivor.links.contains_key(&parent) {
                    if let Some(root) = roots.get(&parent) {
                        top = *root;
                        break;
                    }
                    top = parent;
                    walk.push(top);
                    parent = self.base.links[&top]
                        .first()
                        .expect("non-root directory")
                        .parent;
                }
                for entry in walk {
                    roots.insert(entry, top);
                }
                groups.entry(top).or_default().push(id);
                if changed {
                    touched.insert(top);
                }
            }
        }
        let mut keep = BTreeSet::new();
        for (top, ids) in groups {
            if !touched.contains(&top) {
                continue;
            }
            let path = self.base.path(top);
            let preserve = match self.policy(&path) {
                MergePolicy::Ours => !target_deleted,
                MergePolicy::Theirs => target_deleted,
                policy
                    if (policy == MergePolicy::KeepBoth || self.use_content(&path, policy))
                        && self.base.links[&top]
                            .first()
                            .and_then(|link| self.replacement(link))
                            .is_some() =>
                {
                    // Leave both candidates for place() to resolve as files.
                    true
                }
                _ => {
                    out.conflict(path, ConflictKind::DeleteModify);
                    !target_deleted
                }
            };
            if preserve {
                keep.extend(ids);
            }
        }
        keep
    }

    fn merge_nodes(&self, out: &mut Plan) -> Result<BTreeMap<InodeId, Links>> {
        let keep_source = self.deletions(out, true);
        let keep_target = self.deletions(out, false);
        let ids: BTreeSet<_> = self
            .target
            .links
            .keys()
            .chain(self.source.links.keys())
            .copied()
            .collect();
        let mut merged = BTreeMap::new();
        for id in ids {
            // A named object with the identity of an unlinked-open base
            // inode cannot safely be treated as an independent allocation.
            if self.base.ns.nodes.contains_key(&id) && !self.base.links.contains_key(&id) {
                let view = if self.target.links.contains_key(&id) {
                    &self.target
                } else {
                    &self.source
                };
                out.conflict(view.path(id), ConflictKind::Identity);
                continue;
            }
            let links = match (
                self.base.node(id),
                self.target.node(id),
                self.source.node(id),
            ) {
                (Some(b), Some(t), Some(s)) => {
                    if t.stats.file_type() != b.stats.file_type()
                        || s.stats.file_type() != b.stats.file_type()
                        || b.stats.birthtime_ms != t.stats.birthtime_ms
                        || b.stats.birthtime_ms != s.stats.birthtime_ms
                    {
                        out.conflict(self.base.path(id), ConflictKind::Identity);
                        continue;
                    }
                    let t_links = &self.target.links[&id];
                    let s_links = &self.source.links[&id];
                    // Each side may unlink a different alias. If the last
                    // name disappears, only accept that result when no edit
                    // to the inode would be lost.
                    let original = &self.base.links[&id];
                    if original.len() > 1
                        && t_links.is_disjoint(s_links)
                        && t_links.is_subset(original)
                        && s_links.is_subset(original)
                        && same_node(t, b)
                        && same_node(s, b)
                        && b.stats.mtime_ms == t.stats.mtime_ms
                        && b.stats.mtime_ms == s.stats.mtime_ms
                    {
                        continue;
                    }
                    let links = merge_links(original, t_links, s_links).unwrap_or_else(|| {
                        let path = self.base.path(id);
                        match self.policy(&path) {
                            MergePolicy::Theirs => s_links.clone(),
                            MergePolicy::Ours => t_links.clone(),
                            _ => {
                                out.conflict(path, ConflictKind::RenameRename);
                                t_links.clone()
                            }
                        }
                    });
                    self.merge_record(out, b, t, s, &links)?;
                    links
                }
                // Equivalent additions matched by translate already have
                // identical incoming names, attributes and content.
                (None, Some(_), Some(_)) | (None, Some(_), None) => self.target.links[&id].clone(),
                (None, None, Some(_)) => {
                    out.copy_node(&self.source, id);
                    self.source.links[&id].clone()
                }
                (Some(_), None, Some(_)) if keep_source.contains(&id) => {
                    out.copy_node(&self.source, id);
                    self.source.links[&id].clone()
                }
                (Some(_), Some(_), None) if keep_target.contains(&id) => {
                    self.target.links[&id].clone()
                }
                _ => continue,
            };
            merged.insert(id, links);
        }
        Ok(merged)
    }

    fn merge_record(
        &self,
        out: &mut Plan,
        b: &NodeMetadata,
        t: &NodeMetadata,
        s: &NodeMetadata,
        links: &Links,
    ) -> Result<()> {
        let id = b.stats.ino;
        if t == s || s == b {
            return Ok(());
        }
        if t == b {
            out.copy_node(&self.source, id);
            return Ok(());
        }
        let mut stats = t.stats.clone();
        let mut metadata_conflict = false;
        macro_rules! attr {
            ($name:ident) => {
                if let Some(value) = pick(&b.stats.$name, &t.stats.$name, &s.stats.$name) {
                    stats.$name = *value;
                } else {
                    metadata_conflict = true;
                }
            };
        }
        attr!(mode);
        attr!(uid);
        attr!(gid);
        attr!(rdev);
        // Concurrent timestamp churn is not a content conflict. Preserve an
        // explicit one-sided timestamp change, otherwise take the later one.
        let time = |b, t: i64, s| {
            if b == t {
                s
            } else if b == s {
                t
            } else {
                t.max(s)
            }
        };
        stats.atime_ms = time(b.stats.atime_ms, t.stats.atime_ms, s.stats.atime_ms);
        stats.mtime_ms = time(b.stats.mtime_ms, t.stats.mtime_ms, s.stats.mtime_ms);
        stats.ctime_ms = time(b.stats.ctime_ms, t.stats.ctime_ms, s.stats.ctime_ms);
        let mut data = None;
        let mut content_conflict = false;
        if !same_content(s, b) && !same_content(s, t) {
            if same_content(t, b) {
                data = Some(s.data.clone());
                stats.size = s.stats.size;
                stats.blocks = s.stats.blocks;
            } else {
                if self.options.merge_extents
                    && b.stats.size == t.stats.size
                    && b.stats.size == s.stats.size
                    && let (NodeData::File(old), NodeData::File(ours), NodeData::File(theirs)) =
                        (&b.data, &t.data, &s.data)
                {
                    data = extents::merge(old, ours, theirs, b.stats.size).map(NodeData::File);
                }
                content_conflict = data.is_none();
            }
        }
        if metadata_conflict || content_conflict {
            let path = self.target.path(id);
            let policy = self.policy(&path);
            match policy {
                MergePolicy::Ours => return Ok(()),
                MergePolicy::Theirs => {
                    out.copy_node(&self.source, id);
                    return Ok(());
                }
                MergePolicy::KeepBoth if t.stats.is_file() && !links.is_empty() => {
                    let copy = allocate(&mut out.namespace.next_inode)?;
                    let mut second = s.clone();
                    second.stats.ino = copy;
                    second.stats.nlink = 1;
                    out.namespace.nodes.insert(copy, second);
                    out.siblings
                        .push((links.first().expect("nonempty").clone(), copy));
                    return Ok(());
                }
                _ if !metadata_conflict && t.stats.is_file() && self.use_content(&path, policy) => {
                    out.jobs.push(self.job(path, policy, [id; 3]));
                }
                _ => {
                    let kind = if metadata_conflict {
                        ConflictKind::Metadata
                    } else {
                        ConflictKind::Content
                    };
                    out.conflict(path, kind);
                    return Ok(());
                }
            }
        }
        if t.stats != stats || data.is_some() {
            let record = out.namespace.nodes.get_mut(&id).expect("target inode");
            record.stats = stats;
            if let Some(value) = data {
                record.data = value;
            }
        }
        Ok(())
    }

    /// Resolve competing names only after inode-level moves. If two old
    /// nodes independently moved to the same name, restore the loser's old
    /// name from the chosen side rather than accidentally deleting its data.
    fn place(&self, out: &mut Plan, links: BTreeMap<InodeId, Links>) -> BTreeMap<Link, InodeId> {
        let mut names = BTreeMap::new();
        let mut restore = Vec::new();
        for (id, aliases) in links {
            for link in aliases {
                if names.insert(link.clone(), id).is_none() {
                    continue;
                }
                // Both distinct claims must have come from the input views.
                let t = self.target.names[&link];
                let s = self.source.names[&link];
                let path = self.target.link_path(&link);
                let (view, winner, loser) = match self.policy(&path) {
                    MergePolicy::Ours => (&self.target, t, s),
                    MergePolicy::Theirs => (&self.source, s, t),
                    MergePolicy::KeepBoth
                        if self.target.ns.nodes[&t].stats.is_file()
                            && self.source.ns.nodes[&s].stats.is_file() =>
                    {
                        names.insert(link.clone(), t);
                        out.siblings.push((link, s));
                        continue;
                    }
                    policy if self.use_content(&path, policy) => {
                        if let Some(ids) = self.replacement(&link) {
                            let a = &self.target.ns.nodes[&t].stats;
                            let b = &self.source.ns.nodes[&s].stats;
                            if (a.mode, a.uid, a.gid, a.rdev) == (b.mode, b.uid, b.gid, b.rdev) {
                                names.insert(link, t);
                                out.jobs.push(self.job(path, policy, ids));
                            } else {
                                out.conflict(path, ConflictKind::Metadata);
                            }
                        } else {
                            out.conflict(path, ConflictKind::NameCollision);
                        }
                        continue;
                    }
                    _ => {
                        out.conflict(path, ConflictKind::NameCollision);
                        continue;
                    }
                };
                names.insert(link, winner);
                if let Some(previous) = view.links.get(&loser) {
                    for old in previous {
                        if self.base.names.get(old) == Some(&loser) {
                            restore.push((old.clone(), loser));
                        }
                    }
                }
            }
        }
        for (link, id) in restore {
            if names
                .insert(link.clone(), id)
                .is_some_and(|other| other != id)
            {
                out.conflict(self.base.link_path(&link), ConflictKind::NameCollision);
            }
        }
        for (original, id) in out.siblings.drain(..) {
            let mut sibling = Link {
                parent: original.parent,
                name: format!("{}.source", original.name).into(),
            };
            let mut suffix = 0_usize;
            while names.contains_key(&sibling)
                || self.target.names.contains_key(&sibling)
                || self.source.names.contains_key(&sibling)
            {
                suffix += 1;
                sibling.name = format!("{}.source.{suffix}", original.name).into();
            }
            names.insert(sibling, id);
        }
        names
    }

    /// Rebuild link counts and directory order. Discard only subtrees whose
    /// parent was deliberately removed by a resolution. Disconnected cycles
    /// still have incoming links and are rejected by the final validation.
    fn assemble(&self, out: &mut Plan, names: BTreeMap<Link, InodeId>) {
        let mut entries = BTreeMap::<InodeId, BTreeMap<_, _>>::new();
        let mut refs = BTreeMap::<InodeId, u64>::new();
        for (link, id) in names {
            *refs.entry(id).or_default() += 1;
            entries
                .entry(link.parent)
                .or_default()
                .insert(link.name, id);
        }
        let root = out.namespace.root;
        let mut discarded: Vec<_> = entries
            .keys()
            .copied()
            .filter(|&id| id != root && !refs.contains_key(&id))
            .collect();
        while let Some(parent) = discarded.pop() {
            if let Some(children) = entries.remove(&parent) {
                for id in children.into_values() {
                    let count = refs.get_mut(&id).expect("incoming link counted");
                    *count -= 1;
                    if *count != 0 {
                        continue;
                    }
                    // A losing directory creation can contain a previously
                    // existing file moved there by the losing side. Preserve
                    // its undisturbed aliases rather than silently unlinking it.
                    if self.base.links.contains_key(&id)
                        && self.target.links.contains_key(&id)
                        && self.source.links.contains_key(&id)
                    {
                        for link in &self.base.links[&id] {
                            if (link.parent == root
                                || refs.get(&link.parent).is_some_and(|n| *n > 0))
                                && (self.target.names.get(link) == Some(&id)
                                    || self.source.names.get(link) == Some(&id))
                            {
                                let names = entries.entry(link.parent).or_default();
                                if names.contains_key(&link.name) {
                                    out.conflict(
                                        self.base.link_path(link),
                                        ConflictKind::NameCollision,
                                    );
                                } else {
                                    names.insert(link.name.clone(), id);
                                    *refs.entry(id).or_default() += 1;
                                }
                            }
                        }
                        if refs[&id] == 0 {
                            out.conflict(self.base.path(id), ConflictKind::Topology);
                        }
                    } else {
                        discarded.push(id);
                    }
                }
            }
        }
        let nodes = &mut out.namespace.nodes;
        let ids: Vec<_> = nodes.keys().copied().collect();
        for id in ids {
            let count = refs.get(&id).copied().unwrap_or_default();
            if id != root && count == 0 {
                if self
                    .target
                    .ns
                    .nodes
                    .get(&id)
                    .is_some_and(|n| n.stats.nlink == 0)
                {
                    nodes.replace_from_snapshot(
                        self.target.ns.nodes.snapshot_node(&id).expect("orphan"),
                    );
                } else {
                    nodes.remove_snapshot(&id);
                }
                continue;
            }
            if !nodes[&id].stats.is_directory() {
                if nodes[&id].stats.nlink != count {
                    nodes.get_mut(&id).expect("listed inode").stats.nlink = count;
                }
                continue;
            }
            let mut children = entries.remove(&id).unwrap_or_default();
            let nlink = 2 + children
                .values()
                .filter(|child| nodes[*child].stats.is_directory())
                .count() as u64;
            let mut ordered = Vec::with_capacity(children.len());
            // Keep the picked directory's iteration order for a one-sided
            // edit. For concurrent additions use the target then source order.
            for dir in [
                Some(&nodes[&id]),
                self.target.node(id),
                self.source.node(id),
            ]
            .into_iter()
            .flatten()
            {
                if children.is_empty() {
                    break;
                }
                if let NodeData::Directory { entries: original } = &dir.data {
                    for e in original {
                        if let Some(inode) = children.remove(e.name.as_str()) {
                            ordered.push(DirectoryEntry {
                                name: e.name.clone(),
                                inode,
                            });
                        }
                    }
                }
            }
            ordered.extend(children.into_iter().map(|(name, inode)| DirectoryEntry {
                name: name.to_string(),
                inode,
            }));
            let data = NodeData::Directory { entries: ordered };
            if data != nodes[&id].data || nlink != nodes[&id].stats.nlink {
                let dir = nodes.get_mut(&id).expect("listed directory");
                dir.stats.nlink = nlink;
                dir.data = data;
            }
        }
        out.jobs
            .retain(|job| refs.get(&job.inode).is_some_and(|count| *count > 0));
        if out.conflicts.is_empty() && (!entries.is_empty() || out.namespace.validate().is_err()) {
            out.conflict("/".into(), ConflictKind::Topology);
        }
    }
}
