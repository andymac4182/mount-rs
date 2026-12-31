//! The high digit of a 64-bit inode has only four bits. All lower levels
//! consume six bits, matching the in-memory NodeMap. Root height is minimal.

use super::sequence::Rows;
use super::*;

const BITS: u32 = 6;
const MASK: u64 = (1 << BITS) - 1;
pub(super) const MAX_LEVEL: u32 = (u64::BITS - 1) / BITS;

fn height(number: u64) -> u32 {
    number.checked_ilog2().unwrap_or(0) / BITS
}

fn digit(number: u64, level: u32) -> u8 {
    ((number >> (level * BITS)) & MASK) as u8
}

// Only topology changes require validating inbound links and walking the
// directory graph. File overwrites and attribute changes preserve these.
fn same_links(before: Option<&NodeMetadata>, after: Option<&NodeMetadata>) -> bool {
    let (Some(before), Some(after)) = (before, after) else {
        return false;
    };
    before.stats.nlink == after.stats.nlink
        && match (&before.data, &after.data) {
            (NodeData::Directory { entries: a }, NodeData::Directory { entries: b }) => a == b,
            (NodeData::File(_), NodeData::File(_))
            | (NodeData::Symlink { .. }, NodeData::Symlink { .. })
            | (NodeData::Special, NodeData::Special) => true,
            _ => false,
        }
}

struct Edit<'a> {
    before: &'a NodeMap,
    after: &'a NodeMap,
}

impl Pages<'_> {
    fn index(&self, id: &str, level: u32) -> Result<BTreeMap<u8, PageId>> {
        let max = digit(u64::MAX, level);
        match self.read(id)? {
            Page::Index(index) if index.last_key_value().is_some_and(|(&key, _)| key <= max) => {
                Ok(index)
            }
            _ => Err(corrupt()),
        }
    }

    pub(super) fn find(&self, root: &str, inode: u64) -> Result<Option<Inode>> {
        self.walk(&self.root(root)?, inode, |_, _| {})
    }

    pub(super) fn walk(
        &self,
        root: &Root,
        inode: u64,
        mut siblings: impl FnMut(u8, BTreeMap<u8, PageId>),
    ) -> Result<Option<Inode>> {
        if height(inode) > root.level {
            return Ok(None);
        }
        let mut id = root.index.clone();
        for level in (0..=root.level).rev() {
            let slot = digit(inode, level);
            let mut index = self.index(&id, level)?;
            let Some(next) = index.remove(&slot) else {
                return Ok(None);
            };
            siblings(slot, index);
            id = next;
        }
        self.inode(&id, inode).map(Some)
    }

    pub(super) fn replace_file(&self, id: &str, ino: u64, node: &NodeMetadata) -> Result<PageId> {
        let mut root = self.root(id)?;
        // Retain just the traversal spine. Unrelated subtrees remain opaque
        // page IDs and are never materialized, even for the writer.
        let mut spine = Vec::with_capacity(root.level as usize + 1);
        let old = regular(self.walk(&root, ino, |slot, siblings| {
            spine.push((slot, siblings));
        })?)?;
        if !matches!((&old.record.kind, &node.data), (InodeKind::File { chunker }, NodeData::File(layout)) if chunker == &layout.chunker)
        {
            return Err(
                FsError::new(ErrorCode::Einval).with_message("file kind or chunker changed")
            );
        }
        let before = self.materialize(old.clone())?;
        mount_rs_core::storage::validate_inode_publication(ino, &before, node)?;
        if &before == node {
            return Ok(id.to_owned());
        }
        root.blocks = root
            .blocks
            .checked_sub(u128::from(before.stats.blocks))
            .and_then(|n| n.checked_add(u128::from(node.stats.blocks)))
            .ok_or_else(corrupt)?;
        let mut next = self.write_inode(node, Some(&before), Some(old))?;
        for (slot, mut siblings) in spine.into_iter().rev() {
            siblings.insert(slot, next);
            next = self.put(Page::Index(siblings))?;
        }
        root.index = next;
        self.io.set(PageIo {
            changed_inodes: 1,
            ..self.io.get()
        });
        self.put(Page::Root(root))
    }

    pub(super) fn dir(&self, root: &str, inode: u64) -> Result<Inode> {
        let node = self
            .find(root, inode)?
            .ok_or_else(|| FsError::new(ErrorCode::Enoent))?;
        if !matches!(node.record.kind, InodeKind::Directory) {
            return Err(FsError::new(ErrorCode::Enotdir));
        }
        Ok(node)
    }

    pub(super) fn hydrate(
        &self,
        id: &str,
        level: u32,
        prefix: u64,
        nodes: &mut NodeMap,
    ) -> Result<()> {
        for (key, id) in self.index(id, level)? {
            let number = prefix | (u64::from(key) << (level * BITS));
            if level == 0 {
                let inode = self.inode(&id, number)?;
                nodes.insert(number, self.materialize(inode)?);
            } else {
                self.hydrate(&id, level - 1, number, nodes)?;
            }
        }
        Ok(())
    }

    fn validate_delta(
        &self,
        old: Option<&Root>,
        before: &NodeMap,
        ns: &Namespace,
    ) -> Result<(Vec<u64>, u128)> {
        let mut blocks = old.map_or(0, |v| v.blocks);
        let mut structural = old.is_none_or(|r| {
            r.volume.root != ns.root || r.volume.format_version != ns.format_version
        });
        let mut changed = Vec::new();
        before.changes(&ns.nodes, |number, a, b| {
            structural |= !same_links(a, b);
            changed.push(number);
            true
        });
        self.io.set(PageIo {
            changed_inodes: changed.len() as u64,
            ..self.io.get()
        });
        if structural {
            ns.validate()?;
        } else {
            ns.default_chunker.validate()?;
        }
        let last = ns.nodes.last_key().ok_or_else(corrupt)?;
        if ns.next_inode <= last {
            return Err(FsError::new(ErrorCode::Einval).with_message("invalid next inode"));
        }
        for number in &changed {
            if let Some(node) = before.get(number) {
                blocks = blocks
                    .checked_sub(u128::from(node.stats.blocks))
                    .ok_or_else(corrupt)?;
            }
            if let Some(node) = ns.nodes.get(number) {
                if !structural {
                    if node.stats.ino != *number {
                        return Err(
                            FsError::new(ErrorCode::Einval).with_message("inode number changed")
                        );
                    }
                    validate_node_kind(node)?;
                }
                blocks = blocks
                    .checked_add(u128::from(node.stats.blocks))
                    .ok_or_else(corrupt)?;
            }
        }
        Ok((changed, blocks))
    }

    pub(super) fn update_index(
        &self,
        ns: &Namespace,
        base: Option<(&str, &Namespace)>,
    ) -> Result<Root> {
        let empty = NodeMap::new();
        let (old, before) = match base {
            Some((id, namespace)) => {
                let old = self.root(id)?;
                old.check_base(namespace)?;
                (Some(old), &namespace.nodes)
            }
            None => (None, &empty),
        };
        let (mut changed, blocks) = self.validate_delta(old.as_ref(), before, ns)?;
        let last = ns.nodes.last_key().ok_or_else(corrupt)?;
        let level = height(last);
        let mut base = old.map(|row| (row.level, row.index));
        // Reducing the height drops all higher siblings. Do not route deletes
        // for those siblings into the lower tree by truncating their numbers.
        while let Some((h, id)) = &base {
            if *h <= level {
                break;
            }
            base = self.index(id, *h)?.remove(&0).map(|child| (h - 1, child));
        }
        changed.truncate(changed.partition_point(|&n| height(n) <= level));
        let edits = Edit {
            before,
            after: &ns.nodes,
        };
        let index = self
            .rewrite(level, base, &changed, &edits)?
            .ok_or_else(corrupt)?;
        Ok(Root {
            volume: VolumeRecord::from(ns),
            level,
            index,
            files: ns.nodes.len() as u64,
            blocks,
        })
    }

    /// Group the sorted delta by radix digit, copying each modified ancestor
    /// once. Growing a tree places its old root under the zero prefix.
    fn rewrite(
        &self,
        level: u32,
        old: Option<(u32, PageId)>,
        mut changes: &[u64],
        edits: &Edit<'_>,
    ) -> Result<Option<PageId>> {
        let mut index = match old {
            Some((h, id)) if h < level => {
                let end = changes.partition_point(|&n| digit(n, level) == 0);
                let zero = self.rewrite(level - 1, Some((h, id)), &changes[..end], edits)?;
                changes = &changes[end..];
                zero.map(|child| BTreeMap::from([(0, child)]))
                    .unwrap_or_default()
            }
            Some((_, id)) if changes.is_empty() => return Ok(Some(id)),
            Some((_, id)) => self.index(&id, level)?,
            None => BTreeMap::new(),
        };
        for group in changes.chunk_by(|&a, &b| digit(a, level) == digit(b, level)) {
            let number = group[0];
            let key = digit(number, level);
            let previous = index.remove(&key);
            let child = if level > 0 {
                self.rewrite(level - 1, previous.map(|id| (level - 1, id)), group, edits)?
            } else {
                if previous.is_some() != edits.before.contains_key(&number) {
                    return Err(corrupt());
                }
                edits
                    .after
                    .get(&number)
                    .map(|node| {
                        let old = previous.map(|id| self.inode(&id, number)).transpose()?;
                        self.write_inode(node, edits.before.get(&number), old)
                    })
                    .transpose()?
            };
            if let Some(id) = child {
                index.insert(key, id);
            }
        }
        if index.is_empty() {
            Ok(None)
        } else {
            self.put(Page::Index(index)).map(Some)
        }
    }

    fn write_inode(
        &self,
        node: &NodeMetadata,
        before: Option<&NodeMetadata>,
        old: Option<Inode>,
    ) -> Result<PageId> {
        let (previous, names) = old.map(|n| (n.contents, n.names)).unwrap_or_default();
        let previous_data = before.map(|n| &n.data);
        let (contents, names) = match &node.data {
            NodeData::File(layout) => {
                let base = match previous_data {
                    Some(NodeData::File(old)) => Some((old.extents.as_slice(), previous)),
                    _ => None,
                };
                (Rows::store(&layout.extents, self, base)?, None)
            }
            NodeData::Directory { entries } => {
                let base = match previous_data {
                    Some(NodeData::Directory { entries: old }) => Some((old.as_slice(), previous)),
                    _ => None,
                };
                let names =
                    self.write_names(entries, base.as_ref().map(|(rows, _)| *rows), names)?;
                (Rows::store(entries, self, base)?, names)
            }
            _ => (None, None),
        };
        self.put(Page::Inode(Inode {
            record: InodeRecord::from_node(node),
            contents,
            names,
        }))
    }
}

// When a revision grows across a radix boundary, the root for the shorter
// tree is its own zero-prefix child until both heights line up.
type Subtree = (u32, PageId);

impl Root {
    fn check_base(&self, ns: &Namespace) -> Result<()> {
        if self.volume != VolumeRecord::from(ns) || self.files != ns.nodes.len() as u64 {
            return Err(FsError::new(ErrorCode::Estale).with_message("wrong base for page update"));
        }
        Ok(())
    }

    fn subtree(&self) -> Subtree {
        (self.level, self.index.clone())
    }
}

impl Pages<'_> {
    /// Certify the simple case without materializing either version's files or
    /// directory entries. Page publications already validate the topology.
    pub(super) fn disjoint_file_edits(
        &self,
        base: &str,
        target: &str,
        source: &str,
    ) -> Result<bool> {
        Ok(self.plan_file_merge(base, target, source)?.is_some())
    }

    pub(super) fn plan_file_merge(
        &self,
        base: &str,
        target: &str,
        source: &str,
    ) -> Result<Option<FileMerge>> {
        let base = self.root(base)?;
        let target = self.root(target)?;
        let source = self.root(source)?;
        let mut changes = BTreeSet::new();
        let mut replacements = Vec::new();
        for (head, incoming) in [(&target, false), (&source, true)] {
            let mut header = head.volume.clone();
            header.next_inode = base.volume.next_inode;
            if header != base.volume || head.files != base.files {
                return Ok(None);
            }
            let mut eligible = true;
            self.compare(
                0,
                Some(base.subtree()),
                Some(head.subtree()),
                &mut |number, before, after| {
                    if !eligible {
                        return Ok(());
                    }
                    let (Some(before), Some(after)) = (before, after) else {
                        eligible = false;
                        return Ok(());
                    };
                    let old = self.inode(&before, number)?.record;
                    let new = self.inode(&after, number)?.record;
                    eligible = matches!(old.kind, InodeKind::File { .. })
                        && matches!(new.kind, InodeKind::File { .. })
                        && old.stats.birthtime_ms == new.stats.birthtime_ms
                        && old.stats.nlink > 0
                        && old.stats.nlink == new.stats.nlink
                        && changes.insert(number);
                    if eligible && incoming {
                        replacements.push(FileReplacement {
                            inode: number,
                            page: after,
                            old_blocks: old.stats.blocks,
                            new_blocks: new.stats.blocks,
                        });
                    }
                    Ok(())
                },
            )?;
            if !eligible {
                return Ok(None);
            }
        }
        Ok(Some(FileMerge {
            target,
            next_inode: base.volume.next_inode.max(source.volume.next_inode),
            replacements,
        }))
    }

    pub(super) fn apply_file_merge(
        &self,
        merge: FileMerge,
        floor: u64,
        ceiling: u64,
    ) -> Result<PageId> {
        let FileMerge {
            mut target,
            next_inode,
            replacements,
        } = merge;
        target.volume.next_inode = next_inode.max(floor);
        if target.volume.next_inode > ceiling {
            return Err(FsError::new(ErrorCode::Eoverflow));
        }
        for replacement in &replacements {
            target.blocks = target
                .blocks
                .checked_sub(u128::from(replacement.old_blocks))
                .and_then(|blocks| blocks.checked_add(u128::from(replacement.new_blocks)))
                .ok_or_else(corrupt)?;
        }
        target.index = self.replace_file_pages(target.level, target.index, &replacements)?;
        self.put(Page::Root(target))
    }

    // Comparison emits replacements in inode order. Group them by radix
    // digit so a large landing writes each changed index page only once.
    fn replace_file_pages(
        &self,
        level: u32,
        index: PageId,
        replacements: &[FileReplacement],
    ) -> Result<PageId> {
        if replacements.is_empty() {
            return Ok(index);
        }
        let mut children = self.index(&index, level)?;
        for group in replacements.chunk_by(|a, b| digit(a.inode, level) == digit(b.inode, level)) {
            let key = digit(group[0].inode, level);
            let old = children.remove(&key).ok_or_else(corrupt)?;
            let child = if level == 0 {
                group[0].page.clone()
            } else {
                self.replace_file_pages(level - 1, old, group)?
            };
            children.insert(key, child);
        }
        self.put(Page::Index(children))
    }

    fn children(&self, root: Option<Subtree>, level: u32) -> Result<BTreeMap<u8, Subtree>> {
        let Some((height, id)) = root else {
            return Ok(BTreeMap::new());
        };
        if level > height {
            return Ok(BTreeMap::from([(0, (height, id))]));
        }
        Ok(self
            .index(&id, height)?
            .into_iter()
            .map(|(key, child)| (key, (height.saturating_sub(1), child)))
            .collect())
    }

    pub(super) fn compare(
        &self,
        prefix: u64,
        old: Option<Subtree>,
        new: Option<Subtree>,
        visit: &mut impl FnMut(u64, Option<PageId>, Option<PageId>) -> Result<()>,
    ) -> Result<()> {
        if old == new {
            return Ok(());
        }
        let level = old
            .iter()
            .chain(&new)
            .map(|(h, _)| *h)
            .max()
            .ok_or_else(corrupt)?;
        let mut left = self.children(old, level)?;
        let mut right = self.children(new, level)?;
        for digit in 0..=MASK as u8 {
            let old = left.remove(&digit);
            let new = right.remove(&digit);
            if old == new {
                continue;
            }
            let number = prefix | (u64::from(digit) << (level * BITS));
            if level == 0 {
                visit(number, old.map(|(_, id)| id), new.map(|(_, id)| id))?;
            } else {
                self.compare(number, old, new, visit)?;
            }
        }
        Ok(())
    }

    pub(super) fn relative(
        &self,
        root: &str,
        base: &str,
        namespace: &Namespace,
    ) -> Result<Namespace> {
        let before = self.root(base)?;
        before.check_base(namespace)?;
        if root == base {
            return Ok(namespace.clone());
        }
        let after = self.root(root)?;
        let mut nodes = namespace.nodes.clone();
        self.compare(
            0,
            Some(before.subtree()),
            Some(after.subtree()),
            &mut |number, old, new| {
                if old.is_some() != nodes.contains_key(&number) {
                    return Err(corrupt());
                }
                if let Some(id) = new {
                    let node = self.materialize(self.inode(&id, number)?)?;
                    if nodes.get(&number) != Some(&node) {
                        nodes.insert(number, node);
                    }
                } else {
                    nodes.remove_snapshot(&number);
                }
                Ok(())
            },
        )?;
        let ns = super::with_nodes(after.volume, nodes);
        let (_, blocks) = self.validate_delta(Some(&before), &namespace.nodes, &ns)?;
        if ns.nodes.len() as u64 != after.files || blocks != after.blocks {
            return Err(corrupt());
        }
        Ok(ns)
    }

    pub(super) fn changed(&self, old: &str, new: &str) -> Result<Vec<u64>> {
        let a = self.root(old)?;
        let b = self.root(new)?;
        let mut result = Vec::new();
        self.compare(
            0,
            Some(a.subtree()),
            Some(b.subtree()),
            &mut |number, before, after| {
                // The same logical sequence can have different partitions after
                // splitting and recombining leaves. Exclude physical-only changes.
                if let (Some(x), Some(y)) = (before, after) {
                    let left = self.inode(&x, number)?;
                    let right = self.inode(&y, number)?;
                    if left.record.stats == right.record.stats
                        && self.materialize(left)? == self.materialize(right)?
                    {
                        return Ok(());
                    }
                }
                result.push(number);
                Ok(())
            },
        )?;
        Ok(result)
    }
}
