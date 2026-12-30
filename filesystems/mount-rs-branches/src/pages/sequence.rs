//! Persistent sequences of directory entries and extents. Links carry row
//! counts for positional edits and file byte bounds for sparse range reads.
//! A splice keeps untouched children even when the replacement changes the
//! number of rows, so an insertion does not renumber the entire suffix.

use super::*;
use std::ops::Range;

pub(super) const WIDTH: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct Link {
    pub(super) id: PageId,
    pub(super) count: u64,
    height: u8,
    pub(super) bytes: Option<Range<u64>>,
}

impl Link {
    fn describe(page: &Page) -> Result<Self> {
        let (count, height, bytes) = match page {
            Page::Entries(rows) if (1..=WIDTH).contains(&rows.len()) => {
                (rows.len() as u64, 0, None)
            }
            Page::Extents(rows) if (1..=WIDTH).contains(&rows.len()) => {
                let start = rows[0].file_offset;
                let mut end = start;
                for row in rows {
                    if row.length == 0 || row.file_offset < end || row.block.0.is_empty() {
                        return Err(corrupt());
                    }
                    row.block_offset
                        .checked_add(row.length)
                        .ok_or_else(corrupt)?;
                    end = row
                        .file_offset
                        .checked_add(row.length)
                        .ok_or_else(corrupt)?;
                }
                (rows.len() as u64, 0, Some(start..end))
            }
            Page::Branch(children) if (1..=WIDTH).contains(&children.len()) => {
                let first = &children[0];
                let mut count = 0u64;
                let mut bounds = first.bytes.clone().map(|r| r.start..r.start);
                for child in children {
                    if child.height != first.height || child.count == 0 || child.height >= 63 {
                        return Err(corrupt());
                    }
                    match (&mut bounds, &child.bytes) {
                        (Some(range), Some(next))
                            if !next.is_empty() && range.end <= next.start =>
                        {
                            range.end = next.end
                        }
                        (None, None) => (),
                        _ => return Err(corrupt()),
                    }
                    count = count.checked_add(child.count).ok_or_else(corrupt)?;
                }
                (count, first.height + 1, bounds)
            }
            _ => return Err(corrupt()),
        };
        Ok(Self {
            id: String::new(),
            count,
            height,
            bytes,
        })
    }
}

/// Find one splice spanning all edits. Compare the suffix separately so
/// inserting or removing an item does not make subsequent entries dirty.
pub(super) fn splice<T: Eq>(old: &[T], new: &[T]) -> (Range<usize>, Range<usize>) {
    let prefix = old.iter().zip(new).take_while(|(a, b)| **a == **b).count();
    let suffix = old[prefix..]
        .iter()
        .rev()
        .zip(new[prefix..].iter().rev())
        .take_while(|(a, b)| **a == **b)
        .count();
    (prefix..old.len() - suffix, prefix..new.len() - suffix)
}

// On overflow split evenly. Repeated prepends must not keep splitting a
// completely full left spine and growing the tree by one level per edit.
fn group_size(len: usize) -> usize {
    len.div_ceil(len.div_ceil(WIDTH).max(1)).max(1)
}

pub(super) trait Rows: Clone + Eq {
    fn page(rows: Vec<Self>) -> Page;
    fn decode(page: Page) -> Result<Vec<Self>>;

    fn leaves(rows: &[Self], pages: &Pages<'_>) -> Result<Vec<Link>> {
        rows.chunks(group_size(rows.len()))
            .map(|group| pages.put_part(Self::page(group.to_vec())))
            .collect()
    }

    fn store(
        rows: &[Self],
        pages: &Pages<'_>,
        base: Option<(&[Self], Option<Link>)>,
    ) -> Result<Option<Link>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let (before, old) = base.unwrap_or_default();
        if before.len() as u64 != old.as_ref().map_or(0, |link| link.count) {
            return Err(corrupt());
        }
        let mut level = if let Some(link) = old {
            // Keep the original partitioning across disjoint overwrites.
            // A change to the first and last rows must not encode the entire
            // unchanged middle of a large file.
            if before.len() == rows.len() {
                return Self::overwrite(pages, link, before, rows).map(Some);
            }
            let (remove, insert) = splice(before, rows);
            if remove.len() == before.len() {
                Self::leaves(rows, pages)?
            } else {
                Self::replace(
                    pages,
                    link,
                    remove.start as u64..remove.end as u64,
                    &rows[insert],
                )?
            }
        } else {
            Self::leaves(rows, pages)?
        };
        while level.len() > 1 {
            level = pages.parents(&level)?;
        }
        let mut root = level.pop().ok_or_else(corrupt)?;
        if root.count != rows.len() as u64 {
            return Err(corrupt());
        }
        if before.len() > rows.len() {
            while root.height > 0 {
                let Page::Branch(mut children) = pages.read_part(&root)? else {
                    return Err(corrupt());
                };
                if children.len() != 1 {
                    break;
                }
                root = children.pop().ok_or_else(corrupt)?;
            }
        }
        Ok(Some(root))
    }

    fn overwrite(pages: &Pages<'_>, link: Link, before: &[Self], after: &[Self]) -> Result<Link> {
        if before == after {
            return Ok(link);
        }
        if link.height == 0 {
            return pages.put_part(Self::page(after.to_vec()));
        }
        let Page::Branch(children) = pages.read_part(&link)? else {
            return Err(corrupt());
        };
        let mut next = Vec::with_capacity(children.len());
        let mut start = 0;
        for child in children {
            // read_part checked the sum of all child counts against the
            // supplied link. Both slices have that same length.
            let end = start + child.count as usize;
            next.push(Self::overwrite(
                pages,
                child,
                &before[start..end],
                &after[start..end],
            )?);
            start = end;
        }
        pages.put_part(Page::Branch(next))
    }

    /// Return zero or more replacements at the original height. Whole
    /// removed subtrees can be dropped without touching their descendants.
    fn replace(
        pages: &Pages<'_>,
        link: Link,
        remove: Range<u64>,
        insert: &[Self],
    ) -> Result<Vec<Link>> {
        if remove.start == 0 && remove.end == link.count && insert.is_empty() {
            return Ok(Vec::new());
        }
        match pages.read_part(&link)? {
            Page::Branch(children) => {
                let mut offset = 0;
                let mut replaced = false;
                let mut result = Vec::with_capacity(children.len());
                for child in children {
                    let end = offset + child.count;
                    let edit = if remove.is_empty() {
                        !replaced && (offset..=end).contains(&remove.start)
                    } else {
                        offset < remove.end && end > remove.start
                    };
                    if edit {
                        let cut = remove.start.saturating_sub(offset)..remove.end.min(end) - offset;
                        let incoming = if replaced { &[] } else { insert };
                        result.extend(Self::replace(pages, child, cut, incoming)?);
                        replaced = true;
                    } else {
                        result.push(child);
                    }
                    offset = end;
                }
                pages.parents(&result)
            }
            leaf => {
                let mut rows = Self::decode(leaf)?;
                rows.splice(
                    remove.start as usize..remove.end as usize,
                    insert.iter().cloned(),
                );
                Self::leaves(&rows, pages)
            }
        }
    }
}

impl Rows for BlockExtent {
    fn page(rows: Vec<Self>) -> Page {
        Page::Extents(rows)
    }

    fn decode(page: Page) -> Result<Vec<Self>> {
        match page {
            Page::Extents(rows) => Ok(rows),
            _ => Err(corrupt()),
        }
    }
}

impl Rows for DirectoryEntry {
    fn page(rows: Vec<Self>) -> Page {
        Page::Entries(rows)
    }

    fn decode(page: Page) -> Result<Vec<Self>> {
        match page {
            Page::Entries(rows) => Ok(rows),
            _ => Err(corrupt()),
        }
    }
}

impl Pages<'_> {
    fn put_part(&self, page: Page) -> Result<Link> {
        let mut link = Link::describe(&page)?;
        link.id = self.put(page)?;
        Ok(link)
    }

    fn read_part(&self, link: &Link) -> Result<Page> {
        let page = self.read(&link.id)?;
        let mut actual = Link::describe(&page)?;
        actual.id.clone_from(&link.id);
        if &actual != link {
            return Err(corrupt());
        }
        Ok(page)
    }

    fn parents(&self, links: &[Link]) -> Result<Vec<Link>> {
        links
            .chunks(group_size(links.len()))
            .map(|group| self.put_part(Page::Branch(group.to_vec())))
            .collect()
    }

    fn visit(
        &self,
        link: Link,
        offset: u64,
        wanted: &Range<u64>,
        accept: &mut impl FnMut(Page, u64) -> Result<()>,
    ) -> Result<()> {
        let bounds = link
            .bytes
            .clone()
            .unwrap_or(offset..offset.checked_add(link.count).ok_or_else(corrupt)?);
        if wanted.is_empty() || wanted.end <= bounds.start || wanted.start >= bounds.end {
            return Ok(());
        }
        match self.read_part(&link)? {
            Page::Branch(children) => {
                let mut cursor = offset;
                for child in children {
                    let count = child.count;
                    self.visit(child, cursor, wanted, accept)?;
                    cursor += count;
                }
                Ok(())
            }
            leaf => accept(leaf, offset),
        }
    }

    pub(super) fn entries(
        &self,
        contents: Option<Link>,
        wanted: Range<u64>,
    ) -> Result<Vec<DirectoryEntry>> {
        let mut entries = Vec::new();
        if let Some(link) = contents {
            if link.bytes.is_some() {
                return Err(corrupt());
            }
            self.visit(link, 0, &wanted, &mut |page, ordinal| {
                let rows = DirectoryEntry::decode(page)?;
                let start = wanted.start.saturating_sub(ordinal);
                let end = (wanted.end - ordinal).min(rows.len() as u64);
                entries.extend(rows.into_iter().take(end as usize).skip(start as usize));
                Ok(())
            })?;
        }
        Ok(entries)
    }

    pub(super) fn file_range(
        &self,
        contents: Option<Link>,
        wanted: Range<u64>,
    ) -> Result<Vec<BlockExtent>> {
        let mut extents = Vec::new();
        if let Some(link) = contents {
            if link.bytes.is_none() {
                return Err(corrupt());
            }
            self.visit(link, 0, &wanted, &mut |page, _| {
                for mut row in BlockExtent::decode(page)? {
                    let start = row.file_offset.max(wanted.start);
                    let end = (row.file_offset + row.length).min(wanted.end);
                    if end > start {
                        row.block_offset += start - row.file_offset;
                        row.file_offset = start;
                        row.length = end - start;
                        extents.push(row);
                    }
                }
                Ok(())
            })?;
        }
        Ok(extents)
    }
}
