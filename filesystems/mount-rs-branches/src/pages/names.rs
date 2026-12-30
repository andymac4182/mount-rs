//! Directory pages preserve listing order. For directories too large to fit
//! in one leaf, this derived hash radix index also supports point lookups.
//! Full names are checked at the leaves, including hash collisions.

use super::sequence::{WIDTH, splice};
use super::*;

type Updates = BTreeMap<String, Option<u64>>;

fn bucket(name: &str, level: usize) -> u8 {
    Sha256::digest(name.as_bytes())[level] & 63
}

impl Pages<'_> {
    pub(super) fn find_name(&self, mut page: PageId, name: &str) -> Result<Option<u64>> {
        for level in 0..=32 {
            match self.read(&page)? {
                Page::Names(entries) => return Ok(entries.get(name).copied()),
                Page::Index(mut children) if level < 32 => {
                    let Some(child) = children.remove(&bucket(name, level)) else {
                        return Ok(None);
                    };
                    page = child;
                }
                _ => return Err(corrupt()),
            }
        }
        Err(corrupt())
    }

    pub(super) fn write_names(
        &self,
        entries: &[DirectoryEntry],
        before: Option<&[DirectoryEntry]>,
        names: Option<PageId>,
    ) -> Result<Option<PageId>> {
        if entries.len() <= WIDTH {
            return Ok(None);
        }
        let (removed, added) = if let Some(old) = before.filter(|_| names.is_some()) {
            let (remove, insert) = splice(old, entries);
            if remove.is_empty() && insert.is_empty() {
                return Ok(names);
            }
            (&old[remove], &entries[insert])
        } else {
            (&[][..], entries)
        };
        // The ordered list can be rearranged without changing any name
        // mapping. Only route actual additions/removals to hash buckets.
        let mut dropped: BTreeMap<_, _> = removed.iter().map(|d| (&d.name, d.inode)).collect();
        let mut edits = BTreeMap::new();
        for entry in added {
            if dropped.remove(&entry.name) != Some(entry.inode) {
                edits.insert(entry.name.clone(), Some(entry.inode));
            }
        }
        edits.extend(dropped.into_keys().map(|name| (name.clone(), None)));
        if edits.is_empty() {
            return Ok(names);
        }
        self.names(names, 0, edits)
    }

    fn names(
        &self,
        old: Option<PageId>,
        level: usize,
        mut edits: Updates,
    ) -> Result<Option<PageId>> {
        let mut children = match old.as_deref().map(|id| self.read(id)).transpose()? {
            Some(Page::Index(children)) if level < 32 => children,
            Some(Page::Names(entries)) => {
                for (name, inode) in entries {
                    edits.entry(name).or_insert(Some(inode));
                }
                BTreeMap::new()
            }
            None => BTreeMap::new(),
            _ => return Err(corrupt()),
        };
        if children.is_empty() {
            edits.retain(|_, value| value.is_some());
            if edits.is_empty() {
                return Ok(None);
            }
            if edits.len() <= WIDTH || level == 32 {
                let names = edits
                    .into_iter()
                    .filter_map(|(k, v)| v.map(|ino| (k, ino)))
                    .collect();
                return self.put(Page::Names(names)).map(Some);
            }
        }
        let mut groups = BTreeMap::<u8, Updates>::new();
        for (key, value) in edits {
            groups
                .entry(bucket(&key, level))
                .or_default()
                .insert(key, value);
        }
        for (slot, changes) in groups {
            if let Some(child) = self.names(children.remove(&slot), level + 1, changes)? {
                children.insert(slot, child);
            }
        }
        if children.is_empty() {
            Ok(None)
        } else {
            self.put(Page::Index(children)).map(Some)
        }
    }
}
