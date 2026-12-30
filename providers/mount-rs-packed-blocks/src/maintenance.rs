//! Logical deletion updates the catalog. Physical cleanup always follows a
//! fresh CAS, even for orphan-only sweeps. All new uploads happen *after*
//! reading the expected root and never reuse a key. Thus a writer whose
//! unpublished objects were listed by a winning sweep must lose its CAS.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::TryStreamExt;
use mount_rs_core::storage::{BlockId, BlockReconcileReport, ConcurrentBackingId};
use mount_rs_core::{ErrorCode, FsError, Result};
use object_store::{ObjectStoreExt, path::Path};

use super::catalog::{Location, Rows};
use super::{
    HEADER_LEN, PackedBlockStore, Pending, canonical, contended, invalid, io, validate_id,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct CompactionReport {
    pub packs_removed: u64,
    pub packs_written: u64,
    pub bytes_removed: u64,
    pub bytes_written: u64,
    pub index_pages_removed: u64,
}

struct Candidate {
    path: Path,
    size: u64,
    eligible: bool,
}

#[derive(Default)]
struct Inventory {
    data: BTreeMap<String, Candidate>,
    pages: BTreeMap<String, Candidate>,
}

impl PackedBlockStore {
    /// Preserve every indexed block, merge small packs, drop unindexed
    /// bytes and retire abandoned uploads. Retry on EAGAIN after contention.
    pub async fn compact(&self) -> Result<CompactionReport> {
        Ok(self.maintain(None, Duration::ZERO).await?.1)
    }

    pub(super) async fn collect(
        &self,
        live: &BTreeSet<BlockId>,
        grace: Duration,
    ) -> Result<BlockReconcileReport> {
        if grace.is_zero() {
            return Err(invalid("reconciliation requires a positive grace period"));
        }
        for id in live {
            validate_id(id)?;
        }
        Ok(self.maintain(Some(live), grace).await?.0)
    }

    async fn inventory(&self, binding: ConcurrentBackingId, grace: Duration) -> Result<Inventory> {
        let domain = self.domain(binding);
        let prefix = format!("{domain}/");
        let mut entries = self.inner.store.list(Some(&domain));
        let mut objects = Inventory::default();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| FsError::backend("invalid reconciliation clock"))?;
        while let Some(info) = entries.try_next().await.map_err(io)? {
            let Some((kind, key)) = info
                .location
                .as_ref()
                .strip_prefix(&prefix)
                .and_then(|name| name.split_once('/'))
            else {
                continue;
            };
            if !canonical(key, 32) {
                continue;
            }
            let group = match kind {
                "data" => &mut objects.data,
                "pages" => &mut objects.pages,
                _ => continue,
            };
            let eligible = grace.is_zero()
                || info
                    .last_modified
                    .timestamp_nanos_opt()
                    .and_then(|value| u64::try_from(value).ok())
                    .and_then(|value| now.checked_sub(Duration::from_nanos(value)))
                    .is_some_and(|age| age >= grace);
            group.insert(
                key.to_owned(),
                Candidate {
                    size: info.size,
                    eligible,
                    path: info.location,
                },
            );
        }
        Ok(objects)
    }

    async fn maintain(
        &self,
        live: Option<&BTreeSet<BlockId>>,
        grace: Duration,
    ) -> Result<(BlockReconcileReport, CompactionReport)> {
        let gate = self.inner.writer.lock().await;
        self.drain(&gate).await?;
        self.sweep(live, grace).await
    }

    pub(super) async fn compact_published(&self, grace: Duration) -> Result<CompactionReport> {
        Ok(self.sweep(None, grace).await?.1)
    }

    async fn sweep(
        &self,
        live: Option<&BTreeSet<BlockId>>,
        grace: Duration,
    ) -> Result<(BlockReconcileReport, CompactionReport)> {
        let before = match self.catalog(false, true).await {
            Ok(catalog) => catalog,
            Err(error) if live.is_none() && error.is(ErrorCode::Enoent) => {
                // A periodic pass may precede the first successful flush.
                // A missing previously-bound catalog returns ESTALE instead.
                return Ok((BlockReconcileReport::default(), CompactionReport::default()));
            }
            Err(error) => return Err(error),
        };
        let binding = before.binding();
        let inventory = self.inventory(binding, grace).await?;
        if before
            .page_keys()
            .any(|key| !inventory.pages.contains_key(key))
        {
            return Err(FsError::backend(
                "missing immutable index page during compaction",
            ));
        }
        let mut report = BlockReconcileReport::default();
        let mut compact = CompactionReport::default();
        let mut deleted = BTreeSet::new();
        let mut by_pack: BTreeMap<&str, Vec<(&BlockId, &Location)>> = BTreeMap::new();
        for (id, location) in before.iter() {
            let object = inventory
                .data
                .get(&location.key)
                .ok_or_else(|| FsError::backend("missing pack during compaction"))?;
            if location.offset + location.length > object.size {
                return Err(FsError::backend("indexed extent exceeds its pack"));
            }
            report.scanned += 1;
            if live.is_none_or(|set| set.contains(id)) {
                report.protected += 1;
            } else if !object.eligible {
                report.recent += 1;
            } else {
                deleted.insert(id.clone());
                report.deleted += 1;
                continue;
            }
            by_pack
                .entry(&location.key)
                .or_default()
                .push((id, location));
        }
        if live.is_some_and(|set| set.len() as u64 != report.protected) {
            return Err(FsError::backend("live set contains an unindexed block"));
        }

        let half_target = self.inner.options.target_bytes as u64 / 2;
        let can_combine = |object: &Candidate, count: usize| {
            object.eligible
                && count < self.inner.options.max_members
                && object.size <= HEADER_LEN + half_target
        };
        let small_packs = by_pack
            .iter()
            .filter(|(key, entries)| can_combine(&inventory.data[**key], entries.len()))
            .take(2)
            .count();
        let mut moved = Rows::new();
        let mut output = Pending::default();
        for (pack, mut entries) in by_pack {
            let object = &inventory.data[pack];
            if !object.eligible {
                continue;
            }
            entries.sort_unstable_by_key(|(_, location)| (location.offset, location.length));
            let mut used = HEADER_LEN;
            let mut end = HEADER_LEN;
            for (_, entry) in &entries {
                if entry.offset < end {
                    return Err(FsError::backend("overlapping packed blocks"));
                }
                end = entry.offset + entry.length;
                used += entry.length;
            }
            if used == object.size && (small_packs < 2 || !can_combine(object, entries.len())) {
                continue;
            }
            let mut members = Vec::with_capacity(entries.len());
            self.fetch(binding, entries, |id, bytes| {
                members.push((id.clone(), Bytes::copy_from_slice(bytes)));
                Ok(())
            })
            .await?;
            for (id, bytes) in members {
                if output.should_seal(self.inner.options, bytes.len()) {
                    self.repack(binding, &mut output, &mut moved, &mut compact)
                        .await?;
                }
                output.add(id, bytes);
            }
        }
        if !output.order.is_empty() {
            self.repack(binding, &mut output, &mut moved, &mut compact)
                .await?;
        }
        let mut after = (*before).clone();
        self.revise(&mut after, &deleted, &moved).await?;
        let retained: BTreeSet<_> = after.iter().map(|(_, slot)| slot.key.as_str()).collect();
        let keep_pages: BTreeSet<_> = after.page_keys().collect();
        let retired_packs: Vec<_> = inventory
            .data
            .into_iter()
            .filter(|(key, item)| item.eligible && !retained.contains(key.as_str()))
            .map(|(_, object)| object)
            .collect();
        let retired_pages: Vec<_> = inventory
            .pages
            .into_iter()
            .filter(|(key, item)| item.eligible && !keep_pages.contains(key))
            .map(|(_, object)| object)
            .collect();
        if retired_packs.is_empty()
            && retired_pages.is_empty()
            && deleted.is_empty()
            && moved.is_empty()
        {
            return Ok((report, compact));
        }
        if !self.publish(after).await? {
            // A new writer invalidates the caller's authoritative live set.
            return Err(contended());
        }
        for item in retired_packs {
            self.retire(&item.path).await?;
            compact.packs_removed += 1;
            compact.bytes_removed += item.size;
        }
        for item in retired_pages {
            self.retire(&item.path).await?;
            compact.index_pages_removed += 1;
        }
        Ok((report, compact))
    }

    async fn repack(
        &self,
        binding: ConcurrentBackingId,
        output: &mut Pending,
        moved: &mut Rows,
        report: &mut CompactionReport,
    ) -> Result<()> {
        moved.extend(self.upload(binding, output).await?);
        report.packs_written += 1;
        report.bytes_written += HEADER_LEN + output.bytes as u64;
        *output = Pending::default();
        Ok(())
    }

    async fn retire(&self, path: &Path) -> Result<()> {
        match self.inner.store.delete(path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(io(error)),
        }
    }
}
