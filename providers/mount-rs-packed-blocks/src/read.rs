//! Translate ranges into whole verified blocks, then coalesce nearby blocks
//! within one pack. A partial caller read never bypasses digest verification.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use mount_rs_core::storage::{BlockId, BlockRead, ConcurrentBackingId, copy_block_range};
use mount_rs_core::{ErrorCode, FsError, Result};
use object_store::ObjectStoreExt;

use super::catalog::Location;
use super::{HEADER_LEN, PACK_HEADER, PackedBlockStore, block_id, io, validate_id};

impl PackedBlockStore {
    pub(super) async fn remote_get(&self, id: &BlockId, uncached: bool) -> Result<Vec<u8>> {
        for _ in 0..3 {
            let catalog = self.catalog(false, false).await?;
            let location = catalog.lookup(id).ok_or_else(missing)?;
            if uncached {
                match self.verify_page(&catalog, id).await {
                    Ok(()) => (),
                    Err(error) if error.is(ErrorCode::Enoent) => continue,
                    Err(error) => return Err(error),
                }
            }
            let mut output = Vec::new();
            match self
                .fetch(catalog.binding(), vec![(id, location)], |_, bytes| {
                    output.extend_from_slice(bytes);
                    Ok(())
                })
                .await
            {
                Ok(()) => return Ok(output),
                Err(error) if error.is(ErrorCode::Enoent) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(missing_pack())
    }

    pub(super) async fn read_many(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        let mut remote = BTreeMap::<BlockId, Vec<usize>>::new();
        for (i, read) in reads.iter_mut().enumerate() {
            validate_id(read.id)?;
            // Pin the bytes before releasing the cell. A concurrent drain
            // removes entries only after their catalog has been published.
            let staged = self
                .inner
                .pending
                .lock()
                .unwrap()
                .data
                .get(read.id)
                .cloned();
            if let Some(bytes) = staged {
                copy_block_range(&bytes, read.offset, read.buffer)?;
            } else {
                remote.entry(read.id.clone()).or_default().push(i);
            }
        }
        if remote.is_empty() {
            return Ok(());
        }
        // A concurrent compaction may have retired a pack between the
        // catalog read and data GET. Restart using the current locations.
        for _ in 0..3 {
            let catalog = self.catalog(false, false).await?;
            let rows = remote
                .keys()
                .map(|id| {
                    let location = catalog.lookup(id).ok_or_else(missing)?;
                    Ok((id, location))
                })
                .collect::<Result<Vec<_>>>()?;
            match self
                .fetch(catalog.binding(), rows, |id, bytes| {
                    for &i in &remote[id] {
                        let read = &mut reads[i];
                        copy_block_range(bytes, read.offset, read.buffer)?;
                    }
                    Ok(())
                })
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) if error.is(ErrorCode::Enoent) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(missing_pack())
    }

    /// At most one pack's data is fetched at a time. Callers consume each
    /// validated slice as it arrives, including during compaction.
    pub(super) async fn fetch(
        &self,
        binding: ConcurrentBackingId,
        mut entries: Vec<(&BlockId, &Location)>,
        mut consume: impl FnMut(&BlockId, &[u8]) -> Result<()> + Send,
    ) -> Result<()> {
        entries.sort_unstable_by(|(_, a), (_, b)| (&a.key, a.offset).cmp(&(&b.key, b.offset)));
        let mut remaining = entries.as_slice();
        while let Some((_, first)) = remaining.first() {
            let start = first.offset;
            let mut end = start + first.length;
            let mut count = 1;
            for (_, location) in &remaining[1..] {
                if first.key != location.key
                    || location.offset > end + self.inner.options.coalesce_gap_bytes as u64
                {
                    break;
                }
                end = end.max(location.offset + location.length);
                count += 1;
            }
            let path = self.domain(binding).join("data").join(first.key.as_str());
            let range = if start == end {
                0..HEADER_LEN
            } else {
                start..end
            };
            self.inner.stats.pack_gets.fetch_add(1, Ordering::Relaxed);
            let bytes = self
                .inner
                .store
                .get_range(&path, range.clone())
                .await
                .map_err(io)?;
            self.inner
                .stats
                .pack_bytes_read
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            if bytes.len() as u64 != range.end - range.start
                || (start == end && bytes != PACK_HEADER)
            {
                return Err(FsError::backend("incomplete pack range"));
            }
            for &(id, location) in &remaining[..count] {
                let at = (location.offset - start) as usize;
                let block = &bytes[at..at + location.length as usize];
                if block_id(block) != *id {
                    return Err(FsError::backend("packed block digest mismatch"));
                }
                consume(id, block)?;
            }
            remaining = &remaining[count..];
        }
        Ok(())
    }
}

fn missing() -> FsError {
    FsError::new(ErrorCode::Enoent).with_syscall("packed block")
}

fn missing_pack() -> FsError {
    FsError::backend("packed index references unavailable data")
}
