//! Hybrid records for the repository and peer cache. The caller owns the
//! directory lease, generation numbers and the joint RAM/disk admission
//! policy. This adapter owns only the locators, never a second payload cache.
use super::*;
use mount_rs_core::park_cell::ParkCell;
use std::io;

pub(crate) const RECORD_HEADER: usize = HEADER;
pub(crate) const INLINE_LIMIT: usize = hybrid::INLINE;

/// The SQL owner can finish after a requesting task times out. Its lease
/// keeps the directory lock, worker slot and any peer transfer bytes alive.
pub(crate) struct ReadLease {
    pub _directory: Arc<File>,
    pub _worker: tokio::sync::OwnedSemaphorePermit,
    pub _transfer: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
}

/// An immutable name includes the scope digest and insertion generation.
/// Removing an old name can never remove the replacement's SQLite row.
pub(crate) struct Records {
    root: PathBuf,
    reader: Reader,
    index: ReadIndex,
    writer: ParkCell<Writer>,
    db: Arc<hybrid::Database>,
}

impl Records {
    #[cfg(unix)]
    pub(crate) const CATALOG: &str = hybrid::NAME;

    #[cfg(unix)]
    pub(crate) fn owns(name: &str, path: &Path) -> io::Result<bool> {
        Ok(storage::segment_id(name).is_some() || hybrid::database_file(name, path)?)
    }

    #[cfg(unix)]
    pub(crate) fn open(
        root: PathBuf,
        budget: usize,
        max_payload: usize,
        mut recover: impl FnMut(&str, usize) -> bool,
    ) -> io::Result<Self> {
        let budget = budget as u64;
        let mut writer = Writer::recover(&root, hybrid::segment_bytes(budget), budget)?;
        // Recovery has exclusive ownership. Publish one immutable snapshot
        // after the scan instead of copying the trie for every recovered row.
        let mut entries = imbl::HashMap::new();
        let db =
            hybrid::Database::open_records(&root, &writer, max_payload, |key, size, source, _| {
                if size > budget || !recover(&key, size as usize) {
                    return false;
                }
                entries.insert(Arc::from(key), Entry::new(0, size, source));
                true
            })?;
        writer.db = Some(db.clone());
        Ok(Self {
            root,
            reader: Reader::hybrid_defaults(),
            index: ReadIndex {
                entries: arc_swap::ArcSwap::from_pointee(entries),
                ..Default::default()
            },
            writer: ParkCell::new(writer),
            db,
        })
    }

    #[cfg(all(test, unix))]
    pub(crate) async fn pause(&self) -> std::sync::mpsc::Sender<()> {
        self.db.pause().await
    }

    #[cfg(all(test, unix))]
    pub(crate) fn inventory(&self) -> Vec<(String, usize)> {
        self.index
            .entries
            .load()
            .iter()
            .map(|(key, entry)| (key.to_string(), entry.size as usize))
            .collect()
    }

    pub(crate) fn inline_row(&self, key: &str) -> Option<i64> {
        let entries = self.index.entries.load();
        match &entries.get(key)?.source {
            Source::Inline { row, .. } => Some(*row),
            _ => None,
        }
    }

    pub(crate) async fn read_inline(
        &self,
        row: i64,
        key: &str,
        size: usize,
        lease: Option<Arc<ReadLease>>,
    ) -> io::Result<VerifiedRecord> {
        let (header, bytes) = self.db.read_blob_record(row, lease).await?;
        if bytes.len() != size {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Reader::verify(key, &self.index, header, bytes)
    }

    pub(crate) fn read_segment(&self, key: &str, size: usize) -> io::Result<VerifiedRecord> {
        let entries = self.index.entries.load();
        let entry = entries.get(key).ok_or(io::ErrorKind::NotFound)?;
        if entry.size != (size + HEADER) as u64 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.reader.positioned(
            &self.root,
            entry,
            key,
            &self.index,
            std::time::Instant::now(),
        )
    }

    /// Publish the locator before the caller makes this generation visible.
    /// In-flight inserts stay in the locator snapshot during compaction.
    pub(crate) fn write(&self, key: &str, bytes: &[u8], digest: &[u8; 32]) -> io::Result<()> {
        if self.index.disabled.load(Ordering::Acquire) {
            return Err(io::Error::other("hybrid writer disabled"));
        }
        let header = encode_header_with_digest(key, bytes.len(), digest);
        let size = (bytes.len() + HEADER) as u64;
        if bytes.len() <= hybrid::INLINE {
            let data = hybrid::inline_record(&header, bytes);
            // Let concurrent inline inserts reach the same SQL batch.
            let row = self.db.put(key, data, Vec::new())?;
            let _guard = self.writer.lock_recovered();
            self.index.update(key, Some((0, size, Source::inline(row))));
            return Ok(());
        }
        let mut writer = self.writer.lock_recovered();
        if self.index.disabled.load(Ordering::Acquire) {
            return Err(io::Error::other("hybrid writer disabled"));
        }
        // A failed append may leave the active cursor ahead of its published
        // offset. Do not continue writing to that segment after an error.
        let loc = writer
            .append(&self.root, key, &header, bytes, Vec::new())
            .inspect_err(|_| self.index.disabled.store(true, Ordering::Release))?;
        self.index
            .update(key, Some((0, size, Source::from_file(Some(loc)))));
        if writer.needs_gc() && writer.compact(&self.root, &self.index, false).is_err() {
            self.index.disabled.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Invalidation checkpoints even when eviction already removed the last
    /// row. Ordinary eviction can use the normal batched WAL transaction.
    pub(crate) fn remove(&self, keys: Vec<String>, durable: bool, clear: bool) -> io::Result<()> {
        let mut writer = self.writer.lock_recovered();
        let mut entries = (**self.index.entries.load()).clone();
        if clear {
            entries.clear();
        } else {
            for key in &keys {
                entries.remove(key.as_str());
            }
        }
        if durable {
            self.db.invalidate(keys, clear)?;
        } else if !keys.is_empty() {
            self.db.remove(keys)?;
        }
        self.index.entries.store(Arc::new(entries));
        if clear || writer.needs_gc() {
            writer
                .compact(&self.root, &self.index, clear)
                .inspect_err(|_| self.index.disabled.store(true, Ordering::Release))?;
        }
        if durable {
            File::open(&self.root)?.sync_all()?;
        }
        Ok(())
    }
}
