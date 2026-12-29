//! Immutable records. A small atomically replaced locator at the original key
//! is the only restart authority. Orphan segment bytes never become hits.
use super::*;
use mount_rs_core::park_cell::ParkCell;
use std::io;

const PREFIX: &str = ".segment-";
const POINTER: &[u8; 8] = b"MNTPTR01";

#[derive(Default)]
pub(super) struct Slot {
    stamp: AtomicU64,
    file: arc_swap::ArcSwapOption<File>,
}
#[derive(Default)]
struct Lru {
    order: BTreeMap<u64, Weak<Slot>>,
}
pub(super) struct Descriptors {
    clock: AtomicU64,
    capacity: usize,
    lru: ParkCell<Lru>,
}
impl Descriptors {
    pub fn new(capacity: usize) -> Self {
        Self {
            clock: AtomicU64::new(0),
            capacity,
            lru: ParkCell::default(),
        }
    }
    pub fn get(&self, slot: &Arc<Slot>, path: &Path, index: &ReadIndex) -> io::Result<Arc<File>> {
        // Like the block index, hits update only their recency cell. Repair
        // the stale order lazily when an insertion reaches the eviction front.
        let tick = || self.clock.fetch_add(1, Ordering::Relaxed) + 1;
        if let Some(file) = slot.file.load_full() {
            slot.stamp.fetch_max(tick(), Ordering::Relaxed);
            index.reused.fetch_add(1, Ordering::Relaxed);
            return Ok(file);
        }
        let file = Arc::new(regular_options().open(path)?);
        if !file.metadata()?.is_file() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut lru = self.lru.lock_recovered();
        if let Some(existing) = slot.file.load_full() {
            slot.stamp.fetch_max(tick(), Ordering::Relaxed);
            return Ok(existing);
        }
        let cutoff = tick();
        let mut old = None;
        while lru.order.len() >= self.capacity {
            let (stamp, weak) = lru.order.pop_first().unwrap();
            let Some(victim) = weak.upgrade() else {
                continue;
            };
            let touched = victim.stamp.load(Ordering::Relaxed);
            if stamp < cutoff && touched > stamp {
                lru.order.insert(touched, weak);
                continue;
            }
            old = victim.file.swap(None);
        }
        let stamp = tick();
        slot.stamp.store(stamp, Ordering::Relaxed);
        lru.order.insert(stamp, Arc::downgrade(slot));
        slot.file.store(Some(file.clone()));
        drop(lru);
        drop(old);
        Ok(file)
    }
}

pub(super) struct Segment {
    pub path: PathBuf,
    pub slot: Arc<Slot>,
    id: u64,
}
pub(super) struct Location {
    pub segment: Arc<Segment>,
    pub offset: u64,
    pub len: u64,
}
pub(super) struct Entry {
    pub hot: std::sync::OnceLock<hybrid::Hot>,
    pub touched: AtomicU64,
    pub size: u64,
    pub slot: std::sync::OnceLock<Arc<Slot>>,
    pub location: arc_swap::ArcSwapOption<Location>,
}
impl std::ops::Deref for Entry {
    type Target = AtomicU64;
    fn deref(&self) -> &AtomicU64 {
        &self.touched
    }
}

pub(super) struct Writer {
    pub db: Option<Arc<hybrid::Database>>,
    limit: u64,
    next: u64,
    active: Option<(Arc<Segment>, File, u64)>,
    files: BTreeMap<u64, (Arc<Segment>, u64)>,
    physical: u64,
    budget: u64,
}
pub(super) struct Segments {
    pub writer: ParkCell<Writer>,
    pub pending: AtomicBool,
}
impl Writer {
    pub fn recover(root: &Path, limit: u64, budget: u64) -> io::Result<Self> {
        let mut state = Self {
            db: None,
            limit,
            next: 0,
            active: None,
            files: BTreeMap::new(),
            physical: 0,
            budget,
        };
        for item in fs::read_dir(root)? {
            let item = item?;
            let Some(id) = segment_id(&item.file_name().to_string_lossy()) else {
                continue;
            };
            let m = fs::symlink_metadata(item.path())?;
            if !m.is_file() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let file = Arc::new(Segment {
                path: item.path(),
                id,
                slot: Arc::default(),
            });
            state.next = state.next.max(id);
            state.files.insert(id, (file, m.len()));
            state.physical = state.physical.saturating_add(m.len());
        }
        Ok(state)
    }
    pub fn lookup(&self, path: &Path) -> io::Result<Option<Arc<Location>>> {
        let mut data = [0; 32];
        regular_options().open(path)?.read_exact(&mut data)?;
        Ok(self.decode(&data))
    }
    pub fn decode(&self, data: &[u8]) -> Option<Arc<Location>> {
        if data.len() != 32 || &data[..8] != POINTER {
            return None;
        }
        let number = |n| u64::from_le_bytes(data[n..n + 8].try_into().unwrap());
        let (file, length) = self.files.get(&number(8))?;
        let (offset, len) = (number(16), number(24));
        if !(HEADER as u64..=(HEADER + MAX_PAYLOAD) as u64).contains(&len)
            || offset.checked_add(len).is_none_or(|end| end > *length)
        {
            return None;
        }
        Some(Arc::new(Location {
            segment: file.clone(),
            offset,
            len,
        }))
    }
    pub fn append(
        &mut self,
        root: &Path,
        key: &str,
        header: &[u8],
        bytes: &[u8],
    ) -> io::Result<Arc<Location>> {
        let len = (header.len() + bytes.len()) as u64;
        if self
            .active
            .as_ref()
            .is_none_or(|(_, _, used)| used.saturating_add(len) > self.limit)
        {
            self.next = self.next.checked_add(1).ok_or(io::ErrorKind::InvalidData)?;
            let path = root.join(format!("{PREFIX}{:016x}", self.next));
            let mut opts = OpenOptions::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let file = opts.write(true).create_new(true).open(&path)?;
            let seg = Arc::new(Segment {
                path,
                id: self.next,
                slot: Arc::default(),
            });
            self.files.insert(self.next, (seg.clone(), 0));
            self.active = Some((seg, file, 0));
        }
        let (seg, file, used) = self.active.as_mut().unwrap();
        let offset = *used;
        file.write_all(header)?;
        file.write_all(bytes)?;
        *used += len;
        self.physical += len;
        self.files.get_mut(&seg.id).unwrap().1 = *used;
        let mut pointer = [0; 32];
        pointer[..8].copy_from_slice(POINTER);
        for (chunk, n) in pointer[8..].chunks_exact_mut(8).zip([seg.id, offset, len]) {
            chunk.copy_from_slice(&n.to_le_bytes());
        }
        if let Some(db) = &self.db {
            db.put(key, pointer.to_vec())?;
        } else {
            let mut tmp = tempfile::Builder::new()
                .prefix(".cache-tmp-")
                .tempfile_in(root)?;
            tmp.write_all(&pointer)?;
            tmp.persist(root.join(key)).map_err(|e| e.error)?;
        }
        Ok(Arc::new(Location {
            segment: seg.clone(),
            offset,
            len,
        }))
    }
    pub fn needs_gc(&self) -> bool {
        self.physical > self.budget.saturating_add(self.budget / 2)
    }
    // Only the writer relocates records. Readers pin the old file or retry
    // the new location. Deletes take the exclusive I/O gate across both.
    pub fn compact(&mut self, root: &Path, index: &ReadIndex, clear: bool) -> io::Result<()> {
        self.active = None;
        let mut live = BTreeMap::<u64, Vec<_>>::new();
        let snapshot = index.entries.load_full();
        for (key, entry) in snapshot.iter() {
            if let Some(loc) = entry.location.load_full() {
                live.entry(loc.segment.id)
                    .or_default()
                    .push((key, entry, loc));
            }
        }
        let old = self.files.keys().copied().collect::<Vec<_>>();
        for id in old {
            let (seg, length) = self.files[&id].clone();
            let records = live.remove(&id).unwrap_or_default();
            let retained = records.iter().map(|(_, _, l)| l.len).sum::<u64>();
            if !clear && retained > 0 && retained >= length - length / 4 {
                continue;
            }
            if !records.is_empty() {
                let mut file = regular_options().open(&seg.path)?;
                for (key, entry, loc) in records {
                    use std::io::{Seek, SeekFrom};
                    file.seek(SeekFrom::Start(loc.offset))?;
                    let mut data = vec![0; loc.len as usize];
                    file.read_exact(&mut data)?;
                    let new = self.append(root, key, &data[..HEADER], &data[HEADER..])?;
                    entry.location.store(Some(new));
                }
            }
            fs::remove_file(&seg.path)?;
            self.files.remove(&id);
            self.physical -= length;
        }
        index.compactions.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

pub(super) fn segment_id(name: &str) -> Option<u64> {
    let suffix = name.strip_prefix(PREFIX)?;
    if suffix.len() != 16 || !suffix.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(suffix, 16).ok()
}

#[cfg(unix)]
impl Reader {
    pub(super) fn positioned(
        &self,
        path: &Path,
        entry: &Entry,
        key: &str,
        index: &ReadIndex,
        started: std::time::Instant,
    ) -> io::Result<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let (file, offset, standalone) = loop {
            let location = entry.location.load_full();
            let (path, slot, offset) = match &location {
                Some(loc) => (&*loc.segment.path, &loc.segment.slot, loc.offset),
                None => (path, entry.slot.get_or_init(Arc::default), 0),
            };
            let opened = match &self.descriptors {
                Some(cache) => cache.get(slot, path, index),
                None => regular_options().open(path).map(Arc::new),
            };
            if opened.is_err()
                && let Some(loc) = &location
                && entry
                    .location
                    .load()
                    .as_ref()
                    .is_some_and(|current| !Arc::ptr_eq(current, loc))
            {
                continue;
            }
            break (opened?, offset, location.is_none());
        };
        let size = entry.size as usize - HEADER;
        let load = || -> io::Result<_> {
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            if size > 4096
                && let Some(ring) = &self.ring
            {
                return ring.read(file.try_clone()?, size, offset, standalone);
            }
            let mut header = [0; HEADER];
            let mut bytes = vec![0; size];
            file.read_exact_at(&mut header, offset)?;
            file.read_exact_at(&mut bytes, offset + HEADER as u64)?;
            if standalone && file.read_at(&mut [0], entry.size)? != 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            Ok((header, bytes))
        };
        let (header, bytes) = load().map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::ErrorKind::InvalidData.into()
            } else {
                e
            }
        })?;
        index
            .file_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
        Self::verify(key, index, header, bytes)
    }
}
