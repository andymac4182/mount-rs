//! Immutable records. Only published locators (files or SQLite rows) are
//! restart authority. Orphan segment bytes never become hits.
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
    fn get(
        &self,
        slot: &Arc<Slot>,
        index: &ReadIndex,
        open: impl FnOnce() -> io::Result<File>,
    ) -> io::Result<Arc<File>> {
        // Like the block index, hits update only their recency cell. Repair
        // the stale order lazily when an insertion reaches the eviction front.
        let tick = || self.clock.fetch_add(1, Ordering::Relaxed) + 1;
        if let Some(file) = slot.file.load_full() {
            slot.stamp.fetch_max(tick(), Ordering::Relaxed);
            index.reused.fetch_add(1, Ordering::Relaxed);
            return Ok(file);
        }
        let file = Arc::new(open()?);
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
impl Location {
    pub(super) fn encode(&self) -> [u8; 32] {
        let mut pointer = [0; 32];
        pointer[..8].copy_from_slice(POINTER);
        for (chunk, n) in
            pointer[8..]
                .chunks_exact_mut(8)
                .zip([self.segment.id, self.offset, self.len])
        {
            chunk.copy_from_slice(&n.to_le_bytes());
        }
        pointer
    }
}
pub(super) enum Source {
    File(std::sync::OnceLock<Arc<Slot>>),
    Segment {
        pointer: arc_swap::ArcSwap<Location>,
        hot: hot::Slot,
    },
    // Row IDs are process-local hints, rebuilt on open. A verified header
    // still has to match the requested key and indexed length.
    Inline {
        row: i64,
        hot: hot::Slot,
    },
}
impl Source {
    pub fn from_file(loc: Option<Arc<Location>>) -> Self {
        match loc {
            Some(loc) => Self::Segment {
                pointer: arc_swap::ArcSwap::new(loc),
                hot: Default::default(),
            },
            None => Self::File(Default::default()),
        }
    }
    pub fn hot_slot(&self) -> Option<&hot::Slot> {
        match self {
            Self::Inline { hot, .. } | Self::Segment { hot, .. } => Some(hot),
            Self::File(_) => None,
        }
    }
    pub fn inline(row: i64) -> Self {
        Self::Inline {
            row,
            hot: Default::default(),
        }
    }
}
pub(super) struct Entry {
    pub touched: AtomicU64,
    pub size: u64,
    pub source: Source,
}
impl Entry {
    pub(super) fn new(touched: u64, size: u64, source: Source) -> Arc<Self> {
        Arc::new(Self {
            touched: AtomicU64::new(touched),
            size,
            source,
        })
    }
    #[cfg(all(test, unix))]
    pub fn segment(&self) -> Arc<Location> {
        let Source::Segment { pointer, .. } = &self.source else {
            panic!("expected a segment")
        };
        pointer.load_full()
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
impl Segments {
    // Only the SQLite owner appends under a shared fill lease. Large writes
    // and compaction take an exclusive lease and can wait for SQLite.
    // Fail closed if that exclusion is ever violated.
    pub(super) fn stage(
        &self,
        root: &Path,
        header: &[u8; HEADER],
        bytes: &[u8],
    ) -> io::Result<(Arc<Location>, bool)> {
        let Some(Ok(mut writer)) = self.writer.try_lock() else {
            return Err(io::Error::other("segment writer unavailable"));
        };
        let loc = writer.write_data(root, header, bytes)?;
        Ok((loc, writer.needs_gc()))
    }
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
        Ok(self.decode(&data, MAX_PAYLOAD))
    }
    pub fn decode(&self, data: &[u8], max_payload: usize) -> Option<Arc<Location>> {
        if data.len() != 32 || &data[..8] != POINTER {
            return None;
        }
        let number = |n| u64::from_le_bytes(data[n..n + 8].try_into().unwrap());
        let (file, length) = self.files.get(&number(8))?;
        let (offset, len) = (number(16), number(24));
        if !(HEADER as u64..=(HEADER + max_payload) as u64).contains(&len)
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
    fn write_data(
        &mut self,
        root: &Path,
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
        write_record(file, header, bytes)?;
        *used += len;
        self.physical += len;
        self.files.get_mut(&seg.id).unwrap().1 = *used;
        Ok(Arc::new(Location {
            segment: seg.clone(),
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
        victims: Vec<String>,
    ) -> io::Result<Arc<Location>> {
        let loc = self.write_data(root, header, bytes)?;
        let pointer = loc.encode();
        if let Some(db) = &self.db {
            db.put(key, pointer.to_vec(), victims)?;
        } else {
            let mut tmp = tempfile::Builder::new()
                .prefix(".cache-tmp-")
                .tempfile_in(root)?;
            tmp.write_all(&pointer)?;
            tmp.persist(root.join(key)).map_err(|e| e.error)?;
        }
        Ok(loc)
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
            if let Source::Segment { pointer, .. } = &entry.source {
                let loc = pointer.load_full();
                live.entry(loc.segment.id)
                    .or_default()
                    .push((key, pointer, loc));
            }
        }
        let old = self.files.keys().copied().collect::<Vec<_>>();
        for id in old {
            let (seg, length) = self.files[&id].clone();
            let mut records = live.remove(&id).unwrap_or_default();
            let retained = records.iter().map(|(_, _, l)| l.len).sum::<u64>();
            if !clear && retained > 0 && retained >= length - length / 4 {
                continue;
            }
            if !records.is_empty() {
                // Walk the source segment in offset order and reuse one buffer.
                records.sort_unstable_by_key(|(_, _, loc)| loc.offset);
                let file = regular_options().open(&seg.path)?;
                let db = self.db.clone();
                let mut moved = Vec::new();
                let mut data = Vec::new();
                for (key, pointer, loc) in records {
                    data.resize(loc.len as usize, 0);
                    #[cfg(unix)]
                    std::os::unix::fs::FileExt::read_exact_at(&file, &mut data, loc.offset)?;
                    #[cfg(not(unix))]
                    {
                        use std::io::{Seek, SeekFrom};
                        (&file).seek(SeekFrom::Start(loc.offset))?;
                        (&file).read_exact(&mut data)?;
                    }
                    let new = if let Some(db) = &db {
                        let new = self.write_data(root, &data[..HEADER], &data[HEADER..])?;
                        moved.push((key.to_string(), new.encode()));
                        if moved.len() == 64 {
                            db.relocate(std::mem::take(&mut moved))?;
                        }
                        new
                    } else {
                        self.append(root, key, &data[..HEADER], &data[HEADER..], Vec::new())?
                    };
                    // Both files stay readable until all locator updates commit.
                    index
                        .compaction_bytes_written
                        .fetch_add(loc.len, Ordering::Relaxed);
                    pointer.store(new);
                }
                if let Some(db) = db
                    && !moved.is_empty()
                {
                    db.relocate(moved)?;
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

impl Reader {
    fn open_at_slot(
        &self,
        slot: &Arc<Slot>,
        index: &ReadIndex,
        open: impl FnOnce() -> io::Result<File>,
    ) -> io::Result<Arc<File>> {
        let checked = || {
            let file = open()?;
            if !file.metadata()?.is_file() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            Ok(file)
        };
        match &self.descriptors {
            Some(cache) => cache.get(slot, index, checked),
            None => checked().map(Arc::new),
        }
    }

    pub(super) fn positioned(
        &self,
        root: &Path,
        entry: &Entry,
        key: &str,
        index: &ReadIndex,
        started: std::time::Instant,
    ) -> io::Result<VerifiedRecord> {
        let (file, offset, standalone) = match &entry.source {
            Source::Segment { pointer, .. } => loop {
                let loc = pointer.load_full();
                let opened = self.open_at_slot(&loc.segment.slot, index, || {
                    regular_options().open(&loc.segment.path)
                });
                if opened.is_err() && !Arc::ptr_eq(&pointer.load(), &loc) {
                    continue;
                }
                break (opened?, loc.offset, false);
            },
            Source::File(slot) => (
                self.open_at_slot(slot.get_or_init(Arc::default), index, || {
                    regular_options().open(root.join(key))
                })?,
                0,
                true,
            ),
            Source::Inline { .. } => return Err(io::ErrorKind::InvalidData.into()),
        };
        let size = entry.size as usize - HEADER;
        let load = || -> io::Result<_> {
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            if let Some(ring) = self.ring_for(size) {
                return ring.read(file.try_clone()?, size, offset, standalone);
            }
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            {
                read_record(size, standalone, |done, bufs| {
                    rustix::io::preadv(&*file, bufs, offset + done as u64).map_err(Into::into)
                })
            }
            #[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
            {
                use std::os::unix::fs::FileExt;
                let mut header = [0; HEADER];
                let mut bytes = vec![0; size];
                file.read_exact_at(&mut header, offset)?;
                file.read_exact_at(&mut bytes, offset + HEADER as u64)?;
                if standalone && file.read_at(&mut [0], entry.size)? != 0 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                Ok((header, bytes))
            }
            #[cfg(not(unix))]
            {
                // Scope creation already requires Unix directory sync.
                let _ = (&file, offset, standalone, size);
                Err(io::Error::from(io::ErrorKind::Unsupported))
            }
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

// Scatter straight into the final payload. Standalone files must end at
// the expected byte. A packed read must not consume its neighbor's header.
pub(super) fn read_record(
    size: usize,
    standalone: bool,
    mut read: impl FnMut(usize, &mut [io::IoSliceMut<'_>]) -> io::Result<usize>,
) -> io::Result<([u8; HEADER], Vec<u8>)> {
    let mut header = [0; HEADER];
    let mut data = vec![0; size];
    let mut extra = [0];
    let mut slices = [
        io::IoSliceMut::new(&mut header),
        io::IoSliceMut::new(&mut data),
        io::IoSliceMut::new(&mut extra),
    ];
    let mut remaining = &mut slices[..2 + usize::from(standalone)];
    let mut total = 0;
    while total < HEADER + size {
        match read(total, remaining) {
            Ok(0) => return Err(io::ErrorKind::InvalidData.into()),
            Ok(n) => {
                total += n;
                io::IoSliceMut::advance_slices(&mut remaining, n);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    if total != HEADER + size {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok((header, data))
}

pub(super) fn write_record(file: &mut File, header: &[u8], data: &[u8]) -> io::Result<()> {
    let mut parts = [io::IoSlice::new(header), io::IoSlice::new(data)];
    let mut remaining = &mut parts[..1 + usize::from(!data.is_empty())];
    while !remaining.is_empty() {
        match file.write_vectored(remaining) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => io::IoSlice::advance_slices(&mut remaining, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
