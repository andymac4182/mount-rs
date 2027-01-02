//! A durable sector map for the private Linux block workspace.
//!
//! Each flush appends one immutable segment containing the changed sectors
//! and their updated map pages. Only replacing the root makes a segment
//! visible as part of the volume. The branch's existing publication and
//! retention rules fence the writer and keep earlier roots and segments
//! alive in snapshots and forks.
use super::volume::{BASE, JOURNAL, MAX_VOLUME, SECTOR, invalid, read_file};
use aws_lc_rs::digest::{SHA256, digest};
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use mount_rs_core::{ErrorCode, FsDriver, FsError, Result, driver::StreamedFileWrite};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

const ROOT: &str = "/.mount-rs-volume-log/map.root";
const FLAT_MAGIC: &[u8; 4] = b"MBM1";
const RADIX_MAGIC: &[u8; 4] = b"MBM2";
const MAX_MAPPED_VOLUME: u64 = 10 * (1 << 40);
const ROOT_HEADER: usize = 4 + 8 + 8 + 32;
const REF_BYTES: usize = 20;
const PAGE_BITS: usize = 7;
const PAGE_ENTRIES: usize = 1 << PAGE_BITS;
// The root points to four levels of on-demand pages, including the leaf
// whose locations identify individual sectors.
const RADIX_LEVELS: usize = 4;
const PAGE_CACHE_ENTRIES: usize = 512;
const MAX_DIRTY_SECTORS: usize = 32 * 1024 * 1024 / SECTOR;
const MAX_PAGES: usize = MAX_VOLUME / SECTOR / PAGE_ENTRIES;
const MAX_ROOT: usize = ROOT_HEADER + MAX_PAGES * REF_BYTES + 4;
const MAX_SEGMENT: usize = MAX_VOLUME + MAX_PAGES * SECTOR;
const BASE_READ: usize = 64 * 1024;
const BASE_CACHE_ENTRIES: usize = 16;
const RECENT_SECTORS: usize = 256;
const TRANSFER: usize = 256 * 1024;
const SWEEP_INTERVAL: u64 = 64;

type Sector = [u8; SECTOR];
type MapPage = [Location; PAGE_ENTRIES];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Location {
    segment: u64,
    offset: u32,
    crc: u32,
    stored: u32,
}

impl Location {
    const BASE: Self = Self {
        segment: 0,
        offset: 0,
        crc: 0,
        stored: 0,
    };
    const ZERO: Self = Self {
        segment: 0,
        offset: SECTOR as u32,
        crc: 0,
        stored: 0,
    };

    fn new(segment: u64, offset: usize, bytes: &[u8], stored: usize) -> Self {
        Self {
            segment,
            offset: offset as u32,
            crc: crc32fast::hash(bytes),
            stored: stored as u32,
        }
    }

    fn encode(self, out: &mut [u8]) {
        out[..8].copy_from_slice(&self.segment.to_be_bytes());
        out[8..12].copy_from_slice(&self.offset.to_be_bytes());
        out[12..16].copy_from_slice(&self.crc.to_be_bytes());
        out[16..].copy_from_slice(&self.stored.to_be_bytes());
    }

    fn decode(bytes: &[u8], max_segment: u64, allow_zero: bool) -> Result<Self> {
        let location = Self {
            segment: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
            offset: u32::from_be_bytes(bytes[8..12].try_into().unwrap()),
            crc: u32::from_be_bytes(bytes[12..16].try_into().unwrap()),
            stored: u32::from_be_bytes(bytes[16..].try_into().unwrap()),
        };
        if location == Self::BASE
            || (allow_zero && location == Self::ZERO)
            || (location.segment != 0
                && location.segment <= max_segment
                && (1..=SECTOR as u32).contains(&location.stored)
                && (allow_zero || location.stored as usize == SECTOR)
                && location.offset as u64 + u64::from(location.stored) <= MAX_SEGMENT as u64)
        {
            Ok(location)
        } else {
            Err(invalid("invalid block map location"))
        }
    }

    fn check(self, bytes: &[u8]) -> Result<()> {
        if crc32fast::hash(bytes) == self.crc {
            Ok(())
        } else {
            Err(invalid("block map checksum mismatch"))
        }
    }
}

struct MapRoot {
    size: usize,
    generation: u64,
    base: [u8; 32],
    pages: Vec<Location>,
}

impl MapRoot {
    fn is_radix(&self) -> bool {
        self.size > MAX_VOLUME
    }

    fn page_count(size: usize) -> usize {
        if size > MAX_VOLUME {
            PAGE_ENTRIES
        } else {
            (size / SECTOR).div_ceil(PAGE_ENTRIES)
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(ROOT_HEADER + self.pages.len() * REF_BYTES + 4);
        bytes.extend_from_slice(if self.is_radix() {
            RADIX_MAGIC
        } else {
            FLAT_MAGIC
        });
        bytes.extend_from_slice(&(self.size as u64).to_be_bytes());
        bytes.extend_from_slice(&self.generation.to_be_bytes());
        bytes.extend_from_slice(&self.base);
        for location in &self.pages {
            let mut entry = [0; REF_BYTES];
            location.encode(&mut entry);
            bytes.extend_from_slice(&entry);
        }
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_be_bytes());
        bytes
    }

    fn decode(bytes: &[u8], size: usize, base: [u8; 32]) -> Result<Self> {
        let count = Self::page_count(size);
        let magic = if size > MAX_VOLUME {
            RADIX_MAGIC
        } else {
            FLAT_MAGIC
        };
        let end = ROOT_HEADER + count * REF_BYTES;
        if bytes.len() != end + 4
            || &bytes[..4] != magic
            || u64::from_be_bytes(bytes[4..12].try_into().unwrap()) != size as u64
            || bytes[20..ROOT_HEADER] != base
            || bytes[end..] != crc32fast::hash(&bytes[..end]).to_be_bytes()
        {
            return Err(invalid("invalid block map root or base identity"));
        }
        let generation = u64::from_be_bytes(bytes[12..20].try_into().unwrap());
        let pages = bytes[ROOT_HEADER..end]
            .chunks_exact(REF_BYTES)
            .map(|entry| Location::decode(entry, generation, false))
            .collect::<Result<_>>()?;
        Ok(Self {
            size,
            generation,
            base,
            pages,
        })
    }
}

pub(super) struct MappedVolume {
    fs: Arc<dyn FsDriver>,
    root: MapRoot,
    pages: BTreeMap<(Location, bool), Arc<MapPage>>,
    page_order: VecDeque<(Location, bool)>,
    empty_page: Arc<MapPage>,
    base_cache: VecDeque<(usize, Vec<u8>)>,
    dirty: BTreeMap<usize, Box<Sector>>,
    recent: BTreeMap<usize, Box<Sector>>,
}

fn segment_name(segment: u64) -> String {
    format!("{segment:020}.map")
}

fn segment_path(segment: u64) -> String {
    format!("{JOURNAL}/{}", segment_name(segment))
}

fn parse_segment(name: &str) -> Option<u64> {
    let segment = name.strip_suffix(".map")?.parse().ok()?;
    (segment != 0 && segment_name(segment) == name).then_some(segment)
}

async fn reader_range(
    fs: &dyn FsDriver,
    path: &str,
    mut offset: usize,
    mut out: &mut [u8],
) -> Result<()> {
    let handle = fs.open(path, "r", 0).await?;
    let result = async {
        while !out.is_empty() {
            let count = handle.read(out, Some(offset as u64)).await?;
            if count == 0 || count > out.len() {
                return Err(invalid("short block map read"));
            }
            offset += count;
            out = &mut out[count..];
        }
        Ok(())
    }
    .await;
    let closed = handle.close().await;
    result.and(closed)
}

async fn writer(fs: &dyn FsDriver, path: &str) -> Result<Box<dyn StreamedFileWrite>> {
    // This private workspace owns the writer lease. In particular, do not
    // follow a malformed staged segment symlink into the base or root.
    match fs.lstat(path).await {
        Ok(stat) if stat.is_file() => {}
        Ok(_) => return Err(invalid("block map output must be a regular file")),
        Err(error) if error.code == ErrorCode::Enoent => {}
        Err(error) => return Err(error),
    }
    fs.begin_file_write(path)
        .await?
        .ok_or_else(|| FsError::enotsup("atomic block map write"))
}

async fn put_root(fs: &dyn FsDriver, root: &MapRoot) -> Result<()> {
    let mut output = writer(fs, ROOT).await?;
    output.write(&root.encode()).await?;
    output.commit().await?;
    fs.syncfs().await
}

impl MappedVolume {
    pub(super) async fn open(fs: Arc<dyn FsDriver>, create: bool) -> Result<Option<Self>> {
        let exists = match fs.lstat(ROOT).await {
            Ok(stat) if stat.is_file() => true,
            Ok(_) => return Err(invalid("block map root must be a regular file")),
            Err(error) if error.code == ErrorCode::Enoent => false,
            Err(error) => return Err(error),
        };
        if !exists {
            if !create {
                // The legacy reader rejects any unexpected journal entries,
                // including segments whose root has been removed.
                return Ok(None);
            }
            if !fs.readdir(JOURNAL).await?.is_empty() {
                return Err(invalid("a new block map requires an empty volume journal"));
            }
        }
        let stat = fs.lstat(BASE).await?;
        let size = usize::try_from(stat.size)
            .ok()
            .filter(|size| {
                *size != 0 && (*size as u64) <= MAX_MAPPED_VOLUME && size.is_multiple_of(SECTOR)
            })
            .filter(|_| stat.is_file())
            .ok_or_else(|| {
                invalid("block map base must be a nonempty 4 KiB-aligned file of at most 10 TiB")
            })?;
        // The immutable extent layout tag binds the base without reading it.
        let tag = fs
            .content_tag(BASE)
            .await?
            .ok_or_else(|| invalid("block map base has no immutable layout identity"))?;
        let base = digest(&SHA256, tag.as_bytes()).as_ref().try_into().unwrap();
        let root = if exists {
            MapRoot::decode(&read_file(fs.as_ref(), ROOT, MAX_ROOT).await?, size, base)?
        } else {
            let root = MapRoot {
                size,
                generation: 0,
                base,
                pages: vec![Location::BASE; MapRoot::page_count(size)],
            };
            // Persist even the empty root before staging any data. A missing
            // root amongst segment files is corruption, not a fresh volume.
            put_root(fs.as_ref(), &root).await?;
            root
        };
        Ok(Some(Self {
            fs,
            root,
            pages: BTreeMap::new(),
            page_order: VecDeque::new(),
            empty_page: Arc::new([Location::BASE; PAGE_ENTRIES]),
            base_cache: VecDeque::new(),
            dirty: BTreeMap::new(),
            recent: BTreeMap::new(),
        }))
    }

    pub(super) fn len(&self) -> usize {
        self.root.size
    }

    fn cache_page(&mut self, location: Location, leaf: bool, page: Arc<MapPage>) {
        let key = (location, leaf);
        if self.pages.len() == PAGE_CACHE_ENTRIES
            && let Some(oldest) = self.page_order.pop_front()
        {
            self.pages.remove(&oldest);
        }
        self.page_order.push_back(key);
        self.pages.insert(key, page);
    }

    async fn load_page(&mut self, location: Location, leaf: bool) -> Result<Arc<MapPage>> {
        if location == Location::BASE {
            return Ok(self.empty_page.clone());
        }
        if let Some(page) = self.pages.get(&(location, leaf)) {
            return Ok(page.clone());
        }
        let mut bytes = [0; SECTOR];
        reader_range(
            self.fs.as_ref(),
            &segment_path(location.segment),
            location.offset as usize,
            &mut bytes,
        )
        .await?;
        location.check(&bytes)?;
        let mut page = Arc::new([Location::BASE; PAGE_ENTRIES]);
        for (slot, encoded) in Arc::get_mut(&mut page)
            .unwrap()
            .iter_mut()
            .zip(bytes.chunks_exact(REF_BYTES))
        {
            *slot = Location::decode(encoded, location.segment, leaf)?;
        }
        self.cache_page(location, leaf, page.clone());
        Ok(page)
    }

    // Index is the ordinal at the requested level, counting leaves as level 0.
    async fn page(&mut self, level: usize, index: usize) -> Result<Arc<MapPage>> {
        let location = if self.root.is_radix() {
            let leaf_index = index << (level * PAGE_BITS);
            let mut location = self.root.pages[leaf_index >> ((RADIX_LEVELS - 1) * PAGE_BITS)];
            for depth in (level + 1..RADIX_LEVELS).rev() {
                if location == Location::BASE {
                    break;
                }
                let slot = (leaf_index >> ((depth - 1) * PAGE_BITS)) & (PAGE_ENTRIES - 1);
                location = self.load_page(location, false).await?[slot];
            }
            location
        } else {
            self.root.pages[index]
        };
        if location == Location::BASE {
            return Ok(self.empty_page.clone());
        }
        let page = self.load_page(location, level == 0).await?;
        if level == 0 {
            let usable = (self.root.size / SECTOR - index * PAGE_ENTRIES).min(PAGE_ENTRIES);
            if page[usable..].iter().any(|entry| *entry != Location::BASE) {
                return Err(invalid("block map page extends past the volume"));
            }
        }
        Ok(page)
    }

    async fn read_base(&mut self, offset: usize, out: &mut [u8]) -> Result<()> {
        let start = offset / BASE_READ * BASE_READ;
        let window = match self.base_cache.iter().position(|(key, _)| *key == start) {
            Some(index) => &self.base_cache[index].1,
            None => {
                let mut bytes = vec![0; BASE_READ.min(self.root.size - start)];
                reader_range(self.fs.as_ref(), BASE, start, &mut bytes).await?;
                if self.base_cache.len() == BASE_CACHE_ENTRIES {
                    self.base_cache.pop_front();
                }
                self.base_cache.push_back((start, bytes));
                &self.base_cache.back().unwrap().1
            }
        };
        out.copy_from_slice(&window[offset - start..offset - start + out.len()]);
        Ok(())
    }

    pub(super) async fn read(&mut self, offset: usize, out: &mut [u8]) -> Result<()> {
        let first = offset / SECTOR;
        let count = out.len() / SECTOR;
        let mut locations = Vec::with_capacity(count);
        let mut page_index = usize::MAX;
        let mut page = self.empty_page.clone();
        for sector in first..first + count {
            if let Some(bytes) = self.dirty.get(&sector).or_else(|| self.recent.get(&sector)) {
                let index = (sector - first) * SECTOR;
                out[index..index + SECTOR].copy_from_slice(bytes.as_ref());
                locations.push(None);
            } else {
                let index = sector / PAGE_ENTRIES;
                if index != page_index {
                    page = self.page(0, index).await?;
                    page_index = index;
                }
                locations.push(Some(page[sector % PAGE_ENTRIES]));
            }
        }
        let mut index = 0;
        let mut compressed = Vec::new();
        let mut decoder = None;
        while index < count {
            let start = index * SECTOR;
            match locations[index] {
                None => index += 1,
                Some(Location::BASE) => {
                    let end_in_window = (BASE_READ - (offset + start) % BASE_READ) / SECTOR;
                    let mut end = index + 1;
                    while end < count.min(index + end_in_window)
                        && locations[end] == Some(Location::BASE)
                    {
                        end += 1;
                    }
                    self.read_base(offset + start, &mut out[start..end * SECTOR])
                        .await?;
                    index = end;
                }
                Some(Location::ZERO) => {
                    out[start..start + SECTOR].fill(0);
                    index += 1;
                }
                Some(location) => {
                    let mut end = index + 1;
                    let mut stored = location.stored as usize;
                    while end < count {
                        let Some(next) = locations[end] else { break };
                        if next.segment != location.segment
                            || next.offset as usize != location.offset as usize + stored
                            || stored + next.stored as usize > TRANSFER
                        {
                            break;
                        }
                        stored += next.stored as usize;
                        end += 1;
                    }
                    let path = segment_path(location.segment);
                    let buffer = &mut out[start..end * SECTOR];
                    if stored == buffer.len() {
                        reader_range(self.fs.as_ref(), &path, location.offset as usize, buffer)
                            .await?;
                        for (reference, bytes) in locations[index..end]
                            .iter()
                            .zip(buffer.chunks_exact(SECTOR))
                        {
                            reference.unwrap().check(bytes)?;
                        }
                    } else {
                        compressed.resize(stored, 0);
                        reader_range(
                            self.fs.as_ref(),
                            &path,
                            location.offset as usize,
                            &mut compressed,
                        )
                        .await?;
                        let decoder = decoder.get_or_insert_with(|| Decompress::new(false));
                        let mut position = 0;
                        for (reference, sector) in locations[index..end]
                            .iter()
                            .zip(buffer.chunks_exact_mut(SECTOR))
                        {
                            let reference = reference.unwrap();
                            let end = position + reference.stored as usize;
                            decode_sector(decoder, &compressed[position..end], sector)?;
                            reference.check(sector)?;
                            position = end;
                        }
                    }
                    index = end;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn write(&mut self, offset: usize, bytes: &[u8]) -> Result<()> {
        if self.root.is_radix() && self.dirty.len() + bytes.len() / SECTOR > MAX_DIRTY_SECTORS {
            self.flush().await?;
        }
        self.stage_write(offset, bytes);
        Ok(())
    }

    fn stage_write(&mut self, offset: usize, bytes: &[u8]) {
        for (index, sector) in bytes.chunks_exact(SECTOR).enumerate() {
            let index = offset / SECTOR + index;
            if self
                .recent
                .get(&index)
                .is_some_and(|committed| committed.as_ref() == sector)
            {
                self.dirty.remove(&index);
                continue;
            }
            self.dirty
                .entry(index)
                .or_insert_with(|| Box::new([0; SECTOR]))
                .copy_from_slice(sector);
        }
    }

    pub(super) fn is_dirty(&self) -> bool {
        !self.dirty.is_empty()
    }

    async fn sweep(&mut self) -> Result<()> {
        let mut live = BTreeSet::new();
        for index in 0..self.root.pages.len() {
            let location = self.root.pages[index];
            if location == Location::BASE {
                continue;
            }
            live.insert(location.segment);
            live.extend(self.page(0, index).await?.iter().map(|entry| entry.segment));
        }
        for entry in self.fs.readdir(JOURNAL).await? {
            if let Some(segment) = parse_segment(&entry.name)
                && segment <= self.root.generation
                && !live.contains(&segment)
            {
                // Other revisions retain their own immutable namespace.
                self.fs.unlink(&segment_path(segment)).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        if !self.is_dirty() {
            return Ok(());
        }
        if !self.root.is_radix()
            && self.root.generation != 0
            && self.root.generation.is_multiple_of(SWEEP_INTERVAL)
        {
            self.sweep().await?;
        }
        let generation = self
            .root
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("block map generation exhausted"))?;
        let updated: BTreeSet<_> = self.dirty.keys().map(|n| n / PAGE_ENTRIES).collect();
        let mut pages = BTreeMap::new();
        for index in updated {
            pages.insert(index, Box::new(*self.page(0, index).await?));
        }

        let mut output = writer(self.fs.as_ref(), &segment_path(generation)).await?;
        let mut buffer = Vec::with_capacity(TRANSFER);
        let mut offset = 0;
        let mut encoder = Compress::new(Compression::fast(), false);
        let mut compressed = [0; SECTOR];
        for (sector, bytes) in &self.dirty {
            let entry =
                &mut pages.get_mut(&(sector / PAGE_ENTRIES)).unwrap()[sector % PAGE_ENTRIES];
            if bytes.iter().all(|byte| *byte == 0) {
                *entry = Location::ZERO;
            } else {
                let encoded = encode_sector(&mut encoder, bytes, &mut compressed)?;
                *entry = Location::new(generation, offset, bytes.as_ref(), encoded.len());
                append(output.as_mut(), &mut buffer, encoded).await?;
                offset += encoded.len();
            }
        }
        let mut root = MapRoot {
            size: self.root.size,
            generation,
            base: self.root.base,
            pages: self.root.pages.clone(),
        };
        let levels = if root.is_radix() { RADIX_LEVELS } else { 1 };
        let mut written_pages = VecDeque::new();
        for level in 0..levels {
            let mut parents = BTreeMap::new();
            for (index, page) in pages {
                let mut bytes = [0; SECTOR];
                for (location, entry) in page.iter().zip(bytes.chunks_exact_mut(REF_BYTES)) {
                    location.encode(entry);
                }
                let location = Location::new(generation, offset, &bytes, SECTOR);
                append(output.as_mut(), &mut buffer, &bytes).await?;
                offset += SECTOR;
                if written_pages.len() == PAGE_CACHE_ENTRIES {
                    written_pages.pop_front();
                }
                written_pages.push_back((location, level == 0, Arc::from(page)));
                if level + 1 == levels {
                    root.pages[index] = location;
                } else {
                    use std::collections::btree_map::Entry;
                    let parent_index = index / PAGE_ENTRIES;
                    let parent = match parents.entry(parent_index) {
                        Entry::Occupied(entry) => entry.into_mut(),
                        Entry::Vacant(entry) => {
                            entry.insert(Box::new(*self.page(level + 1, parent_index).await?))
                        }
                    };
                    parent[index % PAGE_ENTRIES] = location;
                }
            }
            pages = parents;
        }
        if !buffer.is_empty() {
            output.write(&buffer).await?;
        }
        output.commit().await?;
        // A crash before publication can leave this generation's segment
        // staged. Retrying from the previous root may safely replace it.
        put_root(self.fs.as_ref(), &root).await?;
        self.root = root;
        for (location, leaf, page) in written_pages {
            self.cache_page(location, leaf, page);
        }
        // Keep small commits hot without keeping a large flush in memory.
        if self.dirty.len() <= RECENT_SECTORS {
            self.recent = std::mem::take(&mut self.dirty);
        } else {
            self.dirty.clear();
            self.recent.clear();
        }
        Ok(())
    }
}

// Use raw DEFLATE only when a sector actually gets smaller. Each sector
// remains independently readable, including within a compressed segment.
fn encode_sector<'a>(
    encoder: &mut Compress,
    input: &'a Sector,
    scratch: &'a mut Sector,
) -> Result<&'a [u8]> {
    encoder.reset();
    let status = encoder
        .compress(input, scratch, FlushCompress::Finish)
        .map_err(|_| invalid("cannot compress block map sector"))?;
    let stored = encoder.total_out() as usize;
    if status == Status::StreamEnd && stored < SECTOR {
        Ok(&scratch[..stored])
    } else {
        Ok(input)
    }
}

fn decode_sector(decoder: &mut Decompress, input: &[u8], sector: &mut [u8]) -> Result<()> {
    if input.len() == SECTOR {
        sector.copy_from_slice(input);
        return Ok(());
    }
    decoder.reset(false);
    let status = decoder
        .decompress(input, sector, FlushDecompress::Finish)
        .map_err(|_| invalid("invalid compressed block map sector"))?;
    if status != Status::StreamEnd
        || decoder.total_in() != input.len() as u64
        || decoder.total_out() != SECTOR as u64
    {
        return Err(invalid("invalid compressed block map sector length"));
    }
    Ok(())
}

async fn append(
    output: &mut dyn StreamedFileWrite,
    buffer: &mut Vec<u8>,
    bytes: &[u8],
) -> Result<()> {
    if buffer.len() + bytes.len() > TRANSFER {
        output.write(buffer).await?;
        buffer.clear();
    }
    buffer.extend_from_slice(bytes);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_round_trips_and_checks_identity_and_corruption() {
        let root = MapRoot {
            size: 3 * SECTOR,
            generation: 2,
            base: [5; 32],
            pages: vec![Location::new(2, SECTOR, &[2; SECTOR], SECTOR)],
        };
        let mut bytes = root.encode();
        let restored = MapRoot::decode(&bytes, root.size, root.base).unwrap();
        assert_eq!(restored.generation, 2);
        assert_eq!(restored.pages, root.pages);
        assert!(MapRoot::decode(&bytes, root.size + SECTOR, root.base).is_err());
        assert!(MapRoot::decode(&bytes, root.size, [2; 32]).is_err());
        bytes[ROOT_HEADER] ^= 1;
        assert!(MapRoot::decode(&bytes, root.size, root.base).is_err());
    }

    #[test]
    fn writing_the_committed_sector_can_cancel_a_pending_overwrite() {
        let mut volume = MappedVolume {
            fs: Arc::new(mount_rs_memfs::MemoryFs::empty()),
            root: MapRoot {
                size: SECTOR,
                generation: 1,
                base: [0; 32],
                pages: vec![Location::BASE],
            },
            pages: BTreeMap::new(),
            page_order: VecDeque::new(),
            empty_page: Arc::new([Location::BASE; PAGE_ENTRIES]),
            base_cache: VecDeque::new(),
            dirty: BTreeMap::new(),
            recent: BTreeMap::from([(0, Box::new([7; SECTOR]))]),
        };
        volume.stage_write(0, &[3; SECTOR]);
        assert!(volume.is_dirty());
        volume.stage_write(0, &[7; SECTOR]);
        assert!(!volume.is_dirty());
    }

    #[test]
    fn sectors_are_independently_decompressed() {
        let mut encoder = Compress::new(Compression::fast(), false);
        let mut decoder = Decompress::new(false);
        let input = [17; SECTOR];
        let mut encoded = [0; SECTOR];
        let compressed = encode_sector(&mut encoder, &input, &mut encoded).unwrap();
        assert!(compressed.len() < SECTOR);
        let mut sector = [0; SECTOR];
        decode_sector(&mut decoder, compressed, &mut sector).unwrap();
        assert_eq!(input, sector);
        assert!(
            decode_sector(
                &mut decoder,
                &compressed[..compressed.len() - 1],
                &mut sector
            )
            .is_err()
        );
    }

    #[test]
    fn map_references_validate_generation_length_and_zero_encoding() {
        let mut bytes = [0; REF_BYTES];
        Location::ZERO.encode(&mut bytes);
        assert_eq!(Location::decode(&bytes, 3, true).unwrap(), Location::ZERO);
        assert!(Location::decode(&bytes, 3, false).is_err());
        Location::new(3, SECTOR, &[4; SECTOR], SECTOR).encode(&mut bytes);
        assert!(Location::decode(&bytes, 2, true).is_err());
        let location = Location::decode(&bytes, 3, true).unwrap();
        assert!(location.check(&[4; SECTOR]).is_ok());
        assert!(location.check(&[8; SECTOR]).is_err());
        bytes[17] = 1;
        assert!(Location::decode(&bytes, 3, true).is_err());
    }
}
