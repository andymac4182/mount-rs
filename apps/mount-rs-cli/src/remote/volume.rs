//! Whole-volume journal stored within one exclusively leased branch.
use aws_lc_rs::digest::{SHA256, digest};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, bufread::ZlibDecoder, write::ZlibEncoder};
use mount_rs_core::{ErrorCode, FsDriver, FsError, Result, backend_error};
use std::io::{Read, Write};
use std::sync::Arc;

pub(super) const SECTOR: usize = 4096;
pub(super) const MAX_VOLUME: usize = 256 * 1024 * 1024;
pub(super) const BASE: &str = "/.mount-rs-volume-base";
pub(super) const JOURNAL: &str = "/.mount-rs-volume-log";
const HEADER: usize = 52;
const MAX_INLINE_RECORD: usize = 96 * 1024;
// Bound the additional namespace cost on long-lived writable branches.
const MAX_INLINE_JOURNAL: usize = 4 * 1024 * 1024;
const INLINE_PREFIX: &str = "mount-rs-journal-v1:";
type JournalId = [u8; 32];

fn journal_id(bytes: &[u8]) -> JournalId {
    digest(&SHA256, bytes)
        .as_ref()
        .try_into()
        .expect("SHA-256 produces a 32-byte digest")
}

pub(super) fn invalid(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Einval).with_message(message)
}

pub(super) async fn read_file(fs: &dyn FsDriver, path: &str, limit: usize) -> Result<Vec<u8>> {
    let handle = fs.open(path, "r", 0).await?;
    let result = async {
        let size = usize::try_from(handle.stat().await?.size)
            .ok()
            .filter(|n| *n <= limit)
            .ok_or_else(|| invalid("block workspace file exceeds its size limit"))?;
        let mut data = vec![0; size];
        let mut offset = 0;
        while offset < data.len() {
            let end = (offset + 256 * 1024).min(data.len());
            let n = handle
                .read(&mut data[offset..end], Some(offset as u64))
                .await?;
            if n == 0 || n > end - offset {
                return Err(invalid("short block workspace file"));
            }
            offset += n;
        }
        Ok(data)
    }
    .await;
    let closed = handle.close().await;
    let data = result?;
    closed?;
    Ok(data)
}

pub(super) enum Volume {
    Journal(JournalVolume),
    Map(Box<super::volume_map::MappedVolume>),
}

impl Volume {
    pub(super) async fn open(fs: Arc<dyn FsDriver>, create_map: bool) -> Result<Self> {
        if let Some(map) = super::volume_map::MappedVolume::open(fs.clone(), create_map).await? {
            return Ok(Self::Map(Box::new(map)));
        }
        Ok(Self::Journal(JournalVolume::open(fs).await?))
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Journal(volume) => volume.len(),
            Self::Map(volume) => volume.len(),
        }
    }

    pub(super) fn image(&self) -> Option<&[u8]> {
        match self {
            Self::Journal(volume) => Some(&volume.data),
            Self::Map(_) => None,
        }
    }

    pub(super) async fn read<'a>(
        &'a mut self,
        offset: usize,
        count: usize,
        buffer: &'a mut Vec<u8>,
    ) -> Result<&'a [u8]> {
        match self {
            Self::Journal(volume) => Ok(volume.read(offset, count)),
            Self::Map(volume) => {
                buffer.resize(count, 0);
                volume.read(offset, buffer).await?;
                Ok(buffer)
            }
        }
    }

    pub(super) async fn write(&mut self, offset: usize, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Journal(volume) => {
                volume.write(offset, bytes);
                Ok(())
            }
            Self::Map(volume) => volume.write(offset, bytes).await,
        }
    }

    pub(super) fn is_dirty(&self) -> bool {
        match self {
            Self::Journal(volume) => volume.is_dirty(),
            Self::Map(volume) => volume.is_dirty(),
        }
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        match self {
            Self::Journal(volume) => volume.flush().await,
            Self::Map(volume) => volume.flush().await,
        }
    }
}

pub(super) struct JournalVolume {
    fs: Arc<dyn FsDriver>,
    data: Vec<u8>,
    dirty: Vec<bool>,
    sequence: u64,
    previous: JournalId,
    inline_bytes: usize,
    inline_writes: bool,
}

impl JournalVolume {
    pub(super) async fn open(fs: Arc<dyn FsDriver>) -> Result<Self> {
        let mut data = read_file(fs.as_ref(), BASE, MAX_VOLUME).await?;
        if data.is_empty() || !data.len().is_multiple_of(SECTOR) {
            return Err(invalid(
                "block workspace base must be a nonempty aligned image",
            ));
        }
        let mut entries = fs.readdir(JOURNAL).await?;
        entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let mut sequence = 0;
        let mut previous = journal_id(&data);
        let limit = record_limit(data.len()) + 128 * 1024;
        let mut inline_bytes = 0;
        for entry in entries {
            sequence += 1;
            let bytes = if entry.name == record_name(sequence) {
                read_file(fs.as_ref(), &record_path(sequence), limit).await?
            } else if entry.name == inline_name(sequence) {
                let value = fs.readlink(&inline_path(sequence)).await?;
                let record = decode_inline_record(&value, inline_bytes, limit)?;
                inline_bytes += record.len();
                record
            } else {
                return Err(invalid("unexpected block journal entry"));
            };
            replay(&mut data, sequence, previous, &bytes)?;
            previous = journal_id(&bytes);
        }
        Ok(Self {
            dirty: vec![false; data.len() / SECTOR],
            fs,
            data,
            sequence,
            previous,
            inline_bytes,
            inline_writes: use_inline_journal(
                std::env::var_os("MOUNT_RS_EXPERIMENT_INLINE_JOURNAL").as_deref(),
                sequence,
                inline_bytes,
            ),
        })
    }

    pub(super) fn len(&self) -> usize {
        self.data.len()
    }

    pub(super) fn read(&self, offset: usize, count: usize) -> &[u8] {
        &self.data[offset..offset + count]
    }

    pub(super) fn write(&mut self, offset: usize, bytes: &[u8]) {
        let end = offset + bytes.len();
        let dirty = &mut self.dirty[offset / SECTOR..end / SECTOR];
        for ((sector, input), changed) in self.data[offset..end]
            .chunks_exact_mut(SECTOR)
            .zip(bytes.chunks_exact(SECTOR))
            .zip(dirty)
        {
            // Preserve earlier pending writes even when ext4 repeats them.
            if sector != input {
                sector.copy_from_slice(input);
                *changed = true;
            }
        }
    }

    pub(super) fn is_dirty(&self) -> bool {
        self.dirty.contains(&true)
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        if !self.is_dirty() {
            return Ok(());
        }
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| invalid("block journal sequence exhausted"))?;
        let record = encode(&self.data, &self.dirty, sequence, self.previous)?;
        let inline = self.inline_writes
            && record.len() <= MAX_INLINE_RECORD
            && record.len() <= MAX_INLINE_JOURNAL - self.inline_bytes;
        if inline {
            // Publish the compressed extent in the private namespace log, so
            // the record and its sequence entry share one durable transaction.
            let value = format!("{INLINE_PREFIX}{}", STANDARD.encode(&record));
            self.fs.symlink(&value, &inline_path(sequence)).await?;
        } else {
            let mut writer = self
                .fs
                .begin_file_write(&record_path(sequence))
                .await?
                .ok_or_else(|| FsError::enotsup("atomic block journal writes"))?;
            writer.write(&record).await?;
            writer.commit().await?;
        }
        self.fs.syncfs().await?;
        if inline {
            self.inline_bytes += record.len();
        }
        self.sequence = sequence;
        self.previous = journal_id(&record);
        self.dirty.fill(false);
        Ok(())
    }
}

fn use_inline_journal(
    override_value: Option<&std::ffi::OsStr>,
    sequence: u64,
    inline_bytes: usize,
) -> bool {
    // Keep an existing extent-only journal readable by its current workers.
    override_value.map_or(sequence == 0 || inline_bytes != 0, |value| value == "1")
}

fn record_name(sequence: u64) -> String {
    format!("{sequence:020}.extent")
}

fn record_path(sequence: u64) -> String {
    format!("{JOURNAL}/{}", record_name(sequence))
}

fn inline_name(sequence: u64) -> String {
    // A legacy reader rejects the new suffix before it can mount a partial
    // image. Both formats still hash the same record bytes for the chain.
    format!("{sequence:020}.inline")
}

fn inline_path(sequence: u64) -> String {
    format!("{JOURNAL}/{}", inline_name(sequence))
}

fn decode_inline_record(value: &str, used: usize, record_limit: usize) -> Result<Vec<u8>> {
    let encoded = value
        .strip_prefix(INLINE_PREFIX)
        .ok_or_else(|| invalid("invalid inline journal marker"))?;
    let allowed = MAX_INLINE_RECORD
        .min(record_limit)
        .min(MAX_INLINE_JOURNAL.saturating_sub(used));
    if encoded.len() > allowed.div_ceil(3) * 4 {
        return Err(invalid("inline journal exceeds its size limit"));
    }
    let record = STANDARD
        .decode(encoded)
        .map_err(|_| invalid("invalid inline journal encoding"))?;
    if record.len() > allowed {
        return Err(invalid("inline journal exceeds its size limit"));
    }
    Ok(record)
}

fn record_limit(volume_bytes: usize) -> usize {
    volume_bytes + 4 * (volume_bytes / SECTOR)
}

fn encode(data: &[u8], dirty: &[bool], sequence: u64, previous: JournalId) -> Result<Vec<u8>> {
    let sequence_bytes = sequence.to_be_bytes();
    let mut encoded = b"MBV1".to_vec();
    encoded.extend(sequence_bytes);
    encoded.extend(previous);
    encoded.extend([0; 8]);
    let mut compressor = ZlibEncoder::new(encoded, Compression::fast());
    let mut checksum = crc32fast::Hasher::new();
    checksum.update(&sequence_bytes);
    for (index, sector) in data.chunks_exact(SECTOR).enumerate() {
        if dirty[index] {
            let index = (index as u32).to_be_bytes();
            checksum.update(&index);
            checksum.update(sector);
            compressor.write_all(&index).map_err(backend_error)?;
            compressor.write_all(sector).map_err(backend_error)?;
        }
    }
    let mut record = compressor.finish().map_err(backend_error)?;
    let length = (record.len() - HEADER) as u32;
    record[44..48].copy_from_slice(&length.to_be_bytes());
    record[48..52].copy_from_slice(&checksum.finalize().to_be_bytes());
    Ok(record)
}

fn replay(data: &mut [u8], sequence: u64, previous: JournalId, record: &[u8]) -> Result<()> {
    let sequence = sequence.to_be_bytes();
    if record.len() < HEADER
        || &record[..4] != b"MBV1"
        || record[4..12] != sequence
        || record[12..44] != previous
        || u32::from_be_bytes(record[44..48].try_into().unwrap()) as usize != record.len() - HEADER
    {
        return Err(invalid("invalid block journal header"));
    }
    let mut decoder = ZlibDecoder::new(&record[HEADER..]);
    let mut body = Vec::new();
    let limit = record_limit(data.len());
    (&mut decoder)
        .take(limit as u64 + 1)
        .read_to_end(&mut body)
        .map_err(backend_error)?;
    let mut checksum = crc32fast::Hasher::new();
    checksum.update(&sequence);
    checksum.update(&body);
    if body.is_empty()
        || body.len() > limit
        || !body.len().is_multiple_of(SECTOR + 4)
        || decoder.total_in() != (record.len() - HEADER) as u64
        || record[48..52] != checksum.finalize().to_be_bytes()
    {
        return Err(invalid("invalid block journal body"));
    }
    let mut previous = None;
    let mut sectors = data.chunks_exact_mut(SECTOR);
    for entry in body.chunks_exact(SECTOR + 4) {
        let index = u32::from_be_bytes(entry[..4].try_into().unwrap()) as usize;
        let skip = match previous {
            None => index,
            Some(last) if index > last => index - last - 1,
            Some(_) => return Err(invalid("block journal sectors are out of order")),
        };
        let sector = sectors
            .nth(skip)
            .ok_or_else(|| invalid("block journal sector outside image"))?;
        sector.copy_from_slice(&entry[4..]);
        previous = Some(index);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_journal_defaults_preserve_legacy_and_allow_an_override() {
        use std::ffi::OsStr;

        assert!(use_inline_journal(None, 0, 0));
        assert!(!use_inline_journal(None, 2, 0));
        assert!(use_inline_journal(None, 2, 4096));
        assert!(use_inline_journal(Some(OsStr::new("1")), 2, 0));
        assert!(!use_inline_journal(Some(OsStr::new("0")), 0, 0));
        assert!(!use_inline_journal(Some(OsStr::new("0")), 2, 4096));
    }

    #[test]
    fn unchanged_sector_writes_preserve_the_pending_dirty_set() {
        let mut volume = JournalVolume {
            fs: Arc::new(mount_rs_memfs::MemoryFs::empty()),
            data: vec![0; 3 * SECTOR],
            dirty: vec![false; 3],
            sequence: 0,
            previous: [0; 32],
            inline_bytes: 0,
            inline_writes: false,
        };
        let mut request = vec![0; 3 * SECTOR];
        request[SECTOR..2 * SECTOR].fill(9);
        volume.write(0, &request);
        volume.write(0, &request);
        assert_eq!(volume.dirty, [false, true, false]);
        assert_eq!(volume.data, request);

        volume.dirty.fill(false);
        volume.write(0, &request);
        assert!(!volume.is_dirty());
        volume.write(SECTOR, &[0; SECTOR]);
        assert_eq!(volume.dirty, [false, true, false]);
        assert_eq!(volume.data, vec![0; 3 * SECTOR]);
    }

    #[test]
    fn journal_digest_is_compatible_with_existing_images() {
        let expected = [
            0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
            0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
            0xf2, 0x00, 0x15, 0xad,
        ];
        assert_eq!(journal_id(b"abc"), expected);
    }

    #[test]
    fn inline_records_keep_the_same_bytes_and_enforce_the_replay_budget() {
        let record = encode(&[9; SECTOR], &[true], 1, [0; 32]).unwrap();
        let value = format!("{INLINE_PREFIX}{}", STANDARD.encode(&record));
        assert_eq!(
            decode_inline_record(&value, MAX_INLINE_JOURNAL - record.len(), SECTOR).unwrap(),
            record
        );
        assert!(
            decode_inline_record(&value, MAX_INLINE_JOURNAL - record.len() + 1, SECTOR).is_err()
        );
        assert!(decode_inline_record("broken", 0, SECTOR).is_err());
        assert_ne!(inline_name(1), record_name(1));
    }

    #[test]
    fn replay_updates_only_recorded_sectors_and_rejects_wrong_sequence() {
        let mut source = vec![0; 3 * SECTOR];
        source[SECTOR..].fill(23);
        let preceding = [13; 32];
        let frame = encode(&source, &[false, true, false], 1, preceding).unwrap();
        let mut target = vec![0; source.len()];
        assert!(replay(&mut target, 2, preceding, &frame).is_err());
        assert!(replay(&mut target, 1, [14; 32], &frame).is_err());
        assert!(replay(&mut target, 1, preceding, &frame[..frame.len() - 1]).is_err());
        replay(&mut target, 1, preceding, &frame).unwrap();
        assert_eq!(&target[..2 * SECTOR], &source[..2 * SECTOR]);
        assert_eq!(&target[2 * SECTOR..], &[0; SECTOR]);
        let mut corrupted = frame;
        corrupted[48] ^= 1;
        assert!(replay(&mut target, 1, preceding, &corrupted).is_err());
    }
}
