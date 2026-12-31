//! Whole-volume journal stored within one exclusively leased branch.
use aws_lc_rs::digest::{SHA256, digest};
use flate2::{Compression, bufread::ZlibDecoder, write::ZlibEncoder};
use mount_rs_core::{ErrorCode, FsDriver, FsError, Result, backend_error};
use std::io::{Read, Write};
use std::sync::Arc;

pub(super) const SECTOR: usize = 4096;
const MAX_VOLUME: usize = 256 * 1024 * 1024;
const BASE: &str = "/.mount-rs-volume-base";
const JOURNAL: &str = "/.mount-rs-volume-log";
const HEADER: usize = 52;
type JournalId = [u8; 32];

fn journal_id(bytes: &[u8]) -> JournalId {
    digest(&SHA256, bytes)
        .as_ref()
        .try_into()
        .expect("SHA-256 produces a 32-byte digest")
}

fn invalid(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Einval).with_message(message)
}

async fn read_file(fs: &dyn FsDriver, path: &str, limit: usize) -> Result<Vec<u8>> {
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

pub(super) struct Volume {
    fs: Arc<dyn FsDriver>,
    data: Vec<u8>,
    dirty: Vec<bool>,
    sequence: u64,
    previous: JournalId,
}

impl Volume {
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
        for entry in entries {
            sequence += 1;
            if entry.name != record_name(sequence) {
                return Err(invalid("unexpected block journal entry"));
            }
            let bytes = read_file(fs.as_ref(), &record_path(sequence), limit).await?;
            replay(&mut data, sequence, previous, &bytes)?;
            previous = journal_id(&bytes);
        }
        Ok(Self {
            dirty: vec![false; data.len() / SECTOR],
            fs,
            data,
            sequence,
            previous,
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
        let mut writer = self
            .fs
            .begin_file_write(&record_path(sequence))
            .await?
            .ok_or_else(|| FsError::enotsup("atomic block journal writes"))?;
        writer.write(&record).await?;
        writer.commit().await?;
        self.fs.syncfs().await?;
        self.sequence = sequence;
        self.previous = journal_id(&record);
        self.dirty.fill(false);
        Ok(())
    }
}

fn record_name(sequence: u64) -> String {
    format!("{sequence:020}.extent")
}

fn record_path(sequence: u64) -> String {
    format!("{JOURNAL}/{}", record_name(sequence))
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
    fn unchanged_sector_writes_preserve_the_pending_dirty_set() {
        let mut volume = Volume {
            fs: Arc::new(mount_rs_memfs::MemoryFs::empty()),
            data: vec![0; 3 * SECTOR],
            dirty: vec![false; 3],
            sequence: 0,
            previous: [0; 32],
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
