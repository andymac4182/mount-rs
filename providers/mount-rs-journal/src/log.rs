//! Checkpoints and deltas. The first complete frame is a checkpoint.
//! Every later frame is either a lease transition or one publication.
//! A small volume can also alternate between two fixed checkpoints.
//! No commit overwrites a page required to load the current revision.
use crate::{
    PAGE, Volume,
    blocks::Pack,
    disk, invalid,
    metadata::{Authority, State},
    overflow,
};
use mount_rs_core::{
    ErrorCode, FsError, Result,
    chunking::ChunkerConfig,
    storage::{LoadedMetadata, Namespace, NodeMetadata, records::VolumeRecord},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs::File, io::Write, os::unix::fs::FileExt, sync::Arc};

const MAGIC: &[u8; 8] = b"MRMETA01";
const HEADER: usize = 40;
const HASH: usize = 32;
const MAX_FRAME: usize = 128 * 1024 * 1024;
// Reserve room for a subsequent lease with a longer, JSON-escaped
// owner name. A log must always be able to form the next checkpoint.
const MAX_LOG: u64 = MAX_FRAME as u64;
const MAX_PUBLISHED: u64 = MAX_LOG - 64 * 1024;
const MIN_CHECKPOINT: u64 = 1024 * 1024;

// Never append in place on top of a page needed for recovery. Each
// generation starts with a full checkpoint, followed by up to three
// single-page deltas. Two alternating regions keep the prior generation
// complete until the next checkpoint is durable.
const SLOT_MAGIC: &[u8; 8] = b"MRPAIR01";
const CHECKPOINT_BYTES: u64 = 4 * PAGE;
const REGION_RECORDS: u64 = 4;
const RECORDS: u64 = 2 * REGION_RECORDS;
const REGION_BYTES: u64 = CHECKPOINT_BYTES + (REGION_RECORDS - 1) * PAGE;
const PAIR_BYTES: u64 = 2 * REGION_BYTES;
// A tagged, checksummed empty record marks each slot that has never
// been used. Neither a zero-filled slot nor a short tail is an empty slot.
const UNUSED: u64 = 1 << 63;

#[derive(Clone, Copy)]
enum Location {
    Log(u64),
    Slot(u64),
}

impl Location {
    fn position(self) -> u64 {
        match self {
            Self::Log(offset) => offset,
            Self::Slot(sequence) => {
                let start = (sequence % RECORDS) / REGION_RECORDS * REGION_BYTES;
                match sequence % REGION_RECORDS {
                    0 => start,
                    i => start + CHECKPOINT_BYTES + (i - 1) * PAGE,
                }
            }
        }
    }

    fn signature(self) -> (&'static [u8; 8], u64, usize) {
        match self {
            Self::Log(offset) => (MAGIC, offset, MAX_FRAME),
            Self::Slot(sequence) => {
                let size = if sequence.is_multiple_of(REGION_RECORDS) {
                    CHECKPOINT_BYTES
                } else {
                    PAGE
                };
                (SLOT_MAGIC, sequence, size as usize)
            }
        }
    }
}

enum Destination {
    Append,
    Checkpoint,
    StartPair,
    Slot(u64),
}

#[derive(Serialize, Deserialize)]
enum Record<S, N, V = VolumeRecord> {
    Base(S),
    Lease,
    Publish(V, Vec<(u64, Option<N>)>),
}

type Update<'a> = Record<Option<&'a Namespace>, &'a NodeMetadata, VolumeRecord<&'a ChunkerConfig>>;
type Decoded = Record<Option<Namespace>, NodeMetadata>;

fn changes<'a>(prev: &State, next: &'a State) -> Result<Update<'a>> {
    if prev.auth.revision == next.auth.revision {
        return Ok(Record::Lease);
    }
    let ns = next.namespace.as_ref().ok_or_else(corrupt)?;
    let mut edits = Vec::with_capacity(4);
    if let Some(base) = &prev.namespace {
        base.nodes.differences(&ns.nodes, |key, _, _| {
            edits.push((key, ns.nodes.get(&key)));
            true
        });
    } else {
        for (&key, node) in &ns.nodes {
            edits.push((key, Some(node)));
        }
    }
    Ok(Record::Publish(VolumeRecord::borrowed(ns), edits))
}

fn corrupt() -> FsError {
    invalid("invalid local journal record")
}

// The on-disk length limit also applies to the in-memory encoding.
struct Frame {
    data: Vec<u8>,
    limit: usize,
}
impl Write for Frame {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit - HASH - self.data.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.data.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// Metadata jobs run synchronously on shared blocking workers. Reuse
// one small buffer per thread across drives. Never keep a large log
// checkpoint or a per-drive copy. No borrow survives an encode or fsync.
thread_local! {
    static ENCODING: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}

fn encode(
    volume: Volume,
    location: Location,
    auth: &Authority,
    record: Update<'_>,
) -> Result<Vec<u8>> {
    let (magic, offset, limit) = location.signature();
    let mut buf = ENCODING.try_with(std::cell::Cell::take).unwrap_or_default();
    buf.clear();
    buf.reserve_exact(PAGE as usize);
    buf.extend_from_slice(magic);
    buf.extend_from_slice(&volume);
    buf.extend_from_slice(&offset.to_le_bytes());
    buf.resize(HEADER, 0);
    let mut frame = Frame { data: buf, limit };
    serde_json::to_writer(&mut frame, &(auth, record)).map_err(|e| {
        if e.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) {
            metadata_full()
        } else {
            invalid("cannot encode journal record")
        }
    })?;
    let mut buf = frame.data;
    let size = (buf.len() - HEADER) as u32;
    buf[32..36].copy_from_slice(&size.to_le_bytes());
    buf[36..40].copy_from_slice(&(!size).to_le_bytes());
    let aligned = (buf.len() + HASH).next_multiple_of(PAGE as usize);
    buf.resize(aligned - HASH, 0);
    buf.extend_from_slice(&Sha256::digest(&buf));
    Ok(buf)
}

fn metadata_full() -> FsError {
    FsError::new(ErrorCode::Enospc).with_message("journal checkpoint exceeds the metadata limit")
}

/// Only a short final append after an intact checkpoint can be discarded.
/// A complete frame with an invalid checksum, volume, offset, length or
/// transition is an error, including at the end of the file.
fn read_frame(
    file: &File,
    volume: Volume,
    location: Location,
    available: u64,
    buf: &mut Vec<u8>,
) -> Result<Option<(Authority, Decoded)>> {
    let (magic, tag, limit) = location.signature();
    let offset = location.position();
    if available < HEADER as u64 {
        return Ok(None);
    }
    buf.resize(HEADER, 0);
    file.read_exact_at(buf, offset).map_err(disk::io)?;
    let size = u32::from_le_bytes(buf[32..36].try_into().unwrap());
    if !buf.starts_with(magic)
        || buf[8..24] != volume
        || buf[24..32] != tag.to_le_bytes()
        || buf[36..40] != (!size).to_le_bytes()
        || size == 0
        || size as usize > limit - HEADER - HASH
    {
        return Err(corrupt());
    }
    let len = (HEADER + size as usize + HASH).next_multiple_of(PAGE as usize);
    if available < len as u64 {
        return Ok(None);
    }
    buf.resize(len, 0);
    file.read_exact_at(&mut buf[HEADER..], offset + HEADER as u64)
        .map_err(disk::io)?;
    if Sha256::digest(&buf[..len - HASH])[..] != buf[len - HASH..] {
        return Err(corrupt());
    }
    let entry =
        serde_json::from_slice(&buf[HEADER..HEADER + size as usize]).map_err(|_| corrupt())?;
    Ok(Some(entry))
}

fn replay(state: &mut State, first: bool, auth: Authority, entry: Decoded) -> Result<()> {
    auth.validate()?;
    match entry {
        Record::Base(ns) if first => {
            if (auth.revision == 0) != ns.is_none() {
                return Err(corrupt());
            }
            state.namespace = ns;
        }
        Record::Lease if !first && state.auth.can_change_to(&auth) => {}
        Record::Publish(v, edits) if !first && state.auth.can_publish(&auth) => {
            let mut nodes = state
                .namespace
                .take()
                .map(|ns| ns.nodes)
                .unwrap_or_default();
            let mut last = 0;
            for (key, value) in edits {
                if key <= last {
                    return Err(corrupt());
                }
                last = key;
                if let Some(node) = value {
                    if node.stats.ino != key {
                        return Err(corrupt());
                    }
                    nodes.insert(key, node);
                } else if nodes.remove(&key).is_none() {
                    return Err(corrupt());
                }
            }
            state.namespace = Some(Namespace {
                format_version: v.format_version,
                root: v.root,
                next_inode: v.next_inode,
                default_uid: v.default_uid,
                default_gid: v.default_gid,
                umask: v.umask,
                default_chunker: v.default_chunker,
                nodes,
            });
        }
        _ => return Err(corrupt()),
    }
    state.auth = auth;
    Ok(())
}

/// Validate the whole pair. Never fall back to an older revision on
/// error. It may reference block pages which have since been reused.
fn read_pair(file: &File, volume: Volume, len: u64) -> Result<Option<(State, u64)>> {
    if len != PAIR_BYTES {
        return Ok(None);
    }
    let mut magic = [0; 8];
    file.read_exact_at(&mut magic, 0).map_err(disk::io)?;
    if &magic != SLOT_MAGIC {
        return Ok(None);
    }
    let mut buf = Vec::new();
    let mut frames = Vec::with_capacity(RECORDS as usize);
    for index in 0..RECORDS {
        let mut word = [0; 8];
        file.read_exact_at(&mut word, Location::Slot(index).position() + 24)
            .map_err(disk::io)?;
        let sequence = u64::from_le_bytes(word);
        if sequence % RECORDS != index {
            return Err(corrupt());
        }
        let slot = Location::Slot(sequence);
        let (auth, record) = read_frame(file, volume, slot, slot.signature().2 as u64, &mut buf)?
            .ok_or_else(corrupt)?;
        if sequence >= UNUSED {
            if sequence != UNUSED + index
                || !matches!(record, Record::Base(None))
                || auth != Authority::default()
            {
                return Err(corrupt());
            }
        } else {
            if sequence.is_multiple_of(REGION_RECORDS) != matches!(record, Record::Base(_)) {
                return Err(corrupt());
            }
            auth.validate()?;
            frames.push((sequence, auth, record));
        }
    }
    frames.sort_unstable_by_key(|(sequence, _, _)| *sequence);
    let last = frames.last().ok_or_else(corrupt)?.0;
    let expected = RECORDS.min(last + 1);
    if last == 0 || frames.len() as u64 != expected {
        return Err(corrupt());
    }
    let first = last + 1 - expected;
    let base = last - last % REGION_RECORDS;
    let mut state = State::default();
    let mut previous: Option<Authority> = None;
    for (index, (seq, auth, record)) in frames.into_iter().enumerate() {
        if seq != first + index as u64 {
            return Err(corrupt());
        }
        if let Some(old) = previous.as_ref() {
            let valid = match &record {
                Record::Base(_) => old.can_publish(&auth) || old.can_change_to(&auth),
                Record::Lease => old.can_change_to(&auth),
                Record::Publish(..) => old.can_publish(&auth),
            };
            if !valid {
                return Err(corrupt());
            }
        }
        if seq >= base {
            replay(&mut state, seq == base, auth.clone(), record)?;
        }
        previous = Some(auth);
    }
    Ok(Some((state, last)))
}

fn slot(volume: Volume, sequence: u64, prev: &State, next: &State) -> Result<Option<Vec<u8>>> {
    // Bound encoding work even for a namespace that outgrows the slots.
    let record = if sequence.is_multiple_of(REGION_RECORDS) {
        Record::Base(next.namespace.as_ref())
    } else {
        changes(prev, next)?
    };
    match encode(volume, Location::Slot(sequence), &next.auth, record) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.is(ErrorCode::Enospc) => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) struct Journal {
    directory: Arc<disk::Directory>,
    file: File,
    volume: Volume,
    end: u64,
    base: u64,
    pub state: State,
    pub failed: bool,
    sequence: Option<u64>,
    pub prefer_pair: bool,
}

impl Journal {
    pub fn open(
        directory: Arc<disk::Directory>,
        file: File,
        access: disk::Access,
        pack: &Pack,
    ) -> Result<Self> {
        let mut state = State::default();
        let volume = pack.volume;
        let mut sequence = None;
        let (mut end, mut base) = (0, 0);
        if access == disk::Access::Create {
            let bytes = encode(volume, Location::Log(0), &state.auth, Record::Base(None))?;
            file.write_all_at(&bytes, 0).map_err(disk::io)?;
            end = bytes.len() as u64;
            base = end;
        } else {
            let len = file.metadata().map_err(disk::io)?.len();
            if len > MAX_LOG {
                return Err(corrupt());
            }
            if let Some((current, seq)) = read_pair(&file, volume, len)? {
                state = current;
                sequence = Some(seq);
                end = len;
                base = len;
            }
            let mut buffer = Vec::new();
            while end < len {
                let Some((auth, record)) =
                    read_frame(&file, volume, Location::Log(end), len - end, &mut buffer)?
                else {
                    break;
                };
                replay(&mut state, end == 0, auth, record)?;
                if end == 0 {
                    base = buffer.len() as u64;
                }
                end += buffer.len() as u64;
            }
            if end == 0 {
                return Err(corrupt());
            }
            LoadedMetadata {
                revision: state.auth.revision,
                namespace: state.namespace.clone(),
            }
            .validate()?;
            if let Some(ns) = &state.namespace {
                pack.check_references(ns)?;
            }
            if end < len {
                if access == disk::Access::Inspect {
                    return Err(invalid("the journal needs recovery before a cold copy"));
                }
                file.set_len(end).map_err(disk::io)?;
            }
        }
        if access != disk::Access::Inspect {
            disk::sync(&file)?;
            disk::sync(&directory.file)?;
        }
        Ok(Self {
            directory,
            file,
            volume,
            end,
            base,
            state,
            failed: false,
            sequence,
            prefer_pair: false,
        })
    }

    /// Only install a complete checkpoint in a new, unpublished copy.
    pub fn write_copy(
        directory: &disk::Directory,
        file: &File,
        pack: &Pack,
        state: &State,
    ) -> Result<()> {
        let bytes = encode(
            pack.volume,
            Location::Log(0),
            &state.auth,
            Record::Base(state.namespace.as_ref()),
        )?;
        if bytes.len() as u64 > MAX_PUBLISHED {
            return Err(metadata_full());
        }
        disk::check_file(directory, disk::METADATA, file, 0..=0)?;
        file.write_all_at(&bytes, 0).map_err(disk::io)?;
        disk::sync(file)
    }

    fn pair_update(&self, next: &State) -> Result<Option<(Destination, Vec<u8>)>> {
        if let Some(current) = self.sequence {
            let seq = current
                .checked_add(1)
                .filter(|n| *n < UNUSED)
                .ok_or_else(overflow)?;
            return Ok(slot(self.volume, seq, &self.state, next)?
                .map(|bytes| (Destination::Slot(seq), bytes)));
        }
        let Some(mut pair) = slot(self.volume, 0, &self.state, &self.state)? else {
            return Ok(None);
        };
        let Some(update) = slot(self.volume, 1, &self.state, next)? else {
            return Ok(None);
        };
        pair.resize(PAIR_BYTES as usize, 0);
        let mut insert = |seq, bytes: &[u8]| {
            let start = Location::Slot(seq).position() as usize;
            pair[start..start + bytes.len()].copy_from_slice(bytes);
        };
        insert(1, &update);
        for i in 2..RECORDS {
            let slot = Location::Slot(UNUSED + i);
            insert(
                i,
                &encode(self.volume, slot, &Authority::default(), Record::Base(None))?,
            );
        }
        Ok(Some((Destination::StartPair, pair)))
    }

    fn prepare(&mut self, next: &State) -> Result<(Destination, Vec<u8>)> {
        if self.prefer_pair && next.auth.holder.is_some() {
            if let Some(change) = self.pair_update(next)? {
                return Ok(change);
            }
            // Avoid serializing a large namespace on every publication.
            // Future mounts can try a small checkpoint again.
            self.prefer_pair = false;
        }
        // Keep recovery bounded for long-lived volumes. Fold a long log
        // on clean release too, to reduce the next open's replay work.
        let ceiling = if next.auth.holder.is_none() {
            64 * 1024
        } else {
            MIN_CHECKPOINT
        };
        let bytes = if self.sequence.is_none()
            && self.end < ceiling.max(self.base * 3)
            && self.end < MAX_PUBLISHED
        {
            Some(encode(
                self.volume,
                Location::Log(self.end),
                &next.auth,
                changes(&self.state, next)?,
            )?)
        } else {
            None
        };
        // An update contains every new inode body and the whole volume
        // header. If it would cross the limit, check that a standalone
        // snapshot still fits before acknowledging this revision.
        let bytes = bytes.filter(|b| self.end + b.len() as u64 <= MAX_PUBLISHED);
        let replace = bytes.is_none();
        let bytes = match bytes {
            Some(bytes) => bytes,
            None => encode(
                self.volume,
                Location::Log(0),
                &next.auth,
                Record::Base(next.namespace.as_ref()),
            )?,
        };
        if replace
            && next.auth.revision != self.state.auth.revision
            && bytes.len() as u64 > MAX_PUBLISHED
        {
            return Err(metadata_full());
        }
        Ok((
            if replace {
                Destination::Checkpoint
            } else {
                Destination::Append
            },
            bytes,
        ))
    }

    pub fn commit(&mut self, next: State, check: impl FnOnce() -> Result<()>) -> Result<()> {
        self.commit_with(next, check, FileExt::write_all_at)
    }

    // A failed write can leave a valid-sized file with a torn slot. While
    // we still hold the volume lock and the metadata turn we know exactly
    // which revision and lease preceded the write. Reinstall that state
    // through an ordinary atomic checkpoint. Never infer it from a damaged
    // file on reopen or attempt to undo an ambiguous fsync outcome.
    fn restore_after_short_write(&self) -> Result<()> {
        disk::check_file(
            &self.directory,
            disk::METADATA,
            &self.file,
            PAIR_BYTES..=PAIR_BYTES,
        )?;
        let snapshot = encode(
            self.volume,
            Location::Log(0),
            &self.state.auth,
            Record::Base(self.state.namespace.as_ref()),
        )?;
        disk::checkpoint(&self.directory.file, &self.file, &snapshot)?;
        Ok(())
    }

    fn commit_with(
        &mut self,
        next: State,
        check: impl FnOnce() -> Result<()>,
        write: impl FnOnce(&File, &[u8], u64) -> std::io::Result<()>,
    ) -> Result<()> {
        let (destination, bytes) = self.prepare(&next)?;
        check()?;
        self.failed = true;
        disk::check_file(
            &self.directory,
            disk::METADATA,
            &self.file,
            self.end..=self.end,
        )?;
        match destination {
            Destination::Append => {
                write(&self.file, &bytes, self.end).map_err(disk::io)?;
                disk::sync(&self.file)?;
                self.end = self
                    .end
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(overflow)?;
            }
            Destination::Checkpoint | Destination::StartPair => {
                self.file = disk::checkpoint(&self.directory.file, &self.file, &bytes)?;
                self.end = bytes.len() as u64;
                self.base = self.end;
                self.sequence = matches!(destination, Destination::StartPair).then_some(1);
            }
            Destination::Slot(sequence) => {
                if let Err(error) = write(&self.file, &bytes, Location::Slot(sequence).position()) {
                    let original = disk::io(error);
                    if let Err(recovery) = self.restore_after_short_write() {
                        let message =
                            format!("{original}, could not restore journal checkpoint: {recovery}");
                        return Err(original.with_message(message));
                    }
                    // Keep the mount failed even after a successful repair.
                    // Opening the new file and verifying all block references
                    // are required before accepting another change.
                    return Err(original);
                }
                disk::sync(&self.file)?;
                self.sequence = Some(sequence);
            }
        }
        self.state = next;
        self.failed = false;
        if bytes.capacity() <= CHECKPOINT_BYTES as usize {
            let _ = ENCODING.try_with(|slot| slot.set(bytes));
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.failed = true;
        disk::check_file(
            &self.directory,
            disk::METADATA,
            &self.file,
            self.end..=self.end,
        )?;
        disk::sync(&self.file)?;
        self.failed = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::namespace;
    use std::io::ErrorKind;

    #[test]
    fn reused_buffers_produce_the_same_padding_header_and_digest() {
        let encode_empty = || {
            encode(
                [23; 16],
                Location::Slot(1),
                &Authority::default(),
                Record::Base(None),
            )
            .unwrap()
        };
        let expected = encode_empty();
        let previous = vec![0x77; CHECKPOINT_BYTES as usize];
        let address = previous.as_ptr();
        ENCODING.with(|slot| slot.set(previous));
        let actual = encode_empty();
        assert_eq!(actual.as_ptr(), address);
        assert_eq!(actual, expected);
    }

    #[test]
    fn a_failed_slot_write_does_not_replace_a_different_file_during_repair() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("volume");
        let files = disk::Files::open(&path, disk::Access::Serve).unwrap();
        let pack = Pack::open(files.directory.clone(), files.blocks, files.access, None).unwrap();
        let mut log = Journal::open(files.directory, files.metadata, files.access, &pack).unwrap();
        log.prefer_pair = true;
        let mut state = State::default();
        state.auth.fence = 1;
        state.auth.holder = Some(("owner".to_owned(), u64::MAX));
        log.commit(state.clone(), || Ok(())).unwrap();
        let name = path.join(disk::METADATA);
        let other = path.join("other");
        std::fs::copy(&name, &other).unwrap();
        let original = std::fs::read(&other).unwrap();
        state.namespace = Some(namespace(None));
        state.auth.revision = 1;
        let err = log
            .commit_with(
                state,
                || Ok(()),
                |file, bytes, offset| {
                    file.write_all_at(&bytes[..97], offset)?;
                    std::fs::rename(&other, &name)?;
                    Err(ErrorKind::StorageFull.into())
                },
            )
            .unwrap_err();
        assert!(log.failed);
        assert!(err.is(ErrorCode::Enospc));
        assert!(
            err.to_string()
                .contains("could not restore journal checkpoint")
        );
        assert_eq!(std::fs::read(name).unwrap(), original);
    }

    #[test]
    fn short_slot_writes_leave_the_last_commit_reopenable() {
        for slot in [4, 5, 8, 9] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("volume");
            let files = disk::Files::open(&path, disk::Access::Serve).unwrap();
            let pack =
                Pack::open(files.directory.clone(), files.blocks, files.access, None).unwrap();
            let mut log =
                Journal::open(files.directory.clone(), files.metadata, files.access, &pack)
                    .unwrap();
            log.prefer_pair = true;
            let mut state = State::default();
            state.auth.fence = 1;
            state.auth.holder = Some(("owner".to_owned(), u64::MAX));
            log.commit(state.clone(), || Ok(())).unwrap();
            for seq in 2..slot {
                state.auth.revision += 1;
                let mut ns = namespace(None);
                ns.default_gid = seq as u32;
                state.namespace = Some(ns);
                log.commit(state.clone(), || Ok(())).unwrap();
            }
            let mut next = state.clone();
            next.auth.revision += 1;
            next.namespace.as_mut().unwrap().default_gid = 12345;
            let err = log
                .commit_with(
                    next,
                    || Ok(()),
                    |file, bytes, offset| {
                        assert_eq!(offset, Location::Slot(slot).position());
                        file.write_all_at(&bytes[..97], offset)?;
                        Err(ErrorKind::StorageFull.into())
                    },
                )
                .unwrap_err();
            assert!(err.is(ErrorCode::Enospc));
            assert!(log.failed);
            drop(log);

            let file = File::options()
                .read(true)
                .write(true)
                .open(path.join(disk::METADATA))
                .unwrap();
            let mut recovered =
                Journal::open(files.directory, file, disk::Access::Existing, &pack).unwrap();
            assert!(recovered.state.auth == state.auth);
            assert_eq!(
                recovered.state.namespace.as_ref().unwrap().default_gid,
                slot as u32 - 1
            );
            state.auth.holder = None;
            recovered.commit(state, || Ok(())).unwrap();
        }
    }
}
