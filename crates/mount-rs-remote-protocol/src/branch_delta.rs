//! A branch worker sends `[version, volume, [inode, edit], ...]` for a
//! publication against one pinned revision. The caller must verify that
//! revision and the writer fence at commit and check block authority.
//! A delta by itself carries no publication rights.
//!
//! Entries in each edited file or directory retain an unchanged prefix and
//! suffix of that same inode in the base. Sorted, unique edits and disjoint
//! slices bound reconstruction to one copy of each affected base entry plus
//! the replacement data. Neither direction builds a list of all edits.

use std::borrow::Cow;
use std::fmt;
use std::io;

use mount_rs_core::chunking::ChunkerConfig;
use mount_rs_core::storage::records::VolumeRecord;
use mount_rs_core::storage::{
    BlockExtent, DirectoryEntry, FileLayout, InodeId, Namespace, NodeData, NodeMetadata,
    validate_inode_publication,
};
use mount_rs_core::{ErrorCode, FsError, Result, Stats};
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::worker::MAX_METADATA_BYTES;

const VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Splice<'a, T: Clone> {
    original: usize,
    prefix: usize,
    suffix: usize,
    middle: Cow<'a, [T]>,
}

impl<'a, T: Clone + Eq> Splice<'a, T> {
    fn between(old: &[T], new: &'a [T]) -> Self {
        let prefix = old.iter().zip(new).take_while(|(a, b)| a == b).count();
        let suffix = old[prefix..]
            .iter()
            .rev()
            .zip(new[prefix..].iter().rev())
            .take_while(|(a, b)| a == b)
            .count();
        Self {
            original: old.len(),
            prefix,
            suffix,
            middle: Cow::Borrowed(&new[prefix..new.len() - suffix]),
        }
    }

    fn rebuild(self, old: &[T]) -> Option<Vec<T>> {
        let start = old.len().checked_sub(self.suffix)?;
        if self.original != old.len() || self.prefix > start {
            return None;
        }
        let kept = self.prefix + self.suffix;
        if kept == 0 {
            return Some(self.middle.into_owned());
        }
        let mut values = Vec::new();
        values
            .try_reserve_exact(kept.checked_add(self.middle.len())?)
            .ok()?;
        values.extend_from_slice(&old[..self.prefix]);
        values.extend(self.middle.into_owned());
        values.extend_from_slice(&old[start..]);
        Some(values)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Edit<'a> {
    Add(Cow<'a, NodeMetadata>),
    Replace(Cow<'a, NodeMetadata>),
    Remove,
    File(Stats, Cow<'a, ChunkerConfig>, Splice<'a, BlockExtent>),
    Directory(Stats, Splice<'a, DirectoryEntry>),
}

impl<'a> Edit<'a> {
    fn between(old: Option<&NodeMetadata>, new: Option<&'a NodeMetadata>) -> Self {
        let Some(new) = new else {
            return Self::Remove;
        };
        let Some(old) = old else {
            return Self::Add(Cow::Borrowed(new));
        };
        match (&old.data, &new.data) {
            (NodeData::File(a), NodeData::File(b)) => Self::File(
                new.stats.clone(),
                Cow::Borrowed(&b.chunker),
                Splice::between(&a.extents, &b.extents),
            ),
            (NodeData::Directory { entries: a }, NodeData::Directory { entries: b }) => {
                Self::Directory(new.stats.clone(), Splice::between(a, b))
            }
            _ => Self::Replace(Cow::Borrowed(new)),
        }
    }

    fn install(self, ns: &mut Namespace, id: InodeId) -> Option<()> {
        let old = ns.nodes.get(&id).map(|n| &n.data);
        let node = match (self, old) {
            (Self::Remove, Some(_)) => {
                ns.nodes.remove_snapshot(&id)?;
                return Some(());
            }
            (Self::Add(node), None) | (Self::Replace(node), Some(_)) => node.into_owned(),
            (Self::File(stats, chunker, splice), Some(NodeData::File(layout))) => NodeMetadata {
                stats,
                data: NodeData::File(FileLayout {
                    chunker: chunker.into_owned(),
                    extents: splice.rebuild(&layout.extents)?,
                }),
            },
            (Self::Directory(stats, splice), Some(NodeData::Directory { entries })) => {
                NodeMetadata {
                    stats,
                    data: NodeData::Directory {
                        entries: splice.rebuild(entries)?,
                    },
                }
            }
            _ => return None,
        };
        if node.stats.ino != id {
            return None;
        }
        ns.nodes.insert_snapshot(id, node);
        Some(())
    }
}

// Bound the buffer during serialization, including a single large addition.
#[derive(Default)]
struct Output(Vec<u8>);

impl io::Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_METADATA_BYTES - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn invalid(error: serde_json::Error) -> FsError {
    if error.io_error_kind() == Some(io::ErrorKind::FileTooLarge) {
        return FsError::new(ErrorCode::Efbig);
    }
    FsError::new(ErrorCode::Einval).with_message("invalid branch metadata delta")
}

/// Encode changes between two valid namespaces. Shared radix subtrees cost
/// no traversal. The receiving authority validates the resulting namespace.
pub fn encode(base: &Namespace, next: &Namespace) -> Result<Vec<u8>> {
    let mut output = Output::default();
    let mut encoder = serde_json::Serializer::new(&mut output);
    let mut records = encoder.serialize_seq(None).map_err(invalid)?;
    records.serialize_element(&VERSION).map_err(invalid)?;
    records
        .serialize_element(&VolumeRecord::borrowed(next))
        .map_err(invalid)?;
    let mut result = Ok(());
    base.nodes.changes(&next.nodes, |id, old, new| {
        result = records.serialize_element(&(id, Edit::between(old, new)));
        result.is_ok()
    });
    result.map_err(invalid)?;
    records.end().map_err(invalid)?;
    Ok(output.0)
}

struct Apply<'a>(&'a Namespace);

impl<'de> Visitor<'de> for Apply<'_> {
    type Value = Namespace;

    fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("a versioned branch metadata delta")
    }

    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut records: A,
    ) -> std::result::Result<Namespace, A::Error> {
        if records.next_element::<u8>()? != Some(VERSION) {
            return Err(A::Error::custom("unsupported branch delta version"));
        }
        let volume = records
            .next_element::<VolumeRecord>()?
            .ok_or_else(|| A::Error::custom("missing branch volume header"))?;
        let mut ns = Namespace {
            format_version: volume.format_version,
            root: volume.root,
            next_inode: volume.next_inode,
            default_uid: volume.default_uid,
            default_gid: volume.default_gid,
            umask: volume.umask,
            default_chunker: volume.default_chunker,
            nodes: self.0.nodes.clone(),
        };
        let mut last = 0;
        while let Some((id, edit)) = records.next_element::<(InodeId, Edit<'_>)>()? {
            // Strict order means the current slot is still exactly the base
            // slot, even after earlier edits to the candidate.
            if id <= last || edit.install(&mut ns, id).is_none() {
                return Err(A::Error::custom("invalid branch inode edit"));
            }
            last = id;
        }
        Ok(ns)
    }
}

fn decode(base: &Namespace, bytes: &[u8]) -> Result<Namespace> {
    if bytes.len() > MAX_METADATA_BYTES {
        return Err(FsError::new(ErrorCode::Efbig));
    }
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let candidate = decoder.deserialize_seq(Apply(base)).map_err(invalid)?;
    decoder.end().map_err(invalid)?;
    Ok(candidate)
}

/// Reconstruct and validate one candidate, preserving the pinned base on
/// success or error. Block payloads are never read here.
pub fn apply(base: &Namespace, bytes: &[u8]) -> Result<Namespace> {
    let candidate = decode(base, bytes)?;
    candidate.validate()?;
    Ok(candidate)
}

// For a validated graph, an identical volume header and a fixed set of
// vertices with identical types and links preserve reachability and link
// counts. Check the regular-file layouts and attributes on *every* changed
// leaf. Fall back to full validation for anything outside the core's
// narrowly defined file publication contract.
fn files_only(base: &Namespace, candidate: &Namespace) -> bool {
    VolumeRecord::borrowed(base) == VolumeRecord::borrowed(candidate)
        && base.nodes.differences(&candidate.nodes, |id, old, new| {
            let (Some(old), Some(new)) = (old, new) else {
                return false;
            };
            validate_inode_publication(id, old, new).is_ok()
        })
}

/// Apply to an immutable base previously checked with [`Namespace::validate`].
/// Pure content edits skip traversal of unchanged radix subtrees. Use [`apply`]
/// instead when the caller cannot establish the base's validity.
pub fn apply_to_validated_base(base: &Namespace, bytes: &[u8]) -> Result<Namespace> {
    let candidate = decode(base, bytes)?;
    if !files_only(base, &candidate) {
        candidate.validate()?;
    }
    Ok(candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::chunking::{Chunker, FixedSizeChunker};
    use mount_rs_core::storage::{BlockId, NAMESPACE_FORMAT_VERSION};
    use mount_rs_core::{S_IFDIR, S_IFLNK, S_IFREG};
    use serde_json::{Value, json};

    fn stats(ino: u64, mode: u32, nlink: u64, size: u64) -> Stats {
        Stats {
            dev: 1,
            ino,
            mode,
            nlink,
            uid: 501,
            gid: 20,
            rdev: 0,
            size,
            blksize: 4096,
            blocks: size.div_ceil(512),
            atime_ms: 1,
            mtime_ms: 2,
            ctime_ms: 3,
            birthtime_ms: 1,
        }
    }

    fn page(offset: u64) -> BlockExtent {
        BlockExtent {
            file_offset: offset,
            block: BlockId(format!("b{offset:064x}")),
            block_offset: 0,
            length: 4096,
        }
    }

    fn fixture() -> Namespace {
        let chunker = FixedSizeChunker::new(4096).unwrap().config();
        let entries = ["left", "middle", "right"]
            .map(|name| DirectoryEntry {
                name: name.into(),
                inode: 2,
            })
            .into();
        let directory = NodeMetadata {
            stats: stats(1, S_IFDIR | 0o700, 2, 0),
            data: NodeData::Directory { entries },
        };
        let file = NodeMetadata {
            stats: stats(2, S_IFREG | 0o600, 3, 12288),
            data: NodeData::File(FileLayout {
                chunker: chunker.clone(),
                extents: vec![page(0), page(4096), page(8192)],
            }),
        };
        Namespace {
            format_version: NAMESPACE_FORMAT_VERSION,
            root: 1,
            next_inode: 3,
            default_uid: 501,
            default_gid: 20,
            umask: 0o022,
            default_chunker: chunker,
            nodes: [(1, directory), (2, file)].into(),
        }
    }

    fn layout(ns: &mut Namespace) -> &mut FileLayout {
        let NodeData::File(layout) = &mut ns.nodes.get_mut(&2).unwrap().data else {
            unreachable!()
        };
        layout
    }

    fn roundtrip(old: &Namespace, new: &Namespace) -> Vec<u8> {
        old.validate().unwrap();
        let bytes = encode(old, new).unwrap();
        for restored in [apply(old, &bytes), apply_to_validated_base(old, &bytes)] {
            let restored = restored.unwrap();
            assert_eq!(VolumeRecord::from(&restored), VolumeRecord::from(new));
            assert_eq!(restored.nodes, new.nodes);
        }
        bytes
    }

    #[test]
    fn four_kib_edit_of_a_sparse_gib_sends_only_the_new_extent() {
        let mut old = fixture();
        old.nodes.get_mut(&2).unwrap().stats.size = 1 << 30;
        layout(&mut old).extents = (0..16384).map(|slot| page(slot << 16)).collect();
        let mut new = old.clone();
        let replacement = format!("b{:064x}", u64::MAX);
        layout(&mut new).extents[8192].block = BlockId(replacement.clone());
        let bytes = encode(&old, &new).unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.contains(&replacement));
        assert_eq!(text.matches("\"block\":").count(), 1);
        assert!(bytes.len() < 1024, "{} bytes", bytes.len());
        old.validate().unwrap();
        let restored = apply_to_validated_base(&old, &bytes).unwrap();
        assert!(files_only(&old, &restored));
        assert!(std::ptr::eq(&restored.nodes[&1], &old.nodes[&1]));
        assert_eq!(restored.nodes, new.nodes);
        println!(
            "BRANCH_DELTA logical_bytes={} edit_bytes=4096 extents=16384 wire_bytes={}",
            1_u64 << 30,
            bytes.len()
        );
    }

    #[test]
    fn directory_order_orphans_creates_deletes_and_volume_fields_survive() {
        let old = fixture();
        let mut renamed = old.clone();
        let NodeData::Directory { entries } = &mut renamed.nodes.get_mut(&1).unwrap().data else {
            unreachable!()
        };
        entries[1].name = "renamed".into();
        let wire = String::from_utf8(roundtrip(&old, &renamed)).unwrap();
        assert!(wire.contains("renamed"));
        assert!(!wire.contains("left") && !wire.contains("right"));

        // A branch may allocate above the range of a much shorter radix tree.
        let id = (1 << 40) + 1;
        let mut orphan = renamed.clone();
        orphan.default_uid = 42;
        orphan.default_gid = 43;
        orphan.umask = 0o077;
        orphan.default_chunker = FixedSizeChunker::new(8192).unwrap().config();
        orphan.next_inode = id + 1;
        orphan.nodes.get_mut(&2).unwrap().stats.nlink = 0;
        orphan.nodes.get_mut(&1).unwrap().data = NodeData::Directory {
            entries: vec![DirectoryEntry {
                name: "link".into(),
                inode: id,
            }],
        };
        orphan.nodes.insert_snapshot(
            id,
            NodeMetadata {
                stats: stats(id, S_IFLNK | 0o777, 1, 1),
                data: NodeData::Symlink { target: "a".into() },
            },
        );
        roundtrip(&renamed, &orphan);
        let mut closed = orphan.clone();
        closed.nodes.remove_snapshot(&2).unwrap();
        closed.nodes.get_mut(&id).unwrap().data = NodeData::Symlink { target: "b".into() };
        roundtrip(&orphan, &closed);
        roundtrip(&closed, &old);
    }

    #[test]
    fn equal_records_and_attribute_only_updates_send_no_layout() {
        let old = fixture();
        let mut new = old.clone();
        layout(&mut new).extents[0] = page(0);
        let empty: Value = serde_json::from_slice(&roundtrip(&old, &new)).unwrap();
        assert_eq!(empty.as_array().unwrap().len(), 2);
        new.nodes.get_mut(&2).unwrap().stats.ctime_ms += 1;
        let bytes = roundtrip(&old, &new);
        assert!(!std::str::from_utf8(&bytes).unwrap().contains("\"block\""));
        let mut truncated = new.clone();
        layout(&mut truncated).extents.truncate(1);
        truncated.nodes.get_mut(&2).unwrap().stats.size = 4096;
        roundtrip(&new, &truncated);
        roundtrip(&truncated, &new);
        layout(&mut truncated).extents.clear();
        roundtrip(&new, &truncated);
        roundtrip(&truncated, &new);
    }

    #[test]
    fn file_optimization_requires_unchanged_header_and_preserved_graph() {
        let old = fixture();
        let mut new = old.clone();
        layout(&mut new).extents[0].block_offset = 4;
        assert!(files_only(&old, &new));
        new.default_uid = 42;
        assert!(!files_only(&old, &new));
        roundtrip(&old, &new);
        new.default_uid = old.default_uid;
        new.nodes.get_mut(&2).unwrap().stats.mode = S_IFREG | 0o640;
        assert!(!files_only(&old, &new));
        roundtrip(&old, &new);
        new.nodes.get_mut(&2).unwrap().stats.mode = old.nodes[&2].stats.mode;
        new.nodes.get_mut(&2).unwrap().stats.nlink -= 1;
        assert!(!files_only(&old, &new));
        let bytes = encode(&old, &new).unwrap();
        assert!(apply_to_validated_base(&old, &bytes).is_err());
        let NodeData::Directory { entries } = &mut new.nodes.get_mut(&1).unwrap().data else {
            unreachable!()
        };
        entries.pop();
        assert!(!files_only(&old, &new));
        roundtrip(&old, &new);
    }

    #[test]
    fn neither_direction_accepts_data_over_the_worker_limit() {
        use std::io::Write;
        let oversized = vec![0; MAX_METADATA_BYTES + 1];
        let mut out = Output::default();
        assert_eq!(
            out.write_all(&oversized).unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(out.0.is_empty());
        assert_eq!(
            apply(&fixture(), &oversized).unwrap_err().code,
            ErrorCode::Efbig
        );
    }

    #[test]
    fn malformed_edits_fail_without_changing_the_original() {
        let old = fixture();
        let mut new = old.clone();
        layout(&mut new).extents[1].block_offset = 123;
        let bytes = encode(&old, &new).unwrap();
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        let reject = |v: &Value| {
            let bytes = serde_json::to_vec(v).unwrap();
            assert!(apply(&old, &bytes).is_err(), "{v}");
            assert!(apply_to_validated_base(&old, &bytes).is_err(), "{v}");
        };
        for (key, value) in [
            ("original", 2),
            ("prefix", 3),
            ("suffix", 3),
            ("prefix", u64::MAX),
            ("suffix", u64::MAX),
            ("source", 7),
        ] {
            let mut bad = wire.clone();
            bad[2][1]["file"][2][key] = json!(value);
            reject(&bad);
        }
        let mut bad = wire.clone();
        bad[2][1]["file"][0]["ino"] = json!(3);
        reject(&bad);
        let mut bad = wire.clone();
        bad[2][1]["file"][2]["middle"][0]["file_offset"] = json!(0);
        reject(&bad);
        let mut bad = wire.clone();
        bad[1]["next_inode"] = json!(2);
        reject(&bad);
        let mut bad = wire.clone();
        bad[0] = json!(VERSION + 1);
        reject(&bad);
        let header = &wire[1];
        reject(&json!([VERSION, header, wire[2], wire[2]]));
        reject(&json!([VERSION, header, wire[2], [1, {"replace": old.nodes[&1]}]]));
        reject(&json!([VERSION, header, [2, "remove"]]));
        reject(&json!([VERSION, header, [3, "remove"]]));
        reject(&json!([VERSION, header, [2, {"add": old.nodes[&2]}]]));
        reject(&json!([VERSION, header, [1, wire[2][1]]]));
        assert!(apply(&old, &bytes[..bytes.len() - 1]).is_err());
        assert!(apply(&old, &[bytes, vec![b'0']].concat()).is_err());
        assert_eq!(old.nodes, fixture().nodes);
    }
}
