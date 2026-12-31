//! Independent metadata and immutable-byte storage contracts.
//!
//! Providers are scoped to a filesystem/volume by their constructors. These
//! contracts contain no database or cloud dependencies. Implementations and
//! the driver that composes them remain separate from this module.

use crate::chunking::ChunkerConfig;
use crate::error::{ErrorCode, FsError};
use crate::node_map::NodeMap;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::Result;
use crate::types::{S_IFBLK, S_IFCHR, S_IFDIR, S_IFIFO, S_IFLNK, S_IFMT, S_IFREG, S_IFSOCK, Stats};
use crate::versioning::VolumeId;

pub use crate::delegation::{
    CheckoutRequest, DelegatedCheckin, DelegatedPublish, DelegatedRecovery, DelegationState,
    DirectoryGrant, GrantToken,
};

pub mod records;
pub mod write_group;

pub type InodeId = u64;

/// Stable identity for the physical immutable-block authority shared by
/// concurrent clients of a split store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ConcurrentBackingId([u8; 16]);

impl ConcurrentBackingId {
    pub fn from_bytes(bytes: [u8; 16]) -> Result<Self> {
        if bytes == [0; 16] {
            return Err(FsError::new(ErrorCode::Einval));
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(self) -> [u8; 16] {
        self.0
    }

    pub fn to_hex(self) -> String {
        let mut text = String::with_capacity(32);
        for byte in self.0 {
            std::fmt::Write::write_fmt(&mut text, format_args!("{byte:02x}"))
                .expect("writing into a String cannot fail");
        }
        text
    }

    pub fn from_hex(text: &str) -> Result<Self> {
        fn nibble(byte: u8) -> Option<u8> {
            match byte {
                b'0'..=b'9' => Some(byte - b'0'),
                b'a'..=b'f' => Some(byte - b'a' + 10),
                _ => None,
            }
        }

        let raw = text.as_bytes();
        if raw.len() != 32 {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let mut bytes = [0; 16];
        for index in 0..16 {
            let hi = nibble(raw[2 * index]).ok_or_else(|| FsError::new(ErrorCode::Einval))?;
            let lo = nibble(raw[2 * index + 1]).ok_or_else(|| FsError::new(ErrorCode::Einval))?;
            bytes[index] = (hi << 4) | lo;
        }
        Self::from_bytes(bytes)
    }
}

/// Opaque identity in the selected block store, never a virtual filesystem path.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BlockId(pub String);

/// Reserve payload bytes and bookkeeping within a shared memory budget.
/// Empty payloads still consume one byte so entry counts cannot grow for free.
pub fn checked_buffer_reservation(
    used: usize,
    payload: usize,
    overhead: usize,
    limit: usize,
) -> Option<usize> {
    let payload = payload.max(1);
    used.checked_add(payload)?
        .checked_add(overhead)
        .filter(|next| *next <= limit)
}

#[cfg(kani)]
#[kani::proof]
fn cache_reservations_never_wrap_or_exceed_budget() {
    let used: usize = kani::any();
    let payload: usize = kani::any();
    let overhead: usize = kani::any();
    let limit: usize = kani::any();
    let mathematical = used as u128 + payload.max(1) as u128 + overhead as u128;
    let result = checked_buffer_reservation(used, payload, overhead, limit);
    assert_eq!(result.is_some(), mathematical <= limit as u128);
    if let Some(next) = result {
        assert!(next > used);
        assert!(next <= limit);
        assert_eq!(next as u128, mathematical);
    }
    kani::cover!(payload == 0 && result.is_some());
    kani::cover!(mathematical > usize::MAX as u128);
    kani::cover!(result == Some(limit));
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockExtent {
    pub file_offset: u64,
    pub block: BlockId,
    pub block_offset: u64,
    pub length: u64,
}

/// Extents are nonempty, sorted, non-overlapping and contained in file length.
/// Gaps represent zero-filled sparse regions. Layout config must remain attached
/// to existing data even when the filesystem's default chunker changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileLayout {
    pub chunker: ChunkerConfig,
    pub extents: Vec<BlockExtent>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryEntry {
    pub name: String,
    pub inode: InodeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeData {
    /// Preserve insertion order to match the reference memory driver.
    Directory {
        entries: Vec<DirectoryEntry>,
    },
    File(FileLayout),
    Symlink {
        target: String,
    },
    Special,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeMetadata {
    pub stats: Stats,
    pub data: NodeData,
}

/// Namespace/attributes and block references only: file bytes MUST NOT be
/// embedded here. Full namespace publication is an initial atomic transaction
/// boundary; providers may store these typed records in normalized tables.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Namespace {
    pub format_version: u32,
    pub root: InodeId,
    pub next_inode: InodeId,
    pub default_uid: u32,
    pub default_gid: u32,
    pub umask: u32,
    pub default_chunker: ChunkerConfig,
    pub nodes: NodeMap,
}

/// The only namespace representation currently understood by core.
pub const NAMESPACE_FORMAT_VERSION: u32 = 1;

/// MRC4 payloads deliberately cannot deserialize as a legacy plain namespace.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InodeNamespaceEnvelope {
    format: String,
    namespace: Namespace,
}

/// Encode the fenced MRC4 namespace representation after validating its content.
pub fn encode_inode_namespace(namespace: &Namespace) -> Result<Vec<u8>> {
    namespace.validate()?;
    serde_json::to_vec(&InodeNamespaceEnvelope {
        format: "MRC4".to_owned(),
        namespace: namespace.clone(),
    })
    .map_err(crate::backend_error)
}

/// Decode only an exact MRC4 envelope, rejecting plain namespaces and future formats.
pub fn decode_inode_namespace(bytes: &[u8]) -> Result<Namespace> {
    let envelope: InodeNamespaceEnvelope =
        serde_json::from_slice(bytes).map_err(crate::backend_error)?;
    if envelope.format != "MRC4" {
        return Err(crate::backend_error(
            "invalid MRC4 namespace envelope format",
        ));
    }
    envelope.namespace.validate()?;
    Ok(envelope.namespace)
}

impl Namespace {
    /// Validate namespace structure without consulting a block store.
    ///
    /// A namespace contains only metadata and block references, so this check
    /// intentionally does not fetch or otherwise trust referenced block data.
    /// Non-directory nodes with no directory entries may be retained as
    /// unlinked-open orphans, but only with `stats.nlink == 0`; directories
    /// must be rooted and referenced exactly once. This preserves a safe
    /// representation for an in-flight unlink without allowing unreachable
    /// directory subtrees or hard-linked directories.
    pub fn validate(&self) -> Result<()> {
        validate_format_version(self.format_version)?;
        self.default_chunker.validate()?;

        let max_inode = self
            .nodes
            .last_key()
            .ok_or_else(|| invalid_namespace("namespace must contain a root node"))?;
        if max_inode == u64::MAX {
            return Err(overflow_namespace(
                "namespace cannot allocate an inode after u64::MAX",
            ));
        }
        if self.next_inode <= max_inode {
            return Err(invalid_namespace(
                "next_inode must be greater than every inode",
            ));
        }

        if self.root == 0 {
            return Err(invalid_namespace("root inode must be nonzero"));
        }
        let root = self
            .nodes
            .get(&self.root)
            .ok_or_else(|| invalid_namespace("root inode is missing"))?;
        if root.stats.mode & S_IFMT != S_IFDIR {
            return Err(invalid_namespace("root inode must be a directory"));
        }

        for (&inode, node) in &self.nodes {
            if inode == 0 {
                return Err(invalid_namespace("inode keys must be nonzero"));
            }
            if node.stats.ino != inode {
                return Err(invalid_namespace("inode key and stats.ino disagree"));
            }
            validate_node_kind(node)?;
        }

        let mut references = BTreeMap::<InodeId, u64>::new();
        let mut directory_children = BTreeMap::<InodeId, u64>::new();
        for (&parent, node) in &self.nodes {
            let NodeData::Directory { entries } = &node.data else {
                continue;
            };
            let mut names = BTreeSet::new();
            let mut child_directories = 0_u64;
            for entry in entries {
                validate_entry_name(&entry.name)?;
                if !names.insert(entry.name.as_str()) {
                    return Err(invalid_namespace("directory entry names must be unique"));
                }
                let child = self.nodes.get(&entry.inode).ok_or_else(|| {
                    invalid_namespace("directory entry references a missing inode")
                })?;
                increment_count(&mut references, entry.inode, "inode reference count")?;
                if matches!(child.data, NodeData::Directory { .. }) {
                    child_directories = child_directories
                        .checked_add(1)
                        .ok_or_else(|| overflow_namespace("directory child count overflow"))?;
                }
            }
            directory_children.insert(parent, child_directories);
        }

        // Every link to a directory is a parent reference. The same
        // counts cover file links and directory parents.
        validate_directory_links(self, &references, &directory_children)?;
        validate_node_links(self, &references)?;
        Ok(())
    }
}

impl LoadedMetadata {
    /// Validate data returned by a metadata provider before using it.
    ///
    /// `None` is the valid uninitialized state. Malformed namespaces return
    /// `EINVAL`; a future format returns `ENOTSUP`, so callers fail closed
    /// instead of silently interpreting unknown metadata.
    pub fn validate(&self) -> Result<()> {
        if (self.revision == 0) != self.namespace.is_none() {
            return Err(invalid_namespace(
                "metadata revision and initialization state disagree",
            ));
        }
        self.namespace.as_ref().map_or(Ok(()), Namespace::validate)
    }
}

/// A fixed three-directory graph for finite namespace topology checks. Every
/// entry target exists, names are unique per parent, and nlinks match child
/// counts, so any rejection comes from the directory graph itself.
#[cfg(test)]
fn three_directory_topology(edges: [bool; 9]) -> Namespace {
    let mut nodes = BTreeMap::new();
    let names = ["first", "second", "third"];
    for parent in 0..3 {
        let inode = parent as u64 + 1;
        let mut entries = Vec::new();
        for child in 0..3 {
            if edges[parent * 3 + child] {
                let child_inode = child as u64 + 1;
                entries.push(DirectoryEntry {
                    name: names[child].to_owned(),
                    inode: child_inode,
                });
            }
        }
        let child_count = entries.len() as u64;
        nodes.insert(
            inode,
            NodeMetadata {
                stats: Stats {
                    dev: 1,
                    ino: inode,
                    mode: S_IFDIR | 0o755,
                    nlink: 2 + child_count,
                    uid: 0,
                    gid: 0,
                    rdev: 0,
                    size: 0,
                    blksize: 4096,
                    blocks: 0,
                    atime_ms: 0,
                    mtime_ms: 0,
                    ctime_ms: 0,
                    birthtime_ms: 0,
                },
                data: NodeData::Directory { entries },
            },
        );
    }
    Namespace {
        format_version: NAMESPACE_FORMAT_VERSION,
        root: 1,
        next_inode: 4,
        default_uid: 0,
        default_gid: 0,
        umask: 0o022,
        default_chunker: ChunkerConfig {
            algorithm: "fixed-size".to_owned(),
            version: 1,
            parameters: BTreeMap::from([("chunk_size".to_owned(), 4096)]),
        },
        nodes: nodes.into(),
    }
}

/// The independent graph oracle: each non-root directory has one parent, the
/// root has none, and both children are reachable from the root in at most
/// two edges. With exactly three nodes these conditions describe a rooted tree.
#[cfg(test)]
fn is_three_directory_rooted_tree(edges: [bool; 9]) -> bool {
    let root_parents = edges[0] as u8 + edges[3] as u8 + edges[6] as u8;
    let second_parents = edges[1] as u8 + edges[4] as u8 + edges[7] as u8;
    let third_parents = edges[2] as u8 + edges[5] as u8 + edges[8] as u8;
    let second_reachable = edges[1] || (edges[2] && edges[7]);
    let third_reachable = edges[2] || (edges[1] && edges[5]);
    root_parents == 0
        && second_parents == 1
        && third_parents == 1
        && second_reachable
        && third_reachable
}

fn validate_format_version(version: u32) -> Result<()> {
    if version > NAMESPACE_FORMAT_VERSION {
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_message("namespace format version is newer than this core"));
    }
    if version != NAMESPACE_FORMAT_VERSION {
        return Err(invalid_namespace("unsupported namespace format version"));
    }
    Ok(())
}

/// Validate a complete node's type and file layout without namespace traversal.
pub fn validate_node_kind(node: &NodeMetadata) -> Result<()> {
    let mode_type = node.stats.mode & S_IFMT;
    let valid = match &node.data {
        NodeData::Directory { .. } => mode_type == S_IFDIR,
        NodeData::File(layout) => {
            if mode_type == S_IFREG {
                validate_file_layout(layout, node.stats.size)?;
                true
            } else {
                false
            }
        }
        NodeData::Symlink { .. } => mode_type == S_IFLNK,
        NodeData::Special => matches!(mode_type, S_IFBLK | S_IFCHR | S_IFIFO | S_IFSOCK),
    };
    if valid {
        Ok(())
    } else {
        Err(invalid_namespace(
            "node metadata kind does not match stats.mode",
        ))
    }
}

fn validate_file_layout(layout: &FileLayout, file_size: u64) -> Result<()> {
    // An empty list represents an empty or entirely sparse/zero-filled file.
    // Every stored extent, however, must be a nonempty bounded range.
    layout.chunker.validate()?;
    validate_file_extents(&layout.extents, file_size)
}

fn validate_file_extents(extents: &[BlockExtent], file_size: u64) -> Result<()> {
    let mut previous_end = None;
    for extent in extents {
        if extent.length == 0 {
            return Err(invalid_namespace("file extents must be nonempty"));
        }
        if extent.block.0.is_empty() {
            return Err(invalid_namespace("file extents must name a block"));
        }
        let file_end = extent
            .file_offset
            .checked_add(extent.length)
            .ok_or_else(|| overflow_namespace("file extent offset overflows"))?;
        extent
            .block_offset
            .checked_add(extent.length)
            .ok_or_else(|| overflow_namespace("block extent offset overflows"))?;
        if file_end > file_size {
            return Err(invalid_namespace("file extent exceeds file size"));
        }
        if previous_end.is_some_and(|end| extent.file_offset < end) {
            return Err(invalid_namespace(
                "file extents must be sorted and non-overlapping",
            ));
        }
        previous_end = Some(file_end);
    }
    Ok(())
}

#[cfg(kani)]
mod verification {
    use super::*;

    fn arbitrary_inode_stats() -> Stats {
        Stats {
            dev: kani::any(),
            ino: kani::any(),
            mode: kani::any(),
            nlink: kani::any(),
            uid: kani::any(),
            gid: kani::any(),
            rdev: kani::any(),
            size: kani::any(),
            blksize: kani::any(),
            blocks: kani::any(),
            atime_ms: kani::any(),
            mtime_ms: kani::any(),
            ctime_ms: kani::any(),
            birthtime_ms: kani::any(),
        }
    }

    #[kani::proof]
    #[kani::unwind(24)]
    fn inode_publication_preserves_structural_attributes() {
        let inode: u64 = kani::any();
        kani::assume(inode != 0);
        let original_stats = arbitrary_inode_stats();
        let next_stats = arbitrary_inode_stats();
        let original_file: bool = kani::any();
        let next_file: bool = kani::any();
        let accepted = inode_publication_attributes_allowed(
            inode,
            &original_stats,
            &next_stats,
            original_file,
            next_file,
        );
        let old = &original_stats;
        let new = &next_stats;
        let immutable_equal = old.dev == new.dev
            && old.ino == new.ino
            && old.mode == new.mode
            && old.nlink == new.nlink
            && old.uid == new.uid
            && old.gid == new.gid
            && old.rdev == new.rdev
            && old.blksize == new.blksize
            && old.atime_ms == new.atime_ms
            && old.birthtime_ms == new.birthtime_ms;
        let expected = original_file
            && next_file
            && old.ino == inode
            && new.ino == inode
            && old.mode & S_IFMT == S_IFREG
            && new.mode & S_IFMT == S_IFREG
            && immutable_equal;
        assert_eq!(accepted, expected);
        kani::cover!(accepted && old.size != new.size && old.mtime_ms != new.mtime_ms);
        kani::cover!(!accepted && old.mode != new.mode);
        kani::cover!(!accepted && old.nlink != new.nlink);
        kani::cover!(!accepted && (!original_file || !next_file));
    }

    #[kani::proof]
    #[kani::unwind(16)]
    fn single_extent_validation() {
        let file_offset: u64 = kani::any();
        let block_offset: u64 = kani::any();
        let length: u64 = kani::any();
        let file_size: u64 = kani::any();
        let extent = BlockExtent {
            file_offset,
            block: BlockId("block".to_owned()),
            block_offset,
            length,
        };
        let accepted = validate_file_extents(&[extent], file_size).is_ok();

        kani::cover!(accepted);
        kani::cover!(length == 0);
        kani::cover!(length > 0 && file_offset.checked_add(length).is_none());
        kani::cover!(
            length > 0
                && file_offset
                    .checked_add(length)
                    .is_some_and(|end| end <= file_size)
                && block_offset.checked_add(length).is_none()
        );
        kani::cover!(
            length > 0
                && file_offset
                    .checked_add(length)
                    .is_some_and(|end| end > file_size)
                && block_offset.checked_add(length).is_some()
        );

        if accepted {
            assert!(length > 0);
            let file_end = file_offset.checked_add(length).unwrap();
            assert!(file_end <= file_size);
            assert!(block_offset.checked_add(length).is_some());
        }
        if length == 0
            || file_offset.checked_add(length).is_none()
            || block_offset.checked_add(length).is_none()
            || file_offset
                .checked_add(length)
                .is_some_and(|end| end > file_size)
        {
            assert!(!accepted);
        }
    }

    #[kani::proof]
    #[kani::unwind(24)]
    fn two_extent_validation() {
        let first_file_offset: u64 = kani::any();
        let first_block_offset: u64 = kani::any();
        let first_length: u64 = kani::any();
        let second_file_offset: u64 = kani::any();
        let second_block_offset: u64 = kani::any();
        let second_length: u64 = kani::any();
        let file_size: u64 = kani::any();
        let extents = [
            BlockExtent {
                file_offset: first_file_offset,
                block: BlockId("first".to_owned()),
                block_offset: first_block_offset,
                length: first_length,
            },
            BlockExtent {
                file_offset: second_file_offset,
                block: BlockId("second".to_owned()),
                block_offset: second_block_offset,
                length: second_length,
            },
        ];
        let accepted = validate_file_extents(&extents, file_size).is_ok();
        let first_file_end = first_file_offset.checked_add(first_length);
        let second_file_end = second_file_offset.checked_add(second_length);
        let expected = first_length > 0
            && second_length > 0
            && first_block_offset.checked_add(first_length).is_some()
            && second_block_offset.checked_add(second_length).is_some()
            && first_file_end.is_some_and(|end| end <= file_size)
            && second_file_end.is_some_and(|end| end <= file_size)
            && first_file_end.is_some_and(|end| second_file_offset >= end);

        kani::cover!(accepted);
        kani::cover!(accepted && first_file_end == Some(second_file_offset));
        kani::cover!(accepted && first_file_end.is_some_and(|end| end < second_file_offset));
        kani::cover!(first_file_end.is_some_and(|end| second_file_offset < end));
        kani::cover!(first_length == 0 || second_length == 0);

        assert_eq!(accepted, expected);
    }

    #[kani::proof]
    #[kani::unwind(32)]
    fn three_extent_validation() {
        let first_file_offset: u64 = kani::any();
        let first_block_offset: u64 = kani::any();
        let first_length: u64 = kani::any();
        let second_file_offset: u64 = kani::any();
        let second_block_offset: u64 = kani::any();
        let second_length: u64 = kani::any();
        let third_file_offset: u64 = kani::any();
        let third_block_offset: u64 = kani::any();
        let third_length: u64 = kani::any();
        let file_size: u64 = kani::any();
        let extents = [
            BlockExtent {
                file_offset: first_file_offset,
                block: BlockId("first".to_owned()),
                block_offset: first_block_offset,
                length: first_length,
            },
            BlockExtent {
                file_offset: second_file_offset,
                block: BlockId("second".to_owned()),
                block_offset: second_block_offset,
                length: second_length,
            },
            BlockExtent {
                file_offset: third_file_offset,
                block: BlockId("third".to_owned()),
                block_offset: third_block_offset,
                length: third_length,
            },
        ];
        let accepted = validate_file_extents(&extents, file_size).is_ok();
        let first_file_end = u128::from(first_file_offset) + u128::from(first_length);
        let second_file_end = u128::from(second_file_offset) + u128::from(second_length);
        let third_file_end = u128::from(third_file_offset) + u128::from(third_length);
        let expected = first_length > 0
            && second_length > 0
            && third_length > 0
            && first_file_end <= u128::from(file_size)
            && second_file_end <= u128::from(file_size)
            && third_file_end <= u128::from(file_size)
            && u128::from(first_block_offset) + u128::from(first_length) <= u128::from(u64::MAX)
            && u128::from(second_block_offset) + u128::from(second_length) <= u128::from(u64::MAX)
            && u128::from(third_block_offset) + u128::from(third_length) <= u128::from(u64::MAX)
            && u128::from(second_file_offset) >= first_file_end
            && u128::from(third_file_offset) >= second_file_end;

        kani::cover!(accepted);
        kani::cover!(
            accepted
                && first_file_end == u128::from(second_file_offset)
                && second_file_end == u128::from(third_file_offset)
        );
        kani::cover!(
            accepted
                && first_file_end < u128::from(second_file_offset)
                && second_file_end < u128::from(third_file_offset)
        );
        kani::cover!(first_file_end > u128::from(second_file_offset));
        kani::cover!(
            first_file_end <= u128::from(second_file_offset)
                && second_file_end > u128::from(third_file_offset)
        );
        kani::cover!(third_length == 0);
        assert_eq!(accepted, expected);
    }

    #[kani::proof]
    #[kani::unwind(16)]
    fn directory_link_count_boundaries() {
        let is_root: bool = kani::any();
        let parent_count: u64 = kani::any();
        let child_count: u64 = kani::any();
        let nlink: u64 = kani::any();
        let observed = validate_directory_link_counts(is_root, parent_count, child_count, nlink)
            .map_err(|error| error.code);
        let expected_parent_count = if is_root { 0 } else { 1 };
        let expected_nlink = u128::from(child_count) + 2;
        let expected = if parent_count != expected_parent_count {
            Err(ErrorCode::Einval)
        } else if expected_nlink > u128::from(u64::MAX) {
            Err(ErrorCode::Eoverflow)
        } else if u128::from(nlink) != expected_nlink {
            Err(ErrorCode::Einval)
        } else {
            Ok(())
        };

        kani::cover!(is_root && observed.is_ok());
        kani::cover!(!is_root && observed.is_ok());
        kani::cover!(parent_count != expected_parent_count);
        kani::cover!(
            parent_count == expected_parent_count && expected_nlink > u128::from(u64::MAX)
        );
        kani::cover!(
            parent_count == expected_parent_count
                && expected_nlink <= u128::from(u64::MAX)
                && u128::from(nlink) != expected_nlink
        );
        assert_eq!(observed, expected);
    }
}

/// Check one component using the namespace validator's naming rules.
pub fn validate_entry_name(name: &str) -> Result<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
        return Err(invalid_namespace("invalid directory entry name"));
    }
    Ok(())
}

fn validate_directory_links(
    namespace: &Namespace,
    directory_references: &BTreeMap<InodeId, u64>,
    directory_children: &BTreeMap<InodeId, u64>,
) -> Result<()> {
    for (&inode, node) in &namespace.nodes {
        if !matches!(node.data, NodeData::Directory { .. }) {
            continue;
        }
        let parent_count = directory_references.get(&inode).copied().unwrap_or(0);
        let child_count = directory_children.get(&inode).copied().unwrap_or(0);
        validate_directory_link_counts(
            inode == namespace.root,
            parent_count,
            child_count,
            node.stats.nlink,
        )?;
    }

    // There is one child-count entry per directory, including empty
    // ones. A sole directory must be the root, and the check above
    // has already ruled out a link back to it.
    if directory_children.len() == 1 {
        return Ok(());
    }

    // Iterative traversal both avoids recursion depth limits and makes a
    // repeated directory an explicit cycle/hard-link rejection.
    let mut visited = BTreeSet::new();
    let mut pending = vec![namespace.root];
    while let Some(inode) = pending.pop() {
        if !visited.insert(inode) {
            return Err(invalid_namespace(
                "directory graph contains a cycle or hard-linked directory",
            ));
        }
        let node = namespace
            .nodes
            .get(&inode)
            .ok_or_else(|| invalid_namespace("directory traversal reached missing inode"))?;
        if let NodeData::Directory { entries } = &node.data {
            for entry in entries {
                if matches!(
                    namespace.nodes[&entry.inode].data,
                    NodeData::Directory { .. }
                ) {
                    pending.push(entry.inode);
                }
            }
        }
    }
    if visited.len() != directory_children.len() {
        return Err(invalid_namespace("directory is unreachable from root"));
    }
    Ok(())
}

fn validate_directory_link_counts(
    is_root: bool,
    parent_count: u64,
    child_count: u64,
    nlink: u64,
) -> Result<()> {
    if is_root {
        if parent_count != 0 {
            return Err(invalid_namespace(
                "root directory cannot be linked as a child",
            ));
        }
    } else if parent_count != 1 {
        return Err(invalid_namespace(
            "non-root directories must have exactly one parent",
        ));
    }
    let expected_nlink = 2_u64
        .checked_add(child_count)
        .ok_or_else(|| overflow_namespace("directory nlink overflows"))?;
    if nlink != expected_nlink {
        return Err(invalid_namespace("directory nlink is inconsistent"));
    }
    Ok(())
}

fn validate_node_links(namespace: &Namespace, references: &BTreeMap<InodeId, u64>) -> Result<()> {
    for (&inode, node) in &namespace.nodes {
        if matches!(node.data, NodeData::Directory { .. }) {
            continue;
        }
        let reference_count = references.get(&inode).copied().unwrap_or(0);
        if reference_count == 0 {
            if node.stats.nlink != 0 {
                return Err(invalid_namespace("unlinked orphan must have zero nlink"));
            }
        } else if node.stats.nlink != reference_count {
            return Err(invalid_namespace("file nlink is inconsistent"));
        }
    }
    Ok(())
}

fn increment_count(
    counts: &mut BTreeMap<InodeId, u64>,
    inode: InodeId,
    what: &'static str,
) -> Result<()> {
    let count = counts.entry(inode).or_insert(0);
    *count = count
        .checked_add(1)
        .ok_or_else(|| overflow_namespace(what))?;
    Ok(())
}

fn invalid_namespace(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Einval).with_message(message)
}

fn overflow_namespace(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Eoverflow).with_message(message)
}

#[derive(Debug, Clone)]
pub struct LoadedMetadata {
    /// Zero denotes an uninitialized namespace. Publication increments this
    /// monotonically; providers must reject overflow, never reuse a revision.
    pub revision: u64,
    pub namespace: Option<Namespace>,
}

/// Exact CAS identity for one inode in the explicitly fenced MRC4 mode.
/// Inode revisions may restart at zero only when structural generation advances.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeVersion {
    pub structural_generation: u64,
    pub inode_revision: u64,
}

#[derive(Debug, Clone)]
pub struct LoadedInode {
    pub version: InodeVersion,
    pub node: NodeMetadata,
}

/// A coherent materialization of every authoritative inode guard and namespace.
#[derive(Debug, Clone)]
pub struct InodeMetadataSnapshot {
    pub structural_generation: u64,
    pub namespace: Namespace,
    pub inode_revisions: BTreeMap<InodeId, u64>,
}

impl InodeMetadataSnapshot {
    pub fn validate(&self) -> Result<()> {
        if self.structural_generation == 0 {
            return Err(invalid_namespace(
                "inode structural generation must be nonzero",
            ));
        }
        self.namespace.validate()?;
        if !self.inode_revisions.keys().eq(self.namespace.nodes.keys()) {
            return Err(invalid_namespace(
                "inode revision keys must match namespace nodes",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InodeModeState {
    pub backing: ConcurrentBackingId,
    pub structural_generation: u64,
}

/// Ordinary inode publication changes regular-file content metadata only.
/// All identity, permissions, links, and other structural attributes are retained.
pub fn validate_inode_publication(
    inode: InodeId,
    original: &NodeMetadata,
    next: &NodeMetadata,
) -> Result<()> {
    validate_node_kind(original)?;
    validate_node_kind(next)?;
    if !inode_publication_attributes_allowed(
        inode,
        &original.stats,
        &next.stats,
        matches!(original.data, NodeData::File(_)),
        matches!(next.data, NodeData::File(_)),
    ) {
        return Err(invalid_namespace(
            "inode publication changes structural attributes",
        ));
    }
    Ok(())
}

/// Production eligibility decision; layout validation is performed separately.
fn inode_publication_attributes_allowed(
    inode: InodeId,
    original: &Stats,
    next: &Stats,
    original_file: bool,
    next_file: bool,
) -> bool {
    inode != 0
        && original_file
        && next_file
        && original.ino == inode
        && next.ino == inode
        && original.mode & S_IFMT == S_IFREG
        && next.mode & S_IFMT == S_IFREG
        && original.dev == next.dev
        && original.mode == next.mode
        && original.nlink == next.nlink
        && original.uid == next.uid
        && original.gid == next.gid
        && original.rdev == next.rdev
        && original.blksize == next.blksize
        && original.atime_ms == next.atime_ms
        && original.birthtime_ms == next.birthtime_ms
}

/// Persisted concurrent mode and, for MRC2, its physical backing authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrentModeState {
    Legacy,
    Mrc1,
    Mrc2(ConcurrentBackingId),
}

/// Result of an explicit block-store reconciliation pass.
///
/// Reconciliation is deliberately separate from filesystem shutdown. A
/// coordinator must hold the provider lease, derive all authoritative roots,
/// and supply a grace period long enough to protect blocks from an in-flight
/// or ambiguous publication in another process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BlockReconcileReport {
    pub scanned: u64,
    pub protected: u64,
    pub recent: u64,
    pub deleted: u64,
}

/// A provider-enforced, volume-wide single-writer lease. Provider transactions
/// must validate the fence AND expiry, including during renewal/publication.
/// Acquiring after expiry increments the persisted fence; stale owners must
/// never publish even if they resume after a long pause. Time is determined
/// by the provider, not supplied by a requesting client's wall clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterLease {
    pub owner: String,
    pub fence: u64,
    pub expires_at_ms: u64,
}

/// The exact block store whose flush a cooperating metadata provider can
/// perform. Hold the open instance alive across an asynchronous handoff.
/// Two opens of the same path must never match just because their IDs do.
pub struct BlockFlushTarget(std::sync::Arc<dyn std::any::Any + Send + Sync>);

impl BlockFlushTarget {
    pub fn new<T: Send + Sync + 'static>(store: std::sync::Arc<T>) -> Self {
        Self(store)
    }

    pub fn matches<T: Send + Sync + 'static>(&self, store: &T) -> bool {
        self.0
            .downcast_ref::<T>()
            .is_some_and(|p| std::ptr::eq(p, store))
    }
}

/// A block barrier that also flushed the metadata store and checked its
/// exact writer token. Only the same open metadata instance can accept it.
/// Never cache or reuse a completion across syncs.
pub struct FencedBlockFlush {
    pub target: BlockFlushTarget,
    pub lease: WriterLease,
}

/// A metadata store that can check the exact live writer token and flush
/// the underlying file in one transaction without extending the lease.
#[async_trait]
pub trait FencedMetadataFlush: Send + Sync {
    /// Did this very block flush also perform this instance's metadata
    /// barrier and validate the exact live token? A wrapper that has
    /// additional work to do must leave this disabled.
    fn confirms_flush(&self, _completed: &FencedBlockFlush, _lease: &WriterLease) -> bool {
        false
    }

    /// Return true only after the same durability checks and barrier as
    /// `MetadataStore::flush`, with the owner, fence and expiry still valid.
    /// Return false for a stale token so the coordinator can renew or
    /// recover it. Report any storage or barrier failure as an error.
    async fn flush_if_current(&self, lease: std::sync::Arc<WriterLease>) -> Result<bool>;

    /// Optionally perform both barriers in a single worker job. Return
    /// true only for the exact block store, after its normal flush and
    /// then a successful `flush_if_current`. False asks the caller to run
    /// both barriers separately. Never turn a storage error into a retry.
    async fn flush_pair_if_current(
        &self,
        _lease: std::sync::Arc<WriterLease>,
        _blocks: BlockFlushTarget,
    ) -> Result<bool> {
        Ok(false)
    }
}

#[async_trait]
pub trait MetadataStore: Send + Sync {
    /// Optional alternative to a forced lease renewal followed by flush.
    /// Blocks must still be flushed first.
    fn fenced_flush(&self) -> Option<&dyn FencedMetadataFlush> {
        None
    }

    /// Whether computing record deltas is useful for this provider.
    fn prefers_incremental_publication(&self) -> bool {
        false
    }

    /// False for volatile stores; never advertise durable commits for memfs.
    fn durable(&self) -> bool;
    async fn load(&self) -> Result<LoadedMetadata>;
    /// Inspect MRC4 separately so existing concurrent-mode consumers remain compatible.
    async fn inode_mode_state(&self) -> Result<Option<InodeModeState>> {
        Ok(None)
    }
    /// Explicit offline enrollment of initialized same-backing MRC2 metadata.
    /// Atomically fence old publishers and create a complete node guard for every inode.
    /// Advance structural generation and store `encode_inode_namespace`'s envelope
    /// together: cached old readers must observe a changed revision and fail decoding.
    async fn prepare_inode_mode(
        &self,
        _backing: ConcurrentBackingId,
        _expected_revision: u64,
    ) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Fresh coherent authority, namespace and complete guard-version read.
    async fn load_inode_snapshot(
        &self,
        _backing: ConcurrentBackingId,
    ) -> Result<InodeMetadataSnapshot> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Read authority, structural generation and complete inode guard atomically.
    /// Missing guards and malformed records must never fall back to stale base nodes.
    async fn load_inode(
        &self,
        _backing: ConcurrentBackingId,
        _inode: InodeId,
    ) -> Result<LoadedInode> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Omit payload only after a fresh exact version and authority check.
    /// This token check does not audit out-of-band payload edits that leave the
    /// version unchanged; unconditional `load_inode` remains the full read path.
    async fn load_inode_if_changed(
        &self,
        backing: ConcurrentBackingId,
        inode: InodeId,
        _known: Option<InodeVersion>,
    ) -> Result<Option<LoadedInode>> {
        Ok(Some(self.load_inode(backing, inode).await?))
    }
    /// Atomically validate exact MRC4 mode/backing and inode version, then update
    /// only that complete inode guard. Structural publication must conflict with
    /// this transaction; unrelated inode publications must not share a write key.
    /// Validate the old/new node with `validate_inode_publication`; flush immutable
    /// bytes first. EAGAIN denotes only a proven conflict with no commit.
    async fn publish_inode_if_version(
        &self,
        _backing: ConcurrentBackingId,
        _inode: InodeId,
        _expected: InodeVersion,
        _node: NodeMetadata,
    ) -> Result<InodeVersion> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Validate exact authority, generation and complete old inode-version map
    /// in one transaction, including guard membership/phantoms. Publish a valid
    /// namespace and reset all complete inode guards to revision zero under the
    /// next generation atomically. Lock/conflict protection must prevent an inode
    /// write from being folded away. Reject overflow and ambiguous commits.
    /// Always store the base namespace using `encode_inode_namespace`.
    async fn publish_structure_if_versions(
        &self,
        _backing: ConcurrentBackingId,
        _expected_generation: u64,
        _expected_inode_revisions: &BTreeMap<InodeId, u64>,
        _namespace: Namespace,
    ) -> Result<u64> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Read the current metadata, omitting its payload only when an exact,
    /// nonzero revision match proves the caller's validated namespace is current.
    /// Every namespace publication must increment the revision monotonically;
    /// revisions must never be reused, including after restore. An optimized
    /// implementation must make a fresh provider read and must not classify a
    /// missing, malformed, or different revision as unchanged.
    ///
    /// `None` means unchanged, not an uninitialized namespace. `Some` retains
    /// the validation requirements of `load`. The conservative default always
    /// loads the payload, so existing and injected providers keep their behavior.
    /// A revision check does not audit out-of-band payload edits that leave the
    /// revision unchanged; unconditional `load` remains the full read path.
    async fn load_if_changed(&self, _known_revision: u64) -> Result<Option<LoadedMetadata>> {
        Ok(Some(self.load().await?))
    }
    /// Inspect the persisted writer mode and bound block authority.
    async fn concurrent_mode_state(&self) -> Result<ConcurrentModeState> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("inspect concurrent metadata mode"))
    }
    /// Check an unclaimed Legacy volume for MRC2 enrollment without changing
    /// metadata. The provider's final conditional claim remains authoritative.
    async fn preflight_new_bound_mode(&self) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("preflight new bound metadata"))
    }
    /// Enter MRC2 only when metadata can bind writes to the supplied backing.
    async fn prepare_bound_concurrent_mode(&self, _backing: ConcurrentBackingId) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("prepare bound concurrent metadata"))
    }
    /// MRC3 authority is separate from MRC1/MRC2; unsupported implementations fail closed.
    async fn delegation_state(&self) -> Result<Option<DelegationState>> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Explicit offline enrollment. Bind the physical backing and unchanged initialized
    /// namespace, and fence every legacy publication path in the same transaction.
    async fn prepare_delegated_mode(
        &self,
        _backing: ConcurrentBackingId,
        _expected_revision: u64,
    ) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Claims and releases must complete the provider durability barrier before success.
    async fn checkout(&self, _request: &CheckoutRequest) -> Result<DirectoryGrant> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Validate backing, exact token, revision and complete old/new namespace delta
    /// atomically. Flush immutable bytes before invoking this operation.
    async fn publish_delegated(
        &self,
        _request: &DelegatedPublish,
        _namespace: Namespace,
    ) -> Result<u64> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// The caller must drain handles and flush before releasing. A provider rejects
    /// retained orphan provenance; an ambiguous barrier must retain authority.
    async fn checkin(&self, _request: &DelegatedCheckin) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    /// Explicit operator recovery fences the exact crashed grant and removes its
    /// anonymous orphan nodes in the same transaction, incrementing revision if needed.
    async fn recover(&self, _request: &DelegatedRecovery) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup))
    }
    async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease>;
    async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease>;
    async fn release_writer(&self, lease: &WriterLease) -> Result<()>;
    /// Atomically validate lease/revision and publish all namespace changes.
    /// Revision conflicts return EAGAIN; stale/expired fencing must fail closed.
    /// The driver must flush new blocks BEFORE publishing references to them.
    async fn publish(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64>;
    /// Publish metadata with a compare-and-swap bound to the supplied backing.
    /// A backing-authority mismatch returns `ESTALE`. `EAGAIN` is reserved for
    /// a known revision conflict where no commit occurred; ambiguous backend
    /// errors must remain errors and must not be classified as retryable conflicts.
    async fn publish_bound_if_revision(
        &self,
        _backing: ConcurrentBackingId,
        _expected_revision: u64,
        _namespace: Namespace,
    ) -> Result<u64> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("publish bound concurrent metadata"))
    }
    /// Migrate an MRC1 volume to MRC2 only after its referenced blocks are
    /// verified against the supplied authority and its revision is unchanged.
    async fn migrate_mrc1_to_bound_mode(
        &self,
        _backing: ConcurrentBackingId,
        _expected_revision: u64,
    ) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("migrate concurrent metadata mode"))
    }
    /// Check a fenced MRC1 volume for offline migration without changing
    /// metadata. This is advisory; the final revision CAS must recheck it.
    async fn preflight_mrc1_to_bound_mode(&self, _expected_revision: u64) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("preflight MRC1 metadata migration"))
    }
    /// Explicit operator-authorized recovery for an old SQLite MRC1 file that
    /// predates physical metadata stamps. Ordinary migration never calls this.
    /// The caller must assert that every writer is stopped and this is the sole
    /// authoritative metadata copy; the volume ID cannot prove uniqueness.
    async fn preflight_trusted_unstamped_mrc1(
        &self,
        _expected_revision: u64,
        _expected_volume: VolumeId,
    ) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("preflight trusted unstamped MRC1 metadata"))
    }
    /// Claim the checked physical metadata file and MRC2 mode in one provider
    /// CAS. The provider must recheck all preflight predicates at commit.
    /// The caller retains the offline-writer and sole-copy trust obligation.
    async fn migrate_trusted_unstamped_mrc1(
        &self,
        _backing: ConcurrentBackingId,
        _expected_revision: u64,
        _expected_volume: VolumeId,
    ) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("migrate trusted unstamped MRC1 metadata"))
    }
    /// Return true only when a successful `publish` already completes the
    /// provider's same durability/acknowledgement barrier as `flush` for the
    /// published metadata. The default is conservative for custom providers.
    /// This does not advertise host or cluster durability; `durable()` remains
    /// an independent caller assertion, and explicit `syncfs` still calls
    /// `flush`.
    fn publish_includes_flush_barrier(&self) -> bool {
        false
    }
    /// This metadata session can verify and flush the indicated block store
    /// immediately before its fenced publication.
    fn flushes_blocks_during_publish(&self, _target: &BlockFlushTarget) -> bool {
        false
    }

    /// Flush accepted blocks and publish the namespace in one provider call.
    /// Call only after draining any local queue paired with this session.
    async fn publish_with_block_flush(
        &self,
        _expected_revision: u64,
        _lease: &WriterLease,
        _namespace: Namespace,
    ) -> Result<u64> {
        Err(FsError::enotsup("combined block flush and publication"))
    }

    /// Publish an immutable candidate shared with the caller's pending cache.
    /// Has exactly the same fencing, atomicity and durability contract as
    /// `publish`. Stores may override this to avoid a full namespace clone;
    /// the compatibility default preserves existing implementations.
    async fn publish_shared(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        namespace: std::sync::Arc<Namespace>,
    ) -> Result<u64> {
        self.publish(expected_revision, lease, namespace.as_ref().clone())
            .await
    }
    /// Publish affected normalized records with the same atomic revision,
    /// fencing and block-before-reference contract as `publish`.
    ///
    /// The compatibility implementation reconstructs a complete candidate.
    /// It is not a scaling optimization. Incremental stores override this to
    /// update only affected rows in one fenced transaction. A conflict or an
    /// uncertain commit is returned to the caller; this method never retries.
    async fn publish_batch(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        batch: records::MetadataBatch,
    ) -> Result<u64> {
        batch.validate_keys()?;
        let loaded = self.load().await?;
        if loaded.revision != expected_revision {
            return Err(FsError::new(ErrorCode::Eagain).with_syscall("metadata batch"));
        }
        let candidate = batch.apply_to(loaded.namespace.as_ref())?;
        // The provider rechecks revision and lease atomically at commit;
        // the load above is not an authorization or publication boundary.
        self.publish(expected_revision, lease, candidate).await
    }
    /// Publish a driver-prepared candidate and its affected records together.
    /// The batch must describe exactly the changes from expected_revision to
    /// candidate. Incremental providers override this; snapshot providers use
    /// the supplied candidate without an extra load/reconstruction. The caller
    /// installs this candidate only after publication and flush succeed.
    async fn publish_incremental(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        candidate: std::sync::Arc<Namespace>,
        batch: records::MetadataBatch,
    ) -> Result<u64> {
        batch.validate_keys()?;
        self.publish_shared(expected_revision, lease, candidate)
            .await
    }
    /// Complete the store's durability barrier; errors must reach fsync callers.
    async fn flush(&self) -> Result<()>;
}

/// Copy `buffer.len()` bytes of an immutable block starting at `offset`.
pub fn copy_block_range(block: &[u8], offset: usize, buffer: &mut [u8]) -> Result<()> {
    let source = offset
        .checked_add(buffer.len())
        .and_then(|end| block.get(offset..end))
        .ok_or_else(|| {
            FsError::new(ErrorCode::Eio).with_message("block extent exceeds immutable block length")
        })?;
    buffer.copy_from_slice(source);
    Ok(())
}

/// A single immutable range and its exact destination in a caller's buffer.
pub struct BlockRead<'a> {
    pub id: &'a BlockId,
    pub offset: usize,
    pub buffer: &'a mut [u8],
}

/// An immutable, complete block. Holding this owner pins the bytes, even
/// if the entry leaves the cache or its file is removed.
#[derive(Debug, Clone)]
pub struct SharedBlock(pub std::sync::Arc<Vec<u8>>);

impl AsRef<[u8]> for SharedBlock {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

/// One immutable input to an optional grouped write. Borrowed data
/// remains valid until the call returns. A store may retain a shared
/// owner after cancellation, subject to its ordinary queue limits.
pub enum BlockInput<'a> {
    Borrowed(&'a [u8]),
    Shared(std::sync::Arc<Vec<u8>>),
}

impl AsRef<[u8]> for BlockInput<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Shared(bytes) => bytes,
        }
    }
}

/// A block store that can share an immutable cache allocation with
/// its write queue. The same durability, admission and error contracts
/// apply as for a normal put. A queue retaining a different capacity
/// must account for that capacity or copy only the visible bytes.
#[async_trait]
pub trait SharedBlockWriter: Send + Sync {
    /// Whether to overlap preparations that replace the same file.
    /// Decline when a space limit may only fit the current version
    /// and one replacement. This is a scheduling hint. All writes
    /// still use the normal admission and durability checks.
    fn overlap_replacements(&self) -> bool {
        false
    }

    async fn put_shared(&self, bytes: &std::sync::Arc<Vec<u8>>) -> Result<BlockId>;

    /// Whether to prepare a batch. Stores may still decline individual
    /// groups, for example when the total would exceed their byte cap.
    fn accepts_batches(&self) -> bool {
        false
    }

    /// Optionally verify the current physical backing before uploading
    /// these complete blocks, in the same operation. A successful return
    /// of IDs has the same ordering and durability rules as try_put_batch.
    /// None means no blocks were submitted and the caller still needs to
    /// check the backing before using ordinary puts. Never retry a partial
    /// batch this way after an error.
    async fn try_put_verified_batch(
        &self,
        _expected: ConcurrentBackingId,
        _parts: &[BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        Ok(None)
    }

    /// Upload a batch needed by an explicit barrier or a full writeback
    /// budget. This is an urgency hint. The same durability and backing
    /// checks apply as for the ordinary batch methods.
    async fn try_put_barrier_batch(
        &self,
        expected: Option<ConcurrentBackingId>,
        parts: &[BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        match expected {
            Some(expected) => self.try_put_verified_batch(expected, parts).await,
            None => self.try_put_batch(parts).await,
        }
    }

    /// Optionally submit multiple complete blocks together. Return one
    /// durable ID per input in order, or None before submitting anything
    /// to let the caller use separate puts. On error some blocks may be
    /// stored, but callers may not publish a partial response.
    async fn try_put_batch(&self, _parts: &[BlockInput<'_>]) -> Result<Option<Vec<BlockId>>> {
        Ok(None)
    }
}

/// Optional companion to a buffering block store. An exclusive writer stages
/// a complete namespace before acknowledging a mutation. The base revision
/// remains the last remotely published revision across coalesced edits.
/// Recovery runs under a freshly acquired, provider-enforced writer lease.
/// A local stage does not satisfy a filesystem sync or publish any references.
#[async_trait]
pub trait NamespaceWriteback: Send + Sync {
    /// Optional background publication cadence. Explicit sync and shutdown
    /// must drain regardless of this value.
    fn publication_interval(&self) -> Option<Duration>;
    /// The staging store has no recovery journal to rebase when an older
    /// snapshot is published. Newer stages may use the previous remote
    /// revision until that publication is acknowledged. The filesystem must
    /// keep newer stages pending and call retire only once all are covered.
    fn supports_live_checkpoint(&self) -> bool {
        false
    }
    /// Replay pending edits or fail closed on a conflicting remote revision.
    /// Recovery may renew a long-running replay. Return the newest exact
    /// token to the mount even on failure so it can release the writer.
    async fn recover(
        &self,
        metadata: &dyn MetadataStore,
        lease: &mut WriterLease,
        ttl: Duration,
    ) -> Result<()>;
    /// Expedite and drain blocks before a paired metadata publication.
    /// True transfers the block barrier to the exact metadata session.
    async fn drain_for_publish(&self, _metadata: &dyn MetadataStore) -> Result<bool> {
        Ok(false)
    }

    /// Replace the pending candidate only after all its blocks have been
    /// accepted at the selected durability level.
    async fn stage(&self, expected_revision: u64, candidate: &Namespace) -> Result<()>;
    /// Called only after the remote block and metadata barriers both succeed.
    async fn retire(&self, expected_revision: u64, candidate: &Namespace) -> Result<()>;
}

#[async_trait]
pub trait BlockStore: Send + Sync {
    /// Scoped caches can be bound to one immutable repository identity.
    /// Wrappers around such a store must forward the binding. This is an
    /// additional constraint, never a substitute for backing verification.
    fn repository_id(&self) -> Option<&str> {
        None
    }

    /// True iff every successful put returns 'b' followed by the lower-case
    /// SHA-256 hex digest of its input. Buffering adapters need this contract
    /// to compute a final immutable ID before contacting the backing store.
    fn uses_sha256_block_ids(&self) -> bool {
        false
    }
    /// A buffering adapter may couple its payload queue to the exclusive
    /// filesystem's pending namespace. Transparent wrappers must forward it.
    fn namespace_writeback(&self) -> Option<&dyn NamespaceWriteback> {
        None
    }
    /// Allow a paired metadata store to run this exact store's flush.
    /// A wrapper may delegate only if it forwards flush unconditionally
    /// without additional work, error handling or instrumentation.
    fn flush_target(&self) -> Option<BlockFlushTarget> {
        None
    }

    /// Identify a provider that can flush blocks on its matching metadata
    /// publication. Wrappers may forward this only when this does not skip
    /// their own required durability work.
    fn publish_flush_target(&self) -> Option<BlockFlushTarget> {
        None
    }

    /// Run the full block flush, then verify the backing if requested.
    /// A store with a paired metadata provider may include the result of
    /// its fenced metadata barrier, performed last. Returning None after
    /// a successful flush leaves that separate barrier to the caller.
    /// Never return success on an unconfirmed block or identity check.
    async fn flush_for_commit(
        &self,
        expected: Option<ConcurrentBackingId>,
    ) -> Result<Option<FencedBlockFlush>> {
        self.flush().await?;
        if let Some(expected) = expected {
            self.verify_concurrent_backing(expected).await?;
        }
        Ok(None)
    }

    /// Optional support for sharing the caller's immutable allocation.
    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        None
    }
    fn durable(&self) -> bool;
    /// Establish and return the stable identity of this shared block authority.
    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("prepare concurrent backing"))
    }
    /// Verify that the block authority still has the expected stable identity.
    async fn verify_concurrent_backing(&self, _expected: ConcurrentBackingId) -> Result<()> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("verify concurrent backing"))
    }
    /// Read migration data without trusting a provider's potentially stale cache.
    async fn get_for_migration(&self, _id: &BlockId) -> Result<Vec<u8>> {
        Err(FsError::new(ErrorCode::Enotsup).with_syscall("read block for migration"))
    }
    /// Store immutable bytes; an existing identity may only name identical
    /// bytes. No caller can overwrite data referenced by an older layout.
    async fn put(&self, bytes: &[u8]) -> Result<BlockId>;
    /// True only if every successful `put` already satisfies the block
    /// publication barrier. A buffering wrapper must make its own guarantee.
    /// This is independent of `durable()`. Explicit syncs still call `flush`.
    fn put_includes_flush_barrier(&self) -> bool {
        false
    }
    async fn get(&self, id: &BlockId) -> Result<Vec<u8>>;
    /// Try to pin a short sequence of whole blocks from memory. Return
    /// one owner for each extent in order, with exactly its byte length.
    /// For a miss or partial block, return None without starting I/O.
    fn try_share_blocks(&self, _extents: &[BlockExtent]) -> Option<Vec<SharedBlock>> {
        None
    }
    /// Fill `buffer` from block `id` starting at byte `offset`, failing with
    /// `EIO` when the range is outside the immutable block. The default
    /// fetches the whole block; stores that already hold the bytes override
    /// it so a small read does not allocate and copy an entire chunk.
    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        let bytes = self.get(id).await?;
        copy_block_range(&bytes, offset, buffer)
    }
    /// Preferred number of ranges per provider call. Keep the single-range
    /// path for caches and stores that cannot amortize work across ranges.
    fn read_batch_size(&self) -> usize {
        1
    }
    /// Equivalent to calling `read_into` for each range. On failure the
    /// caller must disregard all output, including earlier ranges.
    async fn read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        for read in reads {
            self.read_into(read.id, read.offset, read.buffer).await?;
        }
        Ok(())
    }
    /// Barrier covering prior successful puts before metadata publication.
    async fn flush(&self) -> Result<()>;
    /// Only the coordinator may reclaim blocks proven unreachable from every
    /// live/persisted layout and in-flight write. This is not implicit on close.
    async fn delete(&self, id: &BlockId) -> Result<()>;

    /// Reconcile provider-owned immutable blocks against authoritative live
    /// roots. Providers that cannot enumerate their scoped objects must fail
    /// closed with `ENOTSUP`; callers must not infer cleanup from a successful
    /// filesystem shutdown. The grace period protects newly uploaded blocks
    /// whose metadata publication outcome is still ambiguous.
    async fn reconcile(
        &self,
        _live: &BTreeSet<BlockId>,
        _grace: Duration,
    ) -> Result<BlockReconcileReport> {
        Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("reconcile blocks")
            .with_message("block provider does not expose scoped reconciliation"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunking::ChunkerConfig;
    use crate::types::{S_IFDIR, S_IFREG};

    fn fixed_chunker(size: u64) -> ChunkerConfig {
        ChunkerConfig {
            algorithm: "fixed-size".to_owned(),
            version: 1,
            parameters: BTreeMap::from([("chunk_size".to_owned(), size)]),
        }
    }

    #[test]
    fn concurrent_backing_id_requires_canonical_nonzero_hex() {
        let bytes = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xff, 0x10, 0x32, 0x54, 0x76, 0x98,
            0xba, 0xdc,
        ];
        let id = ConcurrentBackingId::from_bytes(bytes).unwrap();
        assert_eq!(id.to_hex(), "0123456789abcdefff1032547698badc");
        assert_eq!(ConcurrentBackingId::from_hex(&id.to_hex()).unwrap(), id);
        assert_eq!(id.as_bytes(), bytes);
        assert!(ConcurrentBackingId::from_bytes([0; 16]).is_err());
        for bad in [
            "00000000000000000000000000000000",
            "AB",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "gggggggggggggggggggggggggggggggg",
        ] {
            assert_eq!(
                ConcurrentBackingId::from_hex(bad).unwrap_err().code,
                ErrorCode::Einval
            );
        }
    }

    fn stats(ino: u64, mode: u32, nlink: u64, size: u64) -> Stats {
        Stats {
            dev: 1,
            ino,
            mode,
            nlink,
            uid: 1000,
            gid: 1000,
            rdev: 0,
            size,
            blksize: 4096,
            blocks: size.div_ceil(512),
            atime_ms: 1,
            mtime_ms: 1,
            ctime_ms: 1,
            birthtime_ms: 1,
        }
    }

    fn file_layout(extents: Vec<BlockExtent>) -> FileLayout {
        FileLayout {
            chunker: fixed_chunker(4096),
            extents,
        }
    }

    pub(crate) fn valid_namespace() -> Namespace {
        Namespace {
            format_version: NAMESPACE_FORMAT_VERSION,
            root: 1,
            next_inode: 3,
            default_uid: 1000,
            default_gid: 1000,
            umask: 0o022,
            default_chunker: fixed_chunker(4096),
            nodes: BTreeMap::from([
                (
                    1,
                    NodeMetadata {
                        stats: stats(1, S_IFDIR | 0o755, 2, 0),
                        data: NodeData::Directory {
                            entries: vec![DirectoryEntry {
                                name: "file".to_owned(),
                                inode: 2,
                            }],
                        },
                    },
                ),
                (
                    2,
                    NodeMetadata {
                        stats: stats(2, S_IFREG | 0o644, 1, 3),
                        data: NodeData::File(file_layout(vec![BlockExtent {
                            file_offset: 0,
                            block: BlockId("missing-is-okay".to_owned()),
                            block_offset: 0,
                            length: 3,
                        }])),
                    },
                ),
            ])
            .into(),
        }
    }

    #[test]
    fn inode_snapshot_requires_complete_versions_and_nonzero_generation() {
        let mut snapshot = InodeMetadataSnapshot {
            structural_generation: 1,
            namespace: valid_namespace(),
            inode_revisions: BTreeMap::from([(1, 0), (2, 7)]),
        };
        snapshot.validate().unwrap();
        snapshot.inode_revisions.remove(&2);
        assert!(snapshot.validate().is_err());
        snapshot.inode_revisions.insert(3, 0);
        assert!(snapshot.validate().is_err());
        snapshot.inode_revisions = BTreeMap::from([(1, 0), (2, 7)]);
        snapshot.structural_generation = 0;
        assert!(snapshot.validate().is_err());
    }

    #[test]
    fn inode_namespace_envelope_fences_plain_namespace_readers() {
        let namespace = valid_namespace();
        let encoded = encode_inode_namespace(&namespace).unwrap();
        let decoded = decode_inode_namespace(&encoded).unwrap();
        assert_eq!(decoded.nodes, namespace.nodes);
        assert_eq!(decoded.root, namespace.root);
        assert_eq!(decoded.next_inode, namespace.next_inode);
        assert_eq!(
            serde_json::to_value(decoded).unwrap(),
            serde_json::to_value(&namespace).unwrap()
        );
        assert!(serde_json::from_slice::<Namespace>(&encoded).is_err());
        assert!(decode_inode_namespace(&serde_json::to_vec(&namespace).unwrap()).is_err());
        let mut malformed: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        malformed["format"] = serde_json::json!("MRC5");
        assert!(decode_inode_namespace(&serde_json::to_vec(&malformed).unwrap()).is_err());
        malformed["format"] = serde_json::json!("MRC4");
        malformed["unknown"] = serde_json::json!(true);
        assert!(decode_inode_namespace(&serde_json::to_vec(&malformed).unwrap()).is_err());
        malformed.as_object_mut().unwrap().remove("unknown");
        malformed["namespace"]["root"] = serde_json::json!(0);
        assert!(decode_inode_namespace(&serde_json::to_vec(&malformed).unwrap()).is_err());
    }

    #[test]
    fn inode_publication_accepts_content_and_rejects_structural_changes() {
        let original = valid_namespace().nodes.remove(&2).unwrap();
        let mut next = original.clone();
        next.stats.size = 8;
        next.stats.blocks = 2;
        next.stats.mtime_ms = 3;
        next.stats.ctime_ms = 4;
        validate_inode_publication(2, &original, &next).unwrap();
        for field in 0..11 {
            let mut hostile = next.clone();
            match field {
                0 => hostile.stats.dev += 1,
                1 => hostile.stats.ino += 1,
                2 => hostile.stats.mode ^= 0o100,
                3 => hostile.stats.nlink += 1,
                4 => hostile.stats.uid += 1,
                5 => hostile.stats.gid += 1,
                6 => hostile.stats.rdev += 1,
                7 => hostile.stats.blksize += 1,
                8 => hostile.stats.atime_ms += 1,
                9 => hostile.stats.birthtime_ms += 1,
                _ => hostile.stats.mode = S_IFDIR | 0o755,
            }
            assert!(validate_inode_publication(2, &original, &hostile).is_err());
        }
        let directory = valid_namespace().nodes.remove(&1).unwrap();
        assert!(validate_inode_publication(1, &directory, &directory).is_err());
        next.stats.size = 1;
        assert!(validate_inode_publication(2, &original, &next).is_err());
        assert!(validate_inode_publication(0, &original, &original).is_err());
    }

    fn assert_error_code<T>(result: Result<T>, expected: ErrorCode) {
        match result {
            Ok(_) => panic!("expected {expected:?}"),
            Err(error) => assert_eq!(error.code, expected),
        }
    }

    #[test]
    fn accepts_valid_namespace_hardlinked_files_and_unlinked_orphans() {
        let mut namespace = valid_namespace();
        let root = namespace.nodes.get_mut(&1).unwrap();
        if let NodeData::Directory { entries } = &mut root.data {
            entries.push(DirectoryEntry {
                name: "alias".to_owned(),
                inode: 2,
            });
        }
        namespace.nodes.get_mut(&1).unwrap().stats.nlink = 2;
        namespace.nodes.get_mut(&2).unwrap().stats.nlink = 2;
        namespace.next_inode = 4;
        namespace.nodes.insert(
            3,
            NodeMetadata {
                stats: stats(3, S_IFREG | 0o600, 0, 0),
                data: NodeData::File(file_layout(Vec::new())),
            },
        );
        assert!(namespace.validate().is_ok());
    }

    #[test]
    fn loaded_metadata_validation_fails_closed_and_preserves_future_version_signal() {
        assert_error_code(
            LoadedMetadata {
                revision: 1,
                namespace: None,
            }
            .validate(),
            ErrorCode::Einval,
        );
        assert_error_code(
            LoadedMetadata {
                revision: 0,
                namespace: Some(valid_namespace()),
            }
            .validate(),
            ErrorCode::Einval,
        );
        assert!(
            LoadedMetadata {
                revision: 0,
                namespace: None,
            }
            .validate()
            .is_ok()
        );

        let mut malformed = valid_namespace();
        malformed.root = 99;
        assert_error_code(
            (LoadedMetadata {
                revision: 1,
                namespace: Some(malformed),
            })
            .validate(),
            ErrorCode::Einval,
        );

        let mut future = valid_namespace();
        future.format_version = NAMESPACE_FORMAT_VERSION + 1;
        assert_error_code(
            (LoadedMetadata {
                revision: 1,
                namespace: Some(future),
            })
            .validate(),
            ErrorCode::Enotsup,
        );
    }

    #[test]
    fn rejects_versions_root_and_inode_kind_mismatches() {
        let mut future = valid_namespace();
        future.format_version = NAMESPACE_FORMAT_VERSION + 1;
        assert_error_code(future.validate(), ErrorCode::Enotsup);

        let mut legacy = valid_namespace();
        legacy.format_version = 0;
        assert_error_code(legacy.validate(), ErrorCode::Einval);

        let mut missing_root = valid_namespace();
        missing_root.root = 99;
        assert_error_code(missing_root.validate(), ErrorCode::Einval);

        let mut non_directory_root = valid_namespace();
        non_directory_root.nodes.get_mut(&1).unwrap().stats.mode = S_IFREG | 0o755;
        assert_error_code(non_directory_root.validate(), ErrorCode::Einval);

        let mut wrong_inode = valid_namespace();
        wrong_inode.nodes.get_mut(&2).unwrap().stats.ino = 99;
        assert_error_code(wrong_inode.validate(), ErrorCode::Einval);

        let mut wrong_kind = valid_namespace();
        wrong_kind.nodes.get_mut(&2).unwrap().stats.mode = S_IFDIR | 0o644;
        assert_error_code(wrong_kind.validate(), ErrorCode::Einval);
    }

    #[test]
    fn rejects_invalid_names_missing_references_and_directory_graphs() {
        for name in ["", ".", "..", "a/b", "a\0b"] {
            let mut namespace = valid_namespace();
            if let NodeData::Directory { entries } = &mut namespace.nodes.get_mut(&1).unwrap().data
            {
                entries[0].name = name.to_owned();
            }
            assert_error_code(namespace.validate(), ErrorCode::Einval);
        }

        let mut duplicate = valid_namespace();
        if let NodeData::Directory { entries } = &mut duplicate.nodes.get_mut(&1).unwrap().data {
            entries.push(DirectoryEntry {
                name: "file".to_owned(),
                inode: 2,
            });
        }
        assert_error_code(duplicate.validate(), ErrorCode::Einval);

        let mut missing = valid_namespace();
        if let NodeData::Directory { entries } = &mut missing.nodes.get_mut(&1).unwrap().data {
            entries[0].inode = 99;
        }
        assert_error_code(missing.validate(), ErrorCode::Einval);

        let mut hard_linked_directory = valid_namespace();
        hard_linked_directory.nodes.insert(
            3,
            NodeMetadata {
                stats: stats(3, S_IFDIR | 0o755, 2, 0),
                data: NodeData::Directory { entries: vec![] },
            },
        );
        hard_linked_directory.next_inode = 4;
        if let NodeData::Directory { entries } =
            &mut hard_linked_directory.nodes.get_mut(&1).unwrap().data
        {
            entries.push(DirectoryEntry {
                name: "dir-a".to_owned(),
                inode: 3,
            });
            entries.push(DirectoryEntry {
                name: "dir-b".to_owned(),
                inode: 3,
            });
        }
        hard_linked_directory.nodes.get_mut(&1).unwrap().stats.nlink = 4;
        assert_error_code(hard_linked_directory.validate(), ErrorCode::Einval);

        let mut cycle = valid_namespace();
        cycle.nodes.insert(
            3,
            NodeMetadata {
                stats: stats(3, S_IFDIR | 0o755, 2, 0),
                data: NodeData::Directory {
                    entries: vec![DirectoryEntry {
                        name: "back".to_owned(),
                        inode: 1,
                    }],
                },
            },
        );
        cycle.next_inode = 4;
        if let NodeData::Directory { entries } = &mut cycle.nodes.get_mut(&1).unwrap().data {
            entries.push(DirectoryEntry {
                name: "cycle".to_owned(),
                inode: 3,
            });
        }
        cycle.nodes.get_mut(&1).unwrap().stats.nlink = 3;
        assert_error_code(cycle.validate(), ErrorCode::Einval);
    }

    #[test]
    fn three_directory_topology_matches_rooted_tree_for_all_edge_sets() {
        for mask in 0..(1_u16 << 9) {
            let edges = std::array::from_fn(|bit| (mask & (1 << bit)) != 0);
            let namespace = three_directory_topology(edges);
            let accepted = namespace.validate().is_ok();
            assert_eq!(
                accepted,
                is_three_directory_rooted_tree(edges),
                "three-directory edge mask {mask:#011b}"
            );
        }
    }

    fn four_directory_topology(mask: u16) -> Namespace {
        let mut nodes = BTreeMap::new();
        let names = ["first", "second", "third", "fourth"];
        for parent in 0..4 {
            let entries: Vec<_> = (0..4)
                .filter(|&child| mask & (1 << (parent * 4 + child)) != 0)
                .map(|child| DirectoryEntry {
                    name: names[child].to_owned(),
                    inode: child as u64 + 1,
                })
                .collect();
            let inode = parent as u64 + 1;
            nodes.insert(
                inode,
                NodeMetadata {
                    stats: stats(inode, S_IFDIR | 0o755, 2 + entries.len() as u64, 0),
                    data: NodeData::Directory { entries },
                },
            );
        }
        Namespace {
            format_version: NAMESPACE_FORMAT_VERSION,
            root: 1,
            next_inode: 5,
            default_uid: 0,
            default_gid: 0,
            umask: 0o022,
            default_chunker: fixed_chunker(4096),
            nodes: nodes.into(),
        }
    }

    fn four_directory_rooted_tree_oracle(mask: u16) -> bool {
        let edge = |parent: usize, child: usize| mask & (1 << (parent * 4 + child)) != 0;
        for child in 0..4 {
            let parents = (0..4).filter(|&parent| edge(parent, child)).count();
            if parents != usize::from(child != 0) {
                return false;
            }
        }

        // Transitive closure is independent of the validator's stack walk.
        let mut reaches = [[false; 4]; 4];
        for (parent, row) in reaches.iter_mut().enumerate() {
            row[parent] = true;
            for (child, reachable) in row.iter_mut().enumerate() {
                *reachable |= edge(parent, child);
            }
        }
        for middle in 0..4 {
            for parent in 0..4 {
                for child in 0..4 {
                    reaches[parent][child] |= reaches[parent][middle] && reaches[middle][child];
                }
            }
        }
        reaches[0].into_iter().all(|reachable| reachable)
    }

    #[test]
    fn four_directory_topology_matches_rooted_tree_for_all_edge_sets() {
        let mut accepted_count = 0;
        for mask in u16::MIN..=u16::MAX {
            let accepted = four_directory_topology(mask).validate().is_ok();
            assert_eq!(
                accepted,
                four_directory_rooted_tree_oracle(mask),
                "four-directory edge mask {mask:#018b}"
            );
            accepted_count += usize::from(accepted);
        }
        assert_eq!(accepted_count, 16);
    }

    #[test]
    fn directory_link_counts_match_independent_integer_oracle() {
        for is_root in [false, true] {
            for parents in [0, 1, 2, u64::MAX] {
                for children in [0, 1, u64::MAX - 2, u64::MAX - 1, u64::MAX] {
                    for nlink in [0, 1, 2, 3, u64::MAX] {
                        let expected = if (is_root && parents != 0) || (!is_root && parents != 1) {
                            Err(ErrorCode::Einval)
                        } else if u128::from(children) + 2 > u128::from(u64::MAX) {
                            Err(ErrorCode::Eoverflow)
                        } else if u128::from(nlink) != u128::from(children) + 2 {
                            Err(ErrorCode::Einval)
                        } else {
                            Ok(())
                        };
                        let observed =
                            validate_directory_link_counts(is_root, parents, children, nlink)
                                .map_err(|error| error.code);
                        assert_eq!(
                            observed, expected,
                            "root={is_root}, parents={parents}, children={children}, nlink={nlink}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn validates_directory_nlinks_and_orphan_policy() {
        let mut child = valid_namespace();
        child.nodes.insert(
            3,
            NodeMetadata {
                stats: stats(3, S_IFDIR | 0o755, 2, 0),
                data: NodeData::Directory { entries: vec![] },
            },
        );
        child.next_inode = 4;
        if let NodeData::Directory { entries } = &mut child.nodes.get_mut(&1).unwrap().data {
            entries.push(DirectoryEntry {
                name: "child".to_owned(),
                inode: 3,
            });
        }
        child.nodes.get_mut(&1).unwrap().stats.nlink = 3;
        assert!(child.validate().is_ok());

        child.nodes.get_mut(&3).unwrap().stats.nlink = 1;
        assert_error_code(child.validate(), ErrorCode::Einval);

        let mut orphan = valid_namespace();
        orphan.next_inode = 4;
        orphan.nodes.insert(
            3,
            NodeMetadata {
                stats: stats(3, S_IFREG | 0o600, 1, 0),
                data: NodeData::File(file_layout(Vec::new())),
            },
        );
        assert_error_code(orphan.validate(), ErrorCode::Einval);
    }

    #[test]
    fn validates_chunkers_and_extent_ranges_without_fetching_blocks() {
        let mut empty = valid_namespace();
        let file = empty.nodes.get_mut(&2).unwrap();
        file.stats.size = 0;
        file.stats.blocks = 0;
        file.data = NodeData::File(file_layout(Vec::new()));
        assert!(empty.validate().is_ok());

        for second_offset in [1, 2] {
            let mut multi_extent = valid_namespace();
            multi_extent.nodes.get_mut(&2).unwrap().data = NodeData::File(file_layout(vec![
                BlockExtent {
                    file_offset: 0,
                    block: BlockId("first".into()),
                    block_offset: 0,
                    length: 1,
                },
                BlockExtent {
                    file_offset: second_offset,
                    block: BlockId("second".into()),
                    block_offset: 0,
                    length: 1,
                },
            ]));
            assert!(multi_extent.validate().is_ok());
        }

        let mut zero_chunker = valid_namespace();
        zero_chunker
            .default_chunker
            .parameters
            .insert("chunk_size".into(), 0);
        assert_error_code(zero_chunker.validate(), ErrorCode::Einval);

        let mut future_chunker = valid_namespace();
        future_chunker.nodes.get_mut(&2).unwrap().data = NodeData::File(FileLayout {
            chunker: ChunkerConfig {
                algorithm: "fixed-size".into(),
                version: 2,
                parameters: BTreeMap::from([("chunk_size".into(), 4096)]),
            },
            extents: vec![],
        });
        assert_error_code(future_chunker.validate(), ErrorCode::Enotsup);

        let cases = [
            (
                vec![BlockExtent {
                    file_offset: 0,
                    block: BlockId("b".into()),
                    block_offset: 0,
                    length: 0,
                }],
                3,
                ErrorCode::Einval,
            ),
            (
                vec![
                    BlockExtent {
                        file_offset: 0,
                        block: BlockId("a".into()),
                        block_offset: 0,
                        length: 2,
                    },
                    BlockExtent {
                        file_offset: 1,
                        block: BlockId("b".into()),
                        block_offset: 0,
                        length: 1,
                    },
                ],
                3,
                ErrorCode::Einval,
            ),
            (
                vec![BlockExtent {
                    file_offset: 2,
                    block: BlockId("b".into()),
                    block_offset: 0,
                    length: 2,
                }],
                3,
                ErrorCode::Einval,
            ),
            (
                vec![BlockExtent {
                    file_offset: u64::MAX,
                    block: BlockId("b".into()),
                    block_offset: 0,
                    length: 1,
                }],
                u64::MAX,
                ErrorCode::Eoverflow,
            ),
            (
                vec![BlockExtent {
                    file_offset: 0,
                    block: BlockId("b".into()),
                    block_offset: u64::MAX,
                    length: 1,
                }],
                1,
                ErrorCode::Eoverflow,
            ),
        ];
        for (extents, size, error) in cases {
            let mut namespace = valid_namespace();
            let file = namespace.nodes.get_mut(&2).unwrap();
            file.stats.size = size;
            file.data = NodeData::File(file_layout(extents));
            assert_error_code(namespace.validate(), error);
        }
    }

    #[test]
    fn three_extents_are_checked_through_namespace_validation() {
        let mut namespace = valid_namespace();
        let file = namespace.nodes.get_mut(&2).unwrap();
        file.stats.size = 7;
        file.data = NodeData::File(file_layout(vec![
            BlockExtent {
                file_offset: 0,
                block: BlockId("first".into()),
                block_offset: 0,
                length: 2,
            },
            BlockExtent {
                file_offset: 2,
                block: BlockId("second".into()),
                block_offset: 0,
                length: 2,
            },
            BlockExtent {
                file_offset: 5,
                block: BlockId("third".into()),
                block_offset: 0,
                length: 2,
            },
        ]));
        assert!(namespace.validate().is_ok()); // Third extent follows a sparse gap.

        let NodeData::File(layout) = &mut namespace.nodes.get_mut(&2).unwrap().data else {
            panic!("expected file layout");
        };
        layout.extents[2].file_offset = 4;
        assert!(namespace.validate().is_ok()); // Third extent starts at the prior end.

        let NodeData::File(layout) = &mut namespace.nodes.get_mut(&2).unwrap().data else {
            panic!("expected file layout");
        };
        layout.extents[2].file_offset = 3;
        assert_error_code(namespace.validate(), ErrorCode::Einval);

        let NodeData::File(layout) = &mut namespace.nodes.get_mut(&2).unwrap().data else {
            panic!("expected file layout");
        };
        layout.extents[2].file_offset = 5;
        layout.extents[2].block_offset = u64::MAX;
        assert_error_code(namespace.validate(), ErrorCode::Eoverflow);

        let NodeData::File(layout) = &mut namespace.nodes.get_mut(&2).unwrap().data else {
            panic!("expected file layout");
        };
        layout.extents[2].block_offset = 0;
        layout.extents[2].length = 3;
        assert_error_code(namespace.validate(), ErrorCode::Einval);
    }

    #[test]
    fn rejects_next_inode_collisions_and_inode_space_exhaustion() {
        let mut collision = valid_namespace();
        collision.next_inode = 2;
        assert_error_code(collision.validate(), ErrorCode::Einval);

        let mut exhausted = valid_namespace();
        exhausted.nodes.insert(
            u64::MAX,
            NodeMetadata {
                stats: stats(u64::MAX, S_IFREG | 0o600, 0, 0),
                data: NodeData::File(file_layout(Vec::new())),
            },
        );
        exhausted.next_inode = u64::MAX;
        assert_error_code(exhausted.validate(), ErrorCode::Eoverflow);
    }
}
