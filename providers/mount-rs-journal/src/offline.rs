//! Blocking utilities for **stopped** volumes. Each operation creates a
//! new private directory under a trusted parent. Use an unpublished staging
//! name and promote it only after success. The caller owns any staging
//! directory left after an error. No operation removes or replaces a source.
//!
//! Copies preserve revisions, fence counters, inode numbers, attributes,
//! links and sparse layouts. A new volume ID invalidates cached block IDs.
use crate::{
    blocks::Pack,
    disk::{self, Access, Files},
    invalid,
    log::Journal,
    metadata::{Authority, State},
    overflow,
};
use mount_rs_core::{
    ErrorCode, FsError, Result,
    storage::{BlockId, LoadedMetadata, NodeData, records::VolumeRecord},
};
use std::{collections::BTreeMap, path::Path};

#[derive(Debug, serde::Serialize)]
pub struct CopyReport {
    /// New volume identity suitable for the destination's expected_volume_id.
    pub volume_id: String,
    pub blocks: usize,
    pub payload_bytes: u64,
    pub revision: u64,
    pub fence: u64,
}

fn inspect(dir: &Path) -> Result<(Pack, State)> {
    let files = Files::open(dir, Access::Inspect)?;
    let pack = Pack::open(files.directory.clone(), files.blocks, files.access, None)?;
    let log = Journal::open(files.directory, files.metadata, files.access, &pack)?;
    if log.state.auth.holder.is_some() {
        return Err(FsError::new(ErrorCode::Ebusy)
            .with_message("a cold copy requires a cleanly released writer"));
    }
    Ok((pack, log.state))
}

/// Identify a clean, stopped volume. The caller must establish which
/// drive owns it before recording this ID in the serving configuration.
pub fn volume_id(source: &Path) -> Result<[u8; 16]> {
    let (pack, _) = inspect(source)?;
    Ok(pack.volume)
}

/// Copy the reachable blocks of one stopped journal to a new journal.
/// Opens the source read-only and holds the volume lock through readback.
/// If recovery is needed, reopen and cleanly close the service first.
pub fn compact(source: &Path, staging: &Path) -> Result<CopyReport> {
    let (pack, state) = inspect(source)?;
    let parent = staging
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if parent
        .canonicalize()
        .map_err(disk::io)?
        .starts_with(source.canonicalize().map_err(disk::io)?)
    {
        return Err(
            FsError::new(ErrorCode::Einval).with_message("cannot stage inside the source volume")
        );
    }
    import(
        staging,
        LoadedMetadata {
            revision: state.auth.revision,
            namespace: state.namespace,
        },
        state.auth.fence,
        |id| pack.read(id),
    )
}

/// Import a validated, unversioned, single-owner snapshot with no
/// outstanding writer or pins. The source must stay stopped for the
/// whole call. `read` supplies a complete block, including any bytes
/// outside a partial extent. It is called twice per distinct live block.
pub fn import(
    staging: &Path,
    loaded: LoadedMetadata,
    fence: u64,
    mut read: impl FnMut(&BlockId) -> Result<Vec<u8>>,
) -> Result<CopyReport> {
    loaded.validate()?;
    let revision = loaded.revision;
    let mut ns = loaded
        .namespace
        .ok_or_else(|| invalid("uninitialized source namespace"))?;
    let auth = Authority {
        revision,
        fence,
        holder: None,
    };
    auth.validate()?;
    if revision == u64::MAX || fence == u64::MAX {
        return Err(overflow());
    }

    let files = Files::open(staging, Access::Create)?;
    let mut pack = Pack::open(files.directory.clone(), files.blocks, files.access, None)?;
    let mut copied: BTreeMap<BlockId, BlockId> = BTreeMap::new();
    let mut payload_bytes = 0u64;
    let keys: Vec<_> = ns.nodes.keys().copied().collect();
    for key in keys {
        let node = ns
            .nodes
            .get_mut(&key)
            .ok_or_else(|| invalid("missing source node"))?;
        if let NodeData::File(layout) = &mut node.data {
            for extent in &mut layout.extents {
                let new = if let Some(id) = copied.get(&extent.block) {
                    id.clone()
                } else {
                    let bytes = read(&extent.block)?;
                    payload_bytes = payload_bytes
                        .checked_add(bytes.len() as u64)
                        .ok_or_else(overflow)?;
                    let id = pack.copy_block(&bytes)?;
                    copied.insert(extent.block.clone(), id.clone());
                    id
                };
                extent.block = new;
            }
        }
    }
    ns.validate()?;
    pack.check_references(&ns)?;
    pack.sync_copy()?;
    let state = State {
        auth,
        namespace: Some(ns),
    };
    Journal::write_copy(&files.directory, &files.metadata, &pack, &state)?;
    disk::sync(&files.directory.file)?;
    disk::sync(&files.parent)?;
    let volume = pack.volume;
    drop((pack, files.metadata, files.directory, files.parent));

    // Reopen both files and run the serving decoder before trusting a
    // result. Compare the namespace and each unique block with the source.
    let (pack, saved) = inspect(staging)?;
    let left = state.namespace.as_ref().expect("imported namespace");
    let right = saved
        .namespace
        .as_ref()
        .ok_or_else(|| invalid("missing copied namespace"))?;
    if pack.volume != volume
        || state.auth != saved.auth
        || VolumeRecord::borrowed(left) != VolumeRecord::borrowed(right)
        || !left.nodes.iter().eq(right.nodes.iter())
    {
        return Err(invalid("copied namespace failed readback"));
    }
    for (old, new) in &copied {
        if pack.read(new)? != read(old)? {
            return Err(invalid("copied block failed readback"));
        }
    }
    Ok(CopyReport {
        volume_id: format!("{:032x}", u128::from_be_bytes(volume)),
        blocks: copied.len(),
        payload_bytes,
        revision,
        fence,
    })
}
