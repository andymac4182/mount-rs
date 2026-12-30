//! Filesystem-aware, three-way integration of immutable namespace revisions.
//!
//! Inputs must share a trusted block store and a common inode lineage. The
//! caller chooses and pins all three revisions and performs fenced publication.
//! A successful merge builds a new namespace. It never moves a branch head.
//! [`merge`] and [`diff`] need no block I/O, even for large sparse files.
//!
//! A linked inode is the unit of content and metadata merging. Directory
//! membership is merged separately, so a rename can carry another branch's
//! content edit. Orphans in the target stay private to that target. Source
//! orphans are never made visible. Access/status timestamps and derived link
//! counts do not turn concurrent edits into spurious conflicts.

pub mod content;
mod extents;
mod index;
mod planner;

use std::collections::BTreeMap;

use mount_rs_core::Result;
use mount_rs_core::storage::{BlockStore, InodeId, Namespace, NodeData};
use serde::{Deserialize, Serialize};

use content::{ContentMerge, ContentPolicy};
pub use index::diff;

/// A name change carries the old absolute path in `from`. Link additions and
/// removals are reported as separate changes when no unique move is apparent.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Change {
    pub path: String,
    pub kind: ChangeKind,
    pub from: Option<String>,
    pub inode: InodeId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    Added,
    Removed,
    Renamed,
    Modified,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Conflict {
    pub path: String,
    pub kind: ConflictKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictKind {
    Content,
    Metadata,
    DeleteModify,
    RenameRename,
    NameCollision,
    /// Applying the combined moves would disconnect or cycle the directory tree.
    Topology,
    /// The inode lineage does not preserve identity across revisions.
    Identity,
}

/// Which version of a conflicting change to use. Ours means the target branch.
/// KeepBoth chooses a free sibling name ending in `.source` or `.source.N`.
/// Text and Json require one of the block-aware entry points.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergePolicy {
    #[default]
    Fail,
    Ours,
    Theirs,
    KeepBoth,
    Text,
    Json,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MergeOptions {
    pub policy: MergePolicy,
    /// Overrides keyed by canonical absolute conflict paths.
    pub paths: BTreeMap<String, MergePolicy>,
    /// Opt in to combining disjoint extent-reference edits. Applications must
    /// decide whether independent edits are safe for the file's data format.
    pub merge_extents: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeOutcome {
    /// Present exactly when there are no conflicts.
    pub namespace: Option<Namespace>,
    pub conflicts: Vec<Conflict>,
    /// Identities assigned to new source nodes when independent allocations
    /// collided. A revision graph should reserve disjoint allocation ranges or
    /// translate subsequent merge bases using the recorded identities.
    pub remapped: BTreeMap<InodeId, InodeId>,
}

/// Combine directory entries, metadata and layout references without reading
/// file data. Unresolved content policies are reported as content conflicts.
pub fn merge(
    base: &Namespace,
    target: &Namespace,
    source: &Namespace,
    options: &MergeOptions,
) -> Result<MergeOutcome> {
    let mut plan = planner::plan(base, target, source, options, false)?;
    for job in plan.jobs.drain(..) {
        plan.conflicts.push(Conflict {
            path: job.path,
            kind: ConflictKind::Content,
        });
    }
    plan.finish()
}

/// Preview file resolution without writing any content or publishing metadata.
pub async fn preview_with_blocks<B: BlockStore + ?Sized>(
    base: &Namespace,
    target: &Namespace,
    source: &Namespace,
    options: &MergeOptions,
    blocks: &B,
) -> Result<Vec<Conflict>> {
    let plan = planner::plan(base, target, source, options, false)?;
    Ok(resolve(plan, blocks, None, true).await?.conflicts)
}

/// Preview a user handler with the same precedence as [`merge_with_handler`].
/// The supplied handler must be deterministic and side-effect-free.
pub async fn preview_with_handler<B: BlockStore + ?Sized>(
    base: &Namespace,
    target: &Namespace,
    source: &Namespace,
    options: &MergeOptions,
    blocks: &B,
    handler: &dyn ContentMerge,
) -> Result<Vec<Conflict>> {
    let plan = planner::plan(base, target, source, options, true)?;
    Ok(resolve(plan, blocks, Some(handler), true).await?.conflicts)
}

/// Resolve eligible text and JSON conflicts. The caller must flush the block
/// store before publishing the returned namespace. As with a lost publication
/// CAS, a failed integration may leave unreachable immutable blocks for GC.
pub async fn merge_with_blocks<B: BlockStore + ?Sized>(
    base: &Namespace,
    target: &Namespace,
    source: &Namespace,
    options: &MergeOptions,
    blocks: &B,
) -> Result<MergeOutcome> {
    let plan = planner::plan(base, target, source, options, false)?;
    resolve(plan, blocks, None, false).await
}

/// Use an application handler for unresolved regular-file content. Explicit
/// per-path policies and the built-in text and JSON policies take precedence.
pub async fn merge_with_handler<B: BlockStore + ?Sized>(
    base: &Namespace,
    target: &Namespace,
    source: &Namespace,
    options: &MergeOptions,
    blocks: &B,
    handler: &dyn ContentMerge,
) -> Result<MergeOutcome> {
    let plan = planner::plan(base, target, source, options, true)?;
    resolve(plan, blocks, Some(handler), false).await
}

async fn resolve<B: BlockStore + ?Sized>(
    mut plan: planner::Plan,
    blocks: &B,
    handler: Option<&dyn ContentMerge>,
    preview: bool,
) -> Result<MergeOutcome> {
    // The plan pins the three input nodes even when a save has replaced
    // an inode by renaming a temporary file over it.
    let read_only = preview || !plan.conflicts.is_empty();
    for job in plan.jobs.drain(..) {
        let policy = match job.policy {
            MergePolicy::Text => ContentPolicy::Text,
            MergePolicy::Json => ContentPolicy::Json,
            _ => ContentPolicy::Custom(handler.expect("custom merge planned with handler")),
        };
        let [old, ours, theirs] = &job.files;
        let resolved = if read_only {
            content::preview_content(blocks, &job.path, old, ours, theirs, policy).await?
        } else if let Some((layout, size)) =
            content::merge_content(blocks, &job.path, old, ours, theirs, policy).await?
        {
            let file = plan
                .namespace
                .nodes
                .get_mut(&job.inode)
                .expect("planned live file");
            file.stats.size = size;
            file.stats.blocks = size.div_ceil(512);
            file.data = NodeData::File(layout);
            true
        } else {
            false
        };
        if !resolved {
            plan.conflicts.push(Conflict {
                path: job.path,
                kind: ConflictKind::Content,
            });
        }
    }
    plan.finish()
}
