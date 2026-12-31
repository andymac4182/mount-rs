//! Branch integration. Planning may read file contents and upload new chunks,
//! so it never holds a database write transaction. The final transaction checks
//! the exact target incarnation and head before installing the entire result.
use super::*;
use mount_rs_core::storage::Namespace;
use mount_rs_merge::content::ContentMerge;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LandMode {
    Merge,
    Squash,
    FastForward,
    /// Replay source commits onto target. Source remains unchanged.
    Rebase,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LandResult {
    pub revision: Option<Revision>,
    pub conflicts: Vec<Conflict>,
}

/// The exact revisions used by a dry run. Submit these to `land_reviewed`
/// to reject either branch moving while a reviewer considers the changes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LandingReview {
    pub target_revision: u64,
    pub source_revision: u64,
    pub base_revision: u64,
    pub conflicts: Vec<Conflict>,
}
impl LandResult {
    fn applied(revision: Revision) -> Self {
        Self {
            revision: Some(revision),
            conflicts: Vec::new(),
        }
    }
}

struct Inputs {
    head: Head,
    target: Revision,
    source: Revision,
    base: Revision,
    steps: Vec<Revision>,
}

// IDs strictly increase along every edge. Propagate reachability from both
// tips, newest first. A common node dominated by a newer common node cannot
// be a merge base. Refuse criss-cross histories with multiple best bases
// instead of silently choosing an arbitrary ancestor.
fn merge_base(db: &Connection, target: u64, source: u64) -> Result<Revision> {
    let mut pending = BTreeMap::<u64, u8>::new();
    pending.insert(target, 1);
    *pending.entry(source).or_default() |= 2;
    let mut base = None;
    while let Some((id, mut flags)) = pending.pop_last() {
        let rev = revision(db, id)?;
        if flags == 3 {
            if base.is_some() {
                return Err(FsError::enotsup("ambiguous merge bases"));
            }
            if id == target || id == source {
                return Ok(rev);
            }
            base = Some(rev.clone());
            flags |= 4;
        }
        for p in rev.parents {
            *pending.entry(p).or_default() |= flags;
        }
    }
    base.ok_or_else(|| FsError::new(ErrorCode::Exdev).with_message("no common revision"))
}

fn inputs(db: &Connection, target: &str, source: &str, mode: LandMode) -> Result<Inputs> {
    let row = branch(db, target)?;
    let head = row.head;
    let target = revision(db, head.revision)?;
    let source = resolve(db, source)?;
    let mut base = merge_base(db, target.id, source.id)?;
    // A replay/squash does not add a second parent. Use its explicit receipt
    // only for subsequent replays/squashes from that source lineage. Never
    // infer fast-forward safety from equal bytes or a provenance field.
    if matches!(mode, LandMode::Rebase | LandMode::Squash) && base.id < source.id {
        let mut cursor = target.clone();
        let mut receipts = std::collections::BTreeSet::new();
        while cursor.id > base.id {
            if matches!(cursor.message.as_str(), "replay" | "squash")
                && let Some(origin) = cursor.origin
            {
                receipts.insert(origin);
            }
            let Some(parent) = cursor.parents.first() else {
                break;
            };
            cursor = revision(db, *parent)?;
        }
        if !receipts.is_empty() {
            let mut cursor = source.clone();
            while cursor.id > base.id {
                if receipts.contains(&cursor.id) {
                    base = cursor;
                    break;
                }
                let Some(parent) = cursor.parents.first() else {
                    break;
                };
                cursor = revision(db, *parent)?;
            }
        }
    }
    if mode == LandMode::FastForward && base.id != target.id {
        return Err(FsError::new(ErrorCode::Eagain)
            .with_message("target has diverged, cannot fast-forward"));
    }
    let mut steps = Vec::new();
    if mode == LandMode::Rebase {
        let mut next = source.clone();
        while next.id != base.id {
            let parent = next
                .parents
                .first()
                .copied()
                .filter(|p| *p >= base.id)
                .ok_or_else(|| {
                    FsError::enotsup("rebase needs a first-parent path to the merge base")
                })?;
            steps.push(next);
            next = revision(db, parent)?;
        }
        steps.reverse();
    } else {
        steps.push(source.clone());
    }
    Ok(Inputs {
        head,
        target,
        source,
        base,
        steps,
    })
}

struct Prepared {
    input: Inputs,
    start: Namespace,
    commits: Vec<(Namespace, u64)>,
}

fn can_merge_file_pages(mode: LandMode, options: &MergeOptions) -> bool {
    matches!(mode, LandMode::Merge | LandMode::Squash) && options.paths.is_empty()
}

impl<B: BlockStore + Clone + 'static> Repository<B> {
    pub async fn diff(&self, base: &str, head: &str) -> Result<Vec<Change>> {
        let (a, b) = (base.to_owned(), head.to_owned());
        self.db(move |db| {
            let tx = db.unchecked_transaction().map_err(backend_error)?;
            let a = resolve(&tx, &a)?;
            let b = resolve(&tx, &b)?;
            // A coincidentally equal inode number across two imported roots
            // is not evidence that a file moved between those namespaces.
            if lineage(&tx, a.id)? != lineage(&tx, b.id)? {
                return Err(FsError::new(ErrorCode::Exdev)
                    .with_message("diff requires the same inode lineage"));
            }
            if a.root == b.root {
                return Ok(Vec::new());
            }
            let ns = pages::load(&tx, &a.root)?;
            let next = pages::load_relative(&tx, &b.root, &a.root, &ns)?;
            mount_rs_merge::diff(&ns, &next)
        })
        .await
    }

    /// Preview the aggregate three-way merge. Never write data, pages or refs.
    pub async fn preview(
        &self,
        target: &str,
        source: &str,
        options: &MergeOptions,
    ) -> Result<Vec<Conflict>> {
        self.preview_mode(target, source, LandMode::Merge, options)
            .await
    }

    /// Dry-run the selected mode. Replays can produce intermediate text or
    /// JSON blocks. Keep those private to this preview, never upload them.
    pub async fn preview_mode(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
    ) -> Result<Vec<Conflict>> {
        Ok(self.review(target, source, mode, options).await?.conflicts)
    }

    /// Resolve both inputs in the same catalog snapshot as the merge base.
    /// For a strict name binding, pass `name#incarnation` selectors to both
    /// review and landing. Bare names are allowed to follow a recreated name.
    pub async fn review(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
    ) -> Result<LandingReview> {
        self.review_inputs(target, source, mode, options, None)
            .await
    }

    /// Dry-run an application-specific resolver. It must be deterministic
    /// and side-effect-free. Generated bytes remain in the preview overlay.
    pub async fn review_with_handler(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
        handler: &dyn ContentMerge,
    ) -> Result<LandingReview> {
        self.review_inputs(target, source, mode, options, Some(handler))
            .await
    }

    async fn review_inputs(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
        handler: Option<&dyn ContentMerge>,
    ) -> Result<LandingReview> {
        let _pin = self.pin(false)?;
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let (target, source) = (target.to_owned(), source.to_owned());
        let can_skip_planning = can_merge_file_pages(mode, options);
        let (input, range, disjoint) = self
            .db(move |db| {
                let tx = db.unchecked_transaction().map_err(backend_error)?;
                let input = inputs(&tx, &target, &source, mode)?;
                let disjoint = can_skip_planning
                    && input.source.id != input.base.id
                    && pages::disjoint_file_edits(
                        &tx,
                        &input.base.root,
                        &input.target.root,
                        &input.source.root,
                    )?;
                Ok((input, next_range(&tx)?, disjoint))
            })
            .await?;
        let mut review = LandingReview {
            target_revision: input.target.id,
            source_revision: input.source.id,
            base_revision: input.base.id,
            conflicts: Vec::new(),
        };
        if !disjoint && input.source.id != input.base.id && mode != LandMode::FastForward {
            let scratch = preview::PreviewBlocks::new(&self.blocks);
            if let Err(conflicts) = self.plan(input, range, options, handler, &scratch).await? {
                review.conflicts = conflicts;
            }
        }
        Ok(review)
    }

    pub async fn land(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
    ) -> Result<LandResult> {
        self.integrate(target, source, mode, options, None, None)
            .await
    }

    /// Check both reviewed revisions after waiting in the landing queue.
    /// The source remains pinned to the reviewed content for this operation.
    /// The target is checked again at publication, after any payload work.
    pub async fn land_reviewed(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
        target_revision: u64,
        source_revision: u64,
    ) -> Result<LandResult> {
        self.integrate(
            target,
            source,
            mode,
            options,
            None,
            Some((target_revision, source_revision)),
        )
        .await
    }

    pub async fn land_with_handler(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
        handler: &dyn ContentMerge,
    ) -> Result<LandResult> {
        self.integrate(target, source, mode, options, Some(handler), None)
            .await
    }

    /// Apply a custom merge only to the reviewed pair of revisions. Use
    /// the same deterministic resolver and options as in the dry run.
    pub async fn land_reviewed_with_handler(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
        handler: &dyn ContentMerge,
        review: &LandingReview,
    ) -> Result<LandResult> {
        self.integrate(
            target,
            source,
            mode,
            options,
            Some(handler),
            Some((review.target_revision, review.source_revision)),
        )
        .await
    }

    async fn integrate(
        &self,
        target: &str,
        source: &str,
        mode: LandMode,
        options: &MergeOptions,
        handler: Option<&dyn ContentMerge>,
        expected: Option<(u64, u64)>,
    ) -> Result<LandResult> {
        let head = self.named_head(target).await?;
        if head.snapshot {
            return Err(FsError::new(ErrorCode::Erofs));
        }
        // Queue locally first so hundreds of submissions do not tie up the
        // blocking pool waiting for the same file lock across processes.
        let queue = self.catalog.queue(head.id)?;
        let turn = queue.lock_owned().await;
        let file = self.catalog.dir.join(format!("landing-{}.lock", head.id));
        let lock = blocking(move || {
            File::options()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(file)
                .map_err(backend_error)
        })
        .await?;
        // A blocking flock can exhaust Tokio's blocking pool if many
        // separately opened repositories contend for a target. Wait without
        // consuming a worker, and release our queue slot on cancellation.
        let mut delay = Duration::from_millis(1);
        loop {
            match lock.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_millis(100));
                }
                Err(e) => return Err(lock_error(e)),
            }
        }
        let pin = self.pin(false)?;
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let selector = format!("{}#{}", head.name, head.id);
        let source = source.to_owned();
        let (input, reserved) = self
            .transaction(move |db| {
                let row = branch(db, &selector)?;
                row.require_writable()?;
                if let Some((target_id, source_id)) = expected
                    && (row.head.revision != target_id || resolve(db, &source)?.id != source_id)
                {
                    return Err(
                        FsError::new(ErrorCode::Eagain).with_message("reviewed revisions changed")
                    );
                }
                let input = inputs(db, &selector, &source, mode)?;
                let range = if mode != LandMode::FastForward && input.source.id != input.base.id {
                    Some(allocate(db)?)
                } else {
                    None
                };
                Ok((input, range))
            })
            .await?;
        if input.base.id == input.source.id {
            return Ok(LandResult::applied(input.target));
        }
        if mode == LandMode::FastForward {
            return self
                .transaction(move |db| {
                    let _guards = (pin, turn, lock);
                    let row = checked_target(db, &input)?;
                    advance(db, &row, input.source.id)?;
                    Ok(LandResult::applied(input.source))
                })
                .await;
        }
        let range = reserved.ok_or_else(|| backend_error("landing range missing"))?;
        if can_merge_file_pages(mode, options)
            && let Some(page_merge) = self.plan_file_pages(&input).await?
        {
            self.blocks.flush().await?;
            return self
                .transaction(move |db| {
                    let _guards = (pin, turn, lock);
                    let row = checked_target(db, &input)?;
                    let root = pages::apply_file_merge(db, page_merge, range.0, range.1)?;
                    let revision =
                        record_integration(db, &root, mode, input.target.id, input.source.id)?;
                    advance(db, &row, revision.id)?;
                    Ok(LandResult::applied(revision))
                })
                .await;
        }
        let prepared = match self
            .plan(input, range, options, handler, &self.blocks)
            .await?
        {
            Ok(prepared) => prepared,
            Err(conflicts) => {
                return Ok(LandResult {
                    revision: None,
                    conflicts,
                });
            }
        };
        self.blocks.flush().await?;
        self.transaction(move |db| {
            let _guards = (pin, turn, lock);
            prepared.publish(db, mode)
        })
        .await
    }

    async fn plan_file_pages(&self, input: &Inputs) -> Result<Option<pages::FileMerge>> {
        let (base, target, source) = (
            input.base.root.clone(),
            input.target.root.clone(),
            input.source.root.clone(),
        );
        self.db(move |db| pages::plan_file_merge(db, &base, &target, &source))
            .await
    }

    async fn plan<S: BlockStore>(
        &self,
        input: Inputs,
        (floor, ceiling): (u64, u64),
        options: &MergeOptions,
        handler: Option<&dyn ContentMerge>,
        blocks: &S,
    ) -> Result<std::result::Result<Prepared, Vec<Conflict>>> {
        let base_root = input.base.root.clone();
        let target_root = input.target.root.clone();
        let (mut base, start) = self
            .db(move |db| {
                let ns = pages::load(db, &base_root)?;
                let target = pages::load_relative(db, &target_root, &base_root, &ns)?;
                Ok((ns, target))
            })
            .await?;
        let mut ours = start.clone();
        ours.next_inode = floor;
        let mut commits = Vec::new();
        let mut before = input.base.root.clone();
        for step in &input.steps {
            let after = step.root.clone();
            let original = base.clone();
            let next = self
                .db(move |db| pages::load_relative(db, &after, &before, &original))
                .await?;
            let result = if let Some(handler) = handler {
                mount_rs_merge::merge_with_handler(&base, &ours, &next, options, blocks, handler)
                    .await?
            } else {
                mount_rs_merge::merge_with_blocks(&base, &ours, &next, options, blocks).await?
            };
            let Some(merged) = result.namespace else {
                return Ok(Err(result.conflicts));
            };
            if merged.next_inode > ceiling {
                return Err(FsError::new(ErrorCode::Eoverflow));
            }
            ours = merged;
            commits.push((ours.clone(), step.id));
            base = next;
            before = step.root.clone();
        }
        Ok(Ok(Prepared {
            input,
            start,
            commits,
        }))
    }
}

fn checked_target(db: &Connection, input: &Inputs) -> Result<Branch> {
    let row = branch(db, &input.head.name)?;
    if row.head.id != input.head.id {
        return Err(FsError::new(ErrorCode::Estale));
    }
    if row.head.revision != input.target.id {
        return Err(FsError::new(ErrorCode::Eagain).with_message("target changed during planning"));
    }
    row.require_writable()?;
    Ok(row)
}

fn record_integration(
    db: &Connection,
    root: &str,
    mode: LandMode,
    previous: u64,
    source: u64,
) -> Result<Revision> {
    match mode {
        LandMode::Merge => record(db, root, &[previous, source], "merge", None),
        LandMode::Squash => record(db, root, &[previous], "squash", Some(source)),
        LandMode::Rebase => record(db, root, &[previous], "replay", Some(source)),
        LandMode::FastForward => Err(backend_error("unexpected prepared fast-forward")),
    }
}

impl Prepared {
    fn publish(self, db: &Connection, mode: LandMode) -> Result<LandResult> {
        let row = checked_target(db, &self.input)?;
        let mut prev = self.input.target;
        let mut base = self.start;
        for (next, source) in self.commits {
            let root = pages::store(db, &next, Some((&prev.root, &base)))?;
            prev = record_integration(db, &root, mode, prev.id, source)?;
            base = next;
        }
        advance(db, &row, prev.id)?;
        Ok(LandResult::applied(prev))
    }
}

type Queue = mount_rs_core::turn_gate::TurnLock<()>;
pub(super) type Queues = ParkCell<BTreeMap<u64, std::sync::Weak<Queue>>>;
impl Catalog {
    fn queue(&self, id: u64) -> Result<Arc<Queue>> {
        let mut queues = self
            .queues
            .lock()
            .map_err(|_| backend_error("landing queue mutex poisoned"))?;
        if let Some(queue) = queues.get(&id).and_then(std::sync::Weak::upgrade) {
            return Ok(queue);
        }
        queues.retain(|_, q| q.strong_count() > 0);
        let queue = Arc::new(Queue::new(()));
        queues.insert(id, Arc::downgrade(&queue));
        Ok(queue)
    }
}
