//! Opt-in content resolution for a three-way namespace merge.
//!
//! A conflict leaves the source and target untouched. Preview reads the same
//! bytes and runs the same resolution as landing, without uploading blocks.
//! The caller owns retention of the inputs and the block publication barrier.
//! Each input and the result may contain up to 262,144 chunks. The text
//! resolver accepts up to 262,144 lines per file and coarsens large change
//! sets into a single edit. JSON documents are limited to 1 MiB, 32,768 object
//! fields and 64 object levels.

use mount_rs_core::chunking::from_config;
use mount_rs_core::storage::{
    BlockExtent, BlockStore, FileLayout, NodeData, NodeMetadata, validate_node_kind,
};
use mount_rs_core::{ErrorCode, FsError, Result};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

/// Bounds apply separately to the base, each branch, and the output.
pub const MAX_CONTENT_BYTES: usize = 16 * 1024 * 1024;
const MAX_CHUNKS: usize = 262_144;
const MAX_LINES: usize = 262_144;
const MAX_JSON_BYTES: usize = 1024 * 1024;
const MAX_JSON_FIELDS: usize = 32_768;

/// A deterministic, side-effect-free hook. It may be called again on retry
/// and during preview. Return `Ok(None)` to keep a conflict unresolved.
pub trait ContentMerge: Send + Sync {
    fn merge(
        &self,
        path: &str,
        base: &[u8],
        target: &[u8],
        source: &[u8],
    ) -> Result<Option<Vec<u8>>>;
}

#[derive(Clone, Copy)]
pub enum ContentPolicy<'a> {
    /// Non-overlapping line edits to UTF-8 text without NUL bytes. Newlines
    /// are retained, including CRLF and a missing final newline.
    Text,
    /// Recursively merge JSON objects by key. Arrays and scalars are compared
    /// as atomic JSON literals. Output object keys are sorted and the target's
    /// final newline is preserved.
    Json,
    /// Application-defined resolution, including binary formats.
    Custom(&'a dyn ContentMerge),
}

/// Return true if a content merge can be planned. Never calls `put` or `flush`.
pub async fn preview_content<B: BlockStore + ?Sized>(
    blocks: &B,
    path: &str,
    base: &NodeMetadata,
    target: &NodeMetadata,
    source: &NodeMetadata,
    policy: ContentPolicy<'_>,
) -> Result<bool> {
    Ok(prepare(blocks, path, [base, target, source], policy)
        .await?
        .is_some())
}

/// Resolve a single file. A missing result means the contents conflict, the
/// selected format does not apply, or the bounded merge limits were exceeded.
/// Missing blocks and provider failures are errors. On success, flush the
/// store before publishing the resulting layout.
pub async fn merge_content<B: BlockStore + ?Sized>(
    blocks: &B,
    path: &str,
    base: &NodeMetadata,
    target: &NodeMetadata,
    source: &NodeMetadata,
    policy: ContentPolicy<'_>,
) -> Result<Option<(FileLayout, u64)>> {
    let Some(plan) = prepare(blocks, path, [base, target, source], policy).await? else {
        return Ok(None);
    };
    let mut extents = Vec::new();
    for range in plan.chunks {
        let bytes = &plan.output[range.clone()];
        if bytes.iter().all(|&byte| byte == 0) {
            continue;
        }
        // Match actual bytes, even if the inputs use different chunk sizes.
        // A matching subrange of a single immutable extent can be reused.
        let (block, block_offset) = if let Some(extent) = plan.inputs.iter().find_map(|input| {
            if input.bytes.get(range.clone()) != Some(bytes) {
                return None;
            }
            let extents = &input.layout.extents;
            let start = range.start as u64;
            let index = extents
                .partition_point(|e| e.file_offset <= start)
                .checked_sub(1)?;
            let e = &extents[index];
            (e.file_offset + e.length >= range.end as u64)
                .then(|| (e.block.clone(), e.block_offset + (start - e.file_offset)))
        }) {
            extent
        } else {
            (blocks.put(bytes).await?, 0)
        };
        extents.push(BlockExtent {
            file_offset: range.start as u64,
            block,
            block_offset,
            length: bytes.len() as u64,
        });
    }
    Ok(Some((
        FileLayout {
            chunker: plan.inputs[1].layout.chunker.clone(),
            extents,
        },
        plan.output.len() as u64,
    )))
}

struct Input<'a> {
    layout: &'a FileLayout,
    bytes: Vec<u8>,
}

struct Plan<'a> {
    inputs: [Input<'a>; 3],
    output: Vec<u8>,
    chunks: Vec<Range<usize>>,
}

async fn read_input<'a, B: BlockStore + ?Sized>(
    blocks: &B,
    node: &'a NodeMetadata,
) -> Result<Input<'a>> {
    let NodeData::File(layout) = &node.data else {
        return Err(FsError::new(ErrorCode::Einval));
    };
    // validate_node_kind has checked ordering, file bounds and overflow.
    let mut bytes = vec![0; node.stats.size as usize];
    for e in &layout.extents {
        let start = e.file_offset as usize;
        let offset =
            usize::try_from(e.block_offset).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
        blocks
            .read_into(
                &e.block,
                offset,
                &mut bytes[start..start + e.length as usize],
            )
            .await?;
    }
    Ok(Input { layout, bytes })
}

async fn prepare<'a, B: BlockStore + ?Sized>(
    blocks: &B,
    path: &str,
    nodes: [&'a NodeMetadata; 3],
    policy: ContentPolicy<'_>,
) -> Result<Option<Plan<'a>>> {
    let limit = if matches!(policy, ContentPolicy::Json) {
        MAX_JSON_BYTES
    } else {
        MAX_CONTENT_BYTES
    };
    for node in nodes {
        let NodeData::File(file) = &node.data else {
            return Ok(None);
        };
        if node.stats.size > limit as u64 || file.extents.len() > MAX_CHUNKS {
            return Ok(None);
        }
        validate_node_kind(node)?;
    }
    let [base, target, source] = nodes;
    let base = read_input(blocks, base).await?;
    let target = read_input(blocks, target).await?;
    let source = read_input(blocks, source).await?;
    let output = match policy {
        ContentPolicy::Text => merge_text(&base.bytes, &target.bytes, &source.bytes),
        ContentPolicy::Json => merge_json(&base.bytes, &target.bytes, &source.bytes),
        ContentPolicy::Custom(handler) => {
            handler.merge(path, &base.bytes, &target.bytes, &source.bytes)?
        }
    };
    let Some(output) = output.filter(|bytes| bytes.len() <= limit) else {
        return Ok(None);
    };
    let chunker = from_config(&target.layout.chunker)?;
    let mut offset = 0;
    let mut chunks = Vec::new();
    for chunk in chunker.chunks(&output) {
        if chunks.len() == MAX_CHUNKS {
            return Ok(None);
        }
        chunks.push(offset..offset + chunk.len());
        offset += chunk.len();
    }
    Ok(Some(Plan {
        inputs: [base, target, source],
        output,
        chunks,
    }))
}

#[derive(PartialEq, Eq)]
struct Edit<'a> {
    range: Range<usize>,
    replacement: &'a [&'a str],
}

fn lines(input: &[u8]) -> Option<Vec<&str>> {
    if input.contains(&0) {
        return None;
    }
    let lines = std::str::from_utf8(input)
        .ok()?
        .split_inclusive('\n')
        .take(MAX_LINES + 1)
        .collect::<Vec<_>>();
    (lines.len() <= MAX_LINES).then_some(lines)
}

fn merge_text(base: &[u8], target: &[u8], source: &[u8]) -> Option<Vec<u8>> {
    let (base, target, source) = (lines(base)?, lines(target)?, lines(source)?);
    let mut edits = changes(&base, &target);
    edits.extend(changes(&base, &source));
    // Insertions at a replacement boundary precede the replacement. Two
    // distinct insertions at one point have no unambiguous ordering.
    edits.sort_by_key(|e| (e.range.start, e.range.end));
    edits.dedup();
    // An insertion can already be included in the other side's replacement.
    // Applying both would duplicate lines (e.g. "a" -> "x a" vs "x b").
    for pair in edits.windows(2) {
        let (left, right) = (&pair[0], &pair[1]);
        if left.range.end == right.range.start
            && ((left.range.is_empty() && left.replacement.first() == right.replacement.first())
                || (right.range.is_empty() && left.replacement.last() == right.replacement.last()))
        {
            return None;
        }
    }
    let mut cursor = 0;
    let mut inserted = None;
    let mut output = Vec::new();
    for edit in edits {
        if edit.range.start < cursor
            || (edit.range.is_empty() && inserted == Some(edit.range.start))
        {
            return None;
        }
        if edit.range.is_empty() {
            inserted = Some(edit.range.start);
        }
        append_lines(&mut output, &base[cursor..edit.range.start])?;
        append_lines(&mut output, edit.replacement)?;
        cursor = edit.range.end;
    }
    append_lines(&mut output, &base[cursor..])?;
    (output.split_inclusive(|b| *b == b'\n').count() <= MAX_LINES).then_some(output)
}

fn append_lines(output: &mut Vec<u8>, lines: &[&str]) -> Option<()> {
    for line in lines {
        // If one branch removes the last newline while the other appends,
        // auto-joining would silently concatenate two previously separate lines.
        if (!output.is_empty() && !output.ends_with(b"\n"))
            || output.len() + line.len() > MAX_CONTENT_BYTES
        {
            return None;
        }
        output.extend_from_slice(line.as_bytes());
    }
    Some(())
}

fn changes<'a>(base: &[&str], other: &'a [&'a str]) -> Vec<Edit<'a>> {
    let first = base.iter().zip(other).take_while(|(a, b)| a == b).count();
    if first == base.len() && first == other.len() {
        return Vec::new();
    }
    let suffix = base[first..]
        .iter()
        .rev()
        .zip(other[first..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let before = &base[first..base.len() - suffix];
    let after = &other[first..other.len() - suffix];
    // A large rewrite becomes a single conservative hunk. This can require
    // manual conflict resolution, but never drops an edit to save work.
    let runs = edit_runs(before, after).unwrap_or_else(|| vec![(0..before.len(), 0..after.len())]);
    runs.into_iter()
        .map(|(old, new)| Edit {
            range: first + old.start..first + old.end,
            replacement: &after[new],
        })
        .collect()
}

#[derive(Clone, Copy)]
struct Step {
    x: usize,
    y: usize,
    deleted: bool,
}

type Run = (Range<usize>, Range<usize>);

/// Bounded Myers diff. Row d stores the furthest point reached with d edits
/// indexed by deletion count, so the predecessor is either k-1 or k. Inputs
/// have already been stripped of a common prefix and suffix.
fn edit_runs(before: &[&str], after: &[&str]) -> Option<Vec<Run>> {
    const MAX_DISTANCE: usize = 1024;
    let mut comparisons = 4 * MAX_CONTENT_BYTES;
    if before.is_empty() || after.is_empty() || before.len().abs_diff(after.len()) > MAX_DISTANCE {
        return None;
    }
    let mut rows = vec![vec![Some(Step {
        x: 0,
        y: 0,
        deleted: false,
    })]];
    for distance in 1..=MAX_DISTANCE {
        let prev = &rows[distance - 1];
        let mut row = Vec::with_capacity(distance + 1);
        for k in 0..=distance {
            let insert = prev.get(k).copied().flatten().filter(|p| p.y < after.len());
            let delete = k
                .checked_sub(1)
                .and_then(|i| prev[i])
                .filter(|p| p.x < before.len());
            let mut point = match (insert, delete) {
                (None, None) => {
                    row.push(None);
                    continue;
                }
                (Some(i), Some(d)) if d.x < i.x => Step {
                    y: i.y + 1,
                    deleted: false,
                    ..i
                },
                (_, Some(d)) => Step {
                    x: d.x + 1,
                    deleted: true,
                    ..d
                },
                (Some(i), None) => Step {
                    y: i.y + 1,
                    deleted: false,
                    ..i
                },
            };
            while point.x < before.len() && point.y < after.len() {
                let (a, b) = (before[point.x], after[point.y]);
                comparisons = comparisons.checked_sub(1 + a.len().min(b.len()))?;
                if a != b {
                    break;
                }
                point.x += 1;
                point.y += 1;
            }
            row.push(Some(point));
            if point.x == before.len() && point.y == after.len() {
                rows.push(row);
                return Some(backtrack(&rows, k));
            }
        }
        rows.push(row);
    }
    None
}

fn backtrack(rows: &[Vec<Option<Step>>], mut k: usize) -> Vec<Run> {
    let mut runs = Vec::<Run>::new();
    for d in (1..rows.len()).rev() {
        let delete = rows[d][k].expect("point on selected edit path").deleted;
        k -= usize::from(delete);
        let Step { x, y, .. } = rows[d - 1][k].expect("predecessor on selected edit path");
        let end_x = x + usize::from(delete);
        let end_y = y + usize::from(!delete);
        if let Some((old, new)) = runs.last_mut()
            && (old.start, new.start) == (end_x, end_y)
        {
            old.start = x;
            new.start = y;
        } else {
            runs.push((x..end_x, y..end_y));
        }
    }
    runs.reverse();
    runs
}

// Keep leaves as borrowed JSON fragments. In particular a large integer or a
// decimal must not be rounded by decoding it through a floating point number.
#[derive(Serialize)]
#[serde(untagged)]
enum Json<'a> {
    Object(BTreeMap<String, Json<'a>>),
    Atom(&'a RawValue),
}

impl PartialEq for Json<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Atom(a), Self::Atom(b)) => a.get() == b.get(),
            (Self::Object(a), Self::Object(b)) => a == b,
            _ => false,
        }
    }
}

struct Fields<'a>(BTreeMap<String, &'a RawValue>);

impl<'de> Deserialize<'de> for Fields<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct UniqueFields;
        impl<'de> Visitor<'de> for UniqueFields {
            type Value = Fields<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("JSON object with distinct keys")
            }
            fn visit_map<M: MapAccess<'de>>(
                self,
                mut map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry()? {
                    if fields.len() >= MAX_JSON_FIELDS || fields.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("too many or duplicate fields"));
                    }
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(UniqueFields)
    }
}

impl<'a> Json<'a> {
    fn field_count(&self) -> usize {
        match self {
            Self::Atom(_) => 0,
            Self::Object(fields) => {
                fields.len() + fields.values().map(Self::field_count).sum::<usize>()
            }
        }
    }

    fn parse(bytes: &'a [u8]) -> Option<Self> {
        let raw = serde_json::from_slice::<&RawValue>(bytes).ok()?;
        let mut budget = MAX_JSON_FIELDS;
        Self::parse_field(raw, 64, &mut budget)
    }

    fn parse_field(raw: &'a RawValue, depth: usize, budget: &mut usize) -> Option<Self> {
        if !raw.get().starts_with('{') {
            return Some(Self::Atom(raw));
        }
        let depth = depth.checked_sub(1)?;
        let Fields(fields) = serde_json::from_str(raw.get()).ok()?;
        *budget = budget.checked_sub(fields.len())?;
        let mut parsed = BTreeMap::new();
        for (key, value) in fields {
            parsed.insert(key, Self::parse_field(value, depth, budget)?);
        }
        Some(Self::Object(parsed))
    }

    // A missing field is distinct from a JSON null. Deletion conflicts with
    // a concurrent edit, and identical new fields are accepted only once.
    fn merge(
        base: Option<Self>,
        target: Option<Self>,
        source: Option<Self>,
    ) -> std::result::Result<Option<Self>, ()> {
        if target == source || base == source {
            return Ok(target);
        }
        if base == target {
            return Ok(source);
        }
        let (Some(Self::Object(mut b)), Some(Self::Object(mut t)), Some(Self::Object(mut s))) =
            (base, target, source)
        else {
            return Err(());
        };
        let keys = b
            .keys()
            .chain(t.keys())
            .chain(s.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut merged = BTreeMap::new();
        for key in keys {
            if let Some(value) = Self::merge(b.remove(&key), t.remove(&key), s.remove(&key))? {
                merged.insert(key, value);
            }
        }
        Ok(Some(Self::Object(merged)))
    }
}

fn merge_json(base: &[u8], target: &[u8], source: &[u8]) -> Option<Vec<u8>> {
    let merged = Json::merge(
        Some(Json::parse(base)?),
        Some(Json::parse(target)?),
        Some(Json::parse(source)?),
    )
    .ok()??;
    if merged.field_count() > MAX_JSON_FIELDS {
        return None;
    }
    let mut bytes = serde_json::to_vec(&merged).ok()?;
    if target.ends_with(b"\r\n") {
        bytes.extend_from_slice(b"\r\n");
    } else if target.ends_with(b"\n") {
        bytes.push(b'\n');
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::chunking::{Chunker, FixedSizeChunker};
    use mount_rs_core::{S_IFREG, Stats};
    use mount_rs_memory::MemoryBlockStore;

    #[test]
    fn combine_sparse_edits_including_insertions_deletions_and_crlf() {
        let base = b"a\r\nb\r\nc\r\nd\r\ne";
        let target = b"first\r\na\r\nb\r\nc\r\ne";
        let source = b"a\r\nB\r\nc\r\nd\r\nE";
        let expected = b"first\r\na\r\nB\r\nc\r\nE";
        assert_eq!(merge_text(base, target, source).unwrap(), expected);
        assert_eq!(merge_text(base, source, target).unwrap(), expected);
        // A shared insertion is emitted once even when both sides also edit other lines.
        assert_eq!(
            merge_text(b"a\nb\nc\n", b"0\na\nb\nC\n", b"0\na\nB\nc\n").unwrap(),
            b"0\na\nB\nC\n"
        );
    }

    #[test]
    fn ambiguous_overlaps_and_binary_files_remain_conflicts() {
        for (base, target, source) in [
            ("a\nb\nc\n", "a\nB\nc\n", "a\nnew\nc\n"),
            ("a\nb\nc\n", "a\nc\n", "a\nB\nc\n"),
            ("a\nb\n", "a\nx\nb\n", "a\ny\nb\n"),
            ("a\n", "x\na\n", "x\nb\n"),
            ("a\n", "a\nx\n", "b\nx\n"),
            ("a\n", "A", "a\nb\n"),
            ("", "x", "y"),
            ("a\0b", "abc", "ABC"),
        ] {
            assert!(merge_text(base.as_bytes(), target.as_bytes(), source.as_bytes()).is_none());
        }
        assert!(merge_text(b"first", &[0xff], b"second").is_none());
    }

    #[test]
    fn all_short_edit_scripts_round_trip_even_with_repeated_lines() {
        let inputs = (1..64_u32)
            .map(|mask| {
                (0..mask.ilog2())
                    .flat_map(|i| {
                        if mask & (1 << i) == 0 {
                            *b"a\n"
                        } else {
                            *b"b\n"
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        for base in &inputs {
            for side in &inputs {
                assert_eq!(&merge_text(base, side, base).unwrap(), side);
                assert_eq!(&merge_text(base, side, side).unwrap(), side);
            }
        }
    }

    #[test]
    fn distant_edits_do_not_need_a_quadratic_matrix() {
        let gap = "context\n".repeat(20_000);
        let base = format!("a\n{gap}b\n{gap}c\n");
        let left = format!("A\n{gap}b\n{gap}C\n");
        let right = format!("a\n{gap}B\n{gap}c\n");
        let result = merge_text(base.as_bytes(), left.as_bytes(), right.as_bytes()).unwrap();
        assert_eq!(result, format!("A\n{gap}B\n{gap}C\n").as_bytes());
    }

    #[test]
    fn json_nested_object_preserves_exact_scalars_and_distinguishes_null_from_deletion() {
        let base = br#"{"config":{"drop":1,"keep":false},"n":0,"a":[]}"#;
        let target =
            b"{\"config\":{\"keep\":false},\"n\":123456789012345678901234567890,\"a\":[]}\r\n";
        let source = br#"{"config":{"drop":1,"keep":null},"n":0,"a":[1,2]}"#;
        assert_eq!(
            merge_json(base, target, source).unwrap(),
            b"{\"a\":[1,2],\"config\":{\"keep\":null},\"n\":123456789012345678901234567890}\r\n"
        );
        assert!(merge_json(br#"{"x":true}"#, b"{}", br#"{"x":null}"#).is_none());
        assert!(merge_json(b"[]", b"[1]", b"[2]").is_none());
        assert!(merge_json(b"{}", br#"{"a":1,"\u0061":2}"#, b"{}").is_none());
        assert!(merge_json(b"{}", b"{", b"{}").is_none());
    }

    async fn node(store: &MemoryBlockStore, bytes: &[u8], chunk: usize) -> NodeMetadata {
        let mut payload = vec![b'!'];
        payload.extend_from_slice(bytes);
        let block = store.put(&payload).await.unwrap();
        NodeMetadata {
            stats: Stats {
                dev: 1,
                ino: 2,
                mode: S_IFREG | 0o644,
                nlink: 1,
                uid: 1,
                gid: 1,
                rdev: 0,
                size: bytes.len() as u64,
                blksize: 4096,
                blocks: 1,
                atime_ms: 0,
                mtime_ms: 0,
                ctime_ms: 0,
                birthtime_ms: 0,
            },
            data: NodeData::File(FileLayout {
                chunker: FixedSizeChunker::new(chunk).unwrap().config(),
                extents: vec![BlockExtent {
                    file_offset: 0,
                    block,
                    block_offset: 1,
                    length: bytes.len() as u64,
                }],
            }),
        }
    }

    #[tokio::test]
    async fn preview_is_read_only_and_merge_reuses_unchanged_ranges() {
        let blocks = MemoryBlockStore::new();
        let base = node(&blocks, b"a\nb\n", 4).await;
        let target = node(&blocks, b"x\nb\n", 4).await;
        let source = node(&blocks, b"a\ny\n", 4).await;
        let merged_id = MemoryBlockStore::new().put(b"x\ny\n").await.unwrap();
        let policy = ContentPolicy::Text;
        assert!(
            preview_content(&blocks, "/f", &base, &target, &source, policy)
                .await
                .unwrap()
        );
        assert_eq!(
            blocks.get(&merged_id).await.unwrap_err().code,
            ErrorCode::Enoent
        );
        let (file, size) = merge_content(&blocks, "/f", &base, &target, &source, policy)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(size, 4);
        assert_eq!(file.extents[0].block, merged_id);
        assert_eq!(blocks.get(&merged_id).await.unwrap(), b"x\ny\n");

        let target = node(&blocks, b"x\nb\n", 2).await;
        let (file, _) = merge_content(&blocks, "/f", &base, &target, &source, policy)
            .await
            .unwrap()
            .unwrap();
        let target_input = read_input(&blocks, &target).await.unwrap();
        let source_input = read_input(&blocks, &source).await.unwrap();
        assert_eq!(file.chunker, target_input.layout.chunker);
        assert_eq!(file.extents.len(), 2);
        assert_eq!(file.extents[0].block, target_input.layout.extents[0].block);
        assert_eq!(file.extents[0].block_offset, 1);
        assert_eq!(file.extents[1].block, source_input.layout.extents[0].block);
        assert_eq!(file.extents[1].block_offset, 3);
    }

    #[tokio::test]
    async fn custom_merge_receives_sparse_bytes_and_returns_a_sparse_layout() {
        struct Handler;
        impl ContentMerge for Handler {
            fn merge(
                &self,
                path: &str,
                base: &[u8],
                target: &[u8],
                source: &[u8],
            ) -> Result<Option<Vec<u8>>> {
                assert_eq!(path, "/binary");
                assert_eq!(base, b"\0\0ab");
                assert_eq!(target, b"xx");
                assert_eq!(source, b"yy");
                Ok(Some(b"\0\0zz\0\0".to_vec()))
            }
        }
        let blocks = MemoryBlockStore::new();
        let mut base = node(&blocks, b"ab", 2).await;
        base.stats.size = 4;
        let NodeData::File(file) = &mut base.data else {
            unreachable!()
        };
        file.extents[0].file_offset = 2;
        let target = node(&blocks, b"xx", 2).await;
        let source = node(&blocks, b"yy", 2).await;
        let (file, size) = merge_content(
            &blocks,
            "/binary",
            &base,
            &target,
            &source,
            ContentPolicy::Custom(&Handler),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(size, 6);
        assert_eq!(file.extents.len(), 1);
        assert_eq!(file.extents[0].file_offset, 2);
        assert_eq!(blocks.get(&file.extents[0].block).await.unwrap(), b"zz");
    }

    #[tokio::test]
    async fn bounds_are_checked_before_io_and_storage_failures_are_errors() {
        let blocks = MemoryBlockStore::new();
        let file = node(&blocks, b"abc", 4).await;
        let empty_store = MemoryBlockStore::new();
        let mut huge = file.clone();
        huge.stats.size = u64::MAX;
        assert!(
            !preview_content(&empty_store, "/f", &file, &file, &huge, ContentPolicy::Text)
                .await
                .unwrap()
        );
        let err = merge_content(&empty_store, "/f", &file, &file, &file, ContentPolicy::Text)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Enoent);
    }
}
