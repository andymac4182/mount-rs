//! Three cursors compare only ranges of immutable references. Gaps are zeroes.

use mount_rs_core::storage::{BlockExtent, BlockId, FileLayout};

/// A byte-range view at the current file offset, followed by the first
/// position at which that view could change.
fn segment<'a>(
    extents: &mut &'a [BlockExtent],
    position: u64,
    size: u64,
) -> (Option<(&'a BlockId, u64)>, u64) {
    while let Some(extent) = extents.first() {
        if position < extent.file_offset {
            return (None, extent.file_offset);
        }
        let end = extent.file_offset + extent.length;
        if position < end {
            let offset = extent.block_offset + (position - extent.file_offset);
            return (Some((&extent.block, offset)), end);
        }
        *extents = &extents[1..];
    }
    (None, size)
}

/// Splitting one contiguous block reference into two adjacent extents
/// does not change file data. Comparison never reads the referenced block.
pub(super) fn equivalent(left: &FileLayout, right: &FileLayout, size: u64) -> bool {
    if left.chunker != right.chunker {
        return false;
    }
    if left.extents == right.extents {
        return true;
    }
    let mut a = left.extents.as_slice();
    let mut b = right.extents.as_slice();
    let mut start = 0;
    while start < size {
        let (x, x_end) = segment(&mut a, start, size);
        let (y, y_end) = segment(&mut b, start, size);
        if x != y {
            return false;
        }
        start = x_end.min(y_end);
    }
    true
}

/// All layouts are validated and refer to files of equal length. In particular
/// truncate/append intent is never inferred from sparse holes.
pub(super) fn merge(
    base: &FileLayout,
    target: &FileLayout,
    source: &FileLayout,
    size: u64,
) -> Option<FileLayout> {
    if base.chunker != target.chunker || base.chunker != source.chunker {
        return None;
    }
    let mut extents: Vec<BlockExtent> = Vec::new();
    let mut old = base.extents.as_slice();
    let mut ours = target.extents.as_slice();
    let mut theirs = source.extents.as_slice();
    let mut start = 0;
    while start < size {
        let (b, b_end) = segment(&mut old, start, size);
        let (t, t_end) = segment(&mut ours, start, size);
        let (s, s_end) = segment(&mut theirs, start, size);
        let end = b_end.min(t_end).min(s_end);
        let pick = if s == b || s == t {
            t
        } else if t == b {
            s
        } else {
            return None;
        };
        if let Some((block, offset)) = pick {
            if let Some(last) = extents.last_mut()
                && &last.block == block
                && last.file_offset + last.length == start
                && last.block_offset + last.length == offset
            {
                last.length += end - start;
            } else {
                extents.push(BlockExtent {
                    block: block.clone(),
                    file_offset: start,
                    block_offset: offset,
                    length: end - start,
                });
            }
        }
        start = end;
    }
    Some(FileLayout {
        chunker: base.chunker.clone(),
        extents,
    })
}

#[cfg(test)]
mod tests {
    use mount_rs_core::chunking::{Chunker, FixedSizeChunker};

    use super::*;

    /// Exhaustively compare all triples of three-position files over
    /// {hole, A, B}. Use a per-position oracle independent of range cuts.
    #[test]
    fn every_small_sparse_layout_obeys_three_way_reference_rules() {
        let choices = [None, Some(BlockId("a".into())), Some(BlockId("b".into()))];
        let layouts: Vec<_> = (0..27)
            .map(|mut mask| {
                let cells: [Option<BlockId>; 3] = std::array::from_fn(|_| {
                    let pick = choices[mask % 3].clone();
                    mask /= 3;
                    pick
                });
                let extents = cells
                    .iter()
                    .enumerate()
                    .filter_map(|(i, block)| {
                        block.as_ref().map(|block| BlockExtent {
                            file_offset: i as u64,
                            length: 1,
                            block: block.clone(),
                            block_offset: 3 + i as u64,
                        })
                    })
                    .collect();
                (
                    cells,
                    FileLayout {
                        chunker: FixedSizeChunker::new(4).unwrap().config(),
                        extents,
                    },
                )
            })
            .collect();
        for (b, base) in &layouts {
            for (t, target) in &layouts {
                for (s, source) in &layouts {
                    let result = merge(base, target, source, 3);
                    let conflict = (0..3).any(|i| b[i] != t[i] && b[i] != s[i] && t[i] != s[i]);
                    assert_eq!(result.is_none(), conflict);
                    if let Some(result) = result {
                        let mut actual = [None, None, None];
                        for e in result.extents {
                            assert_eq!(e.file_offset + 3, e.block_offset);
                            for pos in e.file_offset..e.file_offset + e.length {
                                assert!(actual[pos as usize].replace(e.block.clone()).is_none());
                            }
                        }
                        for i in 0..3 {
                            let expected = if b[i] == t[i] { &s[i] } else { &t[i] };
                            assert_eq!(&actual[i], expected);
                        }
                    }
                }
            }
        }
    }
}
