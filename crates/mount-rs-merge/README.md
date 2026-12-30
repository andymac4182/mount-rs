# Filesystem merge rules

This crate compares three snapshots from one trusted repository. Supply a common ancestor, the target and the source, in that order. The caller owns branch selection, retention, access control and publication.

- `diff(base, head)` reports additions, removals, renames and modifications at absolute paths. A directory move appears once. A unique removed name paired with a unique added name for one inode is a rename. Other hard link changes appear individually. Each modified inode appears once at its first link in parent-inode and name order.
- `merge(base, target, source, &options)` compares metadata and immutable references. It performs zero payload reads or writes. The result contains a valid namespace only when there are no conflicts. Text and JSON conflicts remain pending at this layer.
- `preview_with_blocks` and `merge_with_blocks` use the same conflict rules and also run selected file resolvers. Preview never writes blocks. A successful merge can produce new immutable blocks. Flush them before publishing with a lease and a compare-and-swap against the target revision. On failure or a lost race the produced blocks may be unreachable, so include staged publications in retention before collecting garbage.
- `preview_with_handler` and `merge_with_handler` run an application-supplied, deterministic `ContentMerge` implementation for unresolved file conflicts under the default policy. Explicit path decisions take precedence. Returning `Ok(None)` leaves the conflict unresolved.

## Resolution

By default, different edits to the same file conflict. Independent directory links, permissions, owner and group changes can merge. Stable inode IDs let a change follow a rename. Moving a directory retains its children. A delete against a changed subtree conflicts at the removed directory. Choosing the surviving version retains unchanged siblings. Conflicting renames, name collisions, and incompatible metadata have separate conflict kinds. A directory cycle cannot be published.

`MergeOptions.paths` accepts exact canonical absolute paths from the conflict list. `Ours` selects the target, `Theirs` selects the source and `KeepBoth` saves two regular files under the target name and a free sibling such as `report.source` or `report.source.1`. The target's open unlinked orphans remain private. Source orphans are excluded.

`merge_extents` opts into reference-level merging for equal-length regular files with identical chunking configurations. The algorithm sweeps all three sorted layouts and compares block IDs and offsets across extent boundaries, including sparse gaps. Distinct edits within one replaced block cannot be proven independent. Applications must establish whether disjoint edits are safe for their file format.

`Text` combines non-overlapping UTF-8 line changes up to 16 MiB per input and output. `Json` combines independent object field changes up to 1 MiB. Duplicate keys, ambiguous edits and exceeded resolver bounds leave a conflict. Regular files saved through a temporary file and rename can be merged by path when all three versions are single-linked, the new inodes are fresh, permissions agree and no old file was moved elsewhere.

## Identity and cost

Allocate disjoint inode ranges per writable branch and reserve a fresh range for new merged names. The planner can remap independent allocations that happen to collide, preserving incoming references and aliases. A repository using overlapping ranges must retain and translate that provenance for future comparisons. Validate and pin all three revisions before invoking the planner.

The namespace planner currently indexes the complete materialized input metadata. Its memory use is proportional to names and inodes, plus changed layouts and bounded file resolver buffers. It does not require the full payload working set or allocate buffers proportional to sparse offsets.

Run `./scripts/cargo-shared test -p mount-rs-merge --locked` from the repository root.
