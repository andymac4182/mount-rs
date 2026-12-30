# Choosing file chunks

Fixed chunks suit frequent positional writes. FastCDC can reuse more existing
blocks when a whole-file replacement shifts the contents, for example after
inserting a header. Either layout supports copy-on-write branches. Chunk size
controls how file bytes are split. A storage pack may contain many chunks.

## Enable FastCDC

Choose the policy at repository creation. The branch CLI defaults to fixed
1 MiB chunks. This command selects FastCDC with a 256 KiB minimum, 1 MiB
target and 4 MiB maximum.

```sh
mount-rs branch --repo ./example-repo init --fastcdc
```

In Rust, use `ChunkedOptions::fastcdc(owner, min_size, avg_size, max_size)`.
Pass even sizes in bytes, ordered from smallest to largest. The provider's
block limit must accommodate the maximum. The namespace and each file
record their chunker. Reopening a repository with different defaults leaves
those settings intact. Clients must understand the persisted `fastcdc-v2020`
version 1 layout before opening it.

Whole-file writes and streamed replacements select the same boundaries for
the same bytes, independent of upload fragment size. Each positional write
chunks just the incoming range and retains references to unaffected slices
of the old blocks. A sparse write beyond EOF leaves a hole. This avoids
reading old payloads but many small edits can fragment the extent list.
Replacing the whole file rechunks it.

## Reproduce the prefix insertion comparison

From the repository root, run these commands sequentially.

```sh
./scripts/cargo-shared test --locked -p mount-rs-core --lib chunking::
./scripts/cargo-shared test --locked -p mount-rs-chunked --lib fastcdc
./scripts/cargo-shared run --locked -p mount-rs-chunked --example shifted_chunks
```

The [example](../filesystems/mount-rs-chunked/examples/shifted_chunks.rs)
writes the same deterministic 8 MiB input to two independent memory-backed
filesystems. It prepends 13 bytes, replaces each file, checks readback and
compares the resulting block IDs to the originals. Both configurations use
a 64 KiB target for this experiment. FastCDC uses 16 KiB and 256 KiB bounds.

| Layout | Original blocks | Replacement blocks | Bytes reusing old blocks | Bytes in new blocks |
| --- | ---: | ---: | ---: | ---: |
| Fixed | 128 | 129 | 0 | 8,388,621 |
| FastCDC | 104 | 104 | 8,332,902 | 55,719 |

On this input, 99.34% of the replacement bytes reused existing FastCDC
blocks. These are logical layout counts. A provider can receive duplicate
puts even when it stores only one copy. Measure upload bytes and request
counts on the intended backing store before estimating network cost. See
the [measured packed-store reads and writes](benchmarks/branches-20261230/README.md#bytes-written-after-an-edit)
for this prefix edit and a 4 KiB overwrite.
