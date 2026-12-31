# Choosing file chunks

Fixed chunks suit frequent positional writes. FastCDC can reuse more existing
blocks when a whole-file replacement shifts the contents, for example after
inserting a header. Either layout supports copy-on-write branches. Chunk size
controls how file bytes are split. A storage pack may contain many chunks.

## Enable sliced positional writes

For frequent small overwrites, choose fixed whole-file boundaries with
sliced positional writes when creating the repository:

```sh
mount-rs branch --repo ./example-repo init --sliced-writes --block-bytes 65536
```

A 4 KiB overwrite inside a 64 KiB block stores the changed 4 KiB. The
prefix and suffix keep references to the old block. Full-file replacement
and streamed uploads keep the configured fixed boundaries. In Rust use
`ChunkedOptions::fixed_sliced(owner, chunk_size)`. Every reader and writer
of the repository must understand the persisted `fixed-size-sliced`
version 1 configuration. Reopening an existing repository keeps its
original policy.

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

## Compact fragmented files

Run extent maintenance separately from the database or agent's write path.
During an idle period, use the branch's exact incarnation and published
revision:

```sh
mount-rs branch --repo ./example-repo compact-file 'worker#2' /data.db \
  --passes 8 --expected-revision 42
```

Each pass looks for at least eight adjacent extents and can rewrite one
contiguous run, up to the smaller of 256 KiB and the file's chunk-size
limit. Holes, file attributes, hard links and pinned revisions keep their
original behavior. With `--passes`, the command gives a background
maintenance job a bounded amount of work. It checks each pass against the
incarnation and revision from the previous pass. An active writer or head
change stops the job with an error. Earlier passes may already have
committed.

Use the returned `next_offset` and `revision.id` as the next invocation's
`--offset` and `--expected-revision`. A null offset means the scan finished.
A pass with no candidate uploads nothing and publishes no revision.
The bounds apply to the scan and payload rewrite. Opening and replacing
the file's layout still needs its metadata pages. Compaction changes block
references and can look like an overlapping edit when merging older forks.
Prefer compacting a shared base before making new forks.

For supervised maintenance of a single file, run the periodic command in
the foreground under your process supervisor.

```sh
mount-rs branch --repo ./example-repo compact-file-watch 'worker#2' /data.db \
  --interval-seconds 60
```

The command pins the branch incarnation on startup and runs one bounded pass
at a time. It waits the configured interval between attempts. A completed
scan stays idle until the branch advances. A different revision restarts
the scan at byte zero. It reports completed passes and deferrals as JSON
lines, and retries a busy writer at the next interval. Interrupt it with
Ctrl-C or, on Unix, SIGTERM. An in-flight pass finishes before shutdown.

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
