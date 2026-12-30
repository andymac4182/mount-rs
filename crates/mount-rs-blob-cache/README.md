# Sharing cached blocks between filesystem branches

Use `CachedBlockStore` for an individual drive. Use `RepositoryCache` when
one trusted repository coordinator owns all branches and has verified a single
immutable block provider. The cache can reuse content across writable
checkouts and historical views. It cannot establish which paths a client may
read.

## Open and authorize

1. Read the repository ID and physical block authority from the trusted
   catalog. Bind them to the cluster and authenticated tenant partition.
   Identity fields must be nonempty, NUL-free and at most 256 bytes.
2. Open one `RepositoryCache` and clone it for the repository. Opening calls
   the provider's `verify_concurrent_backing` with the stored authority.
   Providers lacking this operation cannot enable repository sharing. The
   cache never initializes a missing identity. A failed provider recheck
   disables all clones of that instance. Initialize the catalog first and
   then use `Repository::open_with` to attach the cache. The catalog must
   match the cache's repository ID even if several catalogs legitimately
   share one physical block authority.
3. Authorize access to the branch and file before resolving the path in a
   pinned revision. Pass its trusted regular-file node to `cache.file`.
   Keep the pin and revocation check in the closure. Return only the
   `RepositoryFile` to the consumer. Each read and speculative fetch checks
   the grant, including on RAM hits. The file exposes logical ranges within
   the pinned layout. An unreferenced part of a block stays inaccessible.
4. Put each branch's writeback journal above the shared cache. The cache
   admits new writes only after a successful backing flush. Its RAM and disk
   tiers are expendable. Only the coordinator may delete blocks after
   checking all live roots, pins and in-flight writes.

The key includes cluster, partition, repository, integrity policy, physical
authority and immutable block ID. A separate digest namespace keeps a
repository distinct from an ordinary drive with the same spelling.
Branch names do not participate in this key. The existing partition
permissions still apply to the optional authenticated peer runtime.
Treat the cache owner, provider and peers allowed for that partition as
trusted storage infrastructure. Never base an authorization decision on
a cache hit or give clients the raw block store.

The [working branch example](../../filesystems/mount-rs-branches/examples/branch_cache.rs)
creates a SQLite repository, reopens it with a shared cache, warms a fork,
reads the parent, changes the fork and revokes a reader.

```sh
./scripts/cargo-shared run --locked -p mount-rs-branches --example branch_cache
./scripts/cargo-shared test --locked -p mount-rs-branches --test branch_cache
```

## Packed backing stores

The repository wrapper passes grouped writes through the same admission
barrier as individual writes. With SHA-256 block identities and local-only
caching, it combines cold range requests using the backing provider's
`read_batch` capability. The cache admits only digest-verified whole blocks.
A prefix that fails whole-block verification takes the ordinary verified
fetch path, which can issue an extra request. Distributed deployments use
the normal per-block lookup so peer discovery, request limits and shared
miss handling remain in effect.

## Read-ahead

`RepositoryFile::prefetch(offset, length)` warms a logical range. The default
window spans at most 4 MiB and eight distinct blocks. A sparse gap costs no
requests. A partial extent can still require a whole block transfer.
`PrefetchReport` includes resident blocks. Use the cache metrics for backing
request counts. Prefetch makes no residency guarantee after eviction.

Sequential read-ahead starts after two contiguous forward reads from the
same reader. A seek or dropping the reader cancels outstanding speculative
work. Each reader has at most one task. All clones of a cache share four
prefetch slots. Explicit requests can wait for a slot and automatic
read-ahead skips a saturated window. Set `PrefetchPolicy::sequential` to
`false` for arbitrary reads. Normal block-store calls share cached content
without predicting file order from opaque IDs.

## Reproduce the fanout check

```sh
./scripts/cargo-shared test --locked -p mount-rs-blob-cache repository::tests -- --nocapture
```

The matched profile reads 32 distinct 4 KiB blocks from each of eight
branches, one operation in flight. It checks bytes and backing requests
for separate scopes versus shared scope, and prints elapsed throughput and
read p50/p99. This is a deterministic local request-count test with an
in-memory backing. Wall-clock timings include host scheduling and have no
pass threshold. The test does not measure network or object-store latency.

For 256 reads in that fixture, the separate scopes issued 256 backing
requests and fetched 1,048,576 bytes. The repository scope issued 32
requests and fetched 131,072 bytes. Every reader requested the same blocks
in order with automatic read-ahead disabled. Different working sets and
eviction pressure will change the reuse rate.
