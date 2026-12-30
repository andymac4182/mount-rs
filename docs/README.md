# Documentation index

- [The branch guide](branches.md) explains shared forks, landing, retention,
  cache isolation and writeback recovery. See [checkpoints](branch-checkpoints.md),
  [measurements](benchmarks/branches-20261230/README.md),
  [branch workloads](benchmarks/branch-scaling.md),
  [single-file edits](benchmarks/lazy-overwrite.md) and
  [chunking policies](content-chunking.md).
- [Database hosting](branch-hosting.md) covers a single active mount, gateway
  and coordinator configuration, cache peers and failure recovery. See the
  [mounted database tests](../tests/branch_hosting/README.md) and their
  [measured results](benchmarks/branch-hosting-20261230/README.md).
- [Code architecture](code-architecture.md): workspace map, dependency direction
  and extension recipes.
- [Request performance and reliability](request-performance.md) traces the
  data paths, records local measurements and prioritises follow-up tests.
- [Local journals](local-journal.md) covers a single-host storage option,
  the 1,000-drive configuration, page reuse, recovery, imports and compaction.
- [macOS usage](macos-usage.md): native NFS mount, Finder path, and backend
  prerequisites.
- [Storage composition and durability](../ARCHITECTURE.md): provider roles,
  publication ordering and verified safety boundaries.
- [Work tracker](../WORK_TRACKER.md) and [porting status](../PORTING_STATUS.md):
  current delivery and revision-specific acceptance evidence.
- [Requirements](../REQUIREMENTS.md) and [dependency policy](../DEPENDENCIES.md):
  intended contract and dependency rules.
- [Public API parity](public-api-parity.md): consumer-facing compatibility.
- [AWS S3 operations](aws-s3-operations-runbook.md) and
  [production rollout](aws-s3-production-rollout.md): service gates and
  deployment boundaries.
