# Writable filesystem branches

A branch is a name pointing at an immutable revision of a filesystem.
Forking adds a name, its own inode range and a writer lease slot. The new
branch shares all existing pages and file blocks. Editing a file creates a
new revision and advances only the edited branch. A snapshot keeps a name
fixed at one revision.

The catalog belongs in a trusted directory on one Unix host with SQLite
transactions, advisory file locks and durable file and directory sync.
Each repository verifies its block authority on open. The private SQLite
store uses physical file checks on macOS or GNU Linux and is the only
store eligible for automatic payload deletion. External stores
can have multiple owners and require coordinated reclamation. To make an
independent copy in a different store, use the copying fork in
`mount-rs-versioned`.

## Edit a worker branch and review the result

The example runs in a temporary directory. It reads the original and
the edit side by side before publishing the reviewed revision.

```rust
use mount_rs_branches::{LandMode, MergeOptions, Repository};
use mount_rs_chunked::ChunkedOptions;
use mount_rs_core::FsDriver;

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let options = ChunkedOptions::fixed("seed", 64 * 1024)?;
    let repo = Repository::init(dir.path(), options.clone()).await?;
    let writer = repo.checkout("main", options).await?;
    writer.write_file("/note", b"old text").await?;
    writer.shutdown().await?;
    drop(writer);

    let snapshot = repo.snapshot("main", "original").await?;
    let fork = repo.fork("original", "worker").await?;
    assert_eq!(fork.revision, snapshot.revision);
    let worker = format!("worker#{}", fork.id);
    repo.overwrite(&worker, "/note", 0, b"new", Some(fork.revision)).await?;
    let read = async |name: &str| repo.view(name).await?.read_file("/note").await;
    assert_eq!(read("main").await?, b"old text");
    assert_eq!(read(&worker).await?, b"new text");

    let policy = MergeOptions::default();
    let mode = LandMode::Merge;
    let review = repo.review("main", &worker, mode, &policy).await?;
    assert!(review.conflicts.is_empty());
    let result = repo.land_reviewed(
        "main", &worker, mode, &policy,
        review.target_revision, review.source_revision,
    ).await?;
    assert!(result.revision.is_some());
    assert_eq!(read("main").await?, b"new text");
    assert_eq!(read("original").await?, b"old text");
    Ok(())
}

#[cfg(not(unix))]
fn main() {}
```

Use `name#id` to bind a request to a branch incarnation. Recreating a
deleted name gives it a different ID. Use the same selectors, mode and
policy for review and publication. Inspect conflicts before landing. If
either reviewed revision changed while the request waited in the queue,
obtain a new review.

## Choosing an access path

* `Repository::view` pins a published revision. Paths and file ranges
  load on demand. A view never observes later changes to its branch.
* `Repository::overwrite` patches one regular file on an idle branch. It
  loads that file's layout and replaces only the affected metadata paths.
* `Repository::checkout` opens a full writable filesystem with an exclusive
  branch lease. Use it for long-lived mounts, creating files and renames.
  Sync a live writer before forking to include buffered changes.
* `Repository::checkout_with_writeback` adds an upload queue with a
  configurable acknowledgement boundary. A journal survives process exit
  on the same host. Recover it on the same branch before reclamation.
* `Repository::checkpoint` exports a clean catalog to a supported external
  store. Keep the receipt and the complete backing outside the host's
  failure domain for recovery after host loss.
