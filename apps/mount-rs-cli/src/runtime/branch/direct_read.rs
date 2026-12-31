use std::path::Path;

use serde_json::json;

use super::{Backing, CliError, PackOptions, PackedBlockStore, Repository, output};

pub(super) async fn run(
    repo: &Path,
    backing: Backing,
    reference: &str,
    path: &str,
    offset: u64,
    length: u64,
    expires_seconds: u64,
) -> Result<(), CliError> {
    let Backing::PackedS3(config, prefix, target_bytes) = backing else {
        return Err(CliError::usage(
            "direct-read requires --packed-s3 and --region",
        ));
    };
    let store = config.build_signing_store()?;
    let blocks = PackedBlockStore::new(
        store.clone(),
        prefix,
        true,
        PackOptions {
            target_bytes,
            ..Default::default()
        },
    )?;
    let repository = Repository::open_with(repo, blocks.clone()).await?;
    let view = repository.view(reference).await?;
    let (length, extents) = view.file_read_extents(path, offset, length).await?;
    let reads = blocks
        .sign_file_extents(store.as_ref(), &extents, expires_seconds)
        .await?;
    output(&json!({
        "revision": view.revision().id,
        "offset": offset,
        "length": length,
        "expires_seconds": expires_seconds,
        "reads": reads,
    }))
}
