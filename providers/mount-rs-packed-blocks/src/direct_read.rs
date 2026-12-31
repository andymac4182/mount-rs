//! Read-only grants for exact slices of published immutable packs.

use std::time::Duration;

use mount_rs_core::storage::BlockExtent;
use mount_rs_core::{ErrorCode, FsError, Result};
use object_store::signer::{HeaderName, HeaderValue, Method, SignedUrlOptions, Signer};

use super::{PackedBlockStore, invalid, validate_id};

/// A bearer grant. Send only to the authorized file reader and omit from logs.
#[derive(serde::Serialize)]
pub struct SignedPackRead {
    pub file_offset: u64,
    pub length: u64,
    pub range: String,
    pub url: String,
}

impl PackedBlockStore {
    /// Sign the exact referenced region of a published pack for each extent.
    /// Use a signer attached to this store's bucket. This is a trusted server
    /// API: resolve extents from an authorized pinned revision before calling.
    pub async fn sign_file_extents(
        &self,
        signer: &dyn Signer,
        extents: &[BlockExtent],
        expires_seconds: u64,
    ) -> Result<Vec<SignedPackRead>> {
        if !(1..=300).contains(&expires_seconds) || extents.len() > 128 {
            return Err(invalid(
                "direct reads require 1–300 seconds and at most 128 extents",
            ));
        }
        if !self.inner.durable || self.inner.local_root.is_some() {
            return Err(invalid("direct reads require durable remote packs"));
        }
        if extents.is_empty() {
            return Ok(Vec::new());
        }
        let catalog = self.catalog(false, true).await?;
        let expires = Duration::from_secs(expires_seconds);
        let mut plan = Vec::with_capacity(extents.len());
        for extent in extents {
            validate_id(&extent.block)?;
            let location = catalog.lookup(&extent.block).ok_or_else(|| {
                FsError::new(ErrorCode::Enoent).with_message("direct read block is not published")
            })?;
            if extent.length == 0
                || extent.length > location.length.saturating_sub(extent.block_offset)
            {
                return Err(invalid("direct read range exceeds its pack member"));
            }
            let start = location.offset + extent.block_offset;
            let end = start + extent.length - 1;
            let range = format!("bytes={start}-{end}");
            let header = HeaderValue::from_str(&range)
                .map_err(|_| invalid("invalid direct read range header"))?;
            // Signing Range is mandatory. A full pack can contain bytes from
            // other files or revisions, including bytes outside a live extent.
            let options = SignedUrlOptions::new()
                .with_signed_header(HeaderName::from_static("range"), header);
            let path = self
                .domain(catalog.binding())
                .join("data")
                .join(location.key.as_str());
            let url = signer
                .signed_url_opts(Method::GET, &path, expires, &options)
                .await
                .map_err(|_| FsError::backend("could not sign the exact direct read range"))?;
            if url.scheme() != "https" {
                return Err(invalid("direct reads require an HTTPS URL"));
            }
            plan.push(SignedPackRead {
                file_offset: extent.file_offset,
                length: extent.length,
                range,
                url: url.into(),
            });
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::storage::BlockStore;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path, signer::Url};
    use std::sync::Arc;

    #[derive(Debug)]
    struct RangeSigner {
        store: Arc<InMemory>,
        expected: &'static [u8],
    }

    #[async_trait::async_trait]
    impl Signer for RangeSigner {
        async fn signed_url(
            &self,
            _method: Method,
            _path: &Path,
            _expires: Duration,
        ) -> object_store::Result<Url> {
            panic!("the provider must never sign an unrestricted pack")
        }

        async fn signed_url_opts(
            &self,
            method: Method,
            path: &Path,
            expires: Duration,
            options: &SignedUrlOptions,
        ) -> object_store::Result<Url> {
            assert_eq!(method, Method::GET);
            assert_eq!(expires, Duration::from_secs(30));
            assert!(options.extra_query.is_empty());
            assert_eq!(options.signed_headers.len(), 1);
            let range = options.signed_headers["range"].to_str().unwrap();
            let (start, end) = range
                .strip_prefix("bytes=")
                .unwrap()
                .split_once('-')
                .unwrap();
            let start = start.parse::<u64>().unwrap();
            let end = end.parse::<u64>().unwrap();
            let actual = self.store.get_range(path, start..end + 1).await?;
            assert_eq!(actual.as_ref(), self.expected);
            Ok(Url::parse(&format!("https://bucket.example/{path}")).unwrap())
        }
    }

    #[tokio::test]
    async fn signed_read_only_grants_the_referenced_subrange_of_one_pack() {
        let backing = Arc::new(InMemory::new());
        let blocks =
            PackedBlockStore::new(backing.clone(), "repo", true, Default::default()).unwrap();
        blocks.prepare_concurrent_backing().await.unwrap();
        blocks.put(b"other file").await.unwrap();
        let id = blocks.put(b"hiddenVISIBLEhidden").await.unwrap();
        blocks.flush().await.unwrap();
        let signer = RangeSigner {
            store: backing,
            expected: b"VISIBLE",
        };
        let mut extent = BlockExtent {
            file_offset: 8192,
            block: id,
            block_offset: 6,
            length: 7,
        };
        let plan = blocks
            .sign_file_extents(&signer, std::slice::from_ref(&extent), 30)
            .await
            .unwrap();
        assert_eq!(plan.len(), 1);
        assert_eq!((plan[0].file_offset, plan[0].length), (8192, 7));
        extent.length = 4096;
        assert!(
            blocks
                .sign_file_extents(&signer, &[extent], 30)
                .await
                .is_err()
        );
        assert!(blocks.sign_file_extents(&signer, &[], 301).await.is_err());
    }
}
