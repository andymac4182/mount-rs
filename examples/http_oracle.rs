// Run the Rust HTTP fixtures used by `scripts/check-http-parity.mjs`.
//
// The example intentionally does not mount anything or contact a remote
// service. It starts one authenticated, loopback-only S3 gateway and one
// authenticated WebDAV server over independent in-memory drivers, prints
// their ephemeral URLs, and waits for EOF on stdin so the Node harness can
// shut them down cleanly on macOS and Linux.

use std::io::{self, Read, Write};
use std::sync::Arc;

use async_trait::async_trait;
use mount_rs_core::{Capabilities, DirEntry, FileHandle, FsDriver, MkdirOptions, Stats};
use mount_rs_memfs::MemoryFs;
use mount_rs_s3::{Credentials, S3ServerOptions, create_s3_server};
use mount_rs_webdav::{WebdavServerOptions, create_webdav_server};

const ACCESS_KEY: &str = "AKIAMOUNTX7GATEWAY9";
const SECRET_KEY: &str = "test-secret-key";
const REGION: &str = "us-east-1";
const WEBDAV_USER: &str = "ada";
const WEBDAV_PASSWORD: &str = "a pass:word";
const FIXED_MTIME_MS: i64 = 1_600_000_000_000;

#[derive(Clone)]
struct FixedMtimeDriver {
    inner: MemoryFs,
}

impl FixedMtimeDriver {
    fn new(inner: MemoryFs) -> Self {
        Self { inner }
    }

    fn fix_stats(&self, path: &str, stats: Stats) -> Stats {
        // The S3 gateway uses the upload-directory mtime to reap abandoned
        // multipart uploads. Keep that one private directory timestamp live
        // in the parity fixture; public objects and staged part files still
        // use the deterministic timestamp used by the comparison.
        let relative = path.strip_prefix('/').unwrap_or(path);
        let private_multipart_directory = relative
            .strip_prefix(mount_rs_s3::MULTIPART_PREFIX)
            .and_then(|suffix| suffix.strip_prefix('/'))
            .is_some_and(|upload_id| !upload_id.is_empty() && !upload_id.contains('/'));
        if private_multipart_directory {
            return stats;
        }
        fixed_times(stats)
    }
}

fn fixed_times(mut stats: Stats) -> Stats {
    stats.atime_ms = FIXED_MTIME_MS;
    stats.mtime_ms = FIXED_MTIME_MS;
    stats.ctime_ms = FIXED_MTIME_MS;
    stats.birthtime_ms = FIXED_MTIME_MS;
    stats
}

// The gateway checks each opened part against the ETag from its path.
// Keep the same clock on both sides, including pinned read versions.
struct FixedMtimeHandle(Arc<dyn FileHandle>);

#[async_trait]
impl FileHandle for FixedMtimeHandle {
    fn fd(&self) -> Option<u64> {
        self.0.fd()
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> mount_rs_core::Result<usize> {
        self.0.read(buffer, position).await
    }

    async fn write(&self, buffer: &[u8], position: Option<u64>) -> mount_rs_core::Result<usize> {
        self.0.write(buffer, position).await
    }

    fn write_requires_completion(&self) -> bool {
        self.0.write_requires_completion()
    }

    async fn stat(&self) -> mount_rs_core::Result<Stats> {
        self.0.stat().await.map(fixed_times)
    }

    async fn pin_read_version(&self) -> mount_rs_core::Result<Option<Stats>> {
        Ok(self.0.pin_read_version().await?.map(fixed_times))
    }

    async fn content_tag(&self) -> mount_rs_core::Result<Option<String>> {
        self.0.content_tag().await
    }

    async fn truncate(&self, length: u64) -> mount_rs_core::Result<()> {
        self.0.truncate(length).await
    }

    async fn sync(&self) -> mount_rs_core::Result<()> {
        self.0.sync().await
    }

    async fn datasync(&self) -> mount_rs_core::Result<()> {
        self.0.datasync().await
    }

    async fn close(&self) -> mount_rs_core::Result<()> {
        self.0.close().await
    }
}

#[async_trait]
impl FsDriver for FixedMtimeDriver {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    async fn stat(&self, path: &str) -> mount_rs_core::Result<Stats> {
        Ok(self.fix_stats(path, self.inner.stat(path).await?))
    }

    async fn lstat(&self, path: &str) -> mount_rs_core::Result<Stats> {
        Ok(self.fix_stats(path, self.inner.lstat(path).await?))
    }

    async fn readdir(&self, path: &str) -> mount_rs_core::Result<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn readdir_bounded(
        &self,
        path: &str,
        max_entries: usize,
    ) -> mount_rs_core::Result<Vec<DirEntry>> {
        self.inner.readdir_bounded(path, max_entries).await
    }

    async fn open(
        &self,
        path: &str,
        flags: &str,
        mode: u32,
    ) -> mount_rs_core::Result<Arc<dyn FileHandle>> {
        let handle = self.inner.open(path, flags, mode).await?;
        Ok(Arc::new(FixedMtimeHandle(handle)))
    }

    async fn mkdir(
        &self,
        path: &str,
        options: MkdirOptions,
    ) -> mount_rs_core::Result<Option<String>> {
        self.inner.mkdir(path, options).await
    }

    async fn rmdir(&self, path: &str) -> mount_rs_core::Result<()> {
        self.inner.rmdir(path).await
    }

    async fn unlink(&self, path: &str) -> mount_rs_core::Result<()> {
        self.inner.unlink(path).await
    }

    async fn rename(&self, old_path: &str, new_path: &str) -> mount_rs_core::Result<()> {
        self.inner.rename(old_path, new_path).await
    }

    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> mount_rs_core::Result<()> {
        self.inner.utimes(path, atime_ms, mtime_ms).await
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let credentials = Credentials::new(ACCESS_KEY, SECRET_KEY);
    let s3 = create_s3_server(
        FixedMtimeDriver::new(MemoryFs::empty()),
        S3ServerOptions::default(),
        Some(credentials),
        Some(REGION.to_owned()),
    )
    .await?;

    let webdav = create_webdav_server(
        Arc::new(FixedMtimeDriver::new(MemoryFs::empty())),
        WebdavServerOptions::default().with_credentials(WEBDAV_USER, WEBDAV_PASSWORD),
    )?;
    webdav.listen().await?;

    println!(
        "MOUNT_RS_HTTP_ORACLE_READY {}",
        serde_json::json!({
            "s3": s3.url(),
            "webdav": webdav.url(),
        })
    );
    io::stdout().flush()?;

    // A blocking stdin read is isolated from the Tokio workers. The harness
    // closes the pipe after the differential run, which gives both servers a
    // normal close path without requiring platform-specific signal APIs.
    tokio::task::spawn_blocking(|| {
        let mut byte = [0_u8; 1];
        let _ = io::stdin().read(&mut byte);
    })
    .await?;

    s3.close().await?;
    webdav.close().await?;
    Ok(())
}

#[tokio::test]
async fn staged_part_keeps_its_path_metadata_on_the_pinned_handle() -> mount_rs_core::Result<()> {
    let driver = FixedMtimeDriver::new(MemoryFs::empty());
    let path = "/part-1";
    let writer = driver.open(path, "w", 0o600).await?;
    writer.write(b"first", None).await?;
    let original = driver.stat(path).await?;
    assert_eq!(original.mtime_ms, FIXED_MTIME_MS);

    let reader = driver.open(path, "r", 0).await?;
    assert_eq!(reader.stat().await?, original);
    assert_eq!(reader.pin_read_version().await?.unwrap(), original);
    writer.write(b"second", Some(0)).await?;
    writer.close().await?;

    assert_ne!(driver.stat(path).await?.size, original.size);
    assert_eq!(reader.stat().await?, original);
    let mut bytes = [0; 6];
    assert_eq!(reader.read(&mut bytes, None).await?, 5);
    assert_eq!(&bytes[..5], b"first");
    reader.close().await
}
