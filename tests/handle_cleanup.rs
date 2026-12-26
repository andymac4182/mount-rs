use async_trait::async_trait;
use mount_rs_core::*;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicUsize, Ordering},
};

struct FailingHandle(Arc<AtomicUsize>);
#[async_trait]
impl FileHandle for FailingHandle {
    async fn read(&self, _: &mut [u8], _: Option<u64>) -> Result<usize> {
        Err(FsError::new(ErrorCode::Eio))
    }
    async fn write(&self, _: &[u8], _: Option<u64>) -> Result<usize> {
        Ok(usize::MAX)
    }
    async fn stat(&self) -> Result<Stats> {
        Err(FsError::enosys("fstat"))
    }
    async fn truncate(&self, _: u64) -> Result<()> {
        Err(FsError::enosys("ftruncate"))
    }
    async fn close(&self) -> Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct Driver(Arc<AtomicUsize>);
#[async_trait]
impl FsDriver for Driver {
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn stat(&self, _: &str) -> Result<Stats> {
        Err(FsError::enosys("stat"))
    }
    async fn readdir(&self, _: &str) -> Result<Vec<DirEntry>> {
        Err(FsError::enosys("readdir"))
    }
    async fn open(&self, _: &str, _: &str, _: u32) -> Result<Arc<dyn FileHandle>> {
        Ok(Arc::new(FailingHandle(self.0.clone())))
    }
}
#[tokio::test]
async fn helpers_close_handles_after_io_failure_or_invalid_byte_count() {
    let closed = Arc::new(AtomicUsize::new(0));
    let fs = Loopback::new(Driver(closed.clone()));
    assert_eq!(fs.lstat("/f").await.unwrap_err().code, ErrorCode::Enosys);
    assert_eq!(fs.read_file("/f").await.unwrap_err().code, ErrorCode::Eio);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    assert_eq!(
        fs.write_file("/f", b"hello").await.unwrap_err().code,
        ErrorCode::Eio
    );
    assert_eq!(closed.load(Ordering::SeqCst), 2);
}

struct ReadProbe {
    inner: Arc<dyn FileHandle>,
    size: Option<u64>,
    limit: usize,
    bad_eof: bool,
    requests: [OnceLock<(u64, usize)>; 8],
    count: AtomicUsize,
}

#[async_trait]
impl FileHandle for ReadProbe {
    async fn pin_read_version(&self) -> Result<Option<Stats>> {
        let Some(size) = self.size else {
            return Ok(None);
        };
        let mut stats = self.inner.pin_read_version().await?.unwrap();
        stats.size = size;
        Ok(Some(stats))
    }
    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        let index = self.count.fetch_add(1, Ordering::Relaxed);
        self.requests[index]
            .set((position.unwrap(), buffer.len()))
            .unwrap();
        let len = self.limit.min(buffer.len());
        let n = self.inner.read(&mut buffer[..len], position).await?;
        Ok(if self.bad_eof && n == 0 {
            buffer.len() + 1
        } else {
            n
        })
    }
    async fn write(&self, _: &[u8], _: Option<u64>) -> Result<usize> {
        unreachable!()
    }
    async fn stat(&self) -> Result<Stats> {
        panic!("reading must not require another stat")
    }
    async fn truncate(&self, _: u64) -> Result<()> {
        unreachable!()
    }
    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }
}

#[tokio::test]
async fn pinned_reads_handle_short_reads_size_mismatches_and_continuations() {
    let fs = mount_rs_memfs::MemoryFs::empty();
    fs.write_file("/f", b"abcde").await.unwrap();
    for (size, start, first_len) in [
        (Some(5), 0, 5),
        (Some(0), 0, 1),
        (Some(2), 0, 2),
        (Some(8), 0, 8),
        (Some(u64::MAX), 0, 65536),
        (None, 0, 65536),
        (Some(5), 2, 65536),
    ] {
        let reader = Arc::new(ReadProbe {
            inner: fs.open("/f", "r", 0).await.unwrap(),
            size,
            limit: 2,
            bad_eof: false,
            requests: Default::default(),
            count: AtomicUsize::new(0),
        });
        let prefix = b"abcde"[..start].to_vec();
        let data = driver::read_file_from_handle(reader.clone(), "/f", prefix)
            .await
            .unwrap();
        assert_eq!(data, b"abcde");
        assert_eq!(
            reader.inner.stat().await.unwrap_err().code,
            ErrorCode::Ebadf
        );
        let count = reader.count.load(Ordering::Relaxed);
        assert_eq!(reader.requests[0].get(), Some(&(start as u64, first_len)));
        assert_eq!(reader.requests[count - 1].get().unwrap().0, 5);
    }
}

#[tokio::test]
async fn pinned_reads_keep_the_chunk_limit_and_reject_an_invalid_eof_count() {
    let fs = mount_rs_memfs::MemoryFs::empty();
    let data = vec![42; 256 * 1024];
    fs.write_file("/f", &data).await.unwrap();
    let reader = Arc::new(ReadProbe {
        inner: fs.open("/f", "r", 0).await.unwrap(),
        size: Some(data.len() as u64),
        limit: usize::MAX,
        bad_eof: true,
        requests: Default::default(),
        count: AtomicUsize::new(0),
    });
    let result = driver::read_file_from_handle(reader.clone(), "/f", Vec::new()).await;
    assert_eq!(result.unwrap_err().code, ErrorCode::Eio);
    assert_eq!(
        reader.inner.stat().await.unwrap_err().code,
        ErrorCode::Ebadf
    );
    assert_eq!(reader.count.load(Ordering::Relaxed), 5);
    assert!(
        reader.requests[..5]
            .iter()
            .all(|x| x.get().unwrap().1 <= 65536)
    );
    assert_eq!(reader.requests[4].get(), Some(&(data.len() as u64, 1)));
}
