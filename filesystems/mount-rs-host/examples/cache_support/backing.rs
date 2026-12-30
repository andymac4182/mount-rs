//! Count backing traffic and encode each synthetic read key in the returned bytes.
use async_trait::async_trait;
use mount_rs_core::{
    Result,
    storage::{BlockId, BlockStore},
};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) struct Backing {
    pub data: Vec<u8>,
    pub gets: AtomicUsize,
    pub puts: AtomicUsize,
    duplicate: bool,
}

impl Backing {
    pub fn new(size: usize, duplicate: bool) -> Self {
        Self {
            data: vec![0x5a; size],
            gets: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
            duplicate,
        }
    }
}

#[async_trait]
impl BlockStore for Backing {
    fn durable(&self) -> bool {
        false
    }
    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        tokio::task::yield_now().await;
        let number =
            id.0.strip_prefix("read-")
                .unwrap()
                .parse::<usize>()
                .unwrap();
        let mut bytes = self.data.clone();
        bytes[..8].copy_from_slice(&(number as u64).to_le_bytes());
        Ok(bytes)
    }
    async fn put(&self, _: &[u8]) -> Result<BlockId> {
        let n = self.puts.fetch_add(1, Ordering::Relaxed);
        Ok(BlockId(format!(
            "write-{}",
            if self.duplicate { 0 } else { n }
        )))
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    async fn delete(&self, _: &BlockId) -> Result<()> {
        unreachable!()
    }
}
