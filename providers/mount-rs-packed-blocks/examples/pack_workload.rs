//! Matched raw/packed object traffic. A fresh object backend and cold
//! reader for every run. One caller, 128 input blocks per flush/read batch.
//! Raw blocks are unique, so logical PUTs/uncached GETs are object requests.
//! Optional --delay-ms adds synthetic latency to every GET, including catalog
//! validation and ranges. --local uses separate temporary directories on
//! local disk with no injected delays. OS page caches may remain warm.

use std::sync::Arc;
use std::time::{Duration, Instant};

use mount_rs_core::storage::{BlockId, BlockRead, BlockStore};
use mount_rs_core::{ErrorCode, FsError, Result};
use mount_rs_object_store_blocks::ObjectStoreBlockStore;
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use object_store::{
    ObjectStore,
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};

const GROUP: usize = 128;
const COUNT: usize = 2048;
const SIZE: usize = 4096;

#[derive(Clone, Copy)]
struct Run {
    number: usize,
    delay_ms: u32,
    local: bool,
}

impl Run {
    fn directory(self) -> Result<Option<tempfile::TempDir>> {
        self.local
            .then(tempfile::tempdir)
            .transpose()
            .map_err(mount_rs_core::backend_error)
    }

    fn backend(self) -> Arc<dyn ObjectStore> {
        let store = InMemory::new();
        if self.delay_ms == 0 {
            return Arc::new(store);
        }
        Arc::new(ThrottledStore::new(
            store,
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(self.delay_ms.into()),
                ..Default::default()
            },
        ))
    }
}

fn get_delay(args: &[String]) -> Result<u32> {
    match args {
        [] => Ok(0),
        [flag, value] if flag == "--delay-ms" => value.parse().map_err(|_| {
            FsError::new(ErrorCode::Einval)
                .with_message("--delay-ms requires a non-negative integer")
        }),
        _ => Err(FsError::new(ErrorCode::Einval)
            .with_message("usage: pack_workload [--local | --delay-ms N]")),
    }
}

#[derive(Default)]
struct Times {
    nanos: Vec<u128>,
}

impl Times {
    fn print(&mut self, run: Run, provider: &str, phase: &str, puts: u64, gets: u64, bytes: u64) {
        self.nanos.sort_unstable();
        let percentile_us =
            |rank: usize| self.nanos[(self.nanos.len() * rank).div_ceil(100) - 1] as f64 / 1000.0;
        let seconds = self.nanos.iter().sum::<u128>() as f64 / 1e9;
        let bandwidth = (COUNT * SIZE) as f64 / (1024.0 * 1024.0) / seconds;
        println!(
            "{},{provider},{phase},{GROUP},{puts},{gets},{bytes},{bandwidth:.2},{:.2},{:.2},{},{}",
            run.number,
            percentile_us(50),
            percentile_us(99),
            run.delay_ms,
            if run.local { "local" } else { "memory" }
        );
    }
}

async fn write(store: &impl BlockStore, data: &[Vec<u8>]) -> Result<(Vec<BlockId>, Times)> {
    let mut ids = Vec::with_capacity(data.len());
    let mut times = Times::default();
    for group in data.chunks(GROUP) {
        let start = Instant::now();
        for bytes in group {
            ids.push(store.put(bytes).await?);
        }
        store.flush().await?;
        times.nanos.push(start.elapsed().as_nanos());
    }
    Ok((ids, times))
}

async fn read(store: &impl BlockStore, data: &[Vec<u8>], ids: &[BlockId]) -> Result<Times> {
    let mut times = Times::default();
    let mut output = vec![vec![0_u8; SIZE]; GROUP];
    for (id_group, expected) in ids.chunks(GROUP).zip(data.chunks(GROUP)) {
        let mut reads: Vec<_> = output
            .iter_mut()
            .zip(id_group)
            .map(|(buffer, id)| BlockRead {
                id,
                offset: 0,
                buffer,
            })
            .collect();
        let start = Instant::now();
        store.read_batch(&mut reads).await?;
        times.nanos.push(start.elapsed().as_nanos());
        assert_eq!(&output[..expected.len()], expected);
    }
    Ok(times)
}

async fn raw(run: Run, data: &[Vec<u8>]) -> Result<Vec<BlockId>> {
    let dir = run.directory()?;
    let backend = if let Some(dir) = &dir {
        Arc::new(
            // Match the durable payload writes in PackedBlockStore::open_local.
            object_store::local::LocalFileSystem::new_with_prefix(dir.path())
                .map_err(mount_rs_core::backend_error)?
                .with_fsync(true),
        ) as Arc<dyn ObjectStore>
    } else {
        run.backend()
    };
    let writer = ObjectStoreBlockStore::new(backend.clone(), "raw", run.local)?;
    let (ids, mut times) = write(&writer, data).await?;
    let stats = writer.stats();
    times.print(
        run,
        "raw",
        "write",
        stats.puts,
        stats.gets,
        stats.bytes_written,
    );
    drop(writer);
    let reader = ObjectStoreBlockStore::new(backend, "raw", run.local)?;
    let mut times = read(&reader, data, &ids).await?;
    let stats = reader.stats();
    assert_eq!(stats.cache_hits, 0);
    times.print(
        run,
        "raw",
        "cold_read",
        stats.puts,
        stats.gets,
        stats.bytes_read,
    );
    Ok(ids)
}

async fn packed(run: Run, data: &[Vec<u8>]) -> Result<Vec<BlockId>> {
    let dir = run.directory()?;
    let memory = run.backend();
    let open = || match &dir {
        Some(dir) => PackedBlockStore::open_local(dir.path(), PackOptions::default()),
        None => PackedBlockStore::new(memory.clone(), "packed", false, PackOptions::default()),
    };
    let writer = open()?;
    let (ids, mut times) = write(&writer, data).await?;
    let stats = writer.stats();
    times.print(
        run,
        "packed",
        "write",
        stats.pack_puts + stats.index_puts,
        stats.pack_gets + stats.index_gets,
        stats.pack_bytes_written + stats.index_bytes_written + stats.index_bytes_read,
    );
    drop(writer);
    let reader = open()?;
    let mut times = read(&reader, data, &ids).await?;
    let stats = reader.stats();
    times.print(
        run,
        "packed",
        "cold_read",
        stats.pack_puts + stats.index_puts,
        stats.pack_gets + stats.index_gets,
        stats.pack_bytes_read + stats.index_bytes_read,
    );
    Ok(ids)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let local = args == ["--local"];
    let delay_ms = if local { 0 } else { get_delay(&args)? };
    let data: Vec<_> = (0..COUNT)
        .map(|index| {
            let mut bytes = vec![0x55; SIZE];
            bytes[..8].copy_from_slice(&(index as u64).to_le_bytes());
            bytes
        })
        .collect();
    println!(
        "run,provider,phase,batch_blocks,object_puts,object_gets,transfer_bytes,logical_MiB_s,batch_p50_us,batch_p99_us,synthetic_get_delay_ms,backend"
    );
    for number in 1..=4 {
        let run = Run {
            number,
            delay_ms,
            local,
        };
        let (a, b) = if number % 2 == 1 {
            (raw(run, &data).await?, packed(run, &data).await?)
        } else {
            (packed(run, &data).await?, raw(run, &data).await?)
        };
        assert_eq!(a, b);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synthetic_latency_is_explicit_and_unambiguous() {
        assert_eq!(get_delay(&[]).unwrap(), 0);
        assert_eq!(get_delay(&["--delay-ms".into(), "1".into()]).unwrap(), 1);
        for invalid in [
            vec!["--delay-ms"],
            vec!["--delay-ms", "-1"],
            vec!["--delay-ms", "1.5"],
            vec!["--delay-ms", "1", "2"],
            vec!["--delay", "1"],
        ] {
            assert!(get_delay(&invalid.into_iter().map(String::from).collect::<Vec<_>>()).is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delay_applies_to_full_ranged_and_conditional_gets_only() {
        use object_store::{GetOptions, ObjectStoreExt, path::Path};
        let backend = Run {
            number: 1,
            delay_ms: 10,
            local: false,
        }
        .backend();
        let path = Path::from("fixture");
        let start = tokio::time::Instant::now();
        let written = backend
            .put(&path, b"abcdef".as_slice().into())
            .await
            .unwrap();
        assert_eq!(start.elapsed(), Duration::ZERO);
        let latency = Duration::from_millis(10);
        let before = tokio::time::Instant::now();
        let _ = backend.get(&path).await.unwrap();
        assert!(before.elapsed() >= latency);
        let before = tokio::time::Instant::now();
        assert_eq!(
            backend.get_range(&path, 1..3).await.unwrap().as_ref(),
            b"bc"
        );
        assert!(before.elapsed() >= latency);
        let before = tokio::time::Instant::now();
        let options = GetOptions::new().with_if_none_match(written.e_tag);
        assert!(matches!(
            backend.get_opts(&path, options).await,
            Err(object_store::Error::NotModified { .. })
        ));
        assert!(before.elapsed() >= latency);
    }
}
