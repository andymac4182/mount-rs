//! Versioned chunking contracts, independent of metadata and byte providers.
//!
//! Configuration belongs to each persisted file layout. A new default must
//! never silently reinterpret the chunks of an existing file.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use crate::{ErrorCode, FsError, Result};
use fastcdc::v2020;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkerConfig {
    pub algorithm: String,
    pub version: u32,
    pub parameters: BTreeMap<String, u64>,
}

/// Produces nonempty, ordered, borrowed chunks without copying the file data.
/// Concatenating them must reproduce the input exactly. An empty input yields
/// no chunks. Algorithms must be deterministic for their persisted config.
pub trait Chunker: Send + Sync {
    fn config(&self) -> ChunkerConfig;
    fn chunks<'a>(&self, bytes: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + Send + 'a>;
}

#[derive(Debug, Clone, Copy)]
pub struct FixedSizeChunker {
    size: NonZeroUsize,
    sliced_writes: bool,
}

impl FixedSizeChunker {
    pub fn new(size: usize) -> Result<Self> {
        let size = NonZeroUsize::new(size).ok_or_else(|| {
            FsError::new(ErrorCode::Einval).with_message("chunk size must be positive")
        })?;
        Ok(Self {
            size,
            sliced_writes: false,
        })
    }

    /// Keep fixed boundaries for whole files, but permit positional
    /// writes to retain slices of existing blocks.
    pub fn with_sliced_writes(mut self) -> Self {
        self.sliced_writes = true;
        self
    }

    pub fn chunk_size(&self) -> usize {
        self.size.get()
    }

    /// Locate the fixed chunk containing a file offset, including offsets
    /// beyond current EOF. This does not allocate or read bytes.
    pub fn locate(&self, offset: u64) -> (u64, usize) {
        let size = self.size.get() as u64;
        (offset / size, (offset % size) as usize)
    }
}

impl Chunker for FixedSizeChunker {
    fn config(&self) -> ChunkerConfig {
        ChunkerConfig {
            algorithm: if self.sliced_writes {
                "fixed-size-sliced"
            } else {
                "fixed-size"
            }
            .to_owned(),
            version: 1,
            parameters: BTreeMap::from([("chunk_size".to_owned(), self.size.get() as u64)]),
        }
    }

    fn chunks<'a>(&self, bytes: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + Send + 'a> {
        Box::new(bytes.chunks(self.size.get()))
    }
}

/// FastCDC 2020 with normalization level 1 and the unseeded gear table.
///
/// The version in the serialized configuration fixes the cut-point algorithm.
/// Sizes are byte counts. All three must be even since this version of
/// FastCDC scans pairs of bytes. The last chunk can be shorter than the minimum.
#[derive(Debug, Clone, Copy)]
pub struct FastCdcChunker {
    min_size: usize,
    avg_size: usize,
    max_size: usize,
}

impl FastCdcChunker {
    pub fn new(min_size: usize, avg_size: usize, max_size: usize) -> Result<Self> {
        // Validate even when restoring untrusted metadata in a release build.
        // FastCDC enforces parts of its input contract only in debug builds.
        if !(v2020::MINIMUM_MIN..=v2020::MINIMUM_MAX).contains(&min_size)
            || !(v2020::AVERAGE_MIN..=v2020::AVERAGE_MAX).contains(&avg_size)
            || !(v2020::MAXIMUM_MIN..=v2020::MAXIMUM_MAX).contains(&max_size)
            || !min_size.is_multiple_of(2)
            || !avg_size.is_multiple_of(2)
            || !max_size.is_multiple_of(2)
            || min_size > avg_size
            || avg_size > max_size
        {
            return Err(FsError::new(ErrorCode::Einval).with_message("invalid FastCDC sizes"));
        }
        Ok(Self {
            min_size,
            avg_size,
            max_size,
        })
    }
}

impl Chunker for FastCdcChunker {
    fn config(&self) -> ChunkerConfig {
        ChunkerConfig {
            algorithm: "fastcdc-v2020".to_owned(),
            version: 1,
            parameters: BTreeMap::from([
                ("min_size".to_owned(), self.min_size as u64),
                ("avg_size".to_owned(), self.avg_size as u64),
                ("max_size".to_owned(), self.max_size as u64),
            ]),
        }
    }

    fn chunks<'a>(&self, bytes: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + Send + 'a> {
        let cuts = v2020::FastCDC::new(bytes, self.min_size, self.avg_size, self.max_size);
        Box::new(cuts.map(|cut| &bytes[cut.offset..cut.offset + cut.length]))
    }
}

enum Configured {
    Fixed(FixedSizeChunker),
    FastCdc(FastCdcChunker),
}

/// Restore a supported algorithm, rejecting unknown versions/parameters rather
/// than falling back to a different data layout. Additional algorithms can
/// implement `Chunker` without changes to provider-specific stores.
pub fn from_config(config: &ChunkerConfig) -> Result<Box<dyn Chunker>> {
    Ok(match configured(config)? {
        Configured::Fixed(chunker) => Box::new(chunker),
        Configured::FastCdc(chunker) => Box::new(chunker),
    })
}

impl ChunkerConfig {
    /// True for both fixed-size whole-file policies.
    pub fn has_fixed_boundaries(&self) -> bool {
        matches!(self.algorithm.as_str(), "fixed-size" | "fixed-size-sliced")
    }

    /// Apply the same checks as `from_config` without allocating a
    /// boxed chunker just to discard it while validating each file.
    pub fn validate(&self) -> Result<()> {
        configured(self).map(|_| ())
    }

    /// Check this persisted configuration and return the upper bound on
    /// bytes per chunk for storage limits and upload memory budgeting.
    pub fn max_chunk_size(&self) -> Result<usize> {
        Ok(match configured(self)? {
            Configured::Fixed(chunker) => chunker.chunk_size(),
            Configured::FastCdc(chunker) => chunker.max_size,
        })
    }
}

fn configured(config: &ChunkerConfig) -> Result<Configured> {
    let parameter = |key: &str| {
        config
            .parameters
            .get(key)
            .and_then(|size| usize::try_from(*size).ok())
            .ok_or_else(|| FsError::new(ErrorCode::Einval).with_message(format!("invalid {key}")))
    };
    match (config.algorithm.as_str(), config.version) {
        ("fixed-size", 1) if config.parameters.len() == 1 => {
            FixedSizeChunker::new(parameter("chunk_size")?).map(Configured::Fixed)
        }
        ("fixed-size-sliced", 1) if config.parameters.len() == 1 => {
            FixedSizeChunker::new(parameter("chunk_size")?)
                .map(FixedSizeChunker::with_sliced_writes)
                .map(Configured::Fixed)
        }
        ("fastcdc-v2020", 1) if config.parameters.len() == 3 => FastCdcChunker::new(
            parameter("min_size")?,
            parameter("avg_size")?,
            parameter("max_size")?,
        )
        .map(Configured::FastCdc),
        ("fixed-size" | "fixed-size-sliced" | "fastcdc-v2020", 1) => {
            Err(FsError::new(ErrorCode::Einval).with_message("invalid chunker parameters"))
        }
        _ => {
            Err(FsError::new(ErrorCode::Enotsup)
                .with_message("unsupported chunker algorithm/version"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_chunks_reassemble_without_copying_or_empty_tail() {
        for size in [1, 2, 3, 4096, 65536] {
            let chunker = FixedSizeChunker::new(size).unwrap();
            for length in [0, 1, size - 1, size, size + 1, 2 * size, 2 * size + 7] {
                let bytes: Vec<_> = (0..length).map(|n| (n % 251) as u8).collect();
                let chunks: Vec<_> = chunker.chunks(&bytes).collect();
                assert_eq!(chunks.concat(), bytes);
                assert_eq!(chunks.len(), length.div_ceil(size));
                let mut offset = 0;
                for chunk in chunks {
                    assert!(!chunk.is_empty() && chunk.len() <= size);
                    assert_eq!(chunk.as_ptr(), bytes[offset..].as_ptr());
                    offset += chunk.len();
                }
                let config: ChunkerConfig =
                    serde_json::from_slice(&serde_json::to_vec(&chunker.config()).unwrap())
                        .unwrap();
                assert_eq!(
                    from_config(&config)
                        .unwrap()
                        .chunks(&bytes)
                        .collect::<Vec<_>>(),
                    chunker.chunks(&bytes).collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn fastcdc_v1_keeps_its_cut_points_after_serialization() {
        let mut state = 0x1234_5678_u32;
        let bytes: Vec<u8> = (0..4097)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        let config = FastCdcChunker::new(64, 256, 1024).unwrap().config();
        let restored: ChunkerConfig =
            serde_json::from_slice(&serde_json::to_vec(&config).unwrap()).unwrap();
        assert_eq!(restored.max_chunk_size().unwrap(), 1024);
        let chunker = from_config(&restored).unwrap();
        assert_eq!(chunker.config(), config);
        let chunks = chunker.chunks(&bytes).collect::<Vec<_>>();
        assert_eq!(
            chunks.iter().map(|part| part.len()).collect::<Vec<_>>(),
            [322, 228, 522, 382, 295, 388, 224, 229, 431, 72, 809, 195]
        );
        assert_eq!(chunks.concat(), bytes);
        // Inserting one byte before this fixture changes only the first
        // chunk. Every subsequent block can be shared by content ID.
        let shifted = [b"+".as_slice(), &bytes].concat();
        assert!(
            chunker
                .chunks(&shifted)
                .skip(1)
                .eq(chunks[1..].iter().copied())
        );
        assert_eq!(chunker.chunks(&[]).count(), 0);
        assert_eq!(chunker.chunks(&[1]).next().unwrap(), &[1]);
        assert_eq!(
            chunker
                .chunks(&[0; 2049])
                .map(|c| c.len())
                .collect::<Vec<_>>(),
            [1024, 1024, 1]
        );
    }

    #[test]
    fn fastcdc_refuses_invalid_size_ranges_and_unrecognized_settings() {
        for (min, avg, max) in [
            (62, 256, 1024),
            (65, 256, 1024),
            (64, 257, 1024),
            (64, 256, 1025),
            (512, 256, 1024),
            (256, 4096, 1024),
            (64, 254, 1024),
            (64, 256, 1022),
            (64, 256, 16_777_218),
            (64, 4_194_306, 16_777_216),
            (1_048_578, 4_194_304, 16_777_216),
        ] {
            assert_eq!(
                FastCdcChunker::new(min, avg, max).unwrap_err().code,
                ErrorCode::Einval
            );
        }
        let config = FastCdcChunker::new(64, 256, 1024).unwrap().config();
        let mut invalid = vec![config; 5];
        invalid[0].version += 1;
        invalid[1].parameters.remove("min_size");
        invalid[2].parameters.insert("seed".into(), 1);
        invalid[3].parameters.insert("avg_size".into(), u64::MAX);
        invalid[4].parameters.remove("max_size");
        invalid[4].parameters.insert("chunk_size".into(), 1024);
        for config in invalid {
            let error = config.validate().unwrap_err().code;
            assert_eq!(error, config.max_chunk_size().unwrap_err().code);
            assert_eq!(error, from_config(&config).err().unwrap().code);
        }
    }

    #[test]
    fn rejects_invalid_or_unknown_layouts() {
        assert!(FixedSizeChunker::new(0).is_err());
        let mut config = FixedSizeChunker::new(4096).unwrap().config();
        config.version = 2;
        assert!(from_config(&config).is_err());
        config.version = 1;
        config.parameters.insert("ignored-option".into(), 1);
        assert!(from_config(&config).is_err());
        config.parameters.remove("ignored-option");
        config.parameters.insert("chunk_size".into(), 0);
        assert!(from_config(&config).is_err());
    }

    #[test]
    fn validation_and_restoration_reject_the_same_chunkers() {
        let valid = FixedSizeChunker::new(4096).unwrap().config();
        valid.validate().unwrap();
        let mut variants = vec![valid; 5];
        variants[0].version += 1;
        variants[1].algorithm.clear();
        variants[2].parameters.clear();
        variants[3].parameters.insert("extra".into(), 7);
        variants[4].parameters.insert("chunk_size".into(), 0);
        for config in variants {
            assert_eq!(
                config.validate().unwrap_err().code,
                from_config(&config).err().unwrap().code
            );
        }
    }

    #[test]
    fn offsets_preserve_full_u64_range() {
        let chunker = FixedSizeChunker::new(4096).unwrap();
        for offset in [0, 1, 4095, 4096, 4097, u64::MAX] {
            let (index, within) = chunker.locate(offset);
            assert_eq!(index * 4096 + within as u64, offset);
        }
    }
}
