//! Core filesystem contract for the Rust port of mountx.
//!
//! Providers and filesystem implementations live in separate workspace crates.
//! This crate defines the path/error/types, driver, and storage contracts.

/// Use the same explicit TLS provider even when dependencies enable AWS-LC.
/// Ring lacks post-quantum key exchange. Changing providers also requires
/// revisiting the transport's provider contract and interoperability tests.
#[cfg(feature = "ring-provider")]
#[expect(deprecated, reason = "preserve the explicit Ring transport policy")]
pub fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

pub mod append_log;
pub mod chunking;
pub mod delegation;
#[doc(hidden)]
pub mod diagnostics;
pub mod drain_gate;
pub mod driver;
pub mod error;
pub mod handle;
pub mod node_map;
pub mod park_cell;
pub mod path;
pub mod snapshot;
pub mod storage;
pub mod take_cell;
pub mod turn_cell;
pub mod turn_gate;
pub mod types;
pub mod versioning;
#[doc(hidden)]
pub mod wait_timing;

pub use driver::{
    CachedFileSnapshot, DirectoryPage, FileHandle, FileReadSnapshot, FsDriver,
    GuardedDirectoryEntry, GuardedMutation, GuardedMutationResult, GuardedRead, GuardedReadResult,
    GuardedSetattr, Loopback, ObservedEntry, PathGuard, PathIdentity, ReadRange, StreamedFileWrite,
    collect_bounded_dir_entries,
};
pub use error::{ErrorCode, FsError, Result, backend_error};
pub use handle::OpenFlags;
pub use snapshot::{LoadedSnapshot, StateStore, snapshot_conflict};
pub use types::{
    Capabilities, DirEntry, FileType, MkdirOptions, S_IFBLK, S_IFCHR, S_IFDIR, S_IFIFO, S_IFLNK,
    S_IFMT, S_IFREG, S_IFSOCK, Stats, StatsFs,
};
