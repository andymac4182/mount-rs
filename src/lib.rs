//! Core filesystem contract for the Rust port of mountx.
//!
//! Providers and filesystem implementations live in separate workspace crates.
//! This crate defines the path/error/types, driver, and storage contracts.

/// Explicit TLS provider shared by the native transports.
#[cfg(feature = "aws-lc-provider")]
pub fn aws_lc_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::aws_lc_rs::default_provider()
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
