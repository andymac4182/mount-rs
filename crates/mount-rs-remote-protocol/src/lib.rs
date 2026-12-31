//! Wire contract for remote mount-rs Drives.

pub mod binary;
#[cfg(feature = "branches")]
pub mod branch_delta;
mod frame;
pub mod inline;
mod messages;
#[cfg(feature = "branches")]
pub mod worker;
pub mod workspace_create;
pub mod workspace_io;

pub use frame::{FrameError, read_frame, write_frame};
pub use messages::{Message, Operation, OperationName, Permission, WireError};

pub const PROTOCOL_VERSION: u16 = 2;
/// Per-connection budget for in-flight data RPCs, independent of renewals.
pub const MAX_DATA_STREAMS: usize = 32;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
/// Maximum number of live file handles in one remote session.
pub const MAX_SESSION_HANDLES: usize = 1024;
