//! Wire contract for remote mount-rs Drives.

pub mod binary;
mod frame;
pub mod inline;
mod messages;

pub use frame::{FrameError, read_frame, write_frame};
pub use messages::{Message, Operation, OperationName, Permission, WireError};

pub const PROTOCOL_VERSION: u16 = 2;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
/// Maximum number of live file handles in one remote session.
pub const MAX_SESSION_HANDLES: usize = 1024;
