//! Command-line entry point and scaffolding for mount-rs.
//!
//! The parser, help/version rendering, probe rendering, and watcher are kept
//! importable so they can be tested without creating a native mount. The
//! `run` function is the only path that creates a mount, and it does so only
//! for mount commands, including `branch mount` (the default command is
//! also a mount, just like the upstream `mountx` CLI).

mod access_log;
pub mod color;
pub mod config;
mod http_sessions;
mod joined;
mod membership_reload;
pub mod parser;
mod redis_connect;
mod remote;
pub mod runtime;
mod server_cache;
mod stale;
mod storage_check;
mod token_reload;
pub mod watch;

pub use parser::{CliOptions, Command, DriverChoice, ParseError, TransportChoice, parse_args};
pub use runtime::branch::BranchCommand;
pub use runtime::{CliError, run};
