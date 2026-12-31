//! Bounded, ordered I/O within one exclusive workspace Drive.
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

pub const MAX_ITEMS: usize = 8;

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Item {
    Write {
        handle: NonZeroU64,
        position: u64,
        data_base64: String,
    },
    Close {
        handle: NonZeroU64,
    },
}

pub type Reply = Result<Option<usize>, crate::WireError>;
