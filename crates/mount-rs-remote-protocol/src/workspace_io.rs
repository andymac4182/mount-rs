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
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        return_stat: bool,
    },
    Close {
        handle: NonZeroU64,
    },
}

// A count remains the default wire reply for older clients.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Written {
    Count(usize),
    WithStat {
        count: usize,
        stat: serde_json::Value,
    },
}

pub type Reply = Result<Option<Written>, crate::WireError>;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn legacy_workspace_writes_keep_their_wire_shape() {
        let old = json!({"op":"write","handle":1,"position":0,"data_base64":"YQ=="});
        let item: Item = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(item).unwrap(), old);
        let reply: Reply = Ok(Some(Written::Count(1)));
        assert_eq!(serde_json::to_value(reply).unwrap(), json!({"Ok":1}));
    }
}
