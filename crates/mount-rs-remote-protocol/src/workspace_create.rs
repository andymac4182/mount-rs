//! Exclusive create results and post-batch parent attributes.
use std::{collections::BTreeMap, num::NonZeroU64};

use serde::{Deserialize, Serialize};

use crate::WireError;

pub const MAX_ITEMS: usize = 8;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reply<S> {
    pub entries: Vec<Result<Option<(NonZeroU64, S)>, WireError>>,
    pub parents: BTreeMap<String, S>,
}
