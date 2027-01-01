//! Private coordinator RPCs for trusted, repository-wide storage workers.
//! A worker has its own authenticated connection and one branch incarnation.
//! Ordinary mounted clients never exchange metadata or raw block IDs.
use mount_rs_core::storage::WriterLease;
use serde::{Deserialize, Serialize};

pub const WORKER_VERSION: u32 = 1;
pub const BARRIER_BATCH_VERSION: u32 = 2;
pub const PUBLISH_FLUSH_VERSION: u32 = 3;
pub const JSON_DELTA_VERSION: u32 = 5;
pub const MAX_METADATA_BYTES: usize = 64 * 1024 * 1024;
pub const PART_BYTES: usize = 1024 * 1024;
/// Total encoded namespace budget for incremental snapshot transfers. Deltas
/// and the legacy snapshot operation retain the smaller metadata budget.
pub const MAX_PAGED_SNAPSHOT_BYTES: usize = 512 * 1024 * 1024;
pub const MAX_BLOCK_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BATCH: usize = 256;
pub const MAX_TTL_MS: u64 = 120_000;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub owner: String,
    pub fence: u64,
    pub expires_at_ms: u64,
}

impl From<&WriterLease> for Lease {
    fn from(value: &WriterLease) -> Self {
        Self {
            owner: value.owner.clone(),
            fence: value.fence,
            expires_at_ms: value.expires_at_ms,
        }
    }
}

impl From<Lease> for WriterLease {
    fn from(value: Lease) -> Self {
        Self {
            owner: value.owner,
            fence: value.fence,
            expires_at_ms: value.expires_at_ms,
        }
    }
}

/// Legacy byte strings use standard padded base64. Offsets and totals refer to
/// decoded bytes. Every part of a publication carries the exact writer token.
#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkerRequest {
    Describe {
        version: u32,
    },
    Acquire {
        owner: String,
        ttl_ms: u64,
    },
    Renew {
        lease: Lease,
        ttl_ms: u64,
    },
    Release {
        lease: Lease,
    },
    Load {
        known: Option<u64>,
    },
    Continue {
        revision: u64,
        offset: usize,
    },
    LoadPaged {
        known: Option<u64>,
    },
    ContinuePaged {
        revision: u64,
        offset: usize,
    },
    Publish {
        expected: u64,
        lease: Lease,
        offset: usize,
        total: usize,
        data: String,
        /// Run the payload and backing barrier before publishing the final part.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        flush_blocks: bool,
    },
    /// A complete JSON delta without a second base64 encoding. Available
    /// from worker version 5. Same byte and lease checks as a single part.
    PublishJson {
        expected: u64,
        lease: Lease,
        data: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        flush_blocks: bool,
    },
    Get {
        id: String,
    },
    Put {
        blocks: Vec<String>,
        /// Check this identity immediately before accepting a queued batch.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        authority: Option<String>,
        /// An explicit barrier or a full writeback budget is waiting for
        /// this batch. Only sent to peers that advertise version 2.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        barrier: bool,
    },
    FlushCurrent {
        lease: Lease,
        /// Check the physical backing after the block barrier and before
        /// validating the writer. Older decoders reject unknown fields.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        authority: Option<String>,
    },
    Flush,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkerReply {
    Description {
        version: u32,
        repository: String,
        authority: String,
        branch_id: u64,
        name: String,
    },
    Granted {
        lease: Lease,
    },
    Done,
    Unchanged {
        revision: u64,
    },
    Metadata {
        revision: u64,
        offset: usize,
        total: usize,
        data: String,
    },
    MetadataPage {
        revision: u64,
        offset: usize,
        done: bool,
        data: String,
    },
    Accepted {
        offset: usize,
    },
    Published {
        revision: u64,
    },
    Block {
        data: String,
    },
    Stored {
        ids: Vec<String>,
    },
}
