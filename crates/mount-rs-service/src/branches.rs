//! Branch operations for a server-owned repository.
//!
//! [`BranchService::execute`] authenticates each control request. Callers supply
//! catalog **drive IDs**, never repository paths or arbitrary revision references.
//! Each branch drive binds to a persisted repository ID, a name and its
//! immutable head ID. Build the binding with [`BranchService::definition`].
//! Create the branch first, then use the returned head to configure its drive.
//! Deleting and recreating a name never gives the old grant the replacement.
//! Reserve a separate drive using [`BranchService::control_definition`] for
//! repository administration. A control grant alone cannot read files.
//!
//! At server startup, [`BranchService::register_checkout`] and
//! [`BranchService::register_view`] bind ordinary drives for the existing QUIC
//! protocol. Its dispatcher checks live grants, token expiry and driver definition
//! on every file operation. Never hand a checkout directly to a remote caller.
//! Stop serving and call [`BranchService::shutdown`] before landing onto a
//! checked-out target. A pinned view stays at its original revision until the
//! dispatcher is dropped.
//!
//! | Action | Required grants |
//! | --- | --- |
//! | List, status | Read on each returned name |
//! | Diff, preview, review | Read on both names |
//! | Fork, fork_provision, snapshot | Read on source and write on the control drive |
//! | Revoke_provision | Write on the control drive |
//! | Read_file, workspace_status, workspace_read | Read on the named drive |
//! | Workspace_reset, workspace_append, workspace_reuse, workspace_publish | Write on the target and staging drives |
//! | Land, land_reviewed, restore | Read on source and write on target |
//! | Sync, overwrite, overwrite_batch | Write on the named drive |
//! | Delete | Write on the named drive and control drive |
//! | History | Read on the named drive and control drive |
//! | GC | Write on the control drive |
//!
//! For example, route the following control request through `execute` with an
//! authenticated bearer, then add a drive using [`BranchService::definition`]
//! on the returned [`Head`] and grant the worker access using a catalog CAS.
//! A fork reads the last published state. Sync a live writer first
//! when pending changes must be included. The control API is a Rust entry point
//! for the embedding server. File I/O uses the existing remote protocol.
//!
//! ```json
//! {"action":"fork","control":"admin","source":"primary","name":"agent-1"}
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use mount_rs_branches::{
    BranchFs, FileOverwrite, Head, LandMode, LandResult, MergeOptions, Repository,
    WritebackCheckout,
};
use mount_rs_chunked::ChunkedOptions;
use mount_rs_core::turn_gate::TurnLock;
use mount_rs_core::{FsDriver, storage::BlockStore};
use mount_rs_remote_protocol::WireError;
use mount_rs_writeback::WritebackOptions;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::auth::{applies, authorize_drive};
use crate::catalog::{
    CatalogError, CatalogSnapshot, CatalogStore, DriveDefinition, GrantDefinition, Permission,
};
use crate::dispatch::{
    DriveDispatcher, MAX_WRITE_BYTES, SessionIdentity, checked_path, encode, error, fs_error,
};
use crate::request_metadata::policy_matches;
use crate::server::Authenticator;

type Result<T> = std::result::Result<T, WireError>;

const WORKSPACE_ARCHIVE: &str = "/.mount-rs-native-workspace.tar";
const WORKSPACE_LIMIT: u64 = 512 * 1024 * 1024;

async fn workspace_size(driver: &dyn FsDriver) -> Result<Option<u64>> {
    let entries = driver.readdir_bounded("/", 1).await.map_err(fs_error)?;
    match entries.as_slice() {
        [] => Ok(None),
        [entry] if entry.name == WORKSPACE_ARCHIVE.trim_start_matches('/') => {
            let stat = driver.lstat(WORKSPACE_ARCHIVE).await.map_err(fs_error)?;
            if !stat.is_file() || stat.size > WORKSPACE_LIMIT {
                return Err(error("EINVAL"));
            }
            Ok(Some(stat.size))
        }
        _ => Err(error("EINVAL")),
    }
}

async fn read_file_range(
    view: &dyn FsDriver,
    path: &str,
    offset: u64,
    length: usize,
) -> Result<String> {
    if length > MAX_WRITE_BYTES || offset.checked_add(length as u64).is_none() {
        return Err(error("EINVAL"));
    }
    let file = view.open(path, "r", 0).await.map_err(fs_error)?;
    let mut bytes = vec![0; length];
    let count = file.read(&mut bytes, Some(offset)).await;
    let closed = file.close().await;
    let count = count.map_err(fs_error)?;
    closed.map_err(fs_error)?;
    Ok(STANDARD.encode(&bytes[..count]))
}

// A checkpoint index is client-supplied. Verify reused bytes against the
// new checkpoint, including when an older publisher accepted a bad index.
async fn workspace_range_matches(
    view: &dyn FsDriver,
    mut offset: u64,
    mut length: u64,
    expected: &[u8],
) -> Result<bool> {
    let file = view
        .open(WORKSPACE_ARCHIVE, "r", 0)
        .await
        .map_err(fs_error)?;
    let verified = async {
        let mut digest = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        let mut buffer = vec![0; length.min(256 * 1024) as usize];
        while length != 0 {
            let limit = length.min(buffer.len() as u64) as usize;
            let count = file
                .read(&mut buffer[..limit], Some(offset))
                .await
                .map_err(fs_error)?;
            if count == 0 {
                return Err(error("EIO"));
            }
            digest.update(&buffer[..count]);
            offset += count as u64;
            length -= count as u64;
        }
        Ok(digest.finish().as_ref() == expected)
    }
    .await;
    let closed = file.close().await.map_err(fs_error);
    let matches = verified?;
    closed?;
    Ok(matches)
}

/// The token is always supplied separately to `execute`. It is never part of
/// a serializable command. Source and target arguments are catalog drive IDs.
/// Embedding servers should limit request bodies before deserializing them.
/// Serde can buffer fields while finding the action in a tagged request.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum BranchCommand {
    /// List only currently granted names that exist in this repository.
    List,
    /// Return the published head. Writers also see writeback counters.
    Status {
        drive: String,
    },
    /// Flush this service's checkout if present, then the backing store.
    /// Inspect `checkout_flushed` to distinguish a local queue barrier from
    /// a backing-only flush. A journal owned elsewhere returns EBUSY.
    Sync {
        drive: String,
    },
    Fork {
        control: String,
        source: String,
        name: String,
    },
    /// Fork, install a drive definition and attach an exact OIDC subject grant.
    ForkProvision {
        control: String,
        source: String,
        name: String,
        drive: String,
        subject: String,
        permission: Permission,
        /// Expose the published fork revision immediately as a native read-only Drive.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        mount_read_only: bool,
    },
    /// Remove the grant created by ForkProvision. Other grants are unaffected.
    RevokeProvision {
        control: String,
        drive: String,
    },
    Snapshot {
        control: String,
        source: String,
        name: String,
    },
    Diff {
        base: String,
        head: String,
    },
    Preview {
        target: String,
        source: String,
        #[serde(default)]
        options: MergeOptions,
    },
    /// Preview one integration mode and capture the exact revisions involved.
    Review {
        target: String,
        source: String,
        mode: LandMode,
        #[serde(default)]
        options: MergeOptions,
    },
    /// Use the same mode and options as Review. Both revision IDs are
    /// preconditions, never grants. A changed head returns EAGAIN.
    LandReviewed {
        target: String,
        source: String,
        mode: LandMode,
        #[serde(default)]
        options: MergeOptions,
        target_revision: u64,
        source_revision: u64,
    },
    /// Edit an existing file on an idle branch at an exact published head.
    /// The path and byte limit are shared with regular service writes.
    Overwrite {
        drive: String,
        path: String,
        offset: u64,
        #[serde(deserialize_with = "bounded_bytes")]
        bytes: Vec<u8>,
        expected_revision: u64,
    },
    /// Describe one published native-workspace checkpoint.
    WorkspaceStatus {
        drive: String,
    },
    /// Read one bounded chunk from the expected published checkpoint.
    WorkspaceRead {
        drive: String,
        branch_id: u64,
        expected_revision: u64,
        offset: u64,
        length: usize,
    },
    /// Clear a dedicated staging branch before an upload.
    WorkspaceReset {
        drive: String,
        branch_id: u64,
        stage: String,
        stage_id: u64,
        expected_revision: u64,
    },
    /// Append one bounded chunk to an exact staging revision.
    WorkspaceAppend {
        drive: String,
        branch_id: u64,
        stage: String,
        stage_id: u64,
        expected_revision: u64,
        offset: u64,
        bytes: String,
    },
    /// Append immutable ranges from the authorized target to the staging archive.
    WorkspaceReuse {
        drive: String,
        branch_id: u64,
        stage: String,
        stage_id: u64,
        expected_revision: u64,
        source_revision: u64,
        source_offset: u64,
        offset: u64,
        length: u64,
        digest: String,
    },
    /// Atomically install a complete staged archive at an exact target head.
    WorkspacePublish {
        drive: String,
        branch_id: u64,
        stage: String,
        stage_id: u64,
        expected_revision: u64,
        stage_revision: u64,
        length: u64,
    },
    /// Read a bounded range from one published revision.
    ReadFile {
        drive: String,
        path: String,
        offset: u64,
        length: usize,
    },
    /// Atomically publish bounded range edits to existing files on an idle branch.
    OverwriteBatch {
        drive: String,
        expected_revision: u64,
        edits: Vec<RangeEdit>,
    },
    Land {
        target: String,
        source: String,
        mode: LandMode,
        #[serde(default)]
        options: MergeOptions,
    },
    Restore {
        target: String,
        source: String,
    },
    /// Requires write permission on both the control drive and the named drive.
    Delete {
        control: String,
        drive: String,
    },
    /// Revision history can include messages from other branches.
    History {
        control: String,
        drive: String,
        limit: usize,
    },
    Gc {
        control: String,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeEdit {
    pub path: String,
    pub offset: u64,
    #[serde(deserialize_with = "bounded_bytes")]
    pub bytes: Vec<u8>,
}

// Control requests may contain arbitrary file data. Keep arguments out
// of traces, including paths and per-file resolution policies.
impl std::fmt::Debug for BranchCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let action = match self {
            Self::List => "list",
            Self::Status { .. } => "status",
            Self::Sync { .. } => "sync",
            Self::Fork { .. } => "fork",
            Self::ForkProvision { .. } => "fork_provision",
            Self::RevokeProvision { .. } => "revoke_provision",
            Self::Snapshot { .. } => "snapshot",
            Self::Diff { .. } => "diff",
            Self::Preview { .. } => "preview",
            Self::Review { .. } => "review",
            Self::LandReviewed { .. } => "land_reviewed",
            Self::Overwrite { .. } => "overwrite",
            Self::WorkspaceStatus { .. } => "workspace_status",
            Self::WorkspaceRead { .. } => "workspace_read",
            Self::WorkspaceReset { .. } => "workspace_reset",
            Self::WorkspaceAppend { .. } => "workspace_append",
            Self::WorkspaceReuse { .. } => "workspace_reuse",
            Self::WorkspacePublish { .. } => "workspace_publish",
            Self::ReadFile { .. } => "read_file",
            Self::OverwriteBatch { .. } => "overwrite_batch",
            Self::Land { .. } => "land",
            Self::Restore { .. } => "restore",
            Self::Delete { .. } => "delete",
            Self::History { .. } => "history",
            Self::Gc { .. } => "gc",
        };
        f.debug_struct("BranchCommand")
            .field("action", &action)
            .finish_non_exhaustive()
    }
}

// Bound the decoded Vec. A caller constructing a command directly must
// pass the same limit in execute.
fn bounded_bytes<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> std::result::Result<Vec<u8>, D::Error> {
    struct Bytes;
    impl<'de> serde::de::Visitor<'de> for Bytes {
        type Value = Vec<u8>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "an array of up to {MAX_WRITE_BYTES} bytes")
        }
        fn visit_seq<S: serde::de::SeqAccess<'de>>(
            self,
            mut input: S,
        ) -> std::result::Result<Self::Value, S::Error> {
            let mut bytes =
                Vec::with_capacity(input.size_hint().unwrap_or_default().min(MAX_WRITE_BYTES));
            while let Some(value) = input.next_element::<u8>()? {
                if bytes.len() == MAX_WRITE_BYTES {
                    return Err(serde::de::Error::invalid_length(bytes.len() + 1, &self));
                }
                bytes.push(value);
            }
            Ok(bytes)
        }
    }
    decoder.deserialize_seq(Bytes)
}

fn landing(result: LandResult) -> Value {
    json!({"revision": result.revision.map(|v| v.id), "conflicts": result.conflicts})
}

/// The repository object and the matching catalog namespace are chosen once
/// by the server operator. No disk paths or backing credentials come from a request.
pub struct BranchService<B: BlockStore + Clone + 'static> {
    repository: Repository<B>,
    partition_id: String,
    catalog: Arc<dyn CatalogStore>,
    authenticator: Arc<dyn Authenticator>,
    writers: TurnLock<BTreeMap<String, Writer<B>>>,
}

enum Writer<B: BlockStore + Clone + 'static> {
    Plain(Arc<BranchFs<B>>),
    Buffered(Box<WritebackCheckout<B>>),
}

impl<B: BlockStore + Clone + 'static> Writer<B> {
    fn driver(&self) -> Arc<dyn FsDriver> {
        match self {
            Self::Plain(fs) => fs.clone(),
            Self::Buffered(owner) => Arc::new(owner.filesystem().clone()),
        }
    }

    // Capture a driver clone before waiting so slow storage cannot delay
    // status requests and syncs for unrelated checkouts.
    fn sync(&self) -> impl Future<Output = mount_rs_core::Result<()>> + use<B> {
        let fs = self.driver();
        let blocked = match self {
            Self::Buffered(owner) if owner.block_store().status().last_error.is_some() => {
                Some(owner.block_store())
            }
            _ => None,
        };
        async move {
            if let Some(queue) = blocked {
                queue.retry().await?;
            }
            fs.syncfs().await
        }
    }

    fn failed(&self) -> bool {
        match self {
            Self::Plain(fs) => fs.failed(),
            Self::Buffered(owner) => owner.failed(),
        }
    }

    async fn shutdown(self) -> mount_rs_core::Result<()> {
        match self {
            Self::Plain(fs) => fs.shutdown().await,
            Self::Buffered(owner) => owner.shutdown().await,
        }
    }
}

fn named(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, b'.' | b'-' | b'_'))
}

struct Scope<'a> {
    partition_id: &'a str,
    repository_id: &'a str,
    catalog: &'a CatalogSnapshot,
}

impl<'a> Scope<'a> {
    fn definition(&self, drive: &str) -> Result<&'a DriveDefinition> {
        self.catalog
            .partitions
            .get(self.partition_id)
            .and_then(|partition| partition.drives.get(drive))
            .filter(|definition| {
                definition.driver.get("repository").and_then(Value::as_str)
                    == Some(self.repository_id)
            })
            .ok_or_else(denied)
    }

    fn selector(&self, drive: &str) -> Result<String> {
        let config = &self.definition(drive)?.driver;
        if config.get("kind").and_then(Value::as_str) != Some("branch")
            || config.as_object().is_none_or(|obj| {
                obj.len() != 4
                    && !(obj.len() == 5 && config["mount_revision"].as_u64().is_some_and(|n| n > 0))
            })
        {
            return Err(denied());
        }
        let name = config
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| named(name))
            .ok_or_else(denied)?;
        let id = config
            .get("id")
            .and_then(Value::as_u64)
            .filter(|id| *id != 0)
            .ok_or_else(denied)?;
        Ok(format!("{name}#{id}"))
    }

    fn require(&self, session: &SessionIdentity, drive: &str, required: Permission) -> Result<()> {
        match authorize_drive(
            self.catalog,
            &session.policy_id,
            &session.claims,
            self.partition_id,
            drive,
        ) {
            Some(Permission::Write) => Ok(()),
            Some(Permission::Read) if required == Permission::Read => Ok(()),
            _ => Err(denied()),
        }
    }

    fn control(&self, session: &SessionIdentity, drive: &str, required: Permission) -> Result<()> {
        self.require(session, drive, required)?;
        let config = &self.definition(drive)?.driver;
        if config.get("kind").and_then(Value::as_str) != Some("branch_control")
            || config.as_object().is_none_or(|obj| obj.len() != 2)
        {
            return Err(denied());
        }
        Ok(())
    }
}

fn denied() -> WireError {
    error("EACCES")
}

impl<B: BlockStore + Clone + 'static> BranchService<B> {
    /// Use [`crate::auth::CatalogAuthenticator`] with this same catalog
    /// for OIDC verification. A custom authenticator is a trusted component
    /// and must return a verified identity bound to the requested partition.
    #[must_use]
    pub fn new(
        repository: Repository<B>,
        partition_id: &str,
        catalog: Arc<dyn CatalogStore>,
        authenticator: Arc<dyn Authenticator>,
    ) -> Self {
        Self {
            repository,
            partition_id: partition_id.to_owned(),
            catalog,
            authenticator,
            writers: TurnLock::new(BTreeMap::new()),
        }
    }

    /// Administrative access is always opt-in. Give this drive only to
    /// operators allowed to manage names and collect unreferenced data.
    #[must_use]
    pub fn control_definition(&self) -> DriveDefinition {
        DriveDefinition {
            driver: json!({"kind":"branch_control", "repository":self.repository.repository_id()}),
        }
    }

    /// Catalog definition for one existing branch or snapshot. The caller
    /// chooses the drive ID and grants separately via catalog compare-and-swap.
    #[must_use]
    pub fn definition(&self, head: &Head) -> DriveDefinition {
        DriveDefinition {
            driver: json!({"kind":"branch", "repository":self.repository.repository_id(), "name":head.name, "id":head.id}),
        }
    }

    fn provision_grant(&self, drive: &str) -> String {
        let key = format!(
            "{}/{}/{}",
            self.partition_id,
            self.repository.repository_id(),
            drive
        );
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, key.as_bytes());
        format!("fork-{}", URL_SAFE_NO_PAD.encode(digest.as_ref()))
    }

    fn scope<'a>(&'a self, catalog: &'a CatalogSnapshot) -> Scope<'a> {
        Scope {
            partition_id: &self.partition_id,
            repository_id: self.repository.repository_id(),
            catalog,
        }
    }

    // Only writers may inspect unpublished changes. Return only counters
    // and error codes so journal paths and provider details stay server-side.
    async fn writeback_status(&self, selector: &str) -> Result<Value> {
        if let Some(writer) = self.writers.lock().await.get(selector) {
            return Ok(match writer {
                Writer::Plain(_) => Value::Null,
                Writer::Buffered(owner) => {
                    let status = owner.block_store().status();
                    json!({
                        "source": "live",
                        "pending_blocks": status.pending_blocks,
                        "pending_bytes": status.pending_bytes,
                        "pending_namespace": status.pending_namespace,
                        "uploaded_bytes": status.uploaded_bytes,
                        "retries": status.retries,
                        "backpressure_waits": status.backpressure_waits,
                        "last_error": status.last_error.map(|err| err.code.as_str())
                    })
                }
            });
        }
        let offline = self
            .repository
            .writeback_status(selector)
            .await
            .map_err(fs_error)?;
        Ok(offline.map_or(Value::Null, |status| {
            json!({
                "source": "journal",
                "locked": status.locked,
                "pending_blocks": status.pending_blocks,
                "pending_bytes": status.pending_bytes,
                "pending_namespace": status.pending_namespace,
            })
        }))
    }

    /// Authenticate the request and evaluate all participating grants against
    /// one current catalog snapshot before touching the repository.
    pub async fn execute(&self, bearer: &str, command: BranchCommand) -> Result<Value> {
        let session = self
            .authenticator
            .authenticate(bearer, &self.partition_id)
            .await
            .map_err(|_| denied())?;
        let catalog = self
            .catalog
            .load_shared_current()
            .await
            .map_err(|_| denied())?;
        self.execute_as(&catalog, &session, command).await
    }

    pub(crate) fn control_partition(
        &self,
        catalog: &Arc<dyn CatalogStore>,
    ) -> std::result::Result<String, &'static str> {
        if !Arc::ptr_eq(&self.catalog, catalog) {
            return Err("branch control requires the service catalog");
        }
        Ok(self.partition_id.clone())
    }

    pub(crate) fn repository_id(&self) -> &str {
        self.repository.repository_id()
    }

    pub(crate) async fn provisioned_view(
        &self,
        catalog: &CatalogSnapshot,
        drive: &str,
    ) -> Result<Arc<dyn mount_rs_core::FsDriver>> {
        let scope = self.scope(catalog);
        let definition = &scope.definition(drive)?.driver;
        let revision = definition["mount_revision"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(denied)?;
        let selector = scope.selector(drive)?;
        self.repository
            .named_head(&selector)
            .await
            .map_err(fs_error)?;
        let view = self
            .repository
            .view(&format!("@{revision}"))
            .await
            .map_err(fs_error)?;
        Ok(Arc::new(view))
    }

    pub(crate) async fn execute_as(
        &self,
        catalog: &CatalogSnapshot,
        session: &SessionIdentity,
        command: BranchCommand,
    ) -> Result<Value> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| denied())?;
        if session.partition_id != self.partition_id
            || session.expires_at <= now.as_secs() as i64
            || !catalog
                .issuer_policies
                .get(&session.policy_id)
                .is_some_and(|policy| policy_matches(policy, session))
        {
            return Err(denied());
        }
        let scope = self.scope(catalog);
        let read = |drive: &str| {
            scope.require(session, drive, Permission::Read)?;
            scope.selector(drive)
        };
        let write = |drive: &str| {
            scope.require(session, drive, Permission::Write)?;
            scope.selector(drive)
        };
        let workspace_pair = |drive: &str, branch_id: u64, stage: &str, stage_id: u64| {
            let target = write(drive)?;
            let staging = write(stage)?;
            if !target.ends_with(&format!("#{branch_id}"))
                || !staging.ends_with(&format!("#{stage_id}"))
            {
                return Err(error("EAGAIN"));
            }
            if target == staging {
                return Err(error("EINVAL"));
            }
            Ok((target, staging))
        };
        let repo = &self.repository;
        match command {
            BranchCommand::List => {
                // Resolve claim conditions once per grant, not once for every
                // combination of drive and grant in a large catalog.
                let allowed: BTreeMap<_, _> = catalog
                    .grants
                    .values()
                    .filter(|grant| {
                        applies(
                            grant,
                            &self.partition_id,
                            &session.policy_id,
                            &session.claims,
                        )
                    })
                    .flat_map(|grant| grant.drives.keys())
                    .filter_map(|id| scope.selector(id).ok().map(|selector| (id, selector)))
                    .collect();
                if allowed.is_empty() {
                    return Err(denied());
                }
                let heads = repo.list().await.map_err(fs_error)?;
                let index: BTreeMap<_, _> = heads
                    .iter()
                    .map(|head| (format!("{}#{}", head.name, head.id), head))
                    .collect();
                Ok(Value::Array(
                    allowed
                        .into_iter()
                        .filter_map(|(drive, name)| {
                            index
                                .get(&name)
                                .map(|head| json!({"drive": drive, "head": head}))
                        })
                        .collect(),
                ))
            }
            BranchCommand::Status { drive } => {
                let selector = read(&drive)?;
                let mut data = encode(repo.named_head(&selector).await.map_err(fs_error)?)?;
                if scope.require(session, &drive, Permission::Write).is_ok() {
                    data["writeback"] = self.writeback_status(&selector).await?;
                }
                Ok(data)
            }
            BranchCommand::Sync { drive } => {
                let selector = write(&drive)?;
                let sync = self.writers.lock().await.get(&selector).map(Writer::sync);
                let mounted = sync.is_some();
                if let Some(flush) = sync {
                    flush.await.map_err(fs_error)?;
                } else if repo
                    .writeback_status(&selector)
                    .await
                    .map_err(fs_error)?
                    .is_some()
                {
                    // Flushing the backing provider cannot drain another
                    // owner's queue or replay a reserved local journal.
                    return Err(error("EBUSY"));
                }
                repo.sync().await.map_err(fs_error)?;
                Ok(json!({"checkout_flushed": mounted}))
            }
            BranchCommand::Fork {
                control,
                source,
                name,
            } => {
                scope.control(session, &control, Permission::Write)?;
                if !named(&name) {
                    return Err(error("EINVAL"));
                }
                encode(repo.fork(&read(&source)?, &name).await.map_err(fs_error)?)
            }
            BranchCommand::ForkProvision {
                control,
                source,
                name,
                drive,
                subject,
                permission,
                mount_read_only,
            } => {
                scope.control(session, &control, Permission::Write)?;
                let source = read(&source)?;
                if !named(&name)
                    || !named(&drive)
                    || drive.len() > 64
                    || subject.is_empty()
                    || subject.len() > 512
                    || subject.chars().any(char::is_control)
                    || (mount_read_only && permission != Permission::Read)
                {
                    return Err(error("EINVAL"));
                }
                // Bind the grant to the operator's verified issuer policy. The sandbox
                // obtains an expiring credential for this subject from that issuer.
                let grant_id = self.provision_grant(&drive);
                let mut next = catalog.clone();
                let partition = next
                    .partitions
                    .get_mut(&self.partition_id)
                    .ok_or_else(denied)?;
                if partition.drives.contains_key(&drive) || next.grants.contains_key(&grant_id) {
                    return Err(error("EEXIST"));
                }
                let definition = self.definition(&Head {
                    id: 1,
                    revision: 0,
                    name: name.clone(),
                    snapshot: false,
                });
                partition.drives.insert(drive.clone(), definition);
                next.grants.insert(
                    grant_id.clone(),
                    GrantDefinition {
                        partition_id: self.partition_id.clone(),
                        policy_id: session.policy_id.clone(),
                        drives: BTreeMap::from([(drive.clone(), permission)]),
                        claim_conditions: BTreeMap::from([("/sub".into(), subject)]),
                    },
                );
                next.validate().map_err(|_| error("EINVAL"))?;
                let repo = repo.clone();
                let store = self.catalog.clone();
                let partition_id = self.partition_id.clone();
                let expected = catalog.revision;
                // Complete or roll back even if the initiating HTTP/QUIC request
                // times out while the repository transaction is in progress.
                tokio::spawn(async move {
                    let head = repo.fork(&source, &name).await.map_err(fs_error)?;
                    let driver = &mut next.partitions
                        .get_mut(&partition_id)
                        .and_then(|partition| partition.drives.get_mut(&drive))
                        .ok_or_else(|| error("EIO"))?
                        .driver;
                    driver["id"] = json!(head.id);
                    if mount_read_only {
                        driver["mount_revision"] = json!(head.revision);
                    }
                    let selector = format!("{}#{}", head.name, head.id);
                    match store.compare_and_swap(expected, next).await {
                        Ok(revision) => {
                            let mut receipt = json!({"drive": drive, "head": head, "grant": grant_id, "catalog_revision": revision});
                            if mount_read_only {
                                receipt["native_read_only"] = json!(true);
                            }
                            Ok(receipt)
                        }
                        Err(CatalogError::Conflict) => {
                            repo.delete(&selector).await.map_err(fs_error)?;
                            Err(error("EAGAIN"))
                        }
                        Err(CatalogError::Invalid(_)) => {
                            repo.delete(&selector).await.map_err(fs_error)?;
                            Err(error("EINVAL"))
                        }
                        // A storage error can follow the SQLite commit. Preserve the
                        // branch so an ambiguous reply cannot delete a live drive.
                        Err(_) => Err(error("EIO")),
                    }
                })
                .await
                .map_err(|_| error("EIO"))?
            }
            BranchCommand::RevokeProvision { control, drive } => {
                scope.control(session, &control, Permission::Write)?;
                scope.selector(&drive)?;
                let grant_id = self.provision_grant(&drive);
                let mut next = catalog.clone();
                let grant = next.grants.get(&grant_id).ok_or_else(|| error("ENOENT"))?;
                if grant.partition_id != self.partition_id
                    || grant.drives.len() != 1
                    || !grant.drives.contains_key(&drive)
                {
                    return Err(denied());
                }
                next.grants.remove(&grant_id);
                let revision = self
                    .catalog
                    .compare_and_swap(catalog.revision, next)
                    .await
                    .map_err(|err| {
                        error(match err {
                            CatalogError::Conflict => "EAGAIN",
                            _ => "EIO",
                        })
                    })?;
                Ok(json!({"catalog_revision": revision}))
            }
            BranchCommand::Snapshot {
                control,
                source,
                name,
            } => {
                scope.control(session, &control, Permission::Write)?;
                if !named(&name) {
                    return Err(error("EINVAL"));
                }
                encode(
                    repo.snapshot(&read(&source)?, &name)
                        .await
                        .map_err(fs_error)?,
                )
            }
            BranchCommand::Diff { base, head } => encode(
                repo.diff(&read(&base)?, &read(&head)?)
                    .await
                    .map_err(fs_error)?,
            ),
            BranchCommand::Preview {
                target,
                source,
                options,
            } => encode(
                repo.preview(&read(&target)?, &read(&source)?, &options)
                    .await
                    .map_err(fs_error)?,
            ),
            BranchCommand::Review {
                target,
                source,
                mode,
                options,
            } => encode(
                repo.review(&read(&target)?, &read(&source)?, mode, &options)
                    .await
                    .map_err(fs_error)?,
            ),
            BranchCommand::LandReviewed {
                target,
                source,
                mode,
                options,
                target_revision,
                source_revision,
            } => {
                let result = repo
                    .land_reviewed(
                        &write(&target)?,
                        &read(&source)?,
                        mode,
                        &options,
                        target_revision,
                        source_revision,
                    )
                    .await
                    .map_err(fs_error)?;
                Ok(landing(result))
            }
            BranchCommand::Overwrite {
                drive,
                path,
                offset,
                bytes,
                expected_revision,
            } => {
                let selector = write(&drive)?;
                let path = checked_path(&path)?;
                if bytes.len() > MAX_WRITE_BYTES {
                    return Err(error("EINVAL"));
                }
                if offset.checked_add(bytes.len() as u64).is_none() {
                    return Err(error("EFBIG"));
                }
                let result = repo
                    .overwrite(&selector, path, offset, &bytes, Some(expected_revision))
                    .await
                    .map_err(fs_error)?;
                Ok(json!({"revision": result.revision.id}))
            }
            BranchCommand::WorkspaceStatus { drive } => {
                let selector = read(&drive)?;
                let head = repo.named_head(&selector).await.map_err(fs_error)?;
                let view = repo.view(&selector).await.map_err(fs_error)?;
                if view.revision().id != head.revision {
                    return Err(error("EAGAIN"));
                }
                Ok(json!({
                    "head": head,
                    "repository_id": repo.repository_id(),
                    "authority": repo.authority().to_hex(),
                    "archive_size": workspace_size(&view).await?,
                    "incremental": true,
                }))
            }
            BranchCommand::WorkspaceRead {
                drive,
                branch_id,
                expected_revision,
                offset,
                length,
            } => {
                let selector = read(&drive)?;
                if !selector.ends_with(&format!("#{branch_id}")) {
                    return Err(error("EAGAIN"));
                }
                let view = repo.view(&selector).await.map_err(fs_error)?;
                if view.revision().id != expected_revision || workspace_size(&view).await?.is_none()
                {
                    return Err(error("EAGAIN"));
                }
                Ok(
                    json!({"bytes": read_file_range(&view, WORKSPACE_ARCHIVE, offset, length).await?}),
                )
            }
            BranchCommand::WorkspaceReset {
                drive,
                branch_id,
                stage,
                stage_id,
                expected_revision,
            } => {
                let (_, selector) = workspace_pair(&drive, branch_id, &stage, stage_id)?;
                let mut nonce = [0; 16];
                aws_lc_rs::rand::fill(&mut nonce).map_err(|_| error("EIO"))?;
                let options = ChunkedOptions::fixed(
                    format!("workspace-stage-{}", URL_SAFE_NO_PAD.encode(nonce)),
                    16 * 1024,
                )
                .map_err(fs_error)?;
                let fs = repo.checkout(&selector, options).await.map_err(fs_error)?;
                let reset = async {
                    let head = repo.named_head(&selector).await.map_err(fs_error)?;
                    if head.revision != expected_revision {
                        return Err(error("EAGAIN"));
                    }
                    workspace_size(&fs).await?;
                    let file = fs
                        .begin_file_write(WORKSPACE_ARCHIVE)
                        .await
                        .map_err(fs_error)?
                        .ok_or_else(|| error("ENOTSUP"))?;
                    file.commit().await.map_err(fs_error)?;
                    fs.syncfs().await.map_err(fs_error)?;
                    let revision = repo.named_head(&selector).await.map_err(fs_error)?.revision;
                    Ok(json!({"revision": revision}))
                }
                .await;
                let closed = fs.shutdown().await.map_err(fs_error);
                let result = reset?;
                closed?;
                Ok(result)
            }
            BranchCommand::WorkspaceAppend {
                drive,
                branch_id,
                stage,
                stage_id,
                expected_revision,
                offset,
                bytes,
            } => {
                let (_, selector) = workspace_pair(&drive, branch_id, &stage, stage_id)?;
                if bytes.len() > MAX_WRITE_BYTES.div_ceil(3) * 4 {
                    return Err(error("EINVAL"));
                }
                let bytes = STANDARD.decode(bytes).map_err(|_| error("EINVAL"))?;
                let end = offset
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| error("EFBIG"))?;
                if bytes.is_empty() || bytes.len() > MAX_WRITE_BYTES || end > WORKSPACE_LIMIT {
                    return Err(error("EINVAL"));
                }
                let view = repo.view(&selector).await.map_err(fs_error)?;
                if view.revision().id != expected_revision
                    || workspace_size(&view).await? != Some(offset)
                {
                    return Err(error("EAGAIN"));
                }
                let result = repo
                    .overwrite(
                        &selector,
                        WORKSPACE_ARCHIVE,
                        offset,
                        &bytes,
                        Some(expected_revision),
                    )
                    .await
                    .map_err(fs_error)?;
                Ok(json!({"revision": result.revision.id}))
            }
            BranchCommand::WorkspaceReuse {
                drive,
                branch_id,
                stage,
                stage_id,
                expected_revision,
                source_revision,
                source_offset,
                offset,
                length,
                digest,
            } => {
                let (target, stage) = workspace_pair(&drive, branch_id, &stage, stage_id)?;
                if !(1..=8 * 1024 * 1024).contains(&length)
                    || offset
                        .checked_add(length)
                        .is_none_or(|end| end > WORKSPACE_LIMIT)
                {
                    return Err(error("EINVAL"));
                }
                if digest.len() != 44 {
                    return Err(error("EINVAL"));
                }
                let digest = STANDARD.decode(digest).map_err(|_| error("EINVAL"))?;
                if digest.len() != 32 {
                    return Err(error("EINVAL"));
                }
                let source_end = source_offset
                    .checked_add(length)
                    .ok_or_else(|| error("EINVAL"))?;
                let source = repo.view(&target).await.map_err(fs_error)?;
                let staging = repo.view(&stage).await.map_err(fs_error)?;
                if source.revision().id != source_revision
                    || staging.revision().id != expected_revision
                    || workspace_size(&staging).await? != Some(offset)
                {
                    return Err(error("EAGAIN"));
                }
                if workspace_size(&source)
                    .await?
                    .is_none_or(|size| source_end > size)
                {
                    return Err(error("EINVAL"));
                }
                if !workspace_range_matches(&source, source_offset, length, &digest).await? {
                    return Ok(json!({"matched": false}));
                }
                let result = repo
                    .append_file_range(
                        (&stage, expected_revision),
                        (&target, source_revision),
                        WORKSPACE_ARCHIVE,
                        offset,
                        source_offset..source_end,
                    )
                    .await
                    .map_err(fs_error)?;
                Ok(json!({"revision": result.revision.id, "matched": true}))
            }
            BranchCommand::WorkspacePublish {
                drive,
                branch_id,
                stage,
                stage_id,
                expected_revision,
                stage_revision,
                length,
            } => {
                let (target, stage) = workspace_pair(&drive, branch_id, &stage, stage_id)?;
                if length == 0 || length > WORKSPACE_LIMIT {
                    return Err(error("EINVAL"));
                }
                let target_view = repo.view(&target).await.map_err(fs_error)?;
                workspace_size(&target_view).await?;
                if target_view.revision().id != expected_revision {
                    if target_view.revision().origin == Some(stage_revision)
                        && target_view.revision().parents == [expected_revision]
                    {
                        return Ok(json!({"revision": target_view.revision().id}));
                    }
                    return Err(error("EAGAIN"));
                }
                let staged = repo.view(&stage).await.map_err(fs_error)?;
                if staged.revision().id != stage_revision
                    || workspace_size(&staged).await? != Some(length)
                {
                    return Err(error("EAGAIN"));
                }
                let revision = repo
                    .restore_path(
                        &target,
                        &format!("@{stage_revision}"),
                        WORKSPACE_ARCHIVE,
                        Some(expected_revision),
                    )
                    .await
                    .map_err(fs_error)?;
                Ok(json!({"revision": revision.id}))
            }
            BranchCommand::ReadFile {
                drive,
                path,
                offset,
                length,
            } => {
                let view = repo.view(&read(&drive)?).await.map_err(fs_error)?;
                let bytes = read_file_range(&view, checked_path(&path)?, offset, length).await?;
                Ok(json!({"revision": view.revision().id, "bytes": bytes}))
            }
            BranchCommand::OverwriteBatch {
                drive,
                expected_revision,
                edits,
            } => {
                let selector = write(&drive)?;
                if edits.is_empty()
                    || edits.len() > 128
                    || edits.iter().map(|edit| edit.bytes.len()).sum::<usize>() > MAX_WRITE_BYTES
                {
                    return Err(error("EINVAL"));
                }
                let edits = edits
                    .iter()
                    .map(|edit| {
                        if edit.offset.checked_add(edit.bytes.len() as u64).is_none() {
                            return Err(error("EFBIG"));
                        }
                        Ok(FileOverwrite {
                            path: checked_path(&edit.path)?,
                            offset: edit.offset,
                            bytes: &edit.bytes,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let result = repo
                    .overwrite_batch(&selector, &edits, Some(expected_revision))
                    .await
                    .map_err(fs_error)?;
                Ok(json!({"revision": result.revision.id}))
            }
            BranchCommand::Land {
                target,
                source,
                mode,
                options,
            } => {
                let result = repo
                    .land(&write(&target)?, &read(&source)?, mode, &options)
                    .await
                    .map_err(fs_error)?;
                Ok(landing(result))
            }
            BranchCommand::Restore { target, source } => {
                let revision = repo
                    .restore(&write(&target)?, &read(&source)?)
                    .await
                    .map_err(fs_error)?;
                Ok(json!({"revision": revision.id}))
            }
            BranchCommand::Delete { control, drive } => {
                scope.control(session, &control, Permission::Write)?;
                repo.delete(&write(&drive)?).await.map_err(fs_error)?;
                Ok(Value::Null)
            }
            BranchCommand::History {
                control,
                drive,
                limit,
            } => {
                scope.control(session, &control, Permission::Read)?;
                if !(1..=1024).contains(&limit) {
                    return Err(error("EINVAL"));
                }
                encode(
                    repo.history(&read(&drive)?, limit)
                        .await
                        .map_err(fs_error)?,
                )
            }
            BranchCommand::Gc { control } => {
                scope.control(session, &control, Permission::Write)?;
                encode(repo.gc().await.map_err(fs_error)?)
            }
        }
    }

    /// Bind a writable branch to a file service. This is a trusted startup
    /// operation. The dispatcher enforces individual clients' read/write grants.
    pub async fn register_checkout(
        &self,
        dispatcher: &mut DriveDispatcher,
        drive: &str,
        options: ChunkedOptions,
    ) -> Result<()> {
        self.register_writer(dispatcher, drive, options, None).await
    }

    /// Enable payload writeback on a compatible content-addressed backing.
    /// Journal paths and durability settings come only from trusted server
    /// configuration. Keep the service alive and call shutdown after serving.
    pub async fn register_writeback(
        &self,
        dispatcher: &mut DriveDispatcher,
        drive: &str,
        options: ChunkedOptions,
        writeback: WritebackOptions,
    ) -> Result<()> {
        self.register_writer(dispatcher, drive, options, Some(writeback))
            .await
    }

    async fn register_writer(
        &self,
        dispatcher: &mut DriveDispatcher,
        drive: &str,
        options: ChunkedOptions,
        writeback: Option<WritebackOptions>,
    ) -> Result<()> {
        if !dispatcher.uses_catalog(&self.catalog) {
            return Err(denied());
        }
        if dispatcher.registered(&self.partition_id, drive) {
            return Err(error("EEXIST"));
        }
        let mut writers = self.writers.lock().await;
        let catalog = self
            .catalog
            .load_shared_current()
            .await
            .map_err(|_| denied())?;
        let scope = self.scope(&catalog);
        let selector = scope.selector(drive)?;
        let definition = &scope.definition(drive)?.driver;
        if definition.get("mount_revision").is_some() {
            return Err(error("EROFS"));
        }
        if writers.contains_key(&selector) {
            return Err(error("EBUSY"));
        }
        let writer = match writeback {
            None => Writer::Plain(Arc::new(
                self.repository
                    .checkout(&selector, options)
                    .await
                    .map_err(fs_error)?,
            )),
            Some(settings) => Writer::Buffered(Box::new(
                self.repository
                    .checkout_with_writeback(&selector, options, settings)
                    .await
                    .map_err(fs_error)?,
            )),
        };
        if dispatcher
            .register_definition(
                &self.partition_id,
                drive,
                definition.clone(),
                writer.driver(),
            )
            .is_err()
        {
            writer.shutdown().await.map_err(fs_error)?;
            return Err(error("EEXIST"));
        }
        writers.insert(selector, writer);
        Ok(())
    }

    /// Register a read-only view pinned to the current head of a name.
    pub async fn register_view(&self, dispatcher: &mut DriveDispatcher, drive: &str) -> Result<()> {
        if !dispatcher.uses_catalog(&self.catalog) {
            return Err(denied());
        }
        let catalog = self
            .catalog
            .load_shared_current()
            .await
            .map_err(|_| denied())?;
        let scope = self.scope(&catalog);
        let name = scope.selector(drive)?;
        let definition = &scope.definition(drive)?.driver;
        let view = if definition.get("mount_revision").is_some() {
            self.provisioned_view(&catalog, drive).await?
        } else {
            Arc::new(self.repository.view(&name).await.map_err(fs_error)?)
        };
        dispatcher
            .register_definition(&self.partition_id, drive, definition.clone(), view)
            .map_err(|_| error("EEXIST"))
    }

    /// Stop serving and drop the dispatcher before shutdown. A failed sync
    /// keeps a healthy writer for retry. Failed-closed checkouts and final
    /// journal detach failures require reopening the reserved branch with
    /// its original journal.
    pub async fn shutdown(&self) -> Result<()> {
        let mut writers = self.writers.lock().await;
        let mut first_error = None;
        let names: Vec<_> = writers.keys().cloned().collect();
        for name in names {
            if let Err(err) = writers[&name].sync().await {
                first_error.get_or_insert_with(|| fs_error(err));
                // A failed-closed coordinator cannot recover in place.
                // Still release its writer lease and preserve the journal.
                if !writers[&name].failed() {
                    continue;
                }
            }
            if let Some(writer) = writers.remove(&name)
                && let Err(err) = writer.shutdown().await
            {
                first_error.get_or_insert_with(|| fs_error(err));
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}
