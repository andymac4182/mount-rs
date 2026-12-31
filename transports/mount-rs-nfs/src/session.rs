//! Byte-oriented NFSv3 and MOUNTv3 session.
//!
//! `Nfs3Session` performs no socket I/O. It decodes one complete RPC record,
//! executes the corresponding [`FsDriver`] operation, and returns one complete
//! RPC reply. This keeps protocol behavior independently testable and is also
//! the boundary used by the TCP server.

use mount_rs_core::diagnostics::{RequestTrace, trace_failure};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arc_swap::{ArcSwap, ArcSwapOption};
use mount_rs_core::{
    ErrorCode, FileHandle, FsDriver, FsError, GuardedDirectoryEntry, GuardedMutation,
    GuardedMutationResult, GuardedRead, GuardedReadResult, GuardedSetattr, Loopback, MkdirOptions,
    ObservedEntry, OpenFlags, PathGuard, PathIdentity, Result as FsResult, S_IFBLK, S_IFCHR,
    S_IFDIR, S_IFIFO, S_IFMT, S_IFSOCK,
};

use crate::constants::*;
use crate::handles::{
    BindSource, DirectorySnapshot, DirectorySnapshots, FH_SIZE, FileHandleTable,
    FileHandleTableOptions, HandleEntry, ReadBinding, ReadEntry, cookie_verifier,
    guarded_cookie_verifier, is_path_or_below, same_backend_inode, same_verifier,
};
use crate::protocol::*;
use crate::rpc::{
    AUTH_NONE, AUTH_SYS, RPC_GARBAGE_ARGS, RPC_PROC_UNAVAIL, RPC_PROG_MISMATCH, RPC_PROG_UNAVAIL,
    RPC_SYSTEM_ERR, RPC_VERSION, RpcCall, RpcCredentials, checked_credentials_of, decode_call,
    encode_accept_error, encode_auth_error, encode_rpc_mismatch, write_accepted_reply_header,
};
use crate::v4::{NFS_V4, Nfs4Session};
use crate::xdr::{XdrError, XdrReader, XdrWriter};

mod macos_sidecar;

pub const DEFAULT_RTMAX: usize = 1024 * 1024;
pub const DEFAULT_WTMAX: usize = 1024 * 1024;
pub const DEFAULT_DTPREF: usize = 32 * 1024;
pub const DEFAULT_NFS4_LEASE_SECONDS: u32 = 90;
pub const DEFAULT_NFS4_MAX_SESSIONS: usize = 4;
pub const DEFAULT_NFS4_MAX_FORE_SLOTS: usize = 64;
pub const DEFAULT_NFS4_MAX_OPERATIONS: usize = 64;
pub const DEFAULT_NFS4_MAX_REQUEST_SIZE: usize = 1024 * 1024;
pub const DEFAULT_NFS4_MAX_CACHED_RESPONSE_SIZE: usize = 64 * 1024;
pub const DEFAULT_NFS4_MAX_OPENS_PER_FILE: usize = 256;
pub const DEFAULT_NFS4_MAX_LOCKS_PER_FILE: usize = 1024;
pub const MAX_OFFSET: u64 = 9_007_199_254_740_991;
pub const NAME_MAX: usize = 255;
pub const DEFAULT_EXCLUSIVE_CREATES: usize = 256;
pub const EXCLUSIVE_CREATE_WINDOW: Duration = Duration::from_secs(120);
const S_ISGID: u32 = 0o2000;
const S_IXGRP: u32 = 0o0010;

/// A synchronous NFSv4 owner-name callback.
pub type Nfs4NameCallback = Arc<dyn Fn(u32, bool) -> Option<String> + Send + Sync + 'static>;

/// A synchronous NFSv4 owner-id callback.
pub type Nfs4IdCallback = Arc<dyn Fn(&str, bool) -> Option<u32> + Send + Sync + 'static>;

/// An NFSv4 owner-name translation table.
///
/// RFC 8881 carries owners as strings rather than numeric uids/gids.  The
/// default wire representation remains the numeric form; this map lets an
/// embedding server opt into stable local names. The callback forms mirror
/// the upstream synchronous `nameOf`/`idOf` contract and are invoked only
/// while translating one request's attributes.
#[derive(Clone, Default)]
pub struct Nfs4IdMap {
    domain: Option<String>,
    users: HashMap<String, u32>,
    groups: HashMap<String, u32>,
    users_by_id: HashMap<u32, String>,
    groups_by_id: HashMap<u32, String>,
    name_callback: Option<Nfs4NameCallback>,
    id_callback: Option<Nfs4IdCallback>,
}

impl fmt::Debug for Nfs4IdMap {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Nfs4IdMap")
            .field("domain", &self.domain)
            .field("users", &self.users)
            .field("groups", &self.groups)
            .field("name_callback", &self.name_callback.is_some())
            .field("id_callback", &self.id_callback.is_some())
            .finish()
    }
}

impl Nfs4IdMap {
    /// Create an empty map. `domain` qualifies names returned by the reverse
    /// lookup unless the configured name already contains `@`.
    pub fn new(domain: Option<String>) -> Self {
        Self {
            domain,
            ..Self::default()
        }
    }

    /// Add one user name to uid mapping.
    pub fn with_user(mut self, name: impl Into<String>, id: u32) -> Self {
        let name = name.into();
        if let Some(previous_id) = self.users.insert(name.clone(), id)
            && previous_id != id
        {
            self.users_by_id.remove(&previous_id);
        }
        if let Some(previous_name) = self.users_by_id.insert(id, name.clone())
            && previous_name != name
        {
            self.users.remove(&previous_name);
        }
        self
    }

    /// Add one group name to gid mapping.
    pub fn with_group(mut self, name: impl Into<String>, id: u32) -> Self {
        let name = name.into();
        if let Some(previous_id) = self.groups.insert(name.clone(), id)
            && previous_id != id
        {
            self.groups_by_id.remove(&previous_id);
        }
        if let Some(previous_name) = self.groups_by_id.insert(id, name.clone())
            && previous_name != name
        {
            self.groups.remove(&previous_name);
        }
        self
    }

    /// Install the synchronous uid/gid-to-owner callback.
    ///
    /// The `group` flag distinguishes `owner_group` from `owner`. Returning
    /// `None` uses the numeric wire form. A callback takes precedence over the
    /// static reverse table when both are configured.
    pub fn with_name_of<F>(mut self, callback: F) -> Self
    where
        F: Fn(u32, bool) -> Option<String> + Send + Sync + 'static,
    {
        self.name_callback = Some(Arc::new(callback));
        self
    }

    /// Install the synchronous owner-to-uid/gid callback.
    ///
    /// The `group` flag distinguishes an `owner_group` from an `owner`.
    /// Returning `None` produces `NFS4ERR_BADOWNER` for a non-numeric owner.
    /// A callback takes precedence over the static forward table when both are
    /// configured.
    pub fn with_id_of<F>(mut self, callback: F) -> Self
    where
        F: Fn(&str, bool) -> Option<u32> + Send + Sync + 'static,
    {
        self.id_callback = Some(Arc::new(callback));
        self
    }

    /// The configured DNS domain, if any.
    pub fn domain(&self) -> Option<&str> {
        self.domain.as_deref()
    }

    /// Resolve a uid/gid to its local name, if the map has one.
    pub fn name_of(&self, id: u32, group: bool) -> Option<&str> {
        if group {
            self.groups_by_id.get(&id).map(String::as_str)
        } else {
            self.users_by_id.get(&id).map(String::as_str)
        }
    }

    /// Resolve a local owner name to a uid/gid, if the map has one.
    pub fn id_of(&self, name: &str, group: bool) -> Option<u32> {
        if group {
            self.groups.get(name).copied()
        } else {
            self.users.get(name).copied()
        }
    }

    /// Resolve a uid/gid using the configured callback or static table.
    /// Callback panics are treated as an unavailable translation so a mapping
    /// failure cannot take down the NFS request task.
    pub(crate) fn resolve_name(&self, id: u32, group: bool) -> Option<String> {
        if let Some(callback) = &self.name_callback {
            return catch_unwind(AssertUnwindSafe(|| callback(id, group)))
                .ok()
                .flatten();
        }
        self.name_of(id, group).map(str::to_owned)
    }

    /// Resolve an owner name using the configured callback or static table.
    /// Callback panics are treated as an unavailable translation.
    pub(crate) fn resolve_id(&self, name: &str, group: bool) -> Option<u32> {
        if let Some(callback) = &self.id_callback {
            return catch_unwind(AssertUnwindSafe(|| callback(name, group)))
                .ok()
                .flatten();
        }
        self.id_of(name, group)
    }
}

/// Clock used by the NFSv4 lease table.
///
/// The default uses the process monotonic clock. Rust callers can inject a
/// deterministic clock for lease and expiry tests without making the wire
/// session depend on wall-clock time. The N-API adapter retains this default
/// unless its synchronous JavaScript `now` callback is configured.
#[derive(Clone)]
pub struct Nfs4Clock(Arc<dyn Fn() -> Instant + Send + Sync + 'static>);

impl Nfs4Clock {
    /// Use the process monotonic clock.
    pub fn system() -> Self {
        Self::from_fn(Instant::now)
    }

    /// Construct a clock from a thread-safe monotonic time source.
    pub fn from_fn<F>(now: F) -> Self
    where
        F: Fn() -> Instant + Send + Sync + 'static,
    {
        Self(Arc::new(now))
    }

    pub(crate) fn now(&self) -> Instant {
        (self.0)()
    }
}

impl Default for Nfs4Clock {
    fn default() -> Self {
        Self::system()
    }
}

impl fmt::Debug for Nfs4Clock {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Nfs4Clock(<injected monotonic source>)")
    }
}

#[derive(Debug, Clone)]
pub struct Nfs4StateOptions {
    /// Lease length reported by FATTR4_LEASE_TIME.
    pub lease_seconds: u32,
    /// Monotonic source used to enforce the NFSv4 client lease.
    pub clock: Nfs4Clock,
    /// Upper 32 bits folded into NFSv4 client and session identities.
    ///
    /// A stable non-zero value keeps identities from separate process
    /// instances distinguishable. The default is zero for deterministic
    /// compatibility with the original process-local sequence.
    pub seed: u32,
    /// Maximum number of sessions one client may create.
    pub max_sessions: usize,
    /// Fore-channel slot ceiling advertised by CREATE_SESSION.
    pub max_fore_slots: usize,
    /// COMPOUND operation ceiling advertised and enforced per session.
    pub max_operations: usize,
    /// Fore-channel request/response size ceiling advertised by CREATE_SESSION.
    pub max_request_size: usize,
    /// Maximum cached replay response size.
    pub max_cached_response_size: usize,
    /// Maximum number of open states a file may carry across clients.
    pub max_opens_per_file: usize,
    /// Maximum number of granted lock ranges a file may carry.
    pub max_locks_per_file: usize,
    /// Require RECLAIM_COMPLETE before granting a new byte-range lock.
    pub require_reclaim_complete: bool,
    /// Optional static or callback-backed uid/gid to NFSv4 owner translation.
    pub idmap: Option<Nfs4IdMap>,
}

impl Default for Nfs4StateOptions {
    fn default() -> Self {
        Self {
            lease_seconds: DEFAULT_NFS4_LEASE_SECONDS,
            clock: Nfs4Clock::default(),
            seed: 0,
            max_sessions: DEFAULT_NFS4_MAX_SESSIONS,
            max_fore_slots: DEFAULT_NFS4_MAX_FORE_SLOTS,
            max_operations: DEFAULT_NFS4_MAX_OPERATIONS,
            max_request_size: DEFAULT_NFS4_MAX_REQUEST_SIZE,
            max_cached_response_size: DEFAULT_NFS4_MAX_CACHED_RESPONSE_SIZE,
            max_opens_per_file: DEFAULT_NFS4_MAX_OPENS_PER_FILE,
            max_locks_per_file: DEFAULT_NFS4_MAX_LOCKS_PER_FILE,
            require_reclaim_complete: true,
            idmap: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NfsSessionOptions {
    pub use_driver_ino: bool,
    pub verifier: Option<[u8; 8]>,
    /// Validate opaque handles against the live backend inode and require
    /// atomic identity guards for NFSv3 mutations. NFSv4 is unavailable in
    /// this mode until it can apply the same guards.
    pub shared_concurrent_view: bool,
    /// Omit NFSv3 weak cache consistency attributes for a nonshared view.
    /// Shared views always omit them because another server can change
    /// post-operation attributes before this server writes its reply.
    pub omit_wcc_attributes: bool,
    /// Positive values bound the shared handle table with a soft LRU cap.
    pub max_handles: Option<usize>,
    pub rtmax: usize,
    pub wtmax: usize,
    pub dtpref: usize,
    pub snapshot_cache: usize,
    pub claim_ownership: bool,
    /// NFSv4.1 state and channel limits. These are ignored by the v3 session.
    pub nfs4: Nfs4StateOptions,
}

impl Default for NfsSessionOptions {
    fn default() -> Self {
        Self {
            use_driver_ino: true,
            verifier: None,
            shared_concurrent_view: false,
            omit_wcc_attributes: false,
            max_handles: None,
            rtmax: DEFAULT_RTMAX,
            wtmax: DEFAULT_WTMAX,
            dtpref: DEFAULT_DTPREF,
            snapshot_cache: 64,
            claim_ownership: true,
            nfs4: Nfs4StateOptions::default(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct NfsRequestContext {
    pub peer: Option<String>,
}

/// One request-level failure reported by an NFS session.
///
/// Driver and protocol-status failures do not have a single Rust error value
/// at the session boundary, so they carry a stable message and no XDR offset.
/// Decode failures retain their byte offset for diagnostics. The optional RPC
/// call is present when the call header decoded successfully, matching the
/// upstream `onError(error, call | undefined)` contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NfsSessionError {
    pub message: String,
    pub offset: Option<usize>,
}

impl NfsSessionError {
    pub(crate) fn status(status: u32) -> Self {
        Self {
            message: format!("NFS request returned status {status}"),
            offset: None,
        }
    }

    pub(crate) fn generic(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            offset: None,
        }
    }
}

impl From<XdrError> for NfsSessionError {
    fn from(error: XdrError) -> Self {
        Self {
            message: error.message,
            offset: Some(error.offset),
        }
    }
}

/// Synchronous callback used by a session to report one request-level error.
///
/// The hook owns both values and may therefore cross an embedding boundary
/// without borrowing the dispatch future. Implementations must remain quick;
/// adapters that need another runtime should enqueue the owned event.
pub type NfsSessionErrorHook =
    Arc<dyn Fn(NfsSessionError, Option<RpcCall>) + Send + Sync + 'static>;

/// Optional request-level hooks for an [`Nfs3Session`] or [`Nfs4Session`].
/// Kept separate from [`NfsSessionOptions`] so existing option literals remain
/// source-compatible.
#[derive(Clone, Default)]
pub struct NfsSessionHooks {
    pub on_error: Option<NfsSessionErrorHook>,
}

impl NfsSessionHooks {
    pub(crate) fn report(&self, error: NfsSessionError, call: Option<RpcCall>) {
        let Some(hook) = self.on_error.as_ref().cloned() else {
            return;
        };
        // A diagnostic callback must not turn one failed request into a
        // failed transport task or take down the process.
        let _ = catch_unwind(AssertUnwindSafe(|| hook(error, call)));
    }
}

#[derive(Debug, Clone, Default)]
pub struct NfsSessionStats {
    pub requests: u64,
    pub replies: u64,
    pub errors: u64,
    pub dropped: u64,
    pub procedures: HashMap<String, u64>,
}

/// Request counters shared by every connection of a server.
///
/// A synchronous local reply records the request, procedure and reply
/// together. Other paths count them separately, so a snapshot can still
/// show a request whose reply is not yet counted.
#[derive(Clone, Default)]
pub(crate) struct SharedStats(Arc<StatCounters>);

// Consecutive workers use separate cache lines for completed local
// replies. A collision only makes them share one atomic again.
const REPLY_STRIPES: usize = 8;
thread_local! {
    static REPLY_STRIPE: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % REPLY_STRIPES
    };
}

#[repr(align(128))]
#[derive(Default)]
struct LocalReplies {
    getattr: AtomicU64,
    read: AtomicU64,
}

struct StatCounters {
    requests: AtomicU64,
    replies: AtomicU64,
    errors: AtomicU64,
    dropped: AtomicU64,
    procedures: [AtomicU64; PROCEDURE_SLOTS],
    local: [LocalReplies; REPLY_STRIPES],
}

impl Default for StatCounters {
    fn default() -> Self {
        Self {
            requests: AtomicU64::new(0),
            replies: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            procedures: std::array::from_fn(|_| AtomicU64::new(0)),
            local: Default::default(),
        }
    }
}

/// NFSv3 procedures are numbered `0..NFS3_PROCEDURES` and MOUNTv3 ones
/// `0..MOUNT3_PROCEDURES`. Each program has one further slot for every
/// number it does not define, so a client cannot grow the table by sending
/// procedure numbers.
const NFS3_PROCEDURES: u32 = NFSPROC3_COMMIT + 1;
const MOUNT3_PROCEDURES: u32 = MOUNTPROC3_EXPORT + 1;
const NFS3_UNKNOWN_SLOT: usize = NFS3_PROCEDURES as usize;
const MOUNT3_FIRST_SLOT: usize = NFS3_UNKNOWN_SLOT + 1;
const MOUNT3_UNKNOWN_SLOT: usize = MOUNT3_FIRST_SLOT + MOUNT3_PROCEDURES as usize;
const NFS4_NULL_SLOT: usize = MOUNT3_UNKNOWN_SLOT + 1;
const NFS4_COMPOUND_SLOT: usize = NFS4_NULL_SLOT + 1;
const NFS4_UNKNOWN_SLOT: usize = NFS4_COMPOUND_SLOT + 1;
const PROCEDURE_SLOTS: usize = NFS4_UNKNOWN_SLOT + 1;

/// One per-procedure counter of [`SharedStats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProcedureSlot(usize);

impl ProcedureSlot {
    /// The counter of an NFSv3 or MOUNTv3 procedure.
    pub(crate) fn v3(program: u32, procedure: u32) -> Self {
        Self(if program == NFS_PROGRAM {
            if procedure < NFS3_PROCEDURES {
                procedure as usize
            } else {
                NFS3_UNKNOWN_SLOT
            }
        } else if procedure < MOUNT3_PROCEDURES {
            MOUNT3_FIRST_SLOT + procedure as usize
        } else {
            MOUNT3_UNKNOWN_SLOT
        })
    }

    /// The counter of an NFSv4 procedure.
    pub(crate) fn v4(procedure: u32) -> Self {
        Self(match procedure {
            crate::v4::NFSPROC4_NULL => NFS4_NULL_SLOT,
            crate::v4::NFSPROC4_COMPOUND => NFS4_COMPOUND_SLOT,
            _ => NFS4_UNKNOWN_SLOT,
        })
    }

    /// The key this counter has in [`NfsSessionStats::procedures`].
    fn name(self) -> String {
        match self.0 {
            NFS3_UNKNOWN_SLOT => "NFS:unknown".to_owned(),
            MOUNT3_UNKNOWN_SLOT => "MOUNT:unknown".to_owned(),
            NFS4_NULL_SLOT => "NFS4:NULL".to_owned(),
            NFS4_COMPOUND_SLOT => "NFS4:COMPOUND".to_owned(),
            NFS4_UNKNOWN_SLOT => "NFS4:unknown".to_owned(),
            slot if slot < NFS3_UNKNOWN_SLOT => {
                format!("NFS:{}", procedure_name(NFS_PROGRAM, slot as u32))
            }
            slot => format!(
                "MOUNT:{}",
                procedure_name(MOUNT_PROGRAM, (slot - MOUNT3_FIRST_SLOT) as u32)
            ),
        }
    }
}

impl SharedStats {
    pub(crate) fn record_request(&self) {
        self.0.requests.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_reply(&self) {
        self.0.replies.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_error(&self) {
        self.0.errors.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_dropped(&self) {
        self.0.dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_procedure(&self, slot: ProcedureSlot) {
        self.0.procedures[slot.0].fetch_add(1, Ordering::Relaxed);
    }

    fn record_local_reply(&self, procedure: u32) {
        let local = &self.0.local[REPLY_STRIPE.try_with(|stripe| *stripe).unwrap_or(0)];
        let counter = match procedure {
            NFSPROC3_GETATTR => &local.getattr,
            NFSPROC3_READ => &local.read,
            _ => unreachable!("only local GETATTR and READ replies"),
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// The counters as they are now. A procedure appears once it has been
    /// called.
    pub(crate) fn snapshot(&self) -> NfsSessionStats {
        // Use the same observation in all three fields. Local replies include
        // protocol errors, as on the worker path. Misses are counted there.
        let mut getattr = 0_u64;
        let mut read = 0_u64;
        for stripe in &self.0.local {
            getattr = getattr.wrapping_add(stripe.getattr.load(Ordering::Relaxed));
            read = read.wrapping_add(stripe.read.load(Ordering::Relaxed));
        }
        let local = getattr.wrapping_add(read);
        NfsSessionStats {
            requests: self.0.requests.load(Ordering::Relaxed).wrapping_add(local),
            replies: self.0.replies.load(Ordering::Relaxed).wrapping_add(local),
            errors: self.0.errors.load(Ordering::Relaxed),
            dropped: self.0.dropped.load(Ordering::Relaxed),
            procedures: self
                .0
                .procedures
                .iter()
                .enumerate()
                .filter_map(|(slot, count)| {
                    // NFSv3 occupies the first slots, indexed by procedure.
                    let completed = match slot as u32 {
                        NFSPROC3_GETATTR => getattr,
                        NFSPROC3_READ => read,
                        _ => 0,
                    };
                    let count = count.load(Ordering::Relaxed).wrapping_add(completed);
                    (count > 0).then(|| (ProcedureSlot(slot).name(), count))
                })
                .collect(),
        }
    }
}

impl fmt::Debug for SharedStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedStats").finish_non_exhaustive()
    }
}

/// State that an NFS server shares between its v3 and v4 protocol sessions.
///
/// Standalone versioned sessions remain independently constructible for codec
/// and protocol tests, while [`NfsServer`](crate::NfsServer) uses one table,
/// path lock, and counter set for both versions.
#[derive(Clone)]
pub(crate) struct SharedNfsState {
    pub(crate) retire_v3: RetireV3,
    pub(crate) handles: FileHandleTable,
    pub(crate) stats: SharedStats,
    pub(crate) path_lock: Arc<mount_rs_core::drain_gate::DrainGate<8>>,
}

impl SharedNfsState {
    pub(crate) fn new(options: &NfsSessionOptions) -> Self {
        Self {
            retire_v3: RetireV3::default(),
            handles: FileHandleTable::new(FileHandleTableOptions {
                use_driver_ino: options.use_driver_ino,
                verifier: options.verifier,
                max_handles: options.max_handles,
            }),
            stats: SharedStats::default(),
            // Spread reader admission across workers. Namespace writers
            // and session teardown still drain every active reader.
            path_lock: Arc::new(mount_rs_core::drain_gate::DrainGate::striped()),
        }
    }
}

/// Route one unframed RPC call across the server's shared NFSv3/MOUNTv3 and
/// NFSv4.1 sessions. Shared multiwriter sessions advertise only NFSv3, since
/// NFSv4 handle mutations do not use the v3 identity guards.
pub async fn route_nfs_call(
    v3: &Nfs3Session,
    v4: &Nfs4Session,
    message: &[u8],
    context: NfsRequestContext,
) -> Option<Vec<u8>> {
    let peek = message.get(12..20).map(|bytes| {
        let program = u32::from_be_bytes(bytes[..4].try_into().expect("RPC program bytes"));
        let version = u32::from_be_bytes(bytes[4..].try_into().expect("RPC version bytes"));
        (program, version)
    });
    match peek {
        Some((MOUNT_PROGRAM, _)) | Some((NFS_PROGRAM, NFS_V3)) | None => {
            v3.handle_call(message, context).await
        }
        Some((NFS_PROGRAM, NFS_V4)) => v4.handle_call(message, context).await,
        _ => {
            {
                v3.stats.record_request();
            }
            let call = match decode_call(message) {
                Ok((call, _)) => call,
                Err(_) => {
                    v3.stats.record_dropped();
                    return None;
                }
            };
            let reply = if call.rpc_version != RPC_VERSION {
                encode_rpc_mismatch(call.xid, RPC_VERSION, RPC_VERSION)
            } else if let Err(auth_status) = checked_credentials_of(&call.cred) {
                encode_auth_error(call.xid, auth_status)
            } else if call.program != NFS_PROGRAM {
                encode_accept_error(call.xid, RPC_PROG_UNAVAIL, None)
            } else {
                let highest = if v3.options.shared_concurrent_view {
                    NFS_V3
                } else {
                    NFS_V4
                };
                encode_accept_error(call.xid, RPC_PROG_MISMATCH, Some((NFS_V3, highest)))
            };
            v3.stats.record_reply();
            Some(reply)
        }
    }
}

#[derive(Debug, Clone)]
struct MountRecord {
    hostname: String,
    directory: String,
}

/// Drop the mount records `keep` rejects. Leaves the list alone, without
/// copying it, when there is none.
fn retain_mounts(mounts: &ArcSwap<Vec<MountRecord>>, keep: impl Fn(&MountRecord) -> bool) {
    mounts.rcu(|current| {
        if current.iter().all(&keep) {
            return Arc::clone(current);
        }
        Arc::new(
            current
                .iter()
                .filter(|record| keep(record))
                .cloned()
                .collect::<Vec<_>>(),
        )
    });
}

#[derive(Debug)]
struct ExclusiveCreate {
    verifier: Vec<u8>,
    identity: Option<PathIdentity>,
    recorded: Instant,
}

/// Retransmission verifiers are deliberately bounded and short-lived.
///
/// NFSv3's exclusive-create verifier is an idempotence aid for a lost reply,
/// not durable filesystem metadata. Keeping it process-local matches the
/// upstream transport; the limit and expiry prevent a client creating files
/// in a loop from turning it into an unbounded cache.
///
/// A value is never changed in place: `ExclusiveCreateTable` replaces the
/// whole thing, so paths and records are shared pointers and a copy costs
/// two allocations however many entries there are.
#[derive(Debug, Default, Clone)]
struct ExclusiveCreates {
    entries: HashMap<Arc<str>, Arc<ExclusiveCreate>>,
    order: VecDeque<Arc<str>>,
}

impl ExclusiveCreates {
    fn set(&mut self, path: &Arc<str>, record: &Arc<ExclusiveCreate>) {
        self.forget(path);
        self.entries.insert(Arc::clone(path), Arc::clone(record));
        self.order.push_back(Arc::clone(path));
        while self.order.len() > DEFAULT_EXCLUSIVE_CREATES {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
    }

    fn remembers(&self, path: &str) -> bool {
        self.entries
            .keys()
            .any(|candidate| is_path_or_below(candidate, path))
    }

    fn forget(&mut self, path: &str) {
        self.entries
            .retain(|candidate, _| !is_path_or_below(candidate, path));
        self.order
            .retain(|candidate| self.entries.contains_key(candidate));
    }
}

/// The exclusive-create records of one session, replaced whole on each
/// change so that reading them never waits.
#[derive(Debug, Default)]
struct ExclusiveCreateTable(ArcSwap<ExclusiveCreates>);

impl ExclusiveCreateTable {
    fn set(&self, path: &str, verifier: Vec<u8>, identity: Option<PathIdentity>) {
        // Built once, outside the retry loop: a retry must not restamp it.
        let path: Arc<str> = Arc::from(path);
        let record = Arc::new(ExclusiveCreate {
            verifier,
            identity,
            recorded: Instant::now(),
        });
        self.0.rcu(|current| {
            let mut next = ExclusiveCreates::clone(current);
            next.set(&path, &record);
            next
        });
    }

    fn matches(&self, path: &str, verifier: &[u8], identity: Option<PathIdentity>) -> bool {
        let Some(entry) = self.0.load().entries.get(path).cloned() else {
            return false;
        };
        if entry.recorded.elapsed() >= EXCLUSIVE_CREATE_WINDOW {
            // Drop the expired record, unless a newer create replaced it
            // in the meantime.
            self.0.rcu(|current| {
                let still_there = current
                    .entries
                    .get(path)
                    .is_some_and(|candidate| Arc::ptr_eq(candidate, &entry));
                if !still_there {
                    return Arc::clone(current);
                }
                let mut next = ExclusiveCreates::clone(current);
                next.forget(path);
                Arc::new(next)
            });
            return false;
        }
        entry.verifier == verifier && entry.identity == identity
    }

    /// Almost every call finds nothing to forget (each SETATTR, REMOVE and
    /// RENAME makes one), so look first and copy only when a record goes.
    fn forget(&self, path: &str) {
        if !self.0.load().remembers(path) {
            return;
        }
        self.0.rcu(|current| {
            if !current.remembers(path) {
                return Arc::clone(current);
            }
            let mut next = ExclusiveCreates::clone(current);
            next.forget(path);
            Arc::new(next)
        });
    }

    fn clear(&self) {
        self.0.store(Arc::default());
    }
}

#[derive(Debug)]
enum DispatchError {
    Xdr(XdrError),
    ProcedureUnavailable,
}

impl From<XdrError> for DispatchError {
    fn from(error: XdrError) -> Self {
        Self::Xdr(error)
    }
}

#[derive(Clone)]
/// Byte-oriented NFSv3 session. Call [`Self::destroy`] before dropping a
/// session that shares its driver with another live mount. Retained backend
/// file handles require asynchronous close.
pub struct Nfs3Session {
    pub driver: Loopback,
    pub options: NfsSessionOptions,
    pub handles: FileHandleTable,
    pub write_verifier: [u8; 8],
    snapshots: DirectorySnapshots,
    /// Replaced whole on each MNT or UMNT; DUMP and `mounts()` load it.
    mounts: Arc<ArcSwap<Vec<MountRecord>>>,
    exclusive_creates: Arc<ExclusiveCreateTable>,
    /// NFSv3 has no OPEN on the wire. Keep one backend read handle for every
    /// regular filehandle we expose so an unlink can detach the namespace name
    /// without destroying the object a client is still holding.
    retained_handles: Arc<RetainedHandles>,
    // Exclusive native mount only. The single kernel client gives a file
    // it still has open a temporary name before removing its last link.
    kernel_lifetimes: bool,
    macos_git_sidecars: bool,
    stats: SharedStats,
    destroyed: Arc<AtomicBool>,
    path_lock: Arc<mount_rs_core::drain_gate::DrainGate<8>>,
    hooks: NfsSessionHooks,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseOutcome {
    Pending,
    Succeeded,
    Failed,
}

/// What a close-attempt waiter says about whether another attempt is due.
fn close_needs_attempt(closing: Option<&tokio::sync::watch::Receiver<CloseOutcome>>) -> bool {
    match closing {
        None => true,
        Some(wait) => match *wait.borrow() {
            // A task that ended without reporting was on a stopped runtime.
            CloseOutcome::Pending => wait.has_changed().is_err(),
            CloseOutcome::Succeeded => false,
            CloseOutcome::Failed => true,
        },
    }
}

/// The v4 side can notify its v3 owner without extending the session lifetime.
#[derive(Clone, Debug, Default)]
pub(crate) struct RetireV3(std::sync::Weak<RetainedHandles>);

impl RetireV3 {
    pub(crate) fn removed(&self, id: u64) {
        if let Some(owner) = self.0.upgrade() {
            owner.retire(id);
        }
    }
}

/// Only attached after the old entry has left by_id. The independent close
/// record in retired cannot keep this lease alive. Cancellation releases
/// the lease exactly like finishing a read.
struct Retirement {
    owner: Arc<RetainedHandles>,
    serial: u64,
    runtime: Option<tokio::runtime::Handle>,
}

impl Drop for Retirement {
    fn drop(&mut self) {
        if let Some(runtime) = tokio::runtime::Handle::try_current()
            .ok()
            .or_else(|| self.runtime.take())
        {
            let _ = self.owner.schedule_retired(self.serial, &runtime);
        }
        // If no runtime is available, destroy will find the pending entry.
        self.owner.releasing.fetch_sub(1, Ordering::SeqCst);
    }
}

/// One open descriptor the session must close: a retained handle, or a
/// provisional one waiting to be closed outside the retained table.
struct CloseEntry {
    handle: Arc<dyn FileHandle>,
    /// The waiter of the latest close attempt. Whoever replaces it by
    /// compare-and-swap owns that attempt and starts it when a slot is free.
    closing: ArcSwapOption<tokio::sync::watch::Receiver<CloseOutcome>>,
    retirement: ArcSwapOption<Retirement>,
}

impl CloseEntry {
    fn new(handle: Arc<dyn FileHandle>) -> Self {
        Self {
            handle,
            closing: ArcSwapOption::empty(),
            retirement: ArcSwapOption::empty(),
        }
    }
}

impl std::ops::Deref for CloseEntry {
    type Target = dyn FileHandle;
    fn deref(&self) -> &Self::Target {
        self.handle.as_ref()
    }
}

// Runtime-owned tasks and first-poll WRITE closes share one limit. A ready
// descriptor can own a waiter without owning a task or a semaphore waiter.
const CLOSE_WINDOW: usize = 32;

#[derive(Default)]
struct CloseBudget {
    active: AtomicUsize,
    queued: AtomicUsize,
    pump: AtomicUsize,
    // Allocate one FIFO lazily, only on contention. One entry at most
    // per descriptor pending in the existing ownership registries.
    ready: std::sync::OnceLock<Box<crossbeam_queue::SegQueue<CloseJob>>>,
}

#[derive(Clone, Copy)]
enum CloseTarget {
    Retained(u64),
    Retired(u64),
    Provisional(u64),
}

struct CloseJob {
    entry: Arc<CloseEntry>,
    target: CloseTarget,
    completed: tokio::sync::watch::Sender<CloseOutcome>,
    runtime: tokio::runtime::Handle,
}

// The task owns the slot even before its first poll. Cancellation on a
// stopped runtime releases it just like an error or a normal completion.
struct CloseSlot {
    owner: Arc<RetainedHandles>,
    pending: Option<CloseAttempt>,
}

impl CloseSlot {
    fn launch(mut self, job: CloseJob) {
        let CloseJob {
            entry,
            target,
            completed,
            runtime,
        } = job;
        runtime.spawn(async move {
            let result = match self.pending.take() {
                Some(attempt) => attempt.await,
                None => entry.handle.close().await,
            };
            let owner = &self.owner;
            let outcome = if result.is_ok() {
                match target {
                    CloseTarget::Retained(id) => {
                        if owner.remove_retained(id, &entry) {
                            owner.table.unpin(id);
                        }
                    }
                    CloseTarget::Retired(serial) => {
                        // The removed table row already took its pins with it.
                        owner.retired.rcu(|map| Arc::new(map.without(&serial)));
                    }
                    CloseTarget::Provisional(id) => owner.provisional.remove(id),
                }
                CloseOutcome::Succeeded
            } else {
                CloseOutcome::Failed
            };
            let _ = completed.send(outcome);
        });
    }
}

impl Drop for CloseSlot {
    fn drop(&mut self) {
        // When a WRITE's runtime stops before polling its continuation,
        // drop the backend future before handing the permit to another job.
        drop(self.pending.take());
        let budget = &self.owner.closes;
        budget.active.fetch_sub(1, Ordering::SeqCst);
        if budget.queued.load(Ordering::SeqCst) != 0 {
            self.owner.pump_closes();
        }
    }
}

// IDs are assigned before publication, so a delayed producer may fill an
// older page. Index only nonempty pages. Consecutive changes copy the
// same page without copying the directory. Keep two pages available for
// alternating new WRITEs and completions of older WRITEs.
const PROVISIONAL_PAGE: usize = 16;
type ProvisionalRow = (u64, Arc<CloseEntry>);

#[derive(Clone)]
struct ProvisionalPage {
    index: u64,
    live: usize,
    slots: [Option<Arc<CloseEntry>>; PROVISIONAL_PAGE],
}

#[derive(Clone, Default)]
struct ProvisionalPages {
    len: usize,
    current: Option<Arc<ProvisionalPage>>,
    previous: Option<Arc<ProvisionalPage>>,
    others: imbl::HashMap<u64, Arc<ProvisionalPage>>,
}

impl ProvisionalPages {
    fn position(id: u64) -> (u64, usize) {
        (
            id / PROVISIONAL_PAGE as u64,
            (id % PROVISIONAL_PAGE as u64) as usize,
        )
    }

    fn get(&self, id: &u64) -> Option<&Arc<CloseEntry>> {
        let (index, slot) = Self::position(*id);
        let page = self
            .current
            .as_ref()
            .filter(|p| p.index == index)
            .or_else(|| self.previous.as_ref().filter(|p| p.index == index))
            .or_else(|| self.others.get(&index))?;
        page.slots[slot].as_ref()
    }

    // IDs are exactly (page, offset). Only a drain or demotion needs
    // to reconstruct them. Keep one pointer per slot on the write path.
    fn rows(&self) -> impl Iterator<Item = (u64, &Arc<CloseEntry>)> {
        self.current
            .iter()
            .chain(self.previous.iter())
            .chain(self.others.values())
            .flat_map(|page| {
                let base = page.index * PROVISIONAL_PAGE as u64;
                page.slots
                    .iter()
                    .enumerate()
                    .filter_map(move |(offset, row)| {
                        row.as_ref().map(|entry| (base + offset as u64, entry))
                    })
            })
    }

    fn select(&mut self, index: u64) {
        if self.current.as_ref().is_some_and(|p| p.index == index) {
            return;
        }
        if self.previous.as_ref().is_some_and(|p| p.index == index) {
            std::mem::swap(&mut self.current, &mut self.previous);
            return;
        }
        if let Some(page) = self.current.take()
            && let Some(evicted) = self.previous.replace(page)
        {
            self.others.insert(evicted.index, evicted);
        }
        if self.others.contains_key(&index) {
            self.current = self.others.remove(&index);
        }
    }

    fn insert(&mut self, id: u64, entry: &Arc<CloseEntry>) {
        let (index, slot) = Self::position(id);
        self.select(index);
        let page = Arc::make_mut(self.current.get_or_insert_with(|| {
            Arc::new(ProvisionalPage {
                index,
                live: 0,
                slots: [const { None }; PROVISIONAL_PAGE],
            })
        }));
        if page.slots[slot].replace(Arc::clone(entry)).is_none() {
            self.len += 1;
            page.live += 1;
        }
    }

    fn remove(&mut self, id: u64) {
        let (index, slot) = Self::position(id);
        self.select(index);
        let Some(page) = self.current.as_mut() else {
            return;
        };
        if page.slots[slot].is_none() {
            return;
        }
        self.len -= 1;
        if page.live == 1 {
            self.current = None;
        } else {
            let page = Arc::make_mut(page);
            page.slots[slot] = None;
            page.live -= 1;
        }
    }
}

// A typical WRITE closes inline. A short burst of suspended descriptors
// fits in a compact list, with the most recently published ID at the end.
// Larger bursts and repeated failures must not copy the whole backlog on
// each registration or completion. Share unchanged map branches instead.
enum ProvisionalEntries {
    Flat(Vec<ProvisionalRow>),
    Shared(ProvisionalPages),
}

impl ProvisionalEntries {
    fn len(&self) -> usize {
        match self {
            Self::Flat(entries) => entries.len(),
            Self::Shared(entries) => entries.len,
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get(&self, id: &u64) -> Option<&Arc<CloseEntry>> {
        match self {
            Self::Flat(entries) => entries.iter().rev().find(|(k, _)| k == id).map(|(_, v)| v),
            Self::Shared(entries) => entries.get(id),
        }
    }

    fn iter(&self) -> impl Iterator<Item = (u64, &Arc<CloseEntry>)> {
        let (flat, shared) = match self {
            Self::Flat(entries) => (Some(entries.as_slice()), None),
            Self::Shared(entries) => (None, Some(entries)),
        };
        flat.into_iter()
            .flatten()
            .map(|(k, v)| (*k, v))
            .chain(shared.into_iter().flat_map(ProvisionalPages::rows))
    }

    fn with(&self, id: u64, entry: &Arc<CloseEntry>) -> Self {
        match self {
            Self::Flat(entries) if entries.len() < CLOSE_WINDOW => {
                let mut next = Vec::with_capacity(entries.len() + 1);
                next.extend_from_slice(entries);
                next.push((id, Arc::clone(entry)));
                Self::Flat(next)
            }
            Self::Flat(entries) => {
                let mut next = ProvisionalPages::default();
                for (key, value) in entries {
                    next.insert(*key, value);
                }
                next.insert(id, entry);
                Self::Shared(next)
            }
            Self::Shared(entries) => {
                let mut next = entries.clone();
                next.insert(id, entry);
                Self::Shared(next)
            }
        }
    }

    fn without(&self, id: u64) -> Self {
        match self {
            Self::Flat(entries) => {
                let mut next = Vec::with_capacity(entries.len().saturating_sub(1));
                next.extend(entries.iter().filter(|(k, _)| *k != id).cloned());
                Self::Flat(next)
            }
            // Leave a gap between promotion and demotion to avoid repeated
            // conversions when one slot keeps opening and filling.
            Self::Shared(entries) if entries.len <= CLOSE_WINDOW / 2 + 1 => {
                let mut next = Vec::with_capacity(entries.len - 1);
                next.extend(
                    entries
                        .rows()
                        .filter(|(k, _)| *k != id)
                        .map(|(k, v)| (k, Arc::clone(v))),
                );
                Self::Flat(next)
            }
            Self::Shared(entries) => {
                let mut next = entries.clone();
                next.remove(id);
                Self::Shared(next)
            }
        }
    }
}

struct ProvisionalCloses {
    next_id: AtomicU64,
    by_id: ArcSwap<ProvisionalEntries>,
}

impl ProvisionalCloses {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            by_id: ArcSwap::from_pointee(ProvisionalEntries::Flat(Vec::new())),
        }
    }

    fn remove(&self, id: u64) {
        self.by_id.rcu(|current| current.without(id));
    }
}

type RetainedEntries = imbl::HashMap<u64, Arc<CloseEntry>>;

// Every published version shares one reader admission until teardown.
// A borrowed ArcSwap guard pins its entire version. Keep the entries first
// so any final retirement runs before this version releases its admission.
#[derive(Default)]
struct RetainedRegistry {
    entries: RetainedEntries,
    epoch: Option<Arc<mount_rs_core::drain_gate::OwnedDrainShared<8>>>,
}

impl RetainedRegistry {
    fn new(readers: &Arc<mount_rs_core::drain_gate::DrainGate<8>>) -> Self {
        use std::task::{Context, Poll, Waker};
        // This gate is fresh and private. Its first read never needs to
        // wait, including for sessions constructed outside a Tokio runtime.
        let first = std::pin::pin!(Arc::clone(readers).read_owned());
        let Poll::Ready(token) = first.poll(&mut Context::from_waker(Waker::noop())) else {
            unreachable!("new reader gate must be uncontended")
        };
        Self {
            entries: RetainedEntries::new(),
            epoch: Some(Arc::new(token)),
        }
    }

    fn replaced(&self, entries: RetainedEntries) -> Arc<Self> {
        Arc::new(Self {
            entries,
            epoch: self.epoch.clone(),
        })
    }
}

impl std::ops::Deref for RetainedRegistry {
    type Target = RetainedEntries;
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

struct RetainedHandles {
    table: FileHandleTable,
    /// One entry per regular filehandle the session has exposed, so the map
    /// is persistent: an insert or removal shares all but one branch with
    /// the map it replaces. Readers load it; writers compare-and-swap.
    by_id: ArcSwap<RetainedRegistry>,
    provisional: ProvisionalCloses,
    // A distinct serial per close also covers several late opens racing one REMOVE.
    next_retired: AtomicU64,
    retired: ArcSwap<imbl::HashMap<u64, Arc<CloseEntry>>>,
    closes: CloseBudget,
    releasing: AtomicUsize,
    openers: mount_rs_core::drain_gate::DrainGate,
    // Async descriptor users hold their own admissions across await.
    readers: Arc<mount_rs_core::drain_gate::DrainGate<8>>,
}

impl RetainedHandles {
    fn seal(&self) {
        // ArcSwap pays outstanding guards before returning the old version.
        // Drop our own reference before trying to drain the shared gate.
        drop(self.by_id.rcu(|current| {
            if current.epoch.is_none() {
                return Arc::clone(current);
            }
            Arc::new(RetainedRegistry {
                entries: current.entries.clone(),
                epoch: None,
            })
        }));
    }

    fn register_provisional(&self, handle: Arc<dyn FileHandle>) -> u64 {
        let id = self
            .provisional
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("provisional close id overflow");
        let entry = Arc::new(CloseEntry::new(handle));
        self.provisional
            .by_id
            .rcu(|current| current.with(id, &entry));
        id
    }

    // Clone the lease instead of its raw handle. Inline observations
    // already borrow the lease through their immutable registry snapshot.
    fn retained(&self, id: u64) -> Option<Arc<CloseEntry>> {
        self.by_id.load().get(&id).cloned()
    }

    /// Called under either the namespace writer or an active opener. Both
    /// exclude destroy through publication. No backend operation runs here.
    fn retire(self: &Arc<Self>, id: u64) {
        loop {
            let current = self.by_id.load_full();
            let Some(old) = current.get(&id) else {
                return;
            };
            // A cancelled destroy can leave its close task running. Keep
            // the same record so a retry joins it instead of closing twice.
            // The namespace writer or opener excludes a new destroy here.
            if old.closing.load().is_some() {
                return;
            }
            let previous = self
                .by_id
                .compare_and_swap(&current, current.replaced(current.without(&id)));
            if !Arc::ptr_eq(&previous, &current) {
                continue;
            }
            // The current snapshot keeps old alive until after the marker
            // is visible. Only the final lease drop may start closing it.
            let serial = self
                .next_retired
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .expect("retired close id overflow");
            self.releasing.fetch_add(1, Ordering::SeqCst);
            let pending = Arc::new(CloseEntry::new(Arc::clone(&old.handle)));
            self.retired
                .rcu(|map| Arc::new(map.update(serial, Arc::clone(&pending))));
            old.retirement.store(Some(Arc::new(Retirement {
                owner: Arc::clone(self),
                serial,
                runtime: tokio::runtime::Handle::try_current().ok(),
            })));
            return;
        }
    }

    fn claim_close(self: &Arc<Self>) -> Option<CloseSlot> {
        self.closes
            .active
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                (n < CLOSE_WINDOW).then_some(n + 1)
            })
            .ok()?;
        Some(CloseSlot {
            owner: Arc::clone(self),
            pending: None,
        })
    }

    fn try_close(self: &Arc<Self>) -> Option<CloseSlot> {
        if self.closes.queued.load(Ordering::SeqCst) != 0 {
            return None;
        }
        self.claim_close()
    }

    fn enqueue_close(self: &Arc<Self>, job: CloseJob) {
        let budget = &self.closes;
        budget.ready.get_or_init(Box::default).push(job);
        // Publication and slot release use a paired check. If the last
        // release didn't see us, we must see its vacancy or a full window
        // whose next release will signal the pump.
        budget.queued.fetch_add(1, Ordering::SeqCst);
        if budget.active.load(Ordering::SeqCst) < CLOSE_WINDOW {
            self.pump_closes();
        }
    }

    fn pump_closes(self: &Arc<Self>) {
        const IDLE: usize = 0;
        const RUNNING: usize = 1;
        const NOTIFIED: usize = 2;
        let budget = &self.closes;
        if budget.pump.swap(NOTIFIED, Ordering::AcqRel) != IDLE {
            return;
        }
        let queue = budget.ready.get().expect("published close queue");
        loop {
            // Only the IDLE winner pops. A simultaneous publisher or slot
            // release forces another pass, including synchronous cancellation
            // when spawning onto a stopped runtime. Never recursively drain.
            budget.pump.swap(RUNNING, Ordering::AcqRel);
            while budget.queued.load(Ordering::SeqCst) != 0 {
                let Some(slot) = self.claim_close() else {
                    break;
                };
                // Only this pump pops. Every increment follows a push.
                let job = queue.pop().expect("queued close");
                budget.queued.fetch_sub(1, Ordering::SeqCst);
                slot.launch(job);
            }
            if budget
                .pump
                .compare_exchange(RUNNING, IDLE, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }

    fn schedule_retired(
        self: &Arc<Self>,
        serial: u64,
        runtime: &tokio::runtime::Handle,
    ) -> Option<tokio::sync::watch::Receiver<CloseOutcome>> {
        let entry = self.retired.load().get(&serial).cloned()?;
        Some(self.schedule_close(&entry, runtime, None, CloseTarget::Retired(serial)))
    }

    /// Retain `handle` for `id` unless the id already has a descriptor or
    /// the session is destroyed. Callers racing for one id each bring their
    /// own descriptor; exactly one compare-and-swap installs an entry, and
    /// every other caller is handed that winner's descriptor.
    fn retain(
        &self,
        id: u64,
        handle: &Arc<dyn FileHandle>,
        destroyed: &AtomicBool,
    ) -> RetainOutcome {
        let entry = Arc::new(CloseEntry::new(Arc::clone(handle)));
        loop {
            let current = self.by_id.load_full();
            if let Some(existing) = current.get(&id) {
                return RetainOutcome::Existing(Arc::clone(existing));
            }
            // The caller is counted active, and `destroy` sets this flag
            // before it waits for the count to drain and walks the map, so
            // an entry installed after reading the flag unset is seen there.
            if destroyed.load(Ordering::SeqCst) {
                return RetainOutcome::Destroyed;
            }
            let next = current.replaced(current.update(id, Arc::clone(&entry)));
            let previous = self.by_id.compare_and_swap(&current, next);
            if Arc::ptr_eq(&previous, &current) {
                return RetainOutcome::Inserted(entry);
            }
        }
    }

    /// Remove `entry` once its close succeeded. Returns whether this call
    /// removed it, which makes the caller the one that owes the unpin.
    fn remove_retained(&self, id: u64, entry: &Arc<CloseEntry>) -> bool {
        let mut removed = false;
        self.by_id.rcu(|current| {
            removed = current
                .get(&id)
                .is_some_and(|current| Arc::ptr_eq(current, entry));
            if removed {
                current.replaced(current.without(&id))
            } else {
                Arc::clone(current)
            }
        });
        removed
    }

    /// The compare-and-swap winner publishes the single waiter before
    /// either starting or queueing this attempt. A failed attempt stays
    /// registered until an explicit destroy schedules its retry.
    fn schedule_close(
        self: &Arc<Self>,
        entry: &Arc<CloseEntry>,
        runtime: &tokio::runtime::Handle,
        pending: Option<CloseSlot>,
        target: CloseTarget,
    ) -> tokio::sync::watch::Receiver<CloseOutcome> {
        loop {
            let current = entry.closing.load_full();
            if let Some(wait) = current.as_deref()
                && !close_needs_attempt(Some(wait))
            {
                return wait.clone();
            }
            let (completed, wait) = tokio::sync::watch::channel(CloseOutcome::Pending);
            let installed = entry
                .closing
                .compare_and_swap(&current, Some(Arc::new(wait.clone())));
            let won = match (&*installed, &current) {
                (None, None) => true,
                (Some(before), Some(expected)) => Arc::ptr_eq(before, expected),
                _ => false,
            };
            if !won {
                // Another caller owns this attempt: use its waiter.
                continue;
            }
            let job = CloseJob {
                entry: Arc::clone(entry),
                target,
                completed,
                runtime: runtime.clone(),
            };
            if let Some(slot) = pending.or_else(|| self.try_close()) {
                slot.launch(job);
            } else {
                self.enqueue_close(job);
            }
            return wait;
        }
    }

    // Destroy holds the namespace, opener and reader gates. Rows can only
    // disappear as earlier attempts finish. Never hold their snapshots
    // across an await: one blocked close would keep every descriptor alive.
    async fn drain_closes(self: &Arc<Self>, runtime: &tokio::runtime::Handle) {
        use std::task::Poll;
        const WINDOW: usize = CLOSE_WINDOW;
        let retained = self.by_id.load_full();
        let retired = self.retired.load_full();
        let provisional = self.provisional.by_id.load_full();
        let live_end = retained.len();
        let retired_end = live_end + retired.len();
        let total = retired_end + provisional.len();

        if total <= WINDOW {
            let mut waits = Vec::with_capacity(total);
            waits.extend(retained.iter().map(|(&id, entry)| {
                self.schedule_close(entry, runtime, None, CloseTarget::Retained(id))
            }));
            waits.extend(
                retired
                    .keys()
                    .filter_map(|&id| self.schedule_retired(id, runtime)),
            );
            waits.extend(
                provisional
                    .iter()
                    .filter_map(|(id, _)| self.schedule_provisional(id, runtime, None)),
            );
            drop((retained, retired, provisional));
            Self::await_attempts(waits).await;
            return;
        }

        // One u64 per row. IDs are unique within their original registry.
        // Look up the live entry again so retries join its exact close watch
        // and already completed removals can be skipped.
        let mut ids = Vec::with_capacity(total);
        ids.extend(retained.keys().copied());
        ids.extend(retired.keys().copied());
        ids.extend(provisional.iter().map(|(id, _)| id));
        drop((retained, retired, provisional));
        let mut cursor = Some(ids.into_iter().enumerate());
        let mut requests = std::iter::from_fn(|| {
            let (index, id) = cursor.as_mut()?.next()?;
            if index + 1 == total {
                cursor = None; // Release the ID list before waiting for the last slots.
            }
            Some((index, id))
        })
        .filter_map(|(index, id)| {
            if index < live_end {
                let entry = self.by_id.load().get(&id).cloned()?;
                Some(self.schedule_close(&entry, runtime, None, CloseTarget::Retained(id)))
            } else if index < retired_end {
                self.schedule_retired(id, runtime)
            } else {
                self.schedule_provisional(id, runtime, None)
            }
        });

        // Keep one pinned waiter per slot. Reuse its allocation for the
        // next attempt, without a second task per close.
        let mut slots = Vec::with_capacity(WINDOW);
        slots.extend(
            requests
                .by_ref()
                .take(WINDOW)
                .map(|wait| Box::pin(Self::await_attempts([wait]))),
        );
        std::future::poll_fn(|cx| {
            let mut i = 0;
            while i < slots.len() {
                if slots[i].as_mut().poll(cx).is_pending() {
                    i += 1;
                } else if let Some(wait) = requests.next() {
                    slots[i].set(Self::await_attempts([wait]));
                } else {
                    drop(slots.swap_remove(i));
                }
            }
            if slots.is_empty() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    fn schedule_provisional(
        self: &Arc<Self>,
        id: u64,
        runtime: &tokio::runtime::Handle,
        pending: Option<CloseSlot>,
    ) -> Option<tokio::sync::watch::Receiver<CloseOutcome>> {
        let entry = self.provisional.by_id.load().get(&id).cloned()?;
        Some(self.schedule_close(&entry, runtime, pending, CloseTarget::Provisional(id)))
    }

    #[cfg(test)]
    fn schedule_all_provisional(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
    ) -> Vec<tokio::sync::watch::Receiver<CloseOutcome>> {
        let ids = self
            .provisional
            .by_id
            .load()
            .iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        ids.into_iter()
            .filter_map(|id| self.schedule_provisional(id, runtime, None))
            .collect()
    }

    async fn await_attempts(
        waits: impl IntoIterator<Item = tokio::sync::watch::Receiver<CloseOutcome>>,
    ) {
        for mut wait in waits {
            while *wait.borrow_and_update() == CloseOutcome::Pending {
                if wait.changed().await.is_err() {
                    break;
                }
            }
        }
    }

    fn all_closed(&self) -> bool {
        self.releasing.load(Ordering::SeqCst) == 0
            && self.by_id.load().is_empty()
            && self.retired.load().is_empty()
            && self.provisional.by_id.load().is_empty()
    }
}

/// What an open proved about the object prior to publication.
enum OpenIdentity {
    /// The descriptor itself matches, even if the name has changed.
    Descriptor,
    /// A fresh lookup through the wrapper matched a visible inode.
    Path,
    /// Only the name is available. Concurrent namespace changes are ambiguous.
    NameOnly,
}

enum RetainOutcome {
    Inserted(Arc<CloseEntry>),
    Existing(Arc<CloseEntry>),
    Destroyed,
}

impl Drop for RetainedHandles {
    fn drop(&mut self) {
        // Balance table pins even if a caller drops the last session clone
        // without async destroy. Backend handles still require async close;
        // dropping their Arc alone does not release every backend open ref.
        let retained = self.by_id.swap(Arc::default());
        for &id in retained.keys() {
            self.table.unpin(id);
        }
    }
}

struct ProvisionalRetainedPin {
    table: FileHandleTable,
    id: u64,
    transferred: bool,
}

impl ProvisionalRetainedPin {
    fn new(table: &FileHandleTable, id: u64) -> Self {
        Self {
            table: table.clone(),
            id,
            transferred: false,
        }
    }

    fn transfer(&mut self) {
        self.transferred = true;
    }
}

impl Drop for ProvisionalRetainedPin {
    fn drop(&mut self) {
        if !self.transferred {
            self.table.unpin(self.id);
        }
    }
}

/// Own a newly opened descriptor until it is registered as a retained handle.
/// Aborting an RPC while validating its identity must still close the backend
/// handle, even though the provisional table pin already drops with the RPC.
struct ProvisionalOpenedHandle {
    handle: Option<Arc<dyn FileHandle>>,
    runtime: Option<tokio::runtime::Handle>,
    retained: Arc<RetainedHandles>,
}

// The owned outer future pins both the Arc and the backend's borrowing
// close future. Transferring the box never restarts a partially run close.
type CloseAttempt = std::pin::Pin<Box<dyn Future<Output = FsResult<()>> + Send>>;

impl ProvisionalOpenedHandle {
    fn new(handle: Arc<dyn FileHandle>, retained: Arc<RetainedHandles>) -> Self {
        Self {
            handle: Some(handle),
            runtime: tokio::runtime::Handle::try_current().ok(),
            retained,
        }
    }

    fn as_ref(&self) -> &dyn FileHandle {
        self.handle
            .as_ref()
            .expect("provisional open handle")
            .as_ref()
    }

    fn handle(&self) -> &Arc<dyn FileHandle> {
        self.handle.as_ref().expect("provisional open handle")
    }

    fn transfer(mut self) -> Arc<dyn FileHandle> {
        self.handle.take().expect("provisional open handle")
    }

    fn schedule_close(
        &mut self,
        pending: Option<CloseSlot>,
    ) -> Option<tokio::sync::watch::Receiver<CloseOutcome>> {
        let handle = self.handle.take()?;
        let id = self.retained.register_provisional(handle);
        if let Some(runtime) = self
            .runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        {
            self.retained.schedule_provisional(id, &runtime, pending)
        } else {
            // This thread may also be the sole driver of the runtime
            // holding all the slots. Never block it waiting for a slot.
            // If none is free, destroy owns the registered descriptor.
            let slot = pending.or_else(|| self.retained.try_close())?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .ok()?;
            let wait = self
                .retained
                .schedule_provisional(id, runtime.handle(), Some(slot))?;
            runtime.block_on(RetainedHandles::await_attempts([wait.clone()]));
            Some(wait)
        }
    }

    // Only a synchronously completed WRITE close can skip the registry.
    // Poll once on the opening runtime. Pending work still progresses even
    // when a direct caller stops polling the WRITE without dropping it.
    async fn close_after_write(&mut self, active: mount_rs_core::drain_gate::DrainShared<'_>) {
        let wait = self.start_write_close().await;
        // A stalled waiter no longer owns the descriptor. Once consumed
        // or registered it is safe to let destroy drain the same attempt.
        drop(active);
        Self::wait_for_close(wait).await;
    }

    async fn start_write_close(&mut self) -> Option<tokio::sync::watch::Receiver<CloseOutcome>> {
        use std::task::Poll;
        if !matches!(
            (&self.runtime, tokio::runtime::Handle::try_current()),
            (Some(owner), Ok(current)) if owner.id() == current.id()
        ) {
            return self.schedule_close(None);
        }
        let Some(mut slot) = self.retained.try_close() else {
            // Register first. A saturated window cannot poll one extra close.
            return self.schedule_close(None);
        };
        let handle = Arc::clone(self.handle());
        let mut attempt = Box::pin(async move { handle.close().await });
        // Always finish this poll. There is no suspension point before
        // either consuming the descriptor or scheduling this same future.
        let first = std::future::poll_fn(|cx| {
            Poll::Ready(catch_unwind(AssertUnwindSafe(|| attempt.as_mut().poll(cx))))
        })
        .await;
        match first {
            Ok(Poll::Pending) => {
                slot.pending = Some(attempt);
                self.schedule_close(Some(slot))
            }
            result => {
                let handle = self.handle.take().expect("write descriptor");
                // Do not restart a failed or panicked close until destroy.
                if !matches!(result, Ok(Poll::Ready(Ok(())))) {
                    self.retained.register_provisional(handle);
                }
                None
            }
        }
    }

    async fn close(&mut self) {
        Self::wait_for_close(self.schedule_close(None)).await;
    }

    async fn wait_for_close(wait: Option<tokio::sync::watch::Receiver<CloseOutcome>>) {
        if let Some(mut completed) = wait {
            // Cancellation only drops this waiter; the single close task
            // continues through backend close_inode and is drained by destroy.
            while *completed.borrow_and_update() == CloseOutcome::Pending {
                if completed.changed().await.is_err() {
                    break;
                }
            }
        }
    }
}

impl Drop for ProvisionalOpenedHandle {
    fn drop(&mut self) {
        let _ = self.schedule_close(None);
    }
}

impl Nfs3Session {
    pub fn new<D>(driver: D, options: NfsSessionOptions) -> Self
    where
        D: FsDriver + 'static,
    {
        Self::from_loopback(Loopback::new(driver), options)
    }

    pub fn from_arc(driver: Arc<dyn FsDriver>, options: NfsSessionOptions) -> Self {
        Self::from_loopback(Loopback::from_arc(driver), options)
    }

    pub fn from_loopback(driver: Loopback, options: NfsSessionOptions) -> Self {
        let shared = SharedNfsState::new(&options);
        Self::from_loopback_shared(driver, options, &shared)
    }

    /// Construct a session with a request-level error hook.
    pub fn new_with_hooks<D>(driver: D, options: NfsSessionOptions, hooks: NfsSessionHooks) -> Self
    where
        D: FsDriver + 'static,
    {
        Self::from_loopback_with_hooks(Loopback::new(driver), options, hooks)
    }

    /// Construct a loopback session with a request-level error hook.
    pub fn from_loopback_with_hooks(
        driver: Loopback,
        options: NfsSessionOptions,
        hooks: NfsSessionHooks,
    ) -> Self {
        let shared = SharedNfsState::new(&options);
        Self::from_loopback_shared_with_hooks(driver, options, &shared, hooks)
    }

    pub(crate) fn from_loopback_shared(
        driver: Loopback,
        options: NfsSessionOptions,
        shared: &SharedNfsState,
    ) -> Self {
        Self::from_loopback_shared_with_hooks(driver, options, shared, NfsSessionHooks::default())
    }

    pub(crate) fn from_loopback_shared_with_hooks(
        driver: Loopback,
        options: NfsSessionOptions,
        shared: &SharedNfsState,
        hooks: NfsSessionHooks,
    ) -> Self {
        let handles = shared.handles.clone();
        if options.shared_concurrent_view && driver.driver.stable_inode_ids() {
            handles.trust_stable_inode_ids();
        }
        let write_verifier = handles.verifier();
        let readers = Arc::new(mount_rs_core::drain_gate::DrainGate::striped());
        let retained_handles = Arc::new(RetainedHandles {
            table: handles.clone(),
            by_id: ArcSwap::from_pointee(RetainedRegistry::new(&readers)),
            provisional: ProvisionalCloses::new(),
            next_retired: AtomicU64::new(1),
            retired: ArcSwap::from_pointee(imbl::HashMap::new()),
            closes: CloseBudget::default(),
            releasing: AtomicUsize::new(0),
            openers: mount_rs_core::drain_gate::DrainGate::new(),
            readers,
        });
        Self {
            driver,
            options: options.clone(),
            handles,
            write_verifier,
            snapshots: DirectorySnapshots::new(options.snapshot_cache),
            mounts: Arc::new(ArcSwap::from_pointee(Vec::new())),
            exclusive_creates: Arc::new(ExclusiveCreateTable::default()),
            retained_handles,
            kernel_lifetimes: false,
            macos_git_sidecars: false,
            stats: shared.stats.clone(),
            destroyed: Arc::new(AtomicBool::new(false)),
            path_lock: Arc::clone(&shared.path_lock),
            hooks,
        }
    }

    pub(crate) fn with_kernel_lifetimes(mut self) -> Self {
        self.kernel_lifetimes = true;
        self
    }

    pub(crate) fn with_macos_git_sidecars(mut self) -> Self {
        self.macos_git_sidecars = true;
        self
    }

    pub(crate) fn with_hooks(mut self, hooks: NfsSessionHooks) -> Self {
        self.hooks = hooks;
        self
    }

    pub(crate) fn shared_state(&self) -> SharedNfsState {
        SharedNfsState {
            retire_v3: RetireV3(Arc::downgrade(&self.retained_handles)),
            handles: self.handles.clone(),
            stats: self.stats.clone(),
            path_lock: Arc::clone(&self.path_lock),
        }
    }

    pub fn stats(&self) -> NfsSessionStats {
        self.stats.snapshot()
    }

    pub fn mounts(&self) -> Vec<(String, String)> {
        self.mounts
            .load()
            .iter()
            .map(|record| (record.hostname.clone(), record.directory.clone()))
            .collect()
    }

    pub fn destroyed(&self) -> bool {
        self.destroyed.load(Ordering::SeqCst)
    }

    /// Returns `true` after all retained and provisional descriptors close
    /// and the session's handle table is cleared. `false` means at least one
    /// close is incomplete; the caller must retry while the session and a
    /// Tokio runtime remain live. New RPCs are rejected after the first call.
    pub async fn destroy(&self) -> bool {
        self.destroy_with_reader_grace(None).await
    }

    pub(crate) async fn destroy_with_reader_grace(
        &self,
        grace: Option<std::time::Duration>,
    ) -> bool {
        let write = self.path_lock.write();
        #[cfg(test)]
        let write = writer_timing::observe(write);
        let _path_guard = write.await;
        self.destroyed.store(true, Ordering::SeqCst);
        // An opener counts itself active and then reads this flag, so every
        // opener that read it as unset is already counted. Wait for each to
        // register its descriptor or provisional close before taking a
        // snapshot of work to close.
        let _drained = self.retained_handles.openers.write().await;
        // No new opener can publish a live generation. Later close tasks
        // and retries preserve the sealed state even after cancellation.
        self.retained_handles.seal();
        let readers = &self.retained_handles.readers;
        let _idle = match readers.try_write() {
            Some(idle) => idle,
            None => {
                // A direct caller without a runtime cannot use a Tokio
                // timer. Keep the seal and let it retry once readers leave.
                let (Some(limit), Ok(_)) = (grace, tokio::runtime::Handle::try_current()) else {
                    return false;
                };
                let Ok(idle) = tokio::time::timeout(limit, readers.write()).await else {
                    return false;
                };
                idle
            }
        };
        // Both sources of retirements are now excluded. A detached entry
        // can still be in use by an ungated read. Never close through it.
        if self.retained_handles.releasing.load(Ordering::SeqCst) != 0 {
            return false;
        }
        let current_runtime = tokio::runtime::Handle::try_current().ok();
        let fallback_runtime = if current_runtime.is_none() {
            // A local runtime cannot drive tasks owned by another one.
            // Publishers are excluded. Check the queue first, since the
            // pump claims an active slot before decrementing queued.
            let budget = &self.retained_handles.closes;
            if budget.queued.load(Ordering::SeqCst) != 0
                || budget.active.load(Ordering::SeqCst) != 0
            {
                return false;
            }
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .ok()
        } else {
            None
        };
        let close_runtime = current_runtime.or_else(|| {
            fallback_runtime
                .as_ref()
                .map(|runtime| runtime.handle().clone())
        });
        let Some(close_runtime) = close_runtime else {
            // Keep the map intact so a caller can retry destroy if even a
            // local Tokio runtime cannot be created to finish async closes.
            return false;
        };
        // Keep each Arc in the registry until close succeeds. If a runtime
        // stops midway through teardown, a later destroy can schedule every
        // unfinished descriptor on the new runtime without losing its pin.
        let drain = self.retained_handles.drain_closes(&close_runtime);
        if let Some(runtime) = fallback_runtime {
            runtime.block_on(drain);
        } else {
            drain.await;
        }
        if !self.retained_handles.all_closed() {
            // A backend close failed or its runtime stopped. Preserve the
            // registry and table for a later destroy attempt.
            return false;
        }
        #[cfg(test)]
        writer_timing::clearing();
        self.handles.clear();
        #[cfg(test)]
        writer_timing::cleared();
        self.snapshots.clear();
        self.mounts.store(Arc::default());
        self.exclusive_creates.clear();
        true
    }

    /// Handle one complete, unframed RPC record. Malformed records that still
    /// carry no trustworthy XID return `None`; all decoded calls receive one
    /// legal RPC reply and the method does not propagate driver or codec errors.
    pub async fn handle_call(&self, message: &[u8], context: NfsRequestContext) -> Option<Vec<u8>> {
        {
            self.stats.record_request();
        }
        let (call, mut args) = match decode_call(message) {
            Ok(value) => value,
            Err(_) => {
                self.stats.record_dropped();
                return None;
            }
        };
        if self.destroyed() {
            self.record_error();
            self.stats.record_reply();
            return Some(encode_accept_error(call.xid, RPC_SYSTEM_ERR, None));
        }
        let reply = match self.dispatch(&call, &mut args, &context).await {
            Ok(reply) => reply,
            Err(DispatchError::Xdr(error)) => {
                self.record_stat_error();
                self.hooks.report(error.into(), Some(call.clone()));
                encode_accept_error(call.xid, RPC_GARBAGE_ARGS, None)
            }
            Err(DispatchError::ProcedureUnavailable) => {
                self.record_error();
                encode_accept_error(call.xid, RPC_PROC_UNAVAIL, None)
            }
        };
        self.stats.record_reply();
        Some(reply)
    }

    async fn dispatch(
        &self,
        call: &RpcCall,
        args: &mut XdrReader<'_>,
        context: &NfsRequestContext,
    ) -> Result<Vec<u8>, DispatchError> {
        if call.rpc_version != RPC_VERSION {
            return Ok(encode_rpc_mismatch(call.xid, RPC_VERSION, RPC_VERSION));
        }
        let credentials = match checked_credentials_of(&call.cred) {
            Ok(credentials) => credentials,
            Err(auth_status) => return Ok(encode_auth_error(call.xid, auth_status)),
        };
        if call.program != NFS_PROGRAM && call.program != MOUNT_PROGRAM {
            return Ok(encode_accept_error(call.xid, RPC_PROG_UNAVAIL, None));
        }
        let expected_version = if call.program == NFS_PROGRAM {
            NFS_V3
        } else {
            MOUNT_V3
        };
        if call.version != expected_version {
            return Ok(encode_accept_error(
                call.xid,
                RPC_PROG_MISMATCH,
                Some((expected_version, expected_version)),
            ));
        }
        self.stats
            .record_procedure(ProcedureSlot::v3(call.program, call.procedure));
        // READ and WRITE can block in a backend. Do not hold the path-map
        // lock across either operation. READ builds its entire reply in
        // the destination passed to the backend.
        if call.program == NFS_PROGRAM && call.procedure == NFSPROC3_READ {
            return self.read_file(args, call.xid).await;
        }
        let capacity = if call.program == NFS_PROGRAM && call.procedure == NFSPROC3_GETATTR {
            crate::rpc::ACCEPTED_REPLY_HEADER_SIZE + 4 + FATTR3_SIZE
        } else {
            256
        };
        let mut writer = XdrWriter::with_capacity(capacity);
        write_accepted_reply_header(&mut writer, call.xid);
        match (call.program, call.procedure) {
            (NFS_PROGRAM, NFSPROC3_WRITE) => {
                self.nfs(call.procedure, args, &credentials, &mut writer)
                    .await?;
            }
            (NFS_PROGRAM, NFSPROC3_REMOVE | NFSPROC3_RMDIR | NFSPROC3_RENAME) => {
                // Destructive namespace changes must wait for a stat/bind in
                // either version, or an unlinked path can be rebound later.
                let write = self.path_lock.write();
                #[cfg(test)]
                let write = writer_timing::observe(write);
                let _guard = write.await;
                if self.destroyed() {
                    return Ok(encode_accept_error(call.xid, RPC_SYSTEM_ERR, None));
                }
                self.nfs(call.procedure, args, &credentials, &mut writer)
                    .await?;
            }
            _ => {
                let _guard = self.path_lock.read().await;
                if self.destroyed() {
                    return Ok(encode_accept_error(call.xid, RPC_SYSTEM_ERR, None));
                }
                if call.program == NFS_PROGRAM {
                    self.nfs(call.procedure, args, &credentials, &mut writer)
                        .await?;
                } else {
                    self.mount(call.procedure, args, context, &mut writer)
                        .await?;
                }
            }
        }
        Ok(writer.into_bytes())
    }

    async fn nfs(
        &self,
        procedure: u32,
        args: &mut XdrReader<'_>,
        credentials: &RpcCredentials,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        match procedure {
            NFSPROC3_NULL => {
                args.end("NULL arguments")?;
            }
            NFSPROC3_GETATTR => self.getattr(args, writer).await?,
            NFSPROC3_SETATTR => self.setattr(args, writer).await?,
            NFSPROC3_LOOKUP => self.lookup(args, writer).await?,
            NFSPROC3_ACCESS => self.access(args, credentials, writer).await?,
            NFSPROC3_READLINK => self.readlink(args, writer).await?,
            NFSPROC3_WRITE => self.write_file(args, writer).await?,
            NFSPROC3_CREATE => self.create(args, credentials, writer).await?,
            NFSPROC3_MKDIR => self.mkdir(args, credentials, writer).await?,
            NFSPROC3_SYMLINK => self.symlink(args, credentials, writer).await?,
            NFSPROC3_MKNOD => self.mknod(args, credentials, writer).await?,
            NFSPROC3_REMOVE => self.remove(args, false, writer).await?,
            NFSPROC3_RMDIR => self.remove(args, true, writer).await?,
            NFSPROC3_RENAME => self.rename(args, writer).await?,
            NFSPROC3_LINK => self.link(args, writer).await?,
            NFSPROC3_READDIR => self.readdir(args, writer, false).await?,
            NFSPROC3_READDIRPLUS => self.readdir(args, writer, true).await?,
            NFSPROC3_FSSTAT => self.fsstat(args, writer).await?,
            NFSPROC3_FSINFO => self.fsinfo(args, writer).await?,
            NFSPROC3_PATHCONF => self.pathconf(args, writer).await?,
            NFSPROC3_COMMIT => self.commit(args, writer).await?,
            _ => return Err(DispatchError::ProcedureUnavailable),
        }
        Ok(())
    }

    async fn stat_of(&self, path: &str) -> FsResult<mount_rs_core::Stats> {
        match self.driver.lstat(path).await {
            Ok(stats) => Ok(stats),
            Err(error) if error.code == ErrorCode::Enosys => self.driver.stat(path).await,
            Err(error) => Err(error),
        }
    }

    fn read_entry(&self, handle: &[u8]) -> FsResult<ReadEntry> {
        if self.options.shared_concurrent_view {
            self.handles.decode(handle).map(ReadEntry::Ordinary)
        } else {
            self.handles.read_entry(handle)
        }
    }

    async fn read_path<'a>(&self, entry: &'a ReadEntry) -> FsResult<std::borrow::Cow<'a, str>> {
        match entry {
            ReadEntry::Bound(_) => Ok(std::borrow::Cow::Borrowed(&entry.path)),
            ReadEntry::Ordinary(entry) => {
                self.path_of_entry(entry).await.map(std::borrow::Cow::Owned)
            }
        }
    }

    fn read_identity(entry: &ReadEntry) -> Option<PathIdentity> {
        match entry {
            ReadEntry::Bound(view) => Some(view.identity),
            ReadEntry::Ordinary(entry) => PathIdentity::parse_backend_key(entry.key.as_deref()?),
        }
    }

    fn matches_local_observation(
        &self,
        entry: &HandleEntry,
        expected: Option<PathIdentity>,
        stats: &mount_rs_core::Stats,
    ) -> bool {
        if let Some(expected) = expected {
            return PathIdentity::from_stats(stats) == Some(expected);
        }
        // Disabling the inode index keeps distinct aliases separate. The
        // positive fileid already exposed by this name still identifies it.
        self.options.use_driver_ino
            || entry.id == crate::handles::ROOT_HANDLE_ID
            || stats.ino == 0
            || stats.ino == entry.fileid
    }

    fn read_alias_current(&self, entry: &ReadEntry, path: &str) -> bool {
        match entry {
            ReadEntry::Bound(view) => self.handles.read_is_current(view),
            ReadEntry::Ordinary(entry) => {
                self.handles.ids_at(path) == Some((entry.id, entry.fileid))
            }
        }
    }

    async fn read_attributes(&self, entry: &ReadEntry, path: &str) -> FsResult<Fattr3> {
        let stats = self.stat_of(path).await?;
        // A change made outside this session can precede a new LOOKUP.
        // GETATTR must never describe or bind the replacement for the old
        // handle. The caller may still have the original open descriptor.
        if !self.matches_local_observation(entry, Self::read_identity(entry), &stats) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        if entry.id == crate::handles::ROOT_HANDLE_ID && entry.key.is_none() {
            // The synthetic root may not have acquired its backend fileid yet.
            return self
                .describe_stats(path, stats)
                .await
                .map(|(_, attr, _)| attr);
        }
        if self.destroyed() || !self.read_alias_current(entry, path) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        // GETATTR and LOOKUP can run together. Never bind the name from a
        // GETATTR snapshot: a later LOOKUP may already have replaced it.
        // A best-effort open can only pin this existing id.
        if !self.kernel_lifetimes
            && stats.is_file()
            && !self.retained_handles.by_id.load().contains_key(&entry.id)
        {
            let _ = self.ensure_retained_handle(entry, path).await;
        }
        Ok(fattr_of(&stats, entry.fileid))
    }

    async fn read_post_op(&self, entry: &ReadEntry, path: Option<&str>) -> Option<Fattr3> {
        // READ is deliberately outside path_lock. The backend may have
        // replaced a destination before the handle table sees the rename.
        // Never bind from this observation. A successful read can fall back
        // to attributes from the retained descriptor that supplied its data.
        let path = path?;
        let expected = Self::read_identity(entry)?;
        self.read_name_attributes(entry, path, expected).await
    }

    async fn read_name_attributes(
        &self,
        entry: &ReadEntry,
        path: &str,
        expected: PathIdentity,
    ) -> Option<Fattr3> {
        let stats = self.stat_of(path).await.ok()?;
        if PathIdentity::from_stats(&stats) != Some(expected) || self.destroyed() {
            return None;
        }
        self.read_alias_current(entry, path)
            .then(|| fattr_of(&stats, entry.fileid))
    }

    async fn attr_of(&self, path: &str) -> FsResult<(HandleEntry, Fattr3, mount_rs_core::Stats)> {
        let stats = self.stat_of(path).await?;
        self.describe_stats(path, stats).await
    }

    async fn describe_stats(
        &self,
        path: &str,
        mut stats: mount_rs_core::Stats,
    ) -> FsResult<(HandleEntry, Fattr3, mount_rs_core::Stats)> {
        self.require_driver_inode_keys()?;
        if self.options.shared_concurrent_view && PathIdentity::from_stats(&stats).is_none() {
            return Err(FsError::new(ErrorCode::Estale)
                .with_message("shared view requires stable backend inode identity"));
        }
        let mut source = if self.options.shared_concurrent_view {
            // Preserve the guarded snapshot. A naked stat cannot replace it.
            BindSource::Authoritative
        } else {
            BindSource::Observed
        };
        let (entry, active) = loop {
            let active = if stats.is_file() && !self.kernel_lifetimes {
                Some(self.begin_retention()?)
            } else {
                None
            };
            match self
                .handles
                .bind_observed(path, &stats, active.is_some(), source)
            {
                Ok(entry) => break (entry, active),
                Err(id) if matches!(source, BindSource::Observed) => {
                    // No pin or name was changed. Retry once outside the table.
                    drop(active);
                    source = BindSource::Rechecked(id);
                    stats = self.stat_of(path).await?;
                }
                Err(_) => return Err(FsError::new(ErrorCode::Estale)),
            }
        };
        if let Some(active) = active {
            // Best effort: a lookup must still be able to report attributes for
            // a read-only/special backend that cannot create a second handle.
            // The normal regular-file path can retain a descriptor, which is
            // what makes NFSv3's synthetic client-side OPEN survive unlink.
            let pin = ProvisionalRetainedPin::new(&self.handles, entry.id);
            if let Err(error) = self
                .ensure_retained_handle_with_pin(&entry, path, pin, active, None)
                .await
                && self.options.shared_concurrent_view
                && error.code == ErrorCode::Estale
            {
                return Err(error);
            }
        }
        let attr = fattr_of(&stats, entry.fileid);
        Ok((entry, attr, stats))
    }

    fn retained_handle(&self, id: u64) -> Option<Arc<CloseEntry>> {
        self.retained_handles.retained(id)
    }

    fn begin_retention(&self) -> FsResult<mount_rs_core::drain_gate::DrainShared<'_>> {
        // Count first, then read the flag: `destroy` sets the flag and then
        // waits for the count to reach zero, so it cannot miss this opener.
        // Destruction is the sole writer. New opens must fail immediately
        // during teardown, even on paths outside the namespace gate.
        let active = self
            .retained_handles
            .openers
            .try_read()
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if self.destroyed() {
            return Err(FsError::new(ErrorCode::Estale).with_message("NFS session was destroyed"));
        }
        Ok(active)
    }

    // Once the name is gone, READ and GETATTR must agree on which
    // descriptor metadata can be returned. A wrapper may expose the raw
    // descriptor while remapping its path identity and attributes.
    fn retained_fattr(&self, entry: &HandleEntry, stats: &mount_rs_core::Stats) -> Option<Fattr3> {
        // Matching dev/ino alone does not establish that the descriptor
        // reports the driver's attributes. A wrapper may map only uid/gid.
        if !self.driver.driver.supports_detached_handle_attributes() {
            return None;
        }
        let expected = entry
            .key
            .as_deref()
            .and_then(PathIdentity::parse_backend_key);
        self.matches_local_observation(entry, expected, stats)
            .then(|| fattr_of(stats, entry.fileid))
    }

    async fn retained_attributes(&self, entry: &HandleEntry) -> Option<FsResult<Fattr3>> {
        if !self.driver.driver.supports_detached_handle_attributes() {
            // An opaque descriptor cannot repair a missing name. Avoid a
            // pointless backend stat and preserve unrelated lookup errors.
            return None;
        }
        let _reader = self.retained_handles.readers.try_read()?;
        if self.destroyed() {
            return None;
        }
        let retained = self.retained_handle(entry.id)?;
        Some(retained.stat().await.and_then(|stats| {
            self.check_handle_identity(entry, &stats)?;
            self.retained_fattr(entry, &stats)
                .ok_or_else(|| FsError::new(ErrorCode::Estale))
        }))
    }

    async fn ensure_retained_handle(
        &self,
        entry: &HandleEntry,
        path: &str,
    ) -> FsResult<Arc<CloseEntry>> {
        self.retained_for(entry, path, None).await
    }

    // READ runs outside the namespace gate. Pass its original binding to
    // recheck a cold name after open. LOOKUP/REMOVE already hold the gate.
    async fn retained_for(
        &self,
        entry: &HandleEntry,
        path: &str,
        ungated: Option<&ReadEntry>,
    ) -> FsResult<Arc<CloseEntry>> {
        // A retained descriptor is already registered for destruction.
        // Clone before checking the flag. A hit then linearizes before
        // destroy, just as when the opener guard dropped at this return.
        if let Some(handle) = self.retained_handle(entry.id)
            && !self.destroyed()
        {
            return Ok(handle);
        }
        // A miss may open a new descriptor. Count it before testing the
        // flag and recheck the map under the provisional pin below.
        let active = self.begin_retention()?;
        if !self.handles.try_pin(entry.id) {
            return Err(FsError::new(ErrorCode::Estale)
                .with_message("file handle was retired before opening a descriptor"));
        }
        let pin = ProvisionalRetainedPin::new(&self.handles, entry.id);
        self.ensure_retained_handle_with_pin(entry, path, pin, active, ungated)
            .await
    }

    async fn ensure_retained_handle_with_pin(
        &self,
        entry: &HandleEntry,
        path: &str,
        mut pin: ProvisionalRetainedPin,
        _active: mount_rs_core::drain_gate::DrainShared<'_>,
        ungated: Option<&ReadEntry>,
    ) -> FsResult<Arc<CloseEntry>> {
        if let Some(handle) = self.retained_handle(entry.id) {
            return Ok(handle);
        }
        let handle = self
            .driver
            .open_flags(path, OpenFlags::READ_ONLY, 0)
            .await?;
        let mut opened = ProvisionalOpenedHandle::new(handle, Arc::clone(&self.retained_handles));
        let validation = self
            .check_retained_open(entry, path, opened.as_ref())
            .await
            .and_then(|identity| match ungated {
                Some(binding) => self.check_ungated_open(binding, path, identity),
                None => Ok(()),
            });
        if let Err(error) = validation {
            opened.close().await;
            return Err(error);
        }
        match self
            .retained_handles
            .retain(entry.id, opened.handle(), &self.destroyed)
        {
            RetainOutcome::Inserted(lease) => {
                pin.transfer();
                drop(opened.transfer());
                // An ungated READ can finish a cold open after v4 removed
                // its ID. If the ID still exists, any later REMOVE sees
                // the published entry. Either way this reader has a lease.
                if ungated.is_some() && !self.handles.contains_id(entry.id) {
                    self.retained_handles.retire(entry.id);
                }
                Ok(lease)
            }
            RetainOutcome::Existing(existing) => {
                opened.close().await;
                Ok(existing)
            }
            RetainOutcome::Destroyed => {
                opened.close().await;
                Err(FsError::new(ErrorCode::Estale)
                    .with_message("NFS session was destroyed while retaining a file handle"))
            }
        }
    }

    async fn post_op(&self, path: Option<&str>) -> Option<Fattr3> {
        let path = path?;
        self.attr_of(path).await.ok().map(|(_, attr, _)| attr)
    }

    async fn pre_op(&self, path: &str) -> Option<WccAttr> {
        if self.options.shared_concurrent_view || self.options.omit_wcc_attributes {
            return None;
        }
        self.stat_of(path)
            .await
            .ok()
            .map(|stats| wcc_attr_of(&stats))
    }

    async fn wcc(&self, before: Option<WccAttr>, path: &str) -> WccData {
        self.wcc_opt(before, Some(path)).await
    }

    async fn wcc_opt(&self, before: Option<WccAttr>, path: Option<&str>) -> WccData {
        if self.options.shared_concurrent_view || self.options.omit_wcc_attributes {
            return WccData {
                before: None,
                after: None,
            };
        }
        WccData {
            before,
            after: self.post_op(path).await,
        }
    }

    async fn path_of(&self, handle: &[u8]) -> FsResult<String> {
        let entry = self.handles.decode(handle)?;
        self.path_of_entry(&entry).await
    }

    async fn path_of_entry(&self, entry: &HandleEntry) -> FsResult<String> {
        if self.options.shared_concurrent_view {
            let preserve_orphan_key =
                self.retained_handle(entry.id).is_some() || self.driver.driver.stable_inode_ids();
            self.handles
                .live_path_of(entry, self.driver.driver.as_ref(), preserve_orphan_key)
                .await
        } else {
            self.handles.path_of(entry)
        }
    }

    fn check_handle_identity(
        &self,
        entry: &HandleEntry,
        stats: &mount_rs_core::Stats,
    ) -> FsResult<()> {
        if !self.options.shared_concurrent_view || entry.id == crate::handles::ROOT_HANDLE_ID {
            return Ok(());
        }
        let expected = entry
            .key
            .as_deref()
            .and_then(PathIdentity::parse_backend_key)
            .ok_or_else(|| {
                FsError::new(ErrorCode::Estale).with_message("handle has no inode key")
            })?;
        let actual = PathIdentity::from_stats(stats)
            .ok_or_else(|| FsError::new(ErrorCode::Estale).with_message("inode is unknown"))?;
        if actual != expected {
            return Err(FsError::new(ErrorCode::Estale)
                .with_message("path no longer names the handle's inode"));
        }
        Ok(())
    }

    // Only a cold open can add a descriptor. A name may have been
    // replaced after this handle was bound or while open_flags awaited.
    // Check the provider's identity before publishing the new descriptor.
    async fn check_retained_open(
        &self,
        entry: &HandleEntry,
        path: &str,
        handle: &dyn FileHandle,
    ) -> FsResult<OpenIdentity> {
        if self.options.shared_concurrent_view {
            self.check_opened_handle(entry, handle).await?;
            return Ok(OpenIdentity::Descriptor);
        }
        let expected = entry
            .key
            .as_deref()
            .and_then(PathIdentity::parse_backend_key);
        if expected.is_none() && self.options.use_driver_ino {
            return Ok(OpenIdentity::NameOnly);
        }
        let driver = &self.driver.driver;
        let detached = driver.supports_detached_handle_attributes();
        let stats = if detached {
            // A transparent descriptor identifies its inode even after a move.
            let live = driver
                .supports_live_handle_attributes()
                .then(|| handle.try_live_stat(path))
                .flatten();
            match live {
                Some(stats) => stats,
                None => handle.stat().await?,
            }
        } else {
            // A wrapper can map the path's device and return a raw descriptor.
            // Observe the path through that same wrapper after the open.
            self.stat_of(path).await?
        };
        if !self.matches_local_observation(entry, expected, &stats) {
            return Err(FsError::new(ErrorCode::Estale)
                .with_message("opened name no longer identifies the bound inode"));
        }
        Ok(if stats.ino == 0 {
            OpenIdentity::NameOnly
        } else if detached {
            OpenIdentity::Descriptor
        } else {
            OpenIdentity::Path
        })
    }

    fn check_ungated_open(
        &self,
        entry: &ReadEntry,
        path: &str,
        identity: OpenIdentity,
    ) -> FsResult<()> {
        if self.destroyed() {
            return Err(FsError::new(ErrorCode::Estale));
        }
        if matches!(identity, OpenIdentity::Descriptor) {
            return Ok(());
        }
        // Hidden inode numbers cannot reveal a replacement between the
        // backend rename and the table update. Never wait behind the rename.
        let _stable = if matches!(identity, OpenIdentity::NameOnly) {
            Some(
                self.path_lock
                    .try_read()
                    .ok_or_else(|| FsError::new(ErrorCode::Estale))?,
            )
        } else {
            None
        };
        if !self.read_alias_current(entry, path) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        Ok(())
    }

    async fn check_opened_handle(
        &self,
        entry: &HandleEntry,
        handle: &dyn FileHandle,
    ) -> FsResult<()> {
        if self.options.shared_concurrent_view {
            self.check_handle_identity(entry, &handle.stat().await?)?;
        }
        Ok(())
    }

    fn require_driver_inode_keys(&self) -> FsResult<()> {
        if self.options.shared_concurrent_view && !self.options.use_driver_ino {
            Err(FsError::new(ErrorCode::Enotsup)
                .with_message("shared NFS requires backend inode handle keys"))
        } else {
            Ok(())
        }
    }

    fn require_guarded_mutations(&self) -> FsResult<()> {
        self.require_driver_inode_keys()?;
        if self.options.shared_concurrent_view && !self.driver.driver.supports_guarded_mutations() {
            Err(FsError::new(ErrorCode::Enotsup)
                .with_message("shared NFS mutations require backend identity guards"))
        } else {
            Ok(())
        }
    }

    async fn path_guard(&self, handle: &[u8]) -> FsResult<PathGuard> {
        let entry = self.handles.decode(handle)?;
        self.path_guard_for(&entry).await
    }

    async fn path_guard_for(&self, entry: &HandleEntry) -> FsResult<PathGuard> {
        let path = self.path_of_entry(entry).await?;
        let identity = if entry.id == crate::handles::ROOT_HANDLE_ID {
            PathIdentity::from_stats(&self.stat_of(&path).await?)
        } else {
            entry
                .key
                .as_deref()
                .and_then(PathIdentity::parse_backend_key)
        }
        .ok_or_else(|| FsError::new(ErrorCode::Estale).with_message("handle has no inode key"))?;
        Ok(PathGuard { path, identity })
    }

    async fn observed_entry(&self, path: &str) -> FsResult<ObservedEntry> {
        match self.stat_of(path).await {
            Ok(stats) => PathIdentity::from_stats(&stats)
                .map(ObservedEntry::Identity)
                .ok_or_else(|| FsError::new(ErrorCode::Estale)),
            Err(error) if error.code == ErrorCode::Enoent => Ok(ObservedEntry::Absent),
            Err(error) => Err(error),
        }
    }

    async fn guarded(&self, request: GuardedMutation) -> FsResult<GuardedMutationResult> {
        self.require_guarded_mutations()?;
        self.driver.driver.guarded_mutation(request).await
    }

    fn require_guarded_reads(&self) -> FsResult<()> {
        self.require_driver_inode_keys()?;
        if self.options.shared_concurrent_view && !self.driver.driver.supports_guarded_reads() {
            Err(FsError::new(ErrorCode::Enotsup)
                .with_message("shared NFS reads require backend identity guards"))
        } else {
            Ok(())
        }
    }

    async fn guarded_read(&self, request: GuardedRead) -> FsResult<GuardedReadResult> {
        self.require_guarded_reads()?;
        self.driver.driver.guarded_read(request).await
    }

    fn guarded_sattr(
        attr: &Sattr3,
        current: &mount_rs_core::Stats,
        expected_ctime_ms: Option<i64>,
    ) -> FsResult<GuardedSetattr> {
        let now = now_ms();
        let time = |value: &SetTime3, old| match value.how {
            DONT_CHANGE => None,
            SET_TO_SERVER_TIME => Some(now),
            SET_TO_CLIENT_TIME => Some(from_time(value.time.unwrap_or(NfsTime3 {
                seconds: 0,
                nseconds: 0,
            }))),
            _ => Some(old),
        };
        Ok(GuardedSetattr {
            mode: if current.mode & S_IFMT == mount_rs_core::types::S_IFLNK {
                None
            } else {
                attr.mode.map(|mode| mode & 0o7777)
            },
            uid: attr.uid,
            gid: attr.gid,
            size: attr
                .size
                .map(|size| Self::offset(size, "truncate"))
                .transpose()?,
            atime_ms: time(&attr.atime, current.atime_ms),
            mtime_ms: time(&attr.mtime, current.mtime_ms),
            expected_ctime_ms,
        })
    }

    async fn created_stats(&self, target: &PathGuard) -> FsResult<mount_rs_core::Stats> {
        let stats = self.stat_of(&target.path).await?;
        if PathIdentity::from_stats(&stats) != Some(target.identity) {
            return Err(FsError::new(ErrorCode::Estale)
                .with_message("created path no longer names the committed inode"));
        }
        Ok(stats)
    }

    async fn apply_created_sattr(&self, target: &PathGuard, attr: &Sattr3) -> FsResult<()> {
        let current = self.created_stats(target).await?;
        let change = Self::guarded_sattr(attr, &current, None)?;
        self.guarded(GuardedMutation::Setattr {
            target: target.clone(),
            change,
        })
        .await?;
        Ok(())
    }

    async fn claim_created_owner(
        &self,
        target: &PathGuard,
        credentials: &RpcCredentials,
        parent: Option<&mount_rs_core::Stats>,
        directory: bool,
        mode: u32,
    ) -> FsResult<()> {
        if !self.options.claim_ownership {
            return Ok(());
        }
        let uid = credentials.uid.unwrap_or(u32::MAX);
        let parent_setgid = parent.is_some_and(|stats| stats.mode & S_ISGID != 0);
        let gid = if parent_setgid {
            parent.map_or(u32::MAX, |stats| stats.gid)
        } else {
            credentials.gid.unwrap_or(u32::MAX)
        };
        let current = self.created_stats(target).await?;
        let current_mode = current.mode & 0o7777;
        let wanted_mode = if !parent_setgid {
            current_mode
        } else if directory {
            current_mode | S_ISGID
        } else {
            let setgid_executable = mode & (S_ISGID | S_IXGRP) == (S_ISGID | S_IXGRP);
            let member = credentials.gid == Some(gid) || credentials.gids.contains(&gid);
            if setgid_executable && !member && uid != 0 {
                current_mode & !S_ISGID
            } else {
                current_mode
            }
        };
        let change = GuardedSetattr {
            mode: (wanted_mode != current_mode).then_some(wanted_mode),
            uid: (uid != u32::MAX && uid != current.uid).then_some(uid),
            gid: (gid != u32::MAX && gid != current.gid).then_some(gid),
            ..GuardedSetattr::default()
        };
        if change.mode.is_some() || change.uid.is_some() || change.gid.is_some() {
            self.guarded(GuardedMutation::Setattr {
                target: target.clone(),
                change,
            })
            .await?;
        }
        Ok(())
    }

    async fn open_child(
        &self,
        parent: Option<&PathGuard>,
        name: &str,
        path: &str,
        observed: ObservedEntry,
        flags: OpenFlags,
        mode: u32,
    ) -> FsResult<(Arc<dyn FileHandle>, Option<PathIdentity>)> {
        if let Some(parent) = parent {
            let result = self
                .guarded(GuardedMutation::Open {
                    parent: parent.clone(),
                    name: name.to_owned(),
                    observed,
                    flags,
                    mode,
                })
                .await?;
            match result {
                GuardedMutationResult::Opened { handle, identity } => {
                    let stats = match handle.stat().await {
                        Ok(stats) => stats,
                        Err(error) => {
                            let _ = handle.close().await;
                            return Err(error);
                        }
                    };
                    if PathIdentity::from_stats(&stats) != Some(identity) {
                        let _ = handle.close().await;
                        return Err(FsError::new(ErrorCode::Estale));
                    }
                    Ok((handle, Some(identity)))
                }
                _ => Err(FsError::new(ErrorCode::Eio)
                    .with_message("guarded open returned no file handle")),
            }
        } else {
            self.driver
                .open_flags(path, flags, mode)
                .await
                .map(|handle| (handle, None))
        }
    }

    fn join_path(directory: &str, name: &str) -> String {
        mount_rs_core::path::normalize_path(&format!("{directory}/{name}"))
    }

    fn check_name(name: &str) -> FsResult<()> {
        if name.is_empty() || name.contains(['/', '\0']) || name == "." || name == ".." {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message(format!("EINVAL: invalid NFS directory entry name {name:?}")));
        }
        if name.len() > NAME_MAX {
            return Err(FsError::new(ErrorCode::Enametoolong));
        }
        Ok(())
    }

    fn offset(value: u64, syscall: &str) -> FsResult<u64> {
        if value > MAX_OFFSET {
            Err(FsError::new(ErrorCode::Einval).with_syscall(syscall))
        } else {
            Ok(value)
        }
    }

    fn status(error: &FsError) -> u32 {
        nfs_status_of(error)
    }

    fn record_stat_error(&self) {
        self.stats.record_error();
    }

    fn record_error(&self) {
        self.record_stat_error();
        self.hooks.report(
            NfsSessionError::generic("NFS request returned an error"),
            None,
        );
    }

    fn invalidate(&self, path: &str) {
        if let Some(entry) = self.handles.at(path) {
            self.snapshots.invalidate(entry.id);
        }
    }

    async fn getattr_attributes(&self, handle: &[u8]) -> FsResult<Fattr3> {
        let entry = self.read_entry(handle)?;
        let attributes = if self.options.shared_concurrent_view {
            async {
                let target = self.path_guard_for(&entry).await?;
                let GuardedReadResult::Stat(stats) =
                    self.guarded_read(GuardedRead::Stat { target }).await?
                else {
                    return Err(FsError::new(ErrorCode::Eio));
                };
                self.check_handle_identity(&entry, &stats)?;
                Ok(fattr_of(&stats, entry.fileid))
            }
            .await
        } else {
            match self.read_path(&entry).await {
                Ok(path) => {
                    if let ReadEntry::Bound(view) = &entry
                        && let Some(attr) = self.live_attributes(view)
                    {
                        Ok(attr)
                    } else {
                        self.read_attributes(&entry, &path).await
                    }
                }
                Err(error) => Err(error),
            }
        };
        // An unlinked inode can remain alive through its retained descriptor.
        match attributes {
            Ok(attr) => Ok(attr),
            Err(error) => match self.retained_attributes(&entry).await {
                Some(result) => result,
                None if error.code == ErrorCode::Enoent => Err(FsError::new(ErrorCode::Estale)),
                None => Err(error),
            },
        }
    }

    async fn getattr(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let handle = args.var_opaque_ref(NFS3_FHSIZE, "nfs_fh3")?;
        args.end("GETATTR arguments")?;
        let attributes = self.getattr_attributes(handle).await;
        match attributes {
            Ok(attr) => write_getattr_res(
                writer,
                &Getattr3res {
                    status: NFS3_OK,
                    attributes: Some(attr),
                },
            ),
            Err(error) => {
                self.record_error();
                write_getattr_res(
                    writer,
                    &Getattr3res {
                        status: Self::status(&error),
                        attributes: None,
                    },
                );
            }
        }
        Ok(())
    }

    async fn setattr(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_setattr_args(args)?;
        args.end("SETATTR arguments")?;
        let mut path = None;
        let mut before = None;
        let mut forced_status = None;
        let result = async {
            let target = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.object).await?)
            } else {
                None
            };
            let resolved = match target.as_ref() {
                Some(target) => target.path.clone(),
                None => self.path_of(&request.object).await?,
            };
            let current = self.stat_of(&resolved).await?;
            if let Some(target) = target.as_ref()
                && PathIdentity::from_stats(&current) != Some(target.identity)
            {
                return Err(FsError::new(ErrorCode::Estale));
            }
            path = Some(resolved.clone());
            before = Some(wcc_attr_of(&current));
            if let Some(guard) = request.guard
                && guard != to_time(current.ctime_ms)
            {
                forced_status = Some(NFS3ERR_NOT_SYNC);
                return Err(FsError::new(ErrorCode::Eio));
            }
            if let Some(target) = target {
                let change = Self::guarded_sattr(
                    &request.attributes,
                    &current,
                    request.guard.map(from_time),
                )?;
                self.guarded(GuardedMutation::Setattr { target, change })
                    .await?;
                Ok(())
            } else {
                self.apply_sattr(&resolved, &request.attributes, &current)
                    .await
            }
        }
        .await;
        match result {
            Ok(()) => {
                if let Some(path) = path.as_deref() {
                    self.exclusive_creates.forget(path);
                    write_wcc_res(
                        writer,
                        &WccRes {
                            status: NFS3_OK,
                            wcc: self.wcc(before, path).await,
                        },
                    );
                }
            }
            Err(error) => {
                self.record_error();
                write_wcc_res(
                    writer,
                    &WccRes {
                        status: forced_status.unwrap_or_else(|| {
                            if request.guard.is_some() && error.code == ErrorCode::Eagain {
                                NFS3ERR_NOT_SYNC
                            } else {
                                Self::status(&error)
                            }
                        }),
                        wcc: self.wcc_opt(before, path.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn apply_sattr(
        &self,
        path: &str,
        attr: &Sattr3,
        current: &mount_rs_core::Stats,
    ) -> FsResult<()> {
        if let Some(mode) = attr.mode
            && current.mode & S_IFMT != mount_rs_core::types::S_IFLNK
        {
            self.driver.chmod(path, mode & 0o7777).await?;
        }
        if attr.uid.is_some() || attr.gid.is_some() {
            let uid = attr.uid.unwrap_or(u32::MAX);
            let gid = attr.gid.unwrap_or(u32::MAX);
            match self.driver.lchown(path, uid, gid).await {
                Ok(()) => {}
                Err(error) if error.code == ErrorCode::Enosys => {
                    self.driver.chown(path, uid, gid).await?;
                }
                Err(error) => return Err(error),
            }
        }
        if let Some(size) = attr.size {
            self.driver
                .truncate(path, Self::offset(size, "truncate")?)
                .await?;
        }
        if attr.atime.how == DONT_CHANGE && attr.mtime.how == DONT_CHANGE {
            return Ok(());
        }
        let now = now_ms();
        let current = if attr.size.is_some()
            && (attr.atime.how == DONT_CHANGE || attr.mtime.how == DONT_CHANGE)
        {
            self.stat_of(path).await?
        } else {
            current.clone()
        };
        let atime = match attr.atime.how {
            DONT_CHANGE => current.atime_ms,
            SET_TO_SERVER_TIME => now,
            SET_TO_CLIENT_TIME => from_time(attr.atime.time.unwrap_or(NfsTime3 {
                seconds: 0,
                nseconds: 0,
            })),
            _ => current.atime_ms,
        };
        let mtime = match attr.mtime.how {
            DONT_CHANGE => current.mtime_ms,
            SET_TO_SERVER_TIME => now,
            SET_TO_CLIENT_TIME => from_time(attr.mtime.time.unwrap_or(NfsTime3 {
                seconds: 0,
                nseconds: 0,
            })),
            _ => current.mtime_ms,
        };
        match self.driver.lutimes(path, atime, mtime).await {
            Ok(()) => {}
            Err(error) if error.code == ErrorCode::Enosys => {
                self.driver.utimes(path, atime, mtime).await?;
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn lookup(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_dir_op(args)?;
        args.end("LOOKUP arguments")?;
        let mut directory = None;
        let result = async {
            let parent_guard = if self.options.shared_concurrent_view {
                self.require_guarded_reads()?;
                Some(self.path_guard(&request.dir).await?)
            } else {
                None
            };
            let dir = match parent_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.dir).await?,
            };
            directory = Some(dir.clone());
            let path = if request.name == "." {
                dir.clone()
            } else if request.name == ".." {
                mount_rs_core::path::dirname(&dir)
            } else {
                Self::check_name(&request.name)?;
                Self::join_path(&dir, &request.name)
            };
            if let Some(parent_guard) = parent_guard {
                let parent_entry = self.handles.decode(&request.dir)?;
                let original_identity = parent_guard.identity;
                let GuardedReadResult::Lookup { parent, child } = self
                    .guarded_read(GuardedRead::Lookup {
                        parent: parent_guard,
                        name: request.name.clone(),
                    })
                    .await?
                else {
                    return Err(FsError::new(ErrorCode::Eio));
                };
                if PathIdentity::from_stats(&parent) != Some(original_identity) {
                    return Err(FsError::new(ErrorCode::Estale));
                }
                let (entry, attr, _) = self.describe_stats(&path, child).await?;
                Ok((entry, attr, Some(fattr_of(&parent, parent_entry.fileid))))
            } else {
                let (entry, attr, _) = self.attr_of(&path).await?;
                Ok((entry, attr, self.post_op(Some(&dir)).await))
            }
        }
        .await;
        match result {
            Ok((entry, attr, dir_attributes)) => write_lookup_res(
                writer,
                &Lookup3res {
                    status: NFS3_OK,
                    object: Some(self.handles.encode(&entry)),
                    obj_attributes: Some(attr),
                    dir_attributes,
                },
            ),
            Err(error) => {
                self.record_error();
                write_lookup_res(
                    writer,
                    &Lookup3res {
                        status: Self::status(&error),
                        object: None,
                        obj_attributes: None,
                        dir_attributes: if self.options.shared_concurrent_view {
                            None
                        } else {
                            self.post_op(directory.as_deref()).await
                        },
                    },
                );
            }
        }
        Ok(())
    }

    async fn access(
        &self,
        args: &mut XdrReader<'_>,
        credentials: &RpcCredentials,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_access_args(args)?;
        args.end("ACCESS arguments")?;
        let result = async {
            if self.options.shared_concurrent_view {
                let entry = self.handles.decode(&request.object)?;
                let target = self.path_guard(&request.object).await?;
                let GuardedReadResult::Stat(stats) =
                    self.guarded_read(GuardedRead::Stat { target }).await?
                else {
                    return Err(FsError::new(ErrorCode::Eio));
                };
                self.check_handle_identity(&entry, &stats)?;
                Ok((fattr_of(&stats, entry.fileid), stats))
            } else {
                let path = self.path_of(&request.object).await?;
                self.attr_of(&path)
                    .await
                    .map(|(_, attr, stats)| (attr, stats))
            }
        }
        .await;
        match result {
            Ok((attr, stats)) => {
                let rights = allowed_access(&stats, credentials);
                write_access_res(
                    writer,
                    &Access3res {
                        status: NFS3_OK,
                        attributes: Some(attr),
                        access: request.access & access_bits3(rights),
                    },
                );
            }
            Err(error) => {
                self.record_error();
                write_access_res(
                    writer,
                    &Access3res {
                        status: Self::status(&error),
                        attributes: None,
                        access: 0,
                    },
                );
            }
        }
        Ok(())
    }

    async fn readlink(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let handle = args.var_opaque(NFS3_FHSIZE, "nfs_fh3")?;
        args.end("READLINK arguments")?;
        let mut default_path = None;
        let result = async {
            if self.options.shared_concurrent_view {
                let entry = self.handles.decode(&handle)?;
                let target = self.path_guard(&handle).await?;
                let GuardedReadResult::Readlink { stats, target } =
                    self.guarded_read(GuardedRead::Readlink { target }).await?
                else {
                    return Err(FsError::new(ErrorCode::Eio));
                };
                self.check_handle_identity(&entry, &stats)?;
                Ok((target, Some(fattr_of(&stats, entry.fileid))))
            } else {
                let path = self.path_of(&handle).await?;
                default_path = Some(path.clone());
                let target = self.driver.readlink(&path).await?;
                Ok((target, self.post_op(Some(&path)).await))
            }
        }
        .await;
        match result {
            Ok((target, attributes)) => write_readlink_res(
                writer,
                &Readlink3res {
                    status: NFS3_OK,
                    attributes,
                    target: Some(target),
                },
            ),
            Err(error) => {
                self.record_error();
                write_readlink_res(
                    writer,
                    &Readlink3res {
                        status: Self::status(&error),
                        attributes: if self.options.shared_concurrent_view {
                            None
                        } else {
                            self.post_op(default_path.as_deref()).await
                        },
                        target: None,
                    },
                );
            }
        }
        Ok(())
    }

    fn live_snapshot(
        &self,
        view: &ReadBinding,
    ) -> Option<(PathIdentity, arc_swap::Guard<Arc<RetainedRegistry>>)> {
        // Only uncapped, nonshared inode bindings can be Bound.
        if !self.driver.driver.supports_live_handle_attributes() {
            return None;
        }
        // Check after acquiring the snapshot. A caller seeing the flag
        // clear must still hold a version from before the seal.
        let handles = self.retained_handles.by_id.load();
        if self.destroyed() {
            return None;
        }
        Some((view.identity, handles))
    }

    // The descriptor must still name the same inode at this exact path.
    // Neither an fstat alone nor an earlier LOOKUP can establish that.
    fn live_attributes(&self, view: &ReadBinding) -> Option<Fattr3> {
        let (identity, handles) = self.live_snapshot(view)?;
        let entry = &view.entry;
        let stats = handles.get(&entry.id)?.handle.try_live_stat(&entry.path)?;
        (stats.is_file() && PathIdentity::from_stats(&stats) == Some(identity))
            .then(|| fattr_of(&stats, entry.fileid))
    }

    async fn read_at_with_attributes(
        &self,
        entry: &ReadEntry,
        handle: &dyn FileHandle,
        path: Option<&str>,
        buffer: &mut [u8],
        offset: u64,
    ) -> FsResult<(usize, Option<Fattr3>, bool)> {
        let count = handle.read(buffer, Some(offset)).await?.min(buffer.len());
        // Only a transparent provider and a validated, still-current name
        // may supply EOF without a separate descriptor stat. A wrapper can
        // change inode numbers while returning the underlying raw handle.
        let shared = self.options.shared_concurrent_view;
        let trust_named = !shared
            && path.is_some()
            && entry.key.is_some()
            && self.driver.driver.supports_live_handle_attributes();
        let named = if trust_named {
            self.read_post_op(entry, path).await
        } else {
            None
        };
        let retained = if shared {
            let stats = handle.stat().await?;
            self.check_handle_identity(entry, &stats)?;
            Some(stats)
        } else if named.is_some() {
            None
        } else {
            handle.stat().await.ok()
        };
        let named_attributes = if let Some(path) = path
            && !shared
        {
            if trust_named {
                named
            } else if entry.key.is_some() {
                self.read_post_op(entry, Some(path)).await
            } else if let Some(expected) = retained.as_ref().and_then(PathIdentity::from_stats) {
                self.read_name_attributes(entry, path, expected).await
            } else {
                None
            }
        } else {
            None
        };
        // A rename can commit before this session has remapped the name.
        // Only a driver that preserves descriptor metadata can supply it here.
        let attributes =
            named_attributes.or_else(|| self.retained_fattr(entry, retained.as_ref()?));
        // Even if a name changed or an inode was remapped, these bytes
        // came from the open descriptor. Do not discard its size.
        let size = retained
            .as_ref()
            .map(|stats| stats.size)
            .or_else(|| attributes.as_ref().map(|attr| attr.size));
        let eof = size.map_or(count < buffer.len(), |size| {
            offset.saturating_add(count as u64) >= size
        });
        Ok((count, attributes, eof))
    }

    // Borrow the descriptor and resident data only for this synchronous
    // observation. No registry guard survives into a backend await.
    fn live_reply(
        &self,
        entry: &ReadEntry,
        offset: u64,
        limit: usize,
        xid: u32,
    ) -> Option<Vec<u8>> {
        let ReadEntry::Bound(view) = entry else {
            return None;
        };
        self.visit_live_read(view, offset, limit, xid, ReadReply::from_slice)
    }

    fn visit_live_read<R: From<Vec<u8>>>(
        &self,
        view: &ReadBinding,
        offset: u64,
        limit: usize,
        xid: u32,
        encode: impl Fn(u32, &[u8], &Fattr3, bool) -> R,
    ) -> Option<R> {
        if offset > MAX_OFFSET {
            return None;
        }
        let (identity, handles) = self.live_snapshot(view)?;
        let entry = &view.entry;
        let retained = handles.get(&entry.id)?;
        let mut result = None;
        retained
            .handle
            .try_visit_read_at(&entry.path, offset, limit, &mut |part, stats| {
                result = Some(if result.is_some() || part.len() > limit {
                    Err(NFS3ERR_IO)
                } else if !stats.is_file() || PathIdentity::from_stats(stats) != Some(identity) {
                    Err(NFS3ERR_STALE)
                } else {
                    // Attributes and data share one observation. A later rename
                    // cannot invalidate the EOF decision for these bytes.
                    let eof = offset.saturating_add(part.len() as u64) >= stats.size;
                    Ok(encode(xid, part, &fattr_of(stats, entry.fileid), eof))
                });
            });
        result.map(|answer| {
            answer.unwrap_or_else(|status| {
                self.record_error();
                ReadReply::failure(xid, status, None).into()
            })
        })
    }

    // Only a validated live descriptor can answer here. A range hit is a
    // completed observation. Never retry the underlying read on a malformed
    // provider result or when we must copy for alignment or retention.
    fn local_range_reply(
        &self,
        view: &ReadBinding,
        offset: u64,
        count: usize,
        xid: u32,
    ) -> Option<ReplyBytes> {
        if offset > MAX_OFFSET {
            return None;
        }
        enum Observed {
            Shared(mount_rs_core::ReadRange),
            Filled(ReadFrame),
            Partial(PartialFrame),
        }
        let (identity, handles) = self.live_snapshot(view)?;
        let entry = &view.entry;
        let (data, len, stats) = {
            let handle = handles.get(&entry.id)?.handle.as_ref();
            if let Some((data, stats)) =
                handle.try_read_range_at_with_stat(&entry.path, offset, count)
            {
                let len = data.len();
                (Observed::Shared(data), len, stats)
            } else if let Some(mut page) = ReadFrame::for_read(count) {
                let (len, stats) =
                    handle.try_read_into_at_with_stat(&entry.path, offset, page.payload_mut())?;
                (Observed::Filled(page), len, stats)
            } else {
                let mut partial = PartialFrame::for_read(count)?;
                let (len, stats) = handle.try_read_into_at_with_stat(
                    &entry.path,
                    offset,
                    partial.payload_mut(count),
                )?;
                (Observed::Partial(partial), len, stats)
            }
        };
        drop(handles);
        if len > count {
            self.record_error();
            return Some(ReadReply::failure(xid, NFS3ERR_IO, None).into());
        }
        if !stats.is_file() || PathIdentity::from_stats(&stats) != Some(identity) {
            self.record_error();
            return Some(ReadReply::failure(xid, NFS3ERR_STALE, None).into());
        }
        let eof = offset.saturating_add(len as u64) >= stats.size;
        let attr = fattr_of(&stats, entry.fileid);
        Some(match data {
            Observed::Shared(data) => ReplyBytes::read_range(xid, &attr, eof, data),
            Observed::Filled(page) => page.finish(xid, len, &attr, eof),
            Observed::Partial(partial) => partial.finish(xid, len, &attr, eof),
        })
    }

    pub(crate) fn has_local_reads(&self) -> bool {
        !self.options.shared_concurrent_view
            && self.hooks.on_error.is_none()
            // A third-party capability callback must not be able to kill
            // a connection before it has even sent a request. Opt out on
            // panic. The normal worker handles any subsequent backend error.
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.driver.driver.supports_live_handle_attributes()
            }))
            .unwrap_or(false)
    }

    /// Only consume a request here when its retained file can answer
    /// synchronously. No lookup, opener, asynchronous call or wait on a
    /// contested table is allowed on the connection reader.
    pub(crate) fn try_local_read(&self, message: &[u8]) -> Option<ReplyBytes> {
        let (call, mut args) = decode_call(message).ok()?;
        if call.program != NFS_PROGRAM || call.version != NFS_V3 || call.rpc_version != RPC_VERSION
        {
            return None;
        }
        checked_credentials_of(&call.cred).ok()?;
        let reply = match call.procedure {
            NFSPROC3_GETATTR => {
                let _guard = self.path_lock.try_read()?;
                let handle = args.var_opaque_ref(NFS3_FHSIZE, "nfs_fh3").ok()?;
                args.end("GETATTR arguments").ok()?;
                let attr = self
                    .handles
                    .with_bound_read(handle, |view| self.live_attributes(view))?;
                ReplyBytes::getattr(call.xid, &attr)
            }
            NFSPROC3_READ => {
                let (file, offset, requested) = read_read_args_ref(&mut args).ok()?;
                args.end("READ arguments").ok()?;
                let count = (requested as usize).min(self.options.rtmax);
                if count > MAX_LOCAL_READ {
                    return None;
                }
                // READ never waits on the namespace lock in dispatch.
                // A hit must certify the live descriptor and its exact
                // path in one observation. Otherwise fall back unchanged.
                self.handles.with_bound_read(file, |view| {
                    self.local_range_reply(view, offset, count, call.xid)
                        .or_else(|| {
                            self.visit_live_read(
                                view,
                                offset,
                                count,
                                call.xid,
                                ReplyBytes::read_slice,
                            )
                        })
                })?
            }
            _ => return None,
        };
        self.stats.record_local_reply(call.procedure);
        Some(reply)
    }

    async fn read_file(
        &self,
        args: &mut XdrReader<'_>,
        xid: u32,
    ) -> Result<Vec<u8>, DispatchError> {
        let (file, request_offset, request_count) = read_read_args_ref(args)?;
        args.end("READ arguments")?;
        let entry = match self.read_entry(file) {
            Ok(entry) => entry,
            Err(error) => {
                self.record_error();
                return Ok(ReadReply::failure(xid, Self::status(&error), None));
            }
        };
        let count = (request_count as usize).min(self.options.rtmax);
        if let Some(reply) = self.live_reply(&entry, request_offset, count, xid) {
            return Ok(reply);
        }
        let path = self.read_path(&entry).await.ok();
        let Some(_reader) = self
            .retained_handles
            .readers
            .try_read()
            .filter(|_| !self.destroyed())
        else {
            self.record_error();
            return Ok(ReadReply::failure(xid, NFS3ERR_STALE, None));
        };
        if self.kernel_lifetimes {
            let result = async {
                let path = path
                    .as_deref()
                    .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
                let offset = Self::offset(request_offset, "read")?;
                let _active = self.begin_retention()?;
                let handle = self
                    .driver
                    .open_flags(path, OpenFlags::READ_ONLY, 0)
                    .await?;
                // The provisional owner schedules exactly one close even if
                // validation fails, this RPC is cancelled, or destroy starts.
                let mut opened =
                    ProvisionalOpenedHandle::new(handle, Arc::clone(&self.retained_handles));
                let identity = self
                    .check_retained_open(&entry, path, opened.as_ref())
                    .await?;
                self.check_ungated_open(&entry, path, identity)?;
                let mut reply = ReadReply::new(count);
                let (len, attributes, eof) = self
                    .read_at_with_attributes(
                        &entry,
                        opened.as_ref(),
                        Some(path),
                        reply.payload_mut(),
                        offset,
                    )
                    .await?;
                opened.close().await;
                Ok::<_, FsError>(reply.finish(xid, len, attributes.as_ref(), eof))
            }
            .await;
            return Ok(result.unwrap_or_else(|error| {
                self.record_error();
                ReadReply::failure(xid, Self::status(&error), None)
            }));
        }
        let handle = match path.as_deref() {
            Some(path) => self.retained_for(&entry, path, Some(&entry)).await,
            None => self.retained_handle(entry.id).ok_or_else(|| {
                FsError::new(ErrorCode::Estale)
                    .with_syscall("read")
                    .with_message("ESTALE: unlinked file has no retained backend handle")
            }),
        };
        let handle = match handle {
            Ok(handle) => handle,
            Err(error) => {
                self.record_error();
                return Ok(ReadReply::failure(xid, Self::status(&error), None));
            }
        };
        let offset = match Self::offset(request_offset, "read") {
            Ok(offset) => offset,
            Err(error) => {
                self.record_error();
                let attributes = if self.options.shared_concurrent_view {
                    None
                } else {
                    self.read_post_op(&entry, path.as_deref()).await
                };
                return Ok(ReadReply::failure(xid, Self::status(&error), attributes));
            }
        };
        let result = async {
            self.check_opened_handle(&entry, handle.handle.as_ref())
                .await?;
            let mut reply = ReadReply::new(count);
            // A provider may be able to fill the final reply without
            // lending a slice to the visitor above. Keep the descriptor
            // admission and the same allocation on an ordinary miss.
            if count <= MAX_LOCAL_READ
                && let ReadEntry::Bound(view) = &entry
                && self.driver.driver.supports_live_handle_attributes()
                && let Some((len, stats)) = handle.handle.try_read_into_at_with_stat(
                    &entry.path,
                    offset,
                    reply.payload_mut(),
                )
            {
                let status = if len > count {
                    NFS3ERR_IO
                } else if !stats.is_file()
                    || PathIdentity::from_stats(&stats) != Some(view.identity)
                {
                    NFS3ERR_STALE
                } else {
                    let eof = offset.saturating_add(len as u64) >= stats.size;
                    let attr = fattr_of(&stats, entry.fileid);
                    return Ok(reply.finish(xid, len, Some(&attr), eof));
                };
                self.record_error();
                return Ok(ReadReply::failure(xid, status, None));
            }
            let (len, attributes, eof) = self
                .read_at_with_attributes(
                    &entry,
                    handle.handle.as_ref(),
                    path.as_deref(),
                    reply.payload_mut(),
                    offset,
                )
                .await?;
            Ok::<_, FsError>(reply.finish(xid, len, attributes.as_ref(), eof))
        }
        .await;
        match result {
            Ok(reply) => Ok(reply),
            Err(error) => {
                self.record_error();
                let attributes = if self.options.shared_concurrent_view {
                    None
                } else {
                    match path.as_deref() {
                        Some(path) => self.read_post_op(&entry, Some(path)).await,
                        None => None,
                    }
                };
                Ok(ReadReply::failure(xid, Self::status(&error), attributes))
            }
        }
    }

    // WRITE runs outside the namespace gate, like READ. WCC must never
    // bind a name: the backend may have replaced its target before the
    // handle table is remapped, or a late stat may outlive that remap.
    async fn write_observation(
        &self,
        entry: &ReadEntry,
        path: &str,
    ) -> Option<mount_rs_core::Stats> {
        if self.options.shared_concurrent_view || self.options.omit_wcc_attributes {
            return None;
        }
        let stats = self.stat_of(path).await.ok()?;
        let expected = Self::read_identity(entry);
        if self.destroyed() || !self.matches_local_observation(entry, expected, &stats) {
            return None;
        }
        // A driver can hide inode numbers entirely. A name alone is
        // ambiguous while a namespace mutation is in flight. Do not wait.
        let _stable = if expected.is_none() && (self.options.use_driver_ino || stats.ino == 0) {
            Some(self.path_lock.try_read()?)
        } else {
            None
        };
        self.read_alias_current(entry, path).then_some(stats)
    }

    async fn write_wcc(&self, entry: &ReadEntry, path: &str, before: Option<WccAttr>) -> WccData {
        WccData {
            before,
            after: self
                .write_observation(entry, path)
                .await
                .map(|stats| fattr_of(&stats, entry.fileid)),
        }
    }

    async fn check_write_open(
        &self,
        entry: &ReadEntry,
        path: &str,
        handle: &dyn FileHandle,
    ) -> FsResult<()> {
        let identity = if !self.options.shared_concurrent_view
            && !self.driver.driver.supports_detached_handle_attributes()
            && let Some(original) = self.retained_handle(entry.id)
            && let Ok(opened) = handle.stat().await
            && opened.ino != 0
            && let Ok(retained) = original.stat().await
            && retained.ino != 0
        {
            // A wrapper may map the name's dev or ino but return raw
            // descriptors. Compare the two descriptors in the same view.
            if !same_backend_inode(&opened, &retained) {
                return Err(FsError::new(ErrorCode::Estale));
            }
            OpenIdentity::Descriptor
        } else {
            self.check_retained_open(entry, path, handle).await?
        };
        self.check_ungated_open(entry, path, identity)
    }

    async fn write_file(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_write_args(args, self.options.wtmax)?;
        args.end("WRITE arguments")?;
        let entry = self.read_entry(&request.file).ok();
        let path = match entry.as_ref() {
            Some(entry) => self.read_path(entry).await.map(|path| (entry, path)),
            None => Err(FsError::new(ErrorCode::Estale)),
        };
        let (entry, path) = match path {
            Ok(path) => path,
            Err(error) => {
                trace_failure("nfs", "write_path", &error);
                self.record_error();
                write_write_res(
                    writer,
                    &Write3res {
                        status: Self::status(&error),
                        wcc: WccData {
                            before: None,
                            after: None,
                        },
                        count: 0,
                        committed: FILE_SYNC,
                        verf: self.write_verifier.to_vec(),
                    },
                );
                return Ok(());
            }
        };
        let offset = match Self::offset(request.offset, "write") {
            Ok(offset) => offset,
            Err(error) => {
                trace_failure("nfs", "write_offset", &error);
                self.record_error();
                write_write_res(
                    writer,
                    &Write3res {
                        status: Self::status(&error),
                        wcc: self.write_wcc(entry, &path, None).await,
                        count: 0,
                        committed: FILE_SYNC,
                        verf: self.write_verifier.to_vec(),
                    },
                );
                return Ok(());
            }
        };
        let before = self
            .write_observation(entry, &path)
            .await
            .map(|stats| wcc_attr_of(&stats));
        let result = async {
            let flags = OpenFlags {
                read: false,
                write: true,
                create: false,
                truncate: false,
                append: false,
                exclusive: false,
            };
            // WRITE can block outside path_lock. Destruction must see its
            // descriptor or its pending close, even when this RPC is cancelled.
            let active = self.begin_retention()?;
            let handle = self.driver.open_flags(&path, flags, 0).await?;
            let mut opened =
                ProvisionalOpenedHandle::new(handle, Arc::clone(&self.retained_handles));
            let result = async {
                let handle = opened.as_ref();
                self.check_write_open(entry, &path, handle).await?;
                let written = handle.write(&request.data, Some(offset)).await?;
                handle.sync().await?;
                Ok::<usize, FsError>(written)
            }
            .await;
            // Retain the opener gate through close or transfer to its task.
            opened.close_after_write(active).await;
            result
        }
        .await;
        match result {
            Ok(written) => write_write_res(
                writer,
                &Write3res {
                    status: NFS3_OK,
                    wcc: self.write_wcc(entry, &path, before).await,
                    count: written as u32,
                    committed: FILE_SYNC,
                    verf: self.write_verifier.to_vec(),
                },
            ),
            Err(error) => {
                trace_failure("nfs", "write", &error);
                self.record_error();
                write_write_res(
                    writer,
                    &Write3res {
                        status: Self::status(&error),
                        wcc: self.write_wcc(entry, &path, before).await,
                        count: 0,
                        committed: FILE_SYNC,
                        verf: self.write_verifier.to_vec(),
                    },
                );
            }
        }
        Ok(())
    }

    async fn commit(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_commit_args(args)?;
        args.end("COMMIT arguments")?;
        let path = match self.path_of(&request.file).await {
            Ok(path) => path,
            Err(error) => {
                trace_failure("nfs", "commit_path", &error);
                self.record_error();
                write_commit_res(
                    writer,
                    &Commit3res {
                        status: Self::status(&error),
                        wcc: WccData {
                            before: None,
                            after: None,
                        },
                        verf: self.write_verifier.to_vec(),
                    },
                );
                return Ok(());
            }
        };
        let before = self.pre_op(&path).await;
        // Every WRITE is acknowledged FILE_SYNC, so there is no deferred
        // writeback for COMMIT to flush. The handle/path check above still
        // gives a stale handle the correct NFS error and WCC shape.
        write_commit_res(
            writer,
            &Commit3res {
                status: NFS3_OK,
                wcc: self.wcc(before, &path).await,
                verf: self.write_verifier.to_vec(),
            },
        );
        Ok(())
    }

    async fn created_response(
        &self,
        writer: &mut XdrWriter,
        directory: &str,
        before: Option<WccAttr>,
        path: &str,
        expected: Option<PathIdentity>,
    ) {
        match self.attr_of(path).await {
            Ok((entry, attr, stats))
                if !self.options.shared_concurrent_view
                    || expected.is_some_and(|identity| {
                        PathIdentity::from_stats(&stats) == Some(identity)
                    }) =>
            {
                write_create_res(
                    writer,
                    &CreateRes {
                        status: NFS3_OK,
                        obj: Some(self.handles.encode(&entry)),
                        obj_attributes: Some(attr),
                        dir_wcc: self.wcc(before, directory).await,
                    },
                )
            }
            Ok(_) => {
                self.record_error();
                write_create_res(
                    writer,
                    &CreateRes {
                        status: NFS3ERR_STALE,
                        obj: None,
                        obj_attributes: None,
                        dir_wcc: self.wcc(before, directory).await,
                    },
                );
            }
            Err(error) => {
                self.record_error();
                write_create_res(
                    writer,
                    &CreateRes {
                        status: Self::status(&error),
                        obj: None,
                        obj_attributes: None,
                        dir_wcc: self.wcc(before, directory).await,
                    },
                );
            }
        }
    }

    async fn claim_owner(
        &self,
        path: &str,
        credentials: &RpcCredentials,
        parent: Option<&mount_rs_core::Stats>,
        directory: bool,
        mode: u32,
    ) -> FsResult<()> {
        if !self.options.claim_ownership {
            return Ok(());
        }

        let uid = credentials.uid.unwrap_or(u32::MAX);
        let parent_setgid = parent.is_some_and(|stats| stats.mode & S_ISGID != 0);
        let gid = if parent_setgid {
            parent.map_or(u32::MAX, |stats| stats.gid)
        } else {
            credentials.gid.unwrap_or(u32::MAX)
        };

        // AUTH_NONE uses the chown convention of u32::MAX for "leave alone".
        // A set-group-ID parent can still contribute its group in that case.
        if uid != u32::MAX || gid != u32::MAX {
            match self.driver.lchown(path, uid, gid).await {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::Enosys | ErrorCode::Eperm | ErrorCode::Enotsup
                    ) => {}
                Err(error) => return Err(error),
            }
        }

        let setgid = if !parent_setgid {
            None
        } else if directory {
            Some(true)
        } else {
            let setgid_executable = mode & (S_ISGID | S_IXGRP) == (S_ISGID | S_IXGRP);
            let member = credentials.gid == Some(gid) || credentials.gids.contains(&gid);
            if setgid_executable && !member && uid != 0 {
                Some(false)
            } else {
                None
            }
        };

        if let Some(setgid) = setgid {
            // Read back the mode made by the create. Reasserting the requested
            // mode here would bypass the driver's umask; only change the bit
            // that the set-group-ID parent contributes.
            let current = self.stat_of(path).await?;
            let current_mode = current.mode & 0o7777;
            let wanted = if setgid {
                current_mode | S_ISGID
            } else {
                current_mode & !S_ISGID
            };
            if wanted != current_mode {
                match self.driver.chmod(path, wanted).await {
                    Ok(()) => {}
                    Err(error)
                        if matches!(
                            error.code,
                            ErrorCode::Enosys | ErrorCode::Eperm | ErrorCode::Enotsup
                        ) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    async fn create(
        &self,
        args: &mut XdrReader<'_>,
        credentials: &RpcCredentials,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_create_args(args)?;
        args.end("CREATE arguments")?;
        let mut trace = RequestTrace::new("nfs", "create");
        let mut directory = None;
        let mut before = None;
        let mut created_identity = None;
        let result = async {
            let parent_guard = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.where_.dir).await?)
            } else {
                None
            };
            let dir = match parent_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.where_.dir).await?,
            };
            Self::check_name(&request.where_.name)?;
            let path = Self::join_path(&dir, &request.where_.name);
            trace.stage("open_child_start", format_args!("path={path}"));
            directory = Some(dir.clone());
            let parent = self.stat_of(&dir).await.ok();
            before = parent.as_ref().map(wcc_attr_of);
            let mode = request
                .attributes
                .as_ref()
                .and_then(|attributes| attributes.mode)
                .unwrap_or(0o666)
                & 0o7777;
            let create_flags = OpenFlags {
                read: false,
                write: true,
                create: true,
                truncate: false,
                append: false,
                exclusive: true,
            };
            let newly_created = match self
                .open_child(
                    parent_guard.as_ref(),
                    &request.where_.name,
                    &path,
                    ObservedEntry::Any,
                    create_flags,
                    mode,
                )
                .await
            {
                Ok((handle, identity)) => {
                    trace.stage("open_child_end", format_args!("path={path} outcome=ok"));
                    created_identity = identity;
                    if request.mode == CREATE_EXCLUSIVE {
                        let verifier = request
                            .verf
                            .clone()
                            .unwrap_or_else(|| vec![0; NFS3_CREATEVERFSIZE]);
                        self.exclusive_creates
                            .set(&path, verifier, created_identity);
                    }
                    trace.stage("create_handle_close_start", format_args!("path={path}"));
                    handle.close().await?;
                    trace.stage("create_handle_close_end", format_args!("path={path}"));
                    true
                }
                Err(error) if error.code == ErrorCode::Eexist => false,
                Err(error) => return Err(error),
            };
            if newly_created {
                self.invalidate(&dir);
                if let Some(identity) = created_identity {
                    let target = PathGuard {
                        path: path.clone(),
                        identity,
                    };
                    trace.stage("claim_owner_start", format_args!("path={path}"));
                    self.claim_created_owner(&target, credentials, parent.as_ref(), false, mode)
                        .await?;
                    trace.stage("claim_owner_end", format_args!("path={path}"));
                    if request.mode != CREATE_EXCLUSIVE
                        && let Some(attributes) = request.attributes.as_ref()
                    {
                        self.apply_created_sattr(&target, attributes).await?;
                    }
                } else {
                    self.claim_owner(&path, credentials, parent.as_ref(), false, mode)
                        .await?;
                    if request.mode != CREATE_EXCLUSIVE
                        && let Some(attributes) = request.attributes.as_ref()
                    {
                        let current = self.stat_of(&path).await?;
                        self.apply_sattr(&path, attributes, &current).await?;
                    }
                }
                return Ok(path);
            }
            match request.mode {
                CREATE_GUARDED => Err(FsError::new(ErrorCode::Eexist)),
                CREATE_EXCLUSIVE => {
                    let verifier = request.verf.as_deref().unwrap_or(&[0; NFS3_CREATEVERFSIZE]);
                    let existing_identity = if self.options.shared_concurrent_view {
                        Some(
                            PathIdentity::from_stats(&self.stat_of(&path).await?)
                                .ok_or_else(|| FsError::new(ErrorCode::Estale))?,
                        )
                    } else {
                        None
                    };
                    let matches =
                        self.exclusive_creates
                            .matches(&path, verifier, existing_identity);
                    if matches {
                        created_identity = existing_identity;
                        Ok(path)
                    } else {
                        Err(FsError::new(ErrorCode::Eexist))
                    }
                }
                _ => {
                    let flags = OpenFlags {
                        read: false,
                        write: true,
                        create: true,
                        truncate: false,
                        append: false,
                        exclusive: false,
                    };
                    let (handle, identity) = self
                        .open_child(
                            parent_guard.as_ref(),
                            &request.where_.name,
                            &path,
                            if parent_guard.is_some() {
                                self.observed_entry(&path).await?
                            } else {
                                ObservedEntry::Any
                            },
                            flags,
                            mode,
                        )
                        .await?;
                    created_identity = identity;
                    handle.close().await?;
                    if let Some(attributes) = request.attributes.as_ref() {
                        let mut attributes = attributes.clone();
                        attributes.mode = None;
                        if let Some(identity) = created_identity {
                            let target = PathGuard {
                                path: path.clone(),
                                identity,
                            };
                            self.apply_created_sattr(&target, &attributes).await?;
                        } else {
                            let current = self.stat_of(&path).await?;
                            self.apply_sattr(&path, &attributes, &current).await?;
                        }
                    }
                    Ok(path)
                }
            }
        }
        .await;
        match result {
            Ok(path) => {
                trace.stage("created_response_start", format_args!("path={path}"));
                self.created_response(
                    writer,
                    directory.as_deref().unwrap_or("/"),
                    before,
                    &path,
                    created_identity,
                )
                .await;
                trace.finish(format_args!("path={path} outcome=response_ready"));
            }
            Err(error) => {
                trace.finish(format_args!("outcome={}", error.code.as_str()));
                self.record_error();
                write_create_res(
                    writer,
                    &CreateRes {
                        status: Self::status(&error),
                        obj: None,
                        obj_attributes: None,
                        dir_wcc: self.wcc_opt(before, directory.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn mkdir(
        &self,
        args: &mut XdrReader<'_>,
        credentials: &RpcCredentials,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_mkdir_args(args)?;
        args.end("MKDIR arguments")?;
        let mut directory = None;
        let mut before = None;
        let mut created_identity = None;
        let result = async {
            let parent_guard = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.where_.dir).await?)
            } else {
                None
            };
            let dir = match parent_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.where_.dir).await?,
            };
            Self::check_name(&request.where_.name)?;
            let path = Self::join_path(&dir, &request.where_.name);
            directory = Some(dir.clone());
            let parent = self.stat_of(&dir).await.ok();
            before = parent.as_ref().map(wcc_attr_of);
            let mode = request.attributes.mode.unwrap_or(0o777) & 0o7777;
            if let Some(parent_guard) = parent_guard {
                created_identity = match self
                    .guarded(GuardedMutation::Mkdir {
                        parent: parent_guard,
                        name: request.where_.name.clone(),
                        mode,
                    })
                    .await?
                {
                    GuardedMutationResult::Created(identity) => Some(identity),
                    _ => return Err(FsError::new(ErrorCode::Eio)),
                };
            } else {
                self.driver
                    .mkdir(
                        &path,
                        MkdirOptions {
                            recursive: false,
                            mode: Some(mode),
                        },
                    )
                    .await?;
            }
            self.invalidate(&dir);
            let mut attributes = request.attributes.clone();
            attributes.mode = None;
            if let Some(identity) = created_identity {
                let target = PathGuard {
                    path: path.clone(),
                    identity,
                };
                self.claim_created_owner(&target, credentials, parent.as_ref(), true, mode)
                    .await?;
                self.apply_created_sattr(&target, &attributes).await?;
            } else {
                self.claim_owner(&path, credentials, parent.as_ref(), true, mode)
                    .await?;
                let current = self.stat_of(&path).await?;
                self.apply_sattr(&path, &attributes, &current).await?;
            }
            Ok::<String, FsError>(path)
        }
        .await;
        match result {
            Ok(path) => {
                self.created_response(
                    writer,
                    directory.as_deref().unwrap_or("/"),
                    before,
                    &path,
                    created_identity,
                )
                .await
            }
            Err(error) => {
                self.record_error();
                write_create_res(
                    writer,
                    &CreateRes {
                        status: Self::status(&error),
                        obj: None,
                        obj_attributes: None,
                        dir_wcc: self.wcc_opt(before, directory.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn symlink(
        &self,
        args: &mut XdrReader<'_>,
        credentials: &RpcCredentials,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_symlink_args(args)?;
        args.end("SYMLINK arguments")?;
        let mut directory = None;
        let mut before = None;
        let mut created_identity = None;
        let result = async {
            let parent_guard = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.where_.dir).await?)
            } else {
                None
            };
            let dir = match parent_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.where_.dir).await?,
            };
            Self::check_name(&request.where_.name)?;
            let path = Self::join_path(&dir, &request.where_.name);
            directory = Some(dir.clone());
            let parent = self.stat_of(&dir).await.ok();
            before = parent.as_ref().map(wcc_attr_of);
            if let Some(parent_guard) = parent_guard {
                created_identity = match self
                    .guarded(GuardedMutation::Symlink {
                        parent: parent_guard,
                        name: request.where_.name.clone(),
                        target: request.target.clone(),
                    })
                    .await?
                {
                    GuardedMutationResult::Created(identity) => Some(identity),
                    _ => return Err(FsError::new(ErrorCode::Eio)),
                };
            } else {
                self.driver.symlink(&request.target, &path).await?;
            }
            self.invalidate(&dir);
            // Symlink mode is fixed by POSIX; apply only timestamps/ownership.
            let mut attributes = request.attributes.clone();
            attributes.mode = None;
            attributes.size = None;
            if let Some(identity) = created_identity {
                let target = PathGuard {
                    path: path.clone(),
                    identity,
                };
                self.claim_created_owner(&target, credentials, parent.as_ref(), false, 0o777)
                    .await?;
                self.apply_created_sattr(&target, &attributes).await?;
            } else {
                self.claim_owner(&path, credentials, parent.as_ref(), false, 0o777)
                    .await?;
                let current = self.stat_of(&path).await?;
                self.apply_sattr(&path, &attributes, &current).await?;
            }
            Ok::<String, FsError>(path)
        }
        .await;
        match result {
            Ok(path) => {
                self.created_response(
                    writer,
                    directory.as_deref().unwrap_or("/"),
                    before,
                    &path,
                    created_identity,
                )
                .await
            }
            Err(error) => {
                self.record_error();
                write_create_res(
                    writer,
                    &CreateRes {
                        status: Self::status(&error),
                        obj: None,
                        obj_attributes: None,
                        dir_wcc: self.wcc_opt(before, directory.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn mknod(
        &self,
        args: &mut XdrReader<'_>,
        credentials: &RpcCredentials,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_mknod_args(args)?;
        args.end("MKNOD arguments")?;
        let mut directory = None;
        let mut before = None;
        let mut created_identity = None;
        let result = async {
            let parent_guard = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.where_.dir).await?)
            } else {
                None
            };
            let dir = match parent_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.where_.dir).await?,
            };
            Self::check_name(&request.where_.name)?;
            let path = Self::join_path(&dir, &request.where_.name);
            directory = Some(dir.clone());
            let parent = self.stat_of(&dir).await.ok();
            before = parent.as_ref().map(wcc_attr_of);
            let kind = match request.r#type {
                NF3BLK => S_IFBLK,
                NF3CHR => S_IFCHR,
                NF3SOCK => S_IFSOCK,
                NF3FIFO => S_IFIFO,
                _ => return Err(FsError::new(ErrorCode::Einval)),
            };
            let mode = request
                .attributes
                .as_ref()
                .and_then(|attributes| attributes.mode)
                .unwrap_or(0o666)
                & 0o7777;
            let dev = request
                .spec
                .map(|spec| (u64::from(spec.major) << 8) | u64::from(spec.minor))
                .unwrap_or(0);
            if let Some(parent_guard) = parent_guard {
                created_identity = match self
                    .guarded(GuardedMutation::Mknod {
                        parent: parent_guard,
                        name: request.where_.name.clone(),
                        mode: kind | mode,
                        dev,
                    })
                    .await?
                {
                    GuardedMutationResult::Created(identity) => Some(identity),
                    _ => return Err(FsError::new(ErrorCode::Eio)),
                };
            } else {
                self.driver.mknod(&path, kind | mode, dev).await?;
            }
            self.invalidate(&dir);
            if let Some(identity) = created_identity {
                let target = PathGuard {
                    path: path.clone(),
                    identity,
                };
                self.claim_created_owner(&target, credentials, parent.as_ref(), false, mode)
                    .await?;
            } else {
                self.claim_owner(&path, credentials, parent.as_ref(), false, mode)
                    .await?;
            }
            Ok::<String, FsError>(path)
        }
        .await;
        match result {
            Ok(path) => {
                self.created_response(
                    writer,
                    directory.as_deref().unwrap_or("/"),
                    before,
                    &path,
                    created_identity,
                )
                .await
            }
            Err(error) => {
                self.record_error();
                write_create_res(
                    writer,
                    &CreateRes {
                        status: Self::status(&error),
                        obj: None,
                        obj_attributes: None,
                        dir_wcc: self.wcc_opt(before, directory.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn remove(
        &self,
        args: &mut XdrReader<'_>,
        directory: bool,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_dir_op(args)?;
        args.end(if directory {
            "RMDIR arguments"
        } else {
            "REMOVE arguments"
        })?;
        let mut dir = None;
        let mut before = None;
        let result = async {
            let parent_guard = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.dir).await?)
            } else {
                None
            };
            let parent = match parent_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.dir).await?,
            };
            Self::check_name(&request.name)?;
            let path = Self::join_path(&parent, &request.name);
            dir = Some(parent.clone());
            before = self.pre_op(&parent).await;
            let target = if directory || self.kernel_lifetimes {
                None
            } else {
                self.stat_of(&path).await.ok()
            };
            if let Some(stats) = target.as_ref()
                && stats.is_file()
                // Retry a missed open for an existing handle. Binding a
                // new one here would pin an unreachable file until teardown.
                && let Ok(entry) = self.handles.bind_observed(&path, stats, false, BindSource::Existing)
            {
                let _ = self.ensure_retained_handle(&entry, &path).await;
            }
            if let Some(parent_guard) = parent_guard {
                let entry = self.observed_entry(&path).await?;
                let mutation = if directory {
                    GuardedMutation::Rmdir {
                        parent: parent_guard,
                        name: request.name.clone(),
                        entry,
                    }
                } else {
                    GuardedMutation::Unlink {
                        parent: parent_guard,
                        name: request.name.clone(),
                        entry,
                    }
                };
                self.guarded(mutation).await?;
            } else if directory {
                self.driver.rmdir(&path).await?;
            } else {
                self.driver.unlink(&path).await?;
            }
            if !self.options.shared_concurrent_view {
                if directory || self.kernel_lifetimes {
                    self.handles.forget(&path);
                } else {
                    self.handles.orphan(&path);
                }
            }
            self.exclusive_creates.forget(&path);
            self.invalidate(&parent);
            Ok::<String, FsError>(parent)
        }
        .await;
        match result {
            Ok(parent) => write_wcc_res(
                writer,
                &WccRes {
                    status: NFS3_OK,
                    wcc: self.wcc(before, &parent).await,
                },
            ),
            Err(error) => {
                self.record_error();
                write_wcc_res(
                    writer,
                    &WccRes {
                        status: Self::status(&error),
                        wcc: self.wcc_opt(before, dir.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn rename(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_rename_args(args)?;
        args.end("RENAME arguments")?;
        let mut from_dir = None;
        let mut to_dir = None;
        let mut from_before = None;
        let mut to_before = None;
        let result = async {
            let from_guard = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.from.dir).await?)
            } else {
                None
            };
            let to_guard = if self.options.shared_concurrent_view {
                Some(self.path_guard(&request.to.dir).await?)
            } else {
                None
            };
            let from_parent = match from_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.from.dir).await?,
            };
            let to_parent = match to_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.to.dir).await?,
            };
            Self::check_name(&request.from.name)?;
            Self::check_name(&request.to.name)?;
            let from = Self::join_path(&from_parent, &request.from.name);
            let to = Self::join_path(&to_parent, &request.to.name);
            from_dir = Some(from_parent.clone());
            to_dir = Some(to_parent.clone());
            from_before = self.pre_op(&from_parent).await;
            to_before = if from_parent == to_parent {
                from_before.clone()
            } else {
                self.pre_op(&to_parent).await
            };
            let same_inode = if self.options.shared_concurrent_view {
                true
            } else if from == to {
                self.stat_of(&from).await.is_ok()
            } else {
                // A stat fallback follows symlinks. Only direct lstat identities
                // can establish that distinct directory entries are hard links.
                match (self.driver.lstat(&from).await, self.driver.lstat(&to).await) {
                    (Ok(source), Ok(destination)) => same_backend_inode(&source, &destination),
                    _ => false,
                }
            };
            if let (Some(from_parent), Some(to_parent)) = (from_guard, to_guard) {
                let source = self.observed_entry(&from).await?;
                let destination = self.observed_entry(&to).await?;
                self.guarded(GuardedMutation::Rename {
                    from_parent,
                    from_name: request.from.name.clone(),
                    source,
                    to_parent,
                    to_name: request.to.name.clone(),
                    destination,
                })
                .await?;
            } else {
                // NFSv3 RENAME of two hard links to one inode is a no-op. In
                // particular, a Windows host rename can remove the source
                // alias even though the backend inode is unchanged.
                if !same_inode {
                    self.driver.rename(&from, &to).await?;
                }
            }
            if !same_inode && !self.options.shared_concurrent_view {
                self.handles.remap(&from, &to);
                self.exclusive_creates.forget(&from);
                self.exclusive_creates.forget(&to);
            }
            self.invalidate(&from_parent);
            self.invalidate(&to_parent);
            Ok::<(), FsError>(())
        }
        .await;
        match result {
            Ok(()) => {
                let from = from_dir.as_deref().unwrap_or("/");
                let to = to_dir.as_deref().unwrap_or(from);
                write_rename_res(
                    writer,
                    &Rename3res {
                        status: NFS3_OK,
                        from_wcc: self.wcc(from_before, from).await,
                        to_wcc: self.wcc(to_before, to).await,
                    },
                );
            }
            Err(error) => {
                self.record_error();
                write_rename_res(
                    writer,
                    &Rename3res {
                        status: Self::status(&error),
                        from_wcc: self.wcc_opt(from_before, from_dir.as_deref()).await,
                        to_wcc: self.wcc_opt(to_before, to_dir.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn link(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let request = read_link_args(args)?;
        args.end("LINK arguments")?;
        let mut file = None;
        let mut directory = None;
        let mut before = None;
        let result = async {
            let source_guard = if self.options.shared_concurrent_view {
                self.require_guarded_mutations()?;
                Some(self.path_guard(&request.file).await?)
            } else {
                None
            };
            let parent_guard = if self.options.shared_concurrent_view {
                Some(self.path_guard(&request.link.dir).await?)
            } else {
                None
            };
            let source = match source_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.file).await?,
            };
            let parent = match parent_guard.as_ref() {
                Some(guard) => guard.path.clone(),
                None => self.path_of(&request.link.dir).await?,
            };
            Self::check_name(&request.link.name)?;
            let path = Self::join_path(&parent, &request.link.name);
            file = Some(source.clone());
            directory = Some(parent.clone());
            before = self.pre_op(&parent).await;
            if let (Some(source_guard), Some(parent_guard)) = (source_guard, parent_guard) {
                let destination = self.observed_entry(&path).await?;
                self.guarded(GuardedMutation::Link {
                    source: source_guard,
                    to_parent: parent_guard,
                    to_name: request.link.name.clone(),
                    destination,
                })
                .await?;
            } else {
                self.driver.link(&source, &path).await?;
            }
            self.invalidate(&parent);
            if !self.options.shared_concurrent_view {
                self.attr_of(&path).await?;
            }
            Ok::<(), FsError>(())
        }
        .await;
        match result {
            Ok(()) => write_link_res(
                writer,
                &Link3res {
                    status: NFS3_OK,
                    attributes: if self.options.shared_concurrent_view {
                        None
                    } else {
                        self.post_op(file.as_deref()).await
                    },
                    linkdir_wcc: self.wcc(before, directory.as_deref().unwrap_or("/")).await,
                },
            ),
            Err(error) => {
                self.record_error();
                write_link_res(
                    writer,
                    &Link3res {
                        status: Self::status(&error),
                        attributes: if self.options.shared_concurrent_view {
                            None
                        } else {
                            self.post_op(file.as_deref()).await
                        },
                        linkdir_wcc: self.wcc_opt(before, directory.as_deref()).await,
                    },
                );
            }
        }
        Ok(())
    }

    async fn directory_page(
        &self,
        entry: &HandleEntry,
        path: &str,
        cookie: u64,
        cookieverf: &[u8],
    ) -> FsResult<(
        DirectorySnapshot,
        usize,
        Option<(mount_rs_core::Stats, Vec<GuardedDirectoryEntry>)>,
    )> {
        if self.options.shared_concurrent_view {
            let identity = if entry.id == crate::handles::ROOT_HANDLE_ID {
                PathIdentity::from_stats(&self.stat_of(path).await?)
            } else {
                entry
                    .key
                    .as_deref()
                    .and_then(PathIdentity::parse_backend_key)
            }
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
            let guarded = self
                .guarded_read(GuardedRead::Readdir {
                    directory: PathGuard {
                        path: path.to_owned(),
                        identity,
                    },
                    max_entries: usize::MAX,
                })
                .await?;
            let GuardedReadResult::Directory { stats, entries } = guarded else {
                return Err(FsError::new(ErrorCode::Eproto)
                    .with_message("guarded readdir returned the wrong result"));
            };
            if PathIdentity::from_stats(&stats) != Some(identity)
                || entries
                    .iter()
                    .any(|child| PathIdentity::from_stats(&child.stats).is_none())
            {
                return Err(FsError::new(ErrorCode::Estale)
                    .with_message("shared directory snapshot has an unknown inode"));
            }
            for child in &entries {
                Self::check_name(&child.name).map_err(|_| {
                    FsError::new(ErrorCode::Eproto)
                        .with_message("guarded readdir returned an invalid child name")
                })?;
            }
            let verifier = guarded_cookie_verifier(&stats, &entries);
            if cookie != 0 && !same_verifier(&verifier, cookieverf) {
                return Err(FsError::new(ErrorCode::Einval)
                    .with_message("NFS3ERR_BAD_COOKIE: directory verifier mismatch"));
            }
            let names = entries.iter().map(|child| child.name.clone()).collect();
            let snapshot = DirectorySnapshot { names, verifier };
            let from = usize::try_from(cookie).map_err(|_| FsError::new(ErrorCode::Einval))?;
            if from > snapshot.names.len() {
                return Err(FsError::new(ErrorCode::Einval)
                    .with_message("NFS3ERR_BAD_COOKIE: cookie is past the end"));
            }
            return Ok((snapshot, from, Some((stats, entries))));
        }
        if cookie == 0 {
            let names = self.directory_names(path).await?;
            return Ok((self.snapshots.set(entry.id, names), 0, None));
        }
        let snapshot = match self.snapshots.get(entry.id) {
            Some(snapshot) if same_verifier(&snapshot.verifier, cookieverf) => snapshot,
            _ => {
                let names = self.directory_names(path).await?;
                if !same_verifier(&cookie_verifier(&names), cookieverf) {
                    return Err(FsError::new(ErrorCode::Einval)
                        .with_message("NFS3ERR_BAD_COOKIE: directory verifier mismatch"));
                }
                self.snapshots.set(entry.id, names)
            }
        };
        let from = usize::try_from(cookie).map_err(|_| FsError::new(ErrorCode::Einval))?;
        if from > snapshot.names.len() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("NFS3ERR_BAD_COOKIE: cookie is past the end"));
        }
        Ok((snapshot, from, None))
    }

    async fn readdir(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
        plus: bool,
    ) -> Result<(), DispatchError> {
        if plus {
            let request = read_readdirplus_args(args)?;
            args.end("READDIRPLUS arguments")?;
            let path_result = self.path_of(&request.dir).await;
            let path = match path_result {
                Ok(path) => path,
                Err(error) => {
                    self.record_error();
                    write_readdirplus_res(
                        writer,
                        &Readdirplus3res {
                            status: Self::status(&error),
                            dir_attributes: None,
                            cookieverf: vec![0; NFS3_COOKIEVERFSIZE],
                            entries: Vec::new(),
                            eof: false,
                        },
                    );
                    return Ok(());
                }
            };
            let entry = match self.handles.decode(&request.dir) {
                Ok(entry) => entry,
                Err(error) => {
                    self.record_error();
                    write_readdirplus_res(
                        writer,
                        &Readdirplus3res {
                            status: Self::status(&error),
                            dir_attributes: None,
                            cookieverf: vec![0; NFS3_COOKIEVERFSIZE],
                            entries: Vec::new(),
                            eof: false,
                        },
                    );
                    return Ok(());
                }
            };
            let result = self
                .directory_page(&entry, &path, request.cookie, &request.cookieverf)
                .await;
            match result {
                Ok((snapshot, from, shared)) => {
                    let dir_budget = request.dircount.saturating_sub(128) as usize;
                    let max_budget = (request.maxcount as usize)
                        .min(self.options.rtmax)
                        .saturating_sub(128);
                    let mut chosen = Vec::new();
                    let mut dir_used = 0;
                    let mut max_used = 0;
                    let mut index = from;
                    while index < snapshot.names.len() {
                        let name = &snapshot.names[index];
                        let dir_size = entry_size(name.len());
                        let plus_size = entry_plus_size(name.len(), FH_SIZE, true);
                        if dir_used + dir_size > dir_budget || max_used + plus_size > max_budget {
                            break;
                        }
                        dir_used += dir_size;
                        max_used += plus_size;
                        chosen.push((index, name.clone()));
                        index += 1;
                    }
                    if chosen.is_empty() && index < snapshot.names.len() {
                        let error = FsError::new(ErrorCode::Einval);
                        self.record_error();
                        write_readdirplus_res(
                            writer,
                            &Readdirplus3res {
                                status: NFS3ERR_TOOSMALL,
                                dir_attributes: if let Some((stats, _)) = &shared {
                                    Some(fattr_of(stats, entry.fileid))
                                } else {
                                    self.post_op(Some(&path)).await
                                },
                                cookieverf: snapshot.verifier,
                                entries: Vec::new(),
                                eof: false,
                            },
                        );
                        let _ = error;
                        return Ok(());
                    }
                    let mut entries = Vec::with_capacity(chosen.len());
                    for (index, name) in chosen {
                        let child = Self::join_path(&path, &name);
                        let described = if let Some((_, children)) = &shared {
                            self.describe_stats(&child, children[index].stats.clone())
                                .await
                                .ok()
                                .map(|(child_entry, attr, _)| (child_entry, attr))
                        } else {
                            self.attr_of(&child)
                                .await
                                .ok()
                                .map(|(child_entry, attr, _)| (child_entry, attr))
                        };
                        let snapshot_attr = shared.as_ref().map(|(_, children)| {
                            fattr_of(&children[index].stats, children[index].stats.ino)
                        });
                        let fileid = snapshot_attr
                            .as_ref()
                            .map(|attr| attr.fileid)
                            .or_else(|| described.as_ref().map(|(_, attr)| attr.fileid))
                            .unwrap_or(0);
                        entries.push(EntryPlus3 {
                            fileid,
                            name,
                            cookie: (index + 1) as u64,
                            attributes: snapshot_attr
                                .or_else(|| described.as_ref().map(|(_, attr)| attr.clone())),
                            handle: described
                                .as_ref()
                                .map(|(entry, _)| self.handles.encode(entry)),
                        });
                    }
                    write_readdirplus_res(
                        writer,
                        &Readdirplus3res {
                            status: NFS3_OK,
                            dir_attributes: if let Some((stats, _)) = &shared {
                                Some(fattr_of(stats, entry.fileid))
                            } else {
                                self.post_op(Some(&path)).await
                            },
                            cookieverf: snapshot.verifier,
                            entries,
                            eof: index >= snapshot.names.len(),
                        },
                    );
                }
                Err(error) => {
                    let status = if error.code == ErrorCode::Einval {
                        NFS3ERR_BAD_COOKIE
                    } else {
                        Self::status(&error)
                    };
                    self.record_error();
                    write_readdirplus_res(
                        writer,
                        &Readdirplus3res {
                            status,
                            dir_attributes: if self.options.shared_concurrent_view {
                                None
                            } else {
                                self.post_op(Some(&path)).await
                            },
                            cookieverf: vec![0; NFS3_COOKIEVERFSIZE],
                            entries: Vec::new(),
                            eof: false,
                        },
                    );
                }
            }
        } else {
            let request = read_readdir_args(args)?;
            args.end("READDIR arguments")?;
            let path_result = self.path_of(&request.dir).await;
            let path = match path_result {
                Ok(path) => path,
                Err(error) => {
                    self.record_error();
                    write_readdir_res(
                        writer,
                        &Readdir3res {
                            status: Self::status(&error),
                            dir_attributes: None,
                            cookieverf: vec![0; NFS3_COOKIEVERFSIZE],
                            entries: Vec::new(),
                            eof: false,
                        },
                    );
                    return Ok(());
                }
            };
            let entry = match self.handles.decode(&request.dir) {
                Ok(entry) => entry,
                Err(error) => {
                    self.record_error();
                    write_readdir_res(
                        writer,
                        &Readdir3res {
                            status: Self::status(&error),
                            dir_attributes: None,
                            cookieverf: vec![0; NFS3_COOKIEVERFSIZE],
                            entries: Vec::new(),
                            eof: false,
                        },
                    );
                    return Ok(());
                }
            };
            match self
                .directory_page(&entry, &path, request.cookie, &request.cookieverf)
                .await
            {
                Ok((snapshot, from, shared)) => {
                    let budget = (request.count as usize)
                        .min(self.options.rtmax)
                        .saturating_sub(128);
                    let mut chosen = Vec::new();
                    let mut used = 0;
                    let mut index = from;
                    while index < snapshot.names.len() {
                        let name = &snapshot.names[index];
                        let size = entry_size(name.len());
                        if used + size > budget {
                            break;
                        }
                        used += size;
                        chosen.push((index, name.clone()));
                        index += 1;
                    }
                    if chosen.is_empty() && index < snapshot.names.len() {
                        self.record_error();
                        write_readdir_res(
                            writer,
                            &Readdir3res {
                                status: NFS3ERR_TOOSMALL,
                                dir_attributes: if let Some((stats, _)) = &shared {
                                    Some(fattr_of(stats, entry.fileid))
                                } else {
                                    self.post_op(Some(&path)).await
                                },
                                cookieverf: snapshot.verifier,
                                entries: Vec::new(),
                                eof: false,
                            },
                        );
                        return Ok(());
                    }
                    let mut entries = Vec::with_capacity(chosen.len());
                    for (index, name) in chosen {
                        let child = Self::join_path(&path, &name);
                        let fileid = if let Some((_, children)) = &shared {
                            self.handles.bind(&child, &children[index].stats).fileid
                        } else {
                            match self.handles.at(&child) {
                                Some(entry) => entry.fileid,
                                None => self
                                    .stat_of(&child)
                                    .await
                                    .map(|stats| self.handles.bind(&child, &stats).fileid)
                                    .unwrap_or(0),
                            }
                        };
                        entries.push(Entry3 {
                            fileid,
                            name,
                            cookie: (index + 1) as u64,
                        });
                    }
                    write_readdir_res(
                        writer,
                        &Readdir3res {
                            status: NFS3_OK,
                            dir_attributes: if let Some((stats, _)) = &shared {
                                Some(fattr_of(stats, entry.fileid))
                            } else {
                                self.post_op(Some(&path)).await
                            },
                            cookieverf: snapshot.verifier,
                            entries,
                            eof: index >= snapshot.names.len(),
                        },
                    );
                }
                Err(error) => {
                    let status = if error.code == ErrorCode::Einval {
                        NFS3ERR_BAD_COOKIE
                    } else {
                        Self::status(&error)
                    };
                    self.record_error();
                    write_readdir_res(
                        writer,
                        &Readdir3res {
                            status,
                            dir_attributes: if self.options.shared_concurrent_view {
                                None
                            } else {
                                self.post_op(Some(&path)).await
                            },
                            cookieverf: vec![0; NFS3_COOKIEVERFSIZE],
                            entries: Vec::new(),
                            eof: false,
                        },
                    );
                }
            }
        }
        Ok(())
    }

    async fn fsstat(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let handle = args.var_opaque(NFS3_FHSIZE, "nfs_fh3")?;
        args.end("FSSTAT arguments")?;
        match self.path_of(&handle).await {
            Ok(path) => match self.driver.statfs(&path).await {
                Ok(stats) => {
                    let block_size = stats.block_size.max(4096);
                    write_fsstat_res(
                        writer,
                        &Fsstat3res {
                            status: NFS3_OK,
                            attributes: if self.options.shared_concurrent_view {
                                None
                            } else {
                                self.post_op(Some(&path)).await
                            },
                            tbytes: stats.blocks.saturating_mul(block_size),
                            fbytes: stats.blocks_free.saturating_mul(block_size),
                            abytes: stats.blocks_available.saturating_mul(block_size),
                            tfiles: stats.files,
                            ffiles: stats.files_free,
                            afiles: stats.files_free,
                            invarsec: 0,
                        },
                    );
                }
                Err(error) => {
                    self.record_error();
                    write_fsstat_res(
                        writer,
                        &Fsstat3res {
                            status: Self::status(&error),
                            attributes: if self.options.shared_concurrent_view {
                                None
                            } else {
                                self.post_op(Some(&path)).await
                            },
                            tbytes: 0,
                            fbytes: 0,
                            abytes: 0,
                            tfiles: 0,
                            ffiles: 0,
                            afiles: 0,
                            invarsec: 0,
                        },
                    );
                }
            },
            Err(error) => {
                self.record_error();
                write_fsstat_res(
                    writer,
                    &Fsstat3res {
                        status: Self::status(&error),
                        attributes: None,
                        tbytes: 0,
                        fbytes: 0,
                        abytes: 0,
                        tfiles: 0,
                        ffiles: 0,
                        afiles: 0,
                        invarsec: 0,
                    },
                );
            }
        }
        Ok(())
    }

    async fn fsinfo(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let handle = args.var_opaque(NFS3_FHSIZE, "nfs_fh3")?;
        args.end("FSINFO arguments")?;
        match self.path_of(&handle).await {
            Ok(path) => {
                let capabilities = self.driver.capabilities;
                write_fsinfo_res(
                    writer,
                    &Fsinfo3res {
                        status: NFS3_OK,
                        attributes: if self.options.shared_concurrent_view {
                            None
                        } else {
                            self.post_op(Some(&path)).await
                        },
                        rtmax: self.options.rtmax as u32,
                        rtpref: self.options.rtmax as u32,
                        rtmult: 4096,
                        wtmax: self.options.wtmax as u32,
                        wtpref: self.options.wtmax as u32,
                        wtmult: 4096,
                        dtpref: self.options.dtpref as u32,
                        maxfilesize: MAX_OFFSET,
                        time_delta: NfsTime3 {
                            seconds: 0,
                            nseconds: 1_000_000,
                        },
                        properties: FSF3_HOMOGENEOUS
                            | if capabilities.hardlinks { FSF3_LINK } else { 0 }
                            | if capabilities.symlinks {
                                FSF3_SYMLINK
                            } else {
                                0
                            }
                            | if capabilities.times {
                                FSF3_CANSETTIME
                            } else {
                                0
                            },
                    },
                );
            }
            Err(error) => {
                self.record_error();
                write_fsinfo_res(
                    writer,
                    &Fsinfo3res {
                        status: Self::status(&error),
                        attributes: None,
                        rtmax: 0,
                        rtpref: 0,
                        rtmult: 0,
                        wtmax: 0,
                        wtpref: 0,
                        wtmult: 0,
                        dtpref: 0,
                        maxfilesize: 0,
                        time_delta: NfsTime3 {
                            seconds: 0,
                            nseconds: 0,
                        },
                        properties: 0,
                    },
                );
            }
        }
        Ok(())
    }

    async fn pathconf(
        &self,
        args: &mut XdrReader<'_>,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        let handle = args.var_opaque(NFS3_FHSIZE, "nfs_fh3")?;
        args.end("PATHCONF arguments")?;
        match self.path_of(&handle).await {
            Ok(path) => {
                let capabilities = self.driver.capabilities;
                write_pathconf_res(
                    writer,
                    &Pathconf3res {
                        status: NFS3_OK,
                        attributes: if self.options.shared_concurrent_view {
                            None
                        } else {
                            self.post_op(Some(&path)).await
                        },
                        linkmax: if capabilities.hardlinks { 32_000 } else { 1 },
                        name_max: NAME_MAX as u32,
                        no_trunc: true,
                        chown_restricted: true,
                        case_insensitive: !capabilities.case_sensitive,
                        case_preserving: true,
                    },
                );
            }
            Err(error) => {
                self.record_error();
                write_pathconf_res(
                    writer,
                    &Pathconf3res {
                        status: Self::status(&error),
                        attributes: None,
                        linkmax: 0,
                        name_max: 0,
                        no_trunc: false,
                        chown_restricted: false,
                        case_insensitive: false,
                        case_preserving: false,
                    },
                );
            }
        }
        Ok(())
    }

    async fn mount(
        &self,
        procedure: u32,
        args: &mut XdrReader<'_>,
        context: &NfsRequestContext,
        writer: &mut XdrWriter,
    ) -> Result<(), DispatchError> {
        match procedure {
            MOUNTPROC3_NULL => args.end("MOUNT NULL arguments")?,
            MOUNTPROC3_MNT => {
                let requested = args.string(MNT3_PATHLEN, "dirpath")?;
                args.end("MNT arguments")?;
                let path = mount_rs_core::path::normalize_path(&requested);
                match self.attr_of(&path).await {
                    Ok((entry, attr, _)) if attr.r#type == NF3DIR => {
                        let record = MountRecord {
                            hostname: context
                                .peer
                                .clone()
                                .unwrap_or_else(|| "localhost".to_owned()),
                            directory: path,
                        };
                        self.mounts.rcu(|current| {
                            let mut next = Vec::with_capacity(current.len() + 1);
                            next.extend(current.iter().cloned());
                            next.push(record.clone());
                            next
                        });
                        write_mount_res(
                            writer,
                            &Mountres3 {
                                status: MNT3_OK,
                                fh: Some(self.handles.encode(&entry)),
                                auth_flavors: vec![AUTH_NONE, AUTH_SYS],
                            },
                        );
                    }
                    Ok(_) => {
                        self.record_error();
                        write_mount_res(
                            writer,
                            &Mountres3 {
                                status: MNT3ERR_NOTDIR,
                                fh: None,
                                auth_flavors: Vec::new(),
                            },
                        );
                    }
                    Err(error) => {
                        self.record_error();
                        let status = match error.code {
                            ErrorCode::Enoent | ErrorCode::Estale => MNT3ERR_NOENT,
                            ErrorCode::Enotdir => MNT3ERR_NOTDIR,
                            ErrorCode::Eacces => MNT3ERR_ACCES,
                            ErrorCode::Eperm => MNT3ERR_PERM,
                            ErrorCode::Enametoolong => MNT3ERR_NAMETOOLONG,
                            ErrorCode::Enotsup => MNT3ERR_NOTSUPP,
                            _ => MNT3ERR_IO,
                        };
                        write_mount_res(
                            writer,
                            &Mountres3 {
                                status,
                                fh: None,
                                auth_flavors: Vec::new(),
                            },
                        );
                    }
                }
            }
            MOUNTPROC3_DUMP => {
                args.end("DUMP arguments")?;
                let entries: Vec<MountEntry3> = self
                    .mounts
                    .load()
                    .iter()
                    .map(|record| MountEntry3 {
                        hostname: record.hostname.clone(),
                        directory: record.directory.clone(),
                    })
                    .collect();
                write_mount_list(writer, &entries);
            }
            MOUNTPROC3_UMNT => {
                let requested =
                    mount_rs_core::path::normalize_path(&args.string(MNT3_PATHLEN, "dirpath")?);
                args.end("UMNT arguments")?;
                let host = context.peer.as_deref().unwrap_or("localhost");
                retain_mounts(&self.mounts, |record| {
                    !(record.hostname == host && record.directory == requested)
                });
            }
            MOUNTPROC3_UMNTALL => {
                args.end("UMNTALL arguments")?;
                let host = context.peer.as_deref().unwrap_or("localhost");
                retain_mounts(&self.mounts, |record| record.hostname != host);
            }
            MOUNTPROC3_EXPORT => {
                args.end("EXPORT arguments")?;
                write_export_list(
                    writer,
                    &[ExportEntry3 {
                        directory: "/".to_owned(),
                        groups: Vec::new(),
                    }],
                );
            }
            _ => return Err(DispatchError::ProcedureUnavailable),
        }
        Ok(())
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Debug, Clone, Copy)]
struct AccessRights {
    read: bool,
    lookup: bool,
    modify: bool,
    extend: bool,
    delete: bool,
    execute: bool,
}

fn allowed_access(stats: &mount_rs_core::Stats, credentials: &RpcCredentials) -> AccessRights {
    let is_dir = stats.mode & S_IFMT == S_IFDIR;
    let mode = stats.mode & 0o777;
    let root = credentials.uid == Some(0);
    let bits = if root {
        0b111
    } else if credentials.uid == Some(stats.uid) {
        (mode >> 6) & 0b111
    } else if credentials.gid == Some(stats.gid) || credentials.gids.contains(&stats.gid) {
        (mode >> 3) & 0b111
    } else {
        mode & 0b111
    };
    let readable = bits & 0b100 != 0;
    let writable = bits & 0b010 != 0;
    let executable = if root {
        mode & 0o111 != 0 || is_dir
    } else {
        bits & 0b001 != 0
    };
    AccessRights {
        read: readable,
        lookup: executable && is_dir,
        modify: writable,
        extend: writable,
        delete: writable && is_dir,
        execute: executable && !is_dir,
    }
}

fn access_bits3(rights: AccessRights) -> u32 {
    (if rights.read { ACCESS3_READ } else { 0 })
        | (if rights.lookup { ACCESS3_LOOKUP } else { 0 })
        | (if rights.modify { ACCESS3_MODIFY } else { 0 })
        | (if rights.extend { ACCESS3_EXTEND } else { 0 })
        | (if rights.delete { ACCESS3_DELETE } else { 0 })
        | (if rights.execute { ACCESS3_EXECUTE } else { 0 })
}

#[cfg(kani)]
mod verification {
    use super::*;

    /// A missing AUTH_NONE uid/gid uses only the mode's other bits, while an
    /// explicit AUTH_SYS uid zero retains root's read/write rights.
    #[kani::proof]
    fn anonymous_access_uses_other_mode_bits() {
        let mode: u32 = kani::any();
        let uid: u32 = kani::any();
        let gid: u32 = kani::any();
        let is_dir: bool = kani::any();
        kani::assume(mode <= 0o777);
        let stats = mount_rs_core::Stats {
            dev: 0,
            ino: 1,
            mode: (if is_dir {
                S_IFDIR
            } else {
                mount_rs_core::S_IFREG
            }) | mode,
            nlink: 1,
            uid,
            gid,
            rdev: 0,
            size: 0,
            blksize: 0,
            blocks: 0,
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        };
        let anonymous = RpcCredentials {
            flavor: AUTH_NONE,
            uid: None,
            gid: None,
            gids: Vec::new(),
        };
        let explicit_root = RpcCredentials {
            flavor: AUTH_SYS,
            uid: Some(0),
            gid: Some(0),
            gids: Vec::new(),
        };
        let anonymous_rights = allowed_access(&stats, &anonymous);
        let root_rights = allowed_access(&stats, &explicit_root);
        let other = mode & 0o7;

        assert_eq!(anonymous_rights.read, other & 0o4 != 0);
        assert_eq!(anonymous_rights.modify, other & 0o2 != 0);
        assert_eq!(anonymous_rights.extend, other & 0o2 != 0);
        assert_eq!(anonymous_rights.lookup, is_dir && other & 0o1 != 0);
        assert_eq!(anonymous_rights.delete, is_dir && other & 0o2 != 0);
        assert_eq!(anonymous_rights.execute, !is_dir && other & 0o1 != 0);
        assert!(root_rights.read && root_rights.modify && root_rights.extend);
        kani::cover!(mode == 0o700 && uid == 0 && is_dir && !anonymous_rights.modify);
        kani::cover!(mode == 0o700 && uid == 0 && is_dir && root_rights.modify);
        kani::cover!(mode == 0o007 && uid == 0 && !is_dir && anonymous_rights.execute);
    }

    /// For valid nonroot AUTH_SYS credentials, the owner column has priority
    /// over group, and either primary or supplemental membership has priority
    /// over other. This is an advisory ACCESS-bit calculation, not proof that
    /// the underlying driver will authorize a future operation.
    #[kani::proof]
    fn nonroot_access_selects_owner_primary_supplemental_and_other() {
        let mode: u16 = kani::any();
        let user_uid: u8 = kani::any();
        let file_uid: u8 = kani::any();
        let primary_gid: u8 = kani::any();
        let supplemental_gid: u8 = kani::any();
        let file_gid: u8 = kani::any();
        let requested: u8 = kani::any();
        let is_dir: bool = kani::any();
        kani::assume(mode <= 0o777);
        kani::assume((1..=3).contains(&user_uid));
        kani::assume((1..=3).contains(&file_uid));
        kani::assume((1..=3).contains(&primary_gid));
        kani::assume((1..=3).contains(&supplemental_gid));
        kani::assume((1..=3).contains(&file_gid));
        kani::assume(u32::from(requested) <= ACCESS3_ALL);

        let stats = mount_rs_core::Stats {
            dev: 0,
            ino: 1,
            mode: (if is_dir {
                S_IFDIR
            } else {
                mount_rs_core::S_IFREG
            }) | u32::from(mode),
            nlink: 1,
            uid: u32::from(file_uid),
            gid: u32::from(file_gid),
            rdev: 0,
            size: 0,
            blksize: 0,
            blocks: 0,
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        };
        let credentials = RpcCredentials {
            flavor: AUTH_SYS,
            uid: Some(u32::from(user_uid)),
            gid: Some(u32::from(primary_gid)),
            gids: vec![u32::from(supplemental_gid)],
        };

        // Derive the expected grant from explicit octal masks, independently
        // of the production helper's shifted three-bit column and Vec search.
        let owner = user_uid == file_uid;
        let primary_group = primary_gid == file_gid;
        let supplemental_group = supplemental_gid == file_gid;
        let (read_mask, write_mask, execute_mask) = if owner {
            (0o400, 0o200, 0o100)
        } else if primary_group || supplemental_group {
            (0o040, 0o020, 0o010)
        } else {
            (0o004, 0o002, 0o001)
        };
        let mode = u32::from(mode);
        let read = mode & read_mask != 0;
        let write = mode & write_mask != 0;
        let execute = mode & execute_mask != 0;
        let expected = (if read { ACCESS3_READ } else { 0 })
            | (if is_dir && execute { ACCESS3_LOOKUP } else { 0 })
            | (if write {
                ACCESS3_MODIFY | ACCESS3_EXTEND
            } else {
                0
            })
            | (if is_dir && write { ACCESS3_DELETE } else { 0 })
            | (if !is_dir && execute {
                ACCESS3_EXECUTE
            } else {
                0
            });
        let actual = access_bits3(allowed_access(&stats, &credentials));
        assert_eq!(actual, expected);
        let granted = u32::from(requested) & actual;
        assert_eq!(granted, u32::from(requested) & expected);
        assert_eq!(granted & !u32::from(requested), 0);

        kani::cover!(owner && primary_group && mode == 0o040 && actual & ACCESS3_READ == 0);
        kani::cover!(!owner && primary_group && mode == 0o004 && actual & ACCESS3_READ == 0);
        kani::cover!(
            !owner
                && !primary_group
                && supplemental_group
                && mode == 0o040
                && actual & ACCESS3_READ != 0
        );
        kani::cover!(
            !owner
                && !primary_group
                && supplemental_group
                && mode == 0o004
                && actual & ACCESS3_READ == 0
        );
        kani::cover!(
            !owner
                && !primary_group
                && !supplemental_group
                && mode == 0o004
                && actual & ACCESS3_READ != 0
        );
        kani::cover!(is_dir && mode == 0o001 && actual & ACCESS3_LOOKUP != 0);
        kani::cover!(!is_dir && mode == 0o001 && actual & ACCESS3_EXECUTE != 0);
    }
}

#[cfg(test)]
mod created_owner_tests;

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use mount_rs_memfs::{MemoryFs, MemoryOptions};

    async fn session() -> Nfs3Session {
        Nfs3Session::new(
            MemoryFs::new(MemoryOptions::default()),
            NfsSessionOptions::default(),
        )
    }

    mod ranges;

    #[tokio::test]
    async fn mount_lookup_create_write_read_and_remove_are_filesystem_backed() {
        file_roundtrip(&session().await).await;
    }

    #[tokio::test]
    async fn native_database_roundtrip_releases_read_handles() {
        let session = session().await.with_kernel_lifetimes();
        file_roundtrip(&session).await;
        assert!(session.retained_handles.by_id.load().is_empty());
        for i in 0..1100 {
            let path = format!("/db-{i}");
            session.driver.write_file(&path, b"x").await.unwrap();
            let (entry, _, _) = session
                .describe_stats(&path, session.stat_of(&path).await.unwrap())
                .await
                .unwrap();
            assert!(session.retained_handle(entry.id).is_none());
        }
        assert!(session.retained_handles.by_id.load().is_empty());
        assert!(session.destroy().await);
    }

    async fn file_roundtrip(session: &Nfs3Session) {
        let mount_call = crate::rpc::encode_call(
            1,
            MOUNT_PROGRAM,
            MOUNT_V3,
            MOUNTPROC3_MNT,
            None,
            None,
            &crate::xdr::encode_xdr(|writer| writer.string("/")),
        );
        let mount_reply = session
            .handle_call(&mount_call, NfsRequestContext::default())
            .await
            .unwrap();
        let mut reader = XdrReader::new(&mount_reply[24..]);
        let mount = read_mount_res(&mut reader).unwrap();
        assert_eq!(mount.status, MNT3_OK);
        let root = mount.fh.unwrap();

        let create_args = crate::xdr::encode_xdr(|writer| {
            write_create_args(
                writer,
                &Create3args {
                    where_: DirOpArgs {
                        dir: root.clone(),
                        name: "hello".to_owned(),
                    },
                    mode: CREATE_UNCHECKED,
                    attributes: Some(Sattr3 {
                        mode: Some(0o644),
                        ..Sattr3::default()
                    }),
                    verf: None,
                },
            )
        });
        let create_call = crate::rpc::encode_call(
            2,
            NFS_PROGRAM,
            NFS_V3,
            NFSPROC3_CREATE,
            None,
            None,
            &create_args,
        );
        let create_reply = session
            .handle_call(&create_call, NfsRequestContext::default())
            .await
            .unwrap();
        let mut reader = XdrReader::new(&create_reply[24..]);
        let created = read_create_res(&mut reader).unwrap();
        assert_eq!(created.status, NFS3_OK);
        let file = created.obj.unwrap();

        let write_args = crate::xdr::encode_xdr(|writer| {
            write_write_args(
                writer,
                &Write3args {
                    file: file.clone(),
                    offset: 0,
                    count: 5,
                    stable: FILE_SYNC,
                    data: b"hello".to_vec(),
                },
            )
        });
        let write_call = crate::rpc::encode_call(
            3,
            NFS_PROGRAM,
            NFS_V3,
            NFSPROC3_WRITE,
            None,
            None,
            &write_args,
        );
        let write_reply = session
            .handle_call(&write_call, NfsRequestContext::default())
            .await
            .unwrap();
        let mut reader = XdrReader::new(&write_reply[24..]);
        assert_eq!(read_write_res(&mut reader).unwrap().status, NFS3_OK);

        let read_args = crate::xdr::encode_xdr(|writer| {
            write_read_args(
                writer,
                &Read3args {
                    file,
                    offset: 0,
                    count: 16,
                },
            )
        });
        let read_call = crate::rpc::encode_call(
            4,
            NFS_PROGRAM,
            NFS_V3,
            NFSPROC3_READ,
            None,
            None,
            &read_args,
        );
        let read_reply = session
            .handle_call(&read_call, NfsRequestContext::default())
            .await
            .unwrap();
        let mut reader = XdrReader::new(&read_reply[24..]);
        let read = read_read_res(&mut reader, 1024).unwrap();
        assert_eq!(read.status, NFS3_OK);
        assert_eq!(read.data, b"hello");
    }

    #[tokio::test]
    async fn auth_none_access_does_not_gain_root_only_directory_rights() {
        let session = Nfs3Session::new(
            MemoryFs::new(MemoryOptions {
                root_mode: 0o700,
                ..MemoryOptions::default()
            }),
            NfsSessionOptions::default(),
        );
        let mount_call = crate::rpc::encode_call(
            20,
            MOUNT_PROGRAM,
            MOUNT_V3,
            MOUNTPROC3_MNT,
            None,
            None,
            &crate::xdr::encode_xdr(|writer| writer.string("/")),
        );
        let mount_reply = session
            .handle_call(&mount_call, NfsRequestContext::default())
            .await
            .expect("MOUNT reply");
        let (_, mut body) = crate::rpc::decode_reply(&mount_reply).expect("decode MOUNT reply");
        let root = read_mount_res(&mut body)
            .expect("decode MOUNT result")
            .fh
            .expect("root handle");
        body.end("MOUNT result").expect("no trailing MOUNT data");

        let requested =
            ACCESS3_READ | ACCESS3_LOOKUP | ACCESS3_MODIFY | ACCESS3_EXTEND | ACCESS3_DELETE;
        let access_args = crate::xdr::encode_xdr(|writer| {
            write_access_args(
                writer,
                &Access3args {
                    object: root,
                    access: requested,
                },
            );
        });
        let explicit_root = crate::rpc::auth_sys(0, 0, "root-client");
        for (xid, credential, expected) in [(21, None, 0), (22, Some(&explicit_root), requested)] {
            let call = crate::rpc::encode_call(
                xid,
                NFS_PROGRAM,
                NFS_V3,
                NFSPROC3_ACCESS,
                credential,
                None,
                &access_args,
            );
            let reply = session
                .handle_call(&call, NfsRequestContext::default())
                .await
                .expect("ACCESS reply");
            let (_, mut body) = crate::rpc::decode_reply(&reply).expect("decode ACCESS reply");
            let access = read_access_res(&mut body).expect("decode ACCESS result");
            assert_eq!(access.status, NFS3_OK);
            assert_eq!(access.attributes.as_ref().expect("root attrs").uid, 0);
            assert_eq!(access.access, expected, "ACCESS rights for xid {xid}");
            body.end("ACCESS result").expect("no trailing ACCESS data");
        }
    }

    #[tokio::test]
    async fn auth_sys_access_selects_owner_primary_supplemental_and_other() {
        let session = Nfs3Session::new(
            MemoryFs::new(MemoryOptions {
                uid: 1,
                gid: 2,
                root_mode: 0o714,
                ..MemoryOptions::default()
            }),
            NfsSessionOptions::default(),
        );
        let mount_call = crate::rpc::encode_call(
            30,
            MOUNT_PROGRAM,
            MOUNT_V3,
            MOUNTPROC3_MNT,
            None,
            None,
            &crate::xdr::encode_xdr(|writer| writer.string("/")),
        );
        let mount_reply = session
            .handle_call(&mount_call, NfsRequestContext::default())
            .await
            .expect("MOUNT reply");
        let (_, mut body) = crate::rpc::decode_reply(&mount_reply).expect("decode MOUNT reply");
        let root = read_mount_res(&mut body)
            .expect("decode MOUNT result")
            .fh
            .expect("root handle");
        body.end("MOUNT result").expect("no trailing MOUNT data");

        let access_args = crate::xdr::encode_xdr(|writer| {
            write_access_args(
                writer,
                &Access3args {
                    object: root,
                    access: ACCESS3_ALL,
                },
            );
        });
        let supplemental = crate::rpc::OpaqueAuth {
            flavor: AUTH_SYS,
            body: crate::rpc::encode_auth_sys(&crate::rpc::AuthSysParams {
                stamp: 0,
                machine_name: "supplemental-user".into(),
                uid: 3,
                gid: 3,
                gids: vec![4, 2],
            }),
        };
        let owner_and_group = crate::rpc::OpaqueAuth {
            flavor: AUTH_SYS,
            body: crate::rpc::encode_auth_sys(&crate::rpc::AuthSysParams {
                stamp: 0,
                machine_name: "owner-and-group".into(),
                uid: 1,
                gid: 2,
                gids: Vec::new(),
            }),
        };
        let cases = [
            (
                31,
                owner_and_group,
                ACCESS3_READ | ACCESS3_LOOKUP | ACCESS3_MODIFY | ACCESS3_EXTEND | ACCESS3_DELETE,
            ),
            (
                32,
                crate::rpc::auth_sys(3, 2, "primary-group"),
                ACCESS3_LOOKUP,
            ),
            (33, supplemental, ACCESS3_LOOKUP),
            (34, crate::rpc::auth_sys(3, 3, "other-user"), ACCESS3_READ),
        ];
        for (xid, credential, expected) in cases {
            let call = crate::rpc::encode_call(
                xid,
                NFS_PROGRAM,
                NFS_V3,
                NFSPROC3_ACCESS,
                Some(&credential),
                None,
                &access_args,
            );
            let reply = session
                .handle_call(&call, NfsRequestContext::default())
                .await
                .expect("ACCESS reply");
            let (_, mut body) = crate::rpc::decode_reply(&reply).expect("decode ACCESS reply");
            let access = read_access_res(&mut body).expect("decode ACCESS result");
            assert_eq!(access.status, NFS3_OK);
            let attributes = access.attributes.as_ref().expect("root attrs");
            assert_eq!((attributes.uid, attributes.gid), (1, 2));
            assert_eq!(access.access, expected, "ACCESS rights for xid {xid}");
            body.end("ACCESS result").expect("no trailing ACCESS data");
        }
    }

    #[tokio::test]
    async fn unsupported_auth_flavor_is_rejected_before_dispatch() {
        let session = session().await;
        let unsupported = crate::rpc::OpaqueAuth {
            flavor: 99,
            body: Vec::new(),
        };
        let call = crate::rpc::encode_call(
            5,
            MOUNT_PROGRAM,
            MOUNT_V3,
            MOUNTPROC3_NULL,
            Some(&unsupported),
            None,
            &[],
        );
        let reply = session
            .handle_call(&call, NfsRequestContext::default())
            .await
            .unwrap();
        let (reply, results) = crate::rpc::decode_reply(&reply).unwrap();
        assert_eq!(reply.reply_stat, crate::rpc::MSG_DENIED);
        assert_eq!(reply.reject_stat, Some(crate::rpc::RPC_AUTH_ERROR));
        assert_eq!(reply.auth_stat, Some(crate::rpc::AUTH_TOOWEAK));
        results.end("AUTH_TOOWEAK reply").unwrap();
    }

    #[tokio::test]
    async fn status_errors_report_without_an_rpc_call() {
        let observed = Arc::new(Mutex::new(Vec::<(String, Option<u32>)>::new()));
        let callback_observed = Arc::clone(&observed);
        let session = Nfs3Session::new_with_hooks(
            MemoryFs::new(MemoryOptions::default()),
            NfsSessionOptions::default(),
            NfsSessionHooks {
                on_error: Some(Arc::new(move |error, call| {
                    callback_observed
                        .lock()
                        .expect("NFS session error lock")
                        .push((error.message, call.map(|call| call.xid)));
                })),
            },
        );
        let call = crate::rpc::encode_call(
            6,
            NFS_PROGRAM,
            NFS_V3,
            NFSPROC3_GETATTR,
            None,
            None,
            &crate::xdr::encode_xdr(|writer| writer.var_opaque(&[0_u8; FH_SIZE])),
        );
        let reply = session
            .handle_call(&call, NfsRequestContext::default())
            .await
            .expect("status failure still receives a reply");
        assert_eq!(session.stats().errors, 1);
        let observed = observed.lock().expect("NFS session error lock");
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].1, None);
        assert_eq!(observed[0].0, "NFS request returned an error");
        assert!(!reply.is_empty());
    }

    fn mount_call(xid: u32, procedure: u32, path: Option<&str>) -> Vec<u8> {
        let arguments = match path {
            Some(path) => crate::xdr::encode_xdr(|writer| writer.string(path)),
            None => Vec::new(),
        };
        crate::rpc::encode_call(
            xid,
            MOUNT_PROGRAM,
            MOUNT_V3,
            procedure,
            None,
            None,
            &arguments,
        )
    }

    /// MNT, UMNT and UMNTALL from many peers at once: no record is lost and
    /// none is removed on behalf of another peer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_mount_records_are_neither_lost_nor_removed_for_another_peer() {
        const PEERS: usize = 24;
        const ROUNDS: usize = 20;
        let session = session().await;
        let tasks = (0..PEERS)
            .map(|peer| {
                let session = session.clone();
                tokio::spawn(async move {
                    let context = NfsRequestContext {
                        peer: Some(format!("peer-{peer}")),
                    };
                    for round in 0..ROUNDS {
                        let xid = (peer * ROUNDS + round) as u32;
                        session
                            .handle_call(
                                &mount_call(xid, MOUNTPROC3_MNT, Some("/")),
                                context.clone(),
                            )
                            .await
                            .unwrap();
                        let mine = session
                            .mounts()
                            .iter()
                            .filter(|(host, _)| *host == format!("peer-{peer}"))
                            .count();
                        assert_eq!(mine, 1, "own mount record is visible exactly once");
                        // Even peers keep their last record; odd peers end
                        // with none.
                        if round + 1 < ROUNDS || peer % 2 == 1 {
                            let (procedure, path) = if round % 2 == 0 {
                                (MOUNTPROC3_UMNT, Some("/"))
                            } else {
                                (MOUNTPROC3_UMNTALL, None)
                            };
                            session
                                .handle_call(&mount_call(xid, procedure, path), context.clone())
                                .await
                                .unwrap();
                        }
                    }
                })
            })
            .collect::<Vec<_>>();
        for task in tasks {
            task.await.unwrap();
        }
        let mut hosts = session
            .mounts()
            .into_iter()
            .map(|(host, directory)| {
                assert_eq!(directory, "/");
                host
            })
            .collect::<Vec<_>>();
        hosts.sort();
        let mut expected = (0..PEERS)
            .filter(|peer| peer % 2 == 0)
            .map(|peer| format!("peer-{peer}"))
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(hosts, expected);
    }

    /// Concurrent exclusive creates and forgets keep the record map and its
    /// eviction order describing the same paths, lose no record, and a
    /// forget with nothing to forget leaves the very same value in place.
    #[test]
    fn concurrent_exclusive_create_records_stay_consistent() {
        const THREADS: usize = 8;
        const PER_THREAD: usize = 24;
        let table = ExclusiveCreateTable::default();
        let barrier = std::sync::Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let table = &table;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for index in 0..PER_THREAD {
                        let kept = format!("/kept/{thread}/{index}");
                        let verifier = vec![thread as u8, index as u8];
                        table.set(&kept, verifier.clone(), None);
                        assert!(table.matches(&kept, &verifier, None));
                        assert!(!table.matches(&kept, &[0xff], None));
                        // A record under a directory goes with it, and a
                        // sibling whose name merely starts the same stays.
                        let gone = format!("/gone-{thread}/{index}");
                        table.set(&gone, verifier.clone(), None);
                        table.forget(&format!("/gone-{thread}"));
                        assert!(!table.matches(&gone, &verifier, None));
                        table.forget("/kep");
                        table.forget("/absent");
                    }
                });
            }
        });
        let state = table.0.load_full();
        assert_eq!(state.entries.len(), THREADS * PER_THREAD);
        assert_eq!(state.order.len(), state.entries.len());
        assert!(
            state
                .order
                .iter()
                .all(|path| state.entries.contains_key(path))
        );
        for thread in 0..THREADS {
            for index in 0..PER_THREAD {
                assert!(table.matches(
                    &format!("/kept/{thread}/{index}"),
                    &[thread as u8, index as u8],
                    None
                ));
            }
        }
        table.forget("/absent");
        table.forget("/kept/0/1/below");
        assert!(
            Arc::ptr_eq(&state, &table.0.load_full()),
            "a forget that matches nothing must not replace the value"
        );
        // The cap still evicts the oldest records.
        for index in 0..DEFAULT_EXCLUSIVE_CREATES {
            table.set(&format!("/fill/{index}"), Vec::new(), None);
        }
        let state = table.0.load_full();
        assert_eq!(state.entries.len(), DEFAULT_EXCLUSIVE_CREATES);
        assert!(!table.matches("/kept/0/0", &[0, 0], None));
        table.clear();
        assert!(table.0.load().entries.is_empty());
    }

    struct CountingCloseHandle {
        started: AtomicU64,
        fail_next: AtomicBool,
        release: tokio::sync::Semaphore,
    }

    #[async_trait::async_trait]
    impl FileHandle for CountingCloseHandle {
        async fn read(&self, _buffer: &mut [u8], _position: Option<u64>) -> FsResult<usize> {
            Ok(0)
        }

        async fn write(&self, buffer: &[u8], _position: Option<u64>) -> FsResult<usize> {
            Ok(buffer.len())
        }

        async fn stat(&self) -> FsResult<mount_rs_core::Stats> {
            Err(FsError::new(ErrorCode::Enotsup))
        }

        async fn truncate(&self, _length: u64) -> FsResult<()> {
            Ok(())
        }

        async fn close(&self) -> FsResult<()> {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.release.acquire().await.expect("release").forget();
            if self.fail_next.swap(false, Ordering::SeqCst) {
                return Err(FsError::new(ErrorCode::Eio));
            }
            Ok(())
        }
    }

    #[test]
    fn provisional_snapshots_keep_each_handle_across_page_reordering_and_demotion() {
        let mut rows = ProvisionalEntries::Flat(Vec::new());
        let mut expected = std::collections::BTreeMap::new();
        // Interleave delayed publications across more than two pages.
        let count = (2 * CLOSE_WINDOW + 1) as u64;
        for id in (1..=count).step_by(2).chain((2..=count).step_by(2)) {
            let entry = Arc::new(CloseEntry::new(Arc::new(CountingCloseHandle {
                started: AtomicU64::new(0),
                fail_next: AtomicBool::new(false),
                release: tokio::sync::Semaphore::new(0),
            })));
            rows = rows.with(id, &entry);
            expected.insert(id, entry);
        }
        assert!(matches!(rows, ProvisionalEntries::Shared(_)));
        let held = Arc::new(rows);
        let mut live = Arc::clone(&held);
        for id in (2..=count).step_by(2).chain((1..=count).rev().step_by(2)) {
            assert!(Arc::ptr_eq(live.get(&id).unwrap(), &expected[&id]));
            live = Arc::new(live.without(id));
            assert!(live.get(&id).is_none());
            assert!(Arc::ptr_eq(held.get(&id).unwrap(), &expected[&id]));
            if live.len() == CLOSE_WINDOW / 2 {
                assert!(matches!(&*live, ProvisionalEntries::Flat(_)));
            }
        }
        assert!(live.is_empty());
        assert_eq!(held.iter().count(), expected.len());
        for (id, entry) in held.iter() {
            assert!(Arc::ptr_eq(entry, &expected[&id]));
        }
    }

    /// The drop path and `destroy` may both ask for a provisional descriptor
    /// to be closed. However many ask at once, each attempt runs one close
    /// task; a failed attempt allows exactly one more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_provisional_close_requests_spawn_one_task_per_attempt() {
        const CALLERS: usize = 16;
        let session = session().await;
        let retained = Arc::clone(&session.retained_handles);
        let runtime = tokio::runtime::Handle::current();
        for round in 0..50_u64 {
            let handle = Arc::new(CountingCloseHandle {
                started: AtomicU64::new(0),
                fail_next: AtomicBool::new(true),
                release: tokio::sync::Semaphore::new(0),
            });
            let id = retained.register_provisional(handle.clone());
            assert_eq!(id, round + 1, "ids are handed out once each, in order");
            // Attempt 1 fails, attempt 2 succeeds.
            for attempt in 1..=2_u64 {
                let barrier = Arc::new(std::sync::Barrier::new(CALLERS));
                let callers = (0..CALLERS)
                    .map(|caller| {
                        let retained = Arc::clone(&retained);
                        let runtime = runtime.clone();
                        let barrier = Arc::clone(&barrier);
                        std::thread::spawn(move || {
                            barrier.wait();
                            if caller % 2 == 0 {
                                retained
                                    .schedule_provisional(id, &runtime, None)
                                    .into_iter()
                                    .collect()
                            } else {
                                retained.schedule_all_provisional(&runtime)
                            }
                        })
                    })
                    .collect::<Vec<_>>();
                let mut waits = Vec::new();
                for caller in callers {
                    let caller_waits: Vec<_> = caller.join().unwrap();
                    assert_eq!(
                        caller_waits.len(),
                        1,
                        "every caller gets the attempt's waiter"
                    );
                    waits.extend(caller_waits);
                }
                // Every caller holds a waiter for the one running attempt.
                tokio::time::timeout(Duration::from_secs(5), async {
                    while handle.started.load(Ordering::SeqCst) < attempt {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the attempt's close task starts");
                tokio::time::sleep(Duration::from_millis(2)).await;
                assert_eq!(
                    handle.started.load(Ordering::SeqCst),
                    attempt,
                    "one close task per attempt"
                );
                assert!(
                    waits
                        .iter()
                        .all(|wait| *wait.borrow() == CloseOutcome::Pending)
                );
                // Asking again while it runs starts nothing.
                assert!(retained.schedule_provisional(id, &runtime, None).is_some());
                handle.release.add_permits(1);
                RetainedHandles::await_attempts(waits.clone()).await;
                let expected = if attempt == 1 {
                    CloseOutcome::Failed
                } else {
                    CloseOutcome::Succeeded
                };
                assert!(waits.iter().all(|wait| *wait.borrow() == expected));
                assert_eq!(handle.started.load(Ordering::SeqCst), attempt);
                assert_eq!(retained.all_closed(), attempt == 2);
            }
            // A closed descriptor is forgotten: nothing is left to schedule.
            assert!(retained.schedule_provisional(id, &runtime, None).is_none());
            assert!(retained.schedule_all_provisional(&runtime).is_empty());
            let empty = retained.provisional.by_id.load();
            let ProvisionalEntries::Flat(entries) = &**empty else {
                panic!("last close retained a shared map");
            };
            assert_eq!(entries.capacity(), 0);
            assert_eq!(handle.started.load(Ordering::SeqCst), 2);
        }
        assert!(session.destroy().await);
    }

    #[derive(Default)]
    struct PausedStat {
        armed: AtomicBool,
        observed: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    /// Counts every descriptor the session opens through `open_flags` and
    /// every successful close of one.
    #[derive(Clone)]
    struct CountingOpenDriver {
        backing: MemoryFs,
        opens: Arc<AtomicU64>,
        closes: Arc<AtomicU64>,
        /// When set, every opener waits here until this many are opening,
        /// so all of them reach the retained table with their own descriptor.
        gate: Option<Arc<tokio::sync::Barrier>>,
        validating: Option<Arc<tokio::sync::Notify>>,
        observation: Option<Arc<PausedStat>>,
        pause_write: Option<Arc<PausedWrite>>,
    }

    impl CountingOpenDriver {
        fn new(gate: Option<usize>) -> Self {
            Self {
                backing: MemoryFs::new(MemoryOptions::default()),
                opens: Arc::default(),
                closes: Arc::default(),
                gate: gate.map(|callers| Arc::new(tokio::sync::Barrier::new(callers))),
                validating: None,
                observation: None,
                pause_write: None,
            }
        }

        fn open_now(&self) -> u64 {
            self.opens.load(Ordering::SeqCst) - self.closes.load(Ordering::SeqCst)
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum WriteStep {
        Validate,
        Write,
        Sync,
        Close,
    }

    struct PausedWrite {
        step: WriteStep,
        reached: Arc<tokio::sync::Notify>,
        resume: Arc<tokio::sync::Notify>,
    }

    struct CountingOpenHandle {
        pause_write: Option<Arc<PausedWrite>>,
        inner: Arc<dyn FileHandle>,
        closes: Arc<AtomicU64>,
    }

    #[async_trait::async_trait]
    impl FileHandle for CountingOpenHandle {
        async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> FsResult<usize> {
            self.inner.read(buffer, position).await
        }

        async fn write(&self, buffer: &[u8], position: Option<u64>) -> FsResult<usize> {
            if let Some(pause) = &self.pause_write
                && pause.step == WriteStep::Write
            {
                pause.reached.notify_one();
                std::future::pending::<()>().await;
            }
            self.inner.write(buffer, position).await
        }

        async fn sync(&self) -> FsResult<()> {
            if let Some(pause) = &self.pause_write
                && pause.step == WriteStep::Sync
            {
                pause.reached.notify_one();
                std::future::pending::<()>().await;
            }
            self.inner.sync().await
        }

        async fn stat(&self) -> FsResult<mount_rs_core::Stats> {
            self.inner.stat().await
        }

        async fn truncate(&self, length: u64) -> FsResult<()> {
            self.inner.truncate(length).await
        }

        async fn close(&self) -> FsResult<()> {
            if let Some(pause) = &self.pause_write
                && pause.step == WriteStep::Close
            {
                pause.reached.notify_one();
                pause.resume.notified().await;
            }
            self.inner.close().await?;
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl FsDriver for CountingOpenDriver {
        fn supports_detached_handle_attributes(&self) -> bool {
            // Validation tests specifically pause in the opaque driver's path stat.
            self.validating.is_none() && self.backing.supports_detached_handle_attributes()
        }

        fn capabilities(&self) -> mount_rs_core::Capabilities {
            self.backing.capabilities()
        }

        async fn stat(&self, path: &str) -> FsResult<mount_rs_core::Stats> {
            if let Some(checking) = &self.validating {
                checking.notify_one();
                std::future::pending::<()>().await;
            }
            let stats = self.backing.stat(path).await?;
            if let Some(pause) = &self.observation
                && pause.armed.swap(false, Ordering::SeqCst)
            {
                pause.observed.notify_one();
                pause.resume.notified().await;
            }
            Ok(stats)
        }

        async fn readdir(&self, path: &str) -> FsResult<Vec<mount_rs_core::DirEntry>> {
            self.backing.readdir(path).await
        }

        async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
            self.backing.open(path, flags, mode).await
        }

        async fn open_flags(
            &self,
            path: &str,
            flags: OpenFlags,
            mode: u32,
        ) -> FsResult<Arc<dyn FileHandle>> {
            let inner = self.backing.open_flags(path, flags, mode).await?;
            self.opens.fetch_add(1, Ordering::SeqCst);
            let handle = Arc::new(CountingOpenHandle {
                pause_write: self.pause_write.clone(),
                inner,
                closes: Arc::clone(&self.closes),
            });
            match &self.gate {
                Some(gate) => {
                    gate.wait().await;
                }
                None => tokio::task::yield_now().await,
            }
            Ok(handle)
        }
    }

    mod lifetime;

    async fn counting_session(
        gate: Option<usize>,
        files: usize,
    ) -> (Nfs3Session, CountingOpenDriver, Vec<(HandleEntry, String)>) {
        let driver = CountingOpenDriver::new(gate);
        let mut entries = Vec::with_capacity(files);
        for index in 0..files {
            let path = format!("/file-{index}");
            driver.backing.write_file(&path, b"data").await.unwrap();
            entries.push(path);
        }
        let session = Nfs3Session::new(driver.clone(), NfsSessionOptions::default());
        let mut bound = Vec::with_capacity(files);
        for path in entries {
            let stats = driver.backing.stat(&path).await.unwrap();
            bound.push((session.handles.bind(&path, &stats), path));
        }
        (session, driver, bound)
    }

    /// However many callers race to retain a descriptor for one new
    /// filehandle, each having opened its own, the table ends with exactly
    /// one descriptor open and one pin: every loser closes what it opened
    /// and is handed the winner's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_retains_of_one_handle_keep_one_descriptor_and_one_pin() {
        const CALLERS: usize = 16;
        for _round in 0..100 {
            let (session, driver, entries) = counting_session(Some(CALLERS), 1).await;
            let (entry, path) = entries.into_iter().next().unwrap();
            let callers = (0..CALLERS)
                .map(|_| {
                    let session = session.clone();
                    let entry = entry.clone();
                    let path = path.clone();
                    tokio::spawn(async move { session.ensure_retained_handle(&entry, &path).await })
                })
                .collect::<Vec<_>>();
            let mut handles = Vec::with_capacity(CALLERS);
            for caller in callers {
                handles.push(caller.await.unwrap().expect("retain succeeds"));
            }
            // The gate made every caller open before any could insert.
            assert_eq!(driver.opens.load(Ordering::SeqCst), CALLERS as u64);
            assert_eq!(driver.open_now(), 1, "losers closed their descriptors");
            let retained = session.retained_handle(entry.id).expect("retained");
            assert!(
                handles.iter().all(|handle| Arc::ptr_eq(handle, &retained)),
                "every caller is handed the one retained descriptor"
            );
            assert_eq!(session.retained_handles.by_id.load().len(), 1);

            // Exactly one pin: a nameless entry is retired by the unpin that
            // takes its count from one to zero, and by no other.
            session.handles.orphan(&path).expect("orphaned entry");
            assert!(session.handles.entry(entry.id).is_some());
            session.handles.unpin(entry.id);
            assert!(session.handles.entry(entry.id).is_none(), "exactly one pin");

            assert!(session.destroy().await);
            assert_eq!(driver.open_now(), 0);
            assert_eq!(driver.opens.load(Ordering::SeqCst), CALLERS as u64);
        }
    }

    /// A retain racing `destroy` either lands before destroy's walk and is
    /// closed by it, or is refused and closes its own descriptor. Once
    /// destroy reports success nothing is open and nothing can be retained.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn retain_racing_destroy_leaves_no_descriptor_open() {
        const FILES: usize = 8;
        const CALLERS_PER_FILE: usize = 3;
        for round in 0..200_usize {
            let (session, driver, entries) = counting_session(None, FILES).await;
            let callers = entries
                .iter()
                .flat_map(|pair| std::iter::repeat_n(pair.clone(), CALLERS_PER_FILE))
                .map(|(entry, path)| {
                    let session = session.clone();
                    tokio::spawn(async move { session.ensure_retained_handle(&entry, &path).await })
                })
                .collect::<Vec<_>>();
            let destroyer = {
                let session = session.clone();
                tokio::spawn(async move {
                    for _ in 0..round % 7 {
                        tokio::task::yield_now().await;
                    }
                    // A fast lookup may still hold the previous registry
                    // snapshot. Use the server's bounded reader drain so a
                    // busy reader cannot be mistaken for a failed close.
                    session
                        .destroy_with_reader_grace(Some(Duration::from_secs(5)))
                        .await
                })
            };
            let mut retained = 0_usize;
            for caller in callers {
                match caller.await.unwrap() {
                    Ok(_) => retained += 1,
                    Err(error) => assert_eq!(error.code, ErrorCode::Estale),
                }
            }
            assert!(destroyer.await.unwrap(), "every close succeeds");
            assert!(session.retained_handles.all_closed());
            assert_eq!(
                driver.open_now(),
                0,
                "round {round}: {retained} retains succeeded, opens {}",
                driver.opens.load(Ordering::SeqCst)
            );
            // A destroyed session refuses a late retain without opening.
            let opens = driver.opens.load(Ordering::SeqCst);
            let (entry, path) = &entries[0];
            assert!(session.ensure_retained_handle(entry, path).await.is_err());
            assert_eq!(driver.opens.load(Ordering::SeqCst), opens);
            assert!(session.retained_handles.all_closed());
            assert!(session.destroy().await);
        }
    }
}

#[cfg(test)]
mod live_observation_tests;

#[cfg(test)]
mod writer_timing;
