//! One-Partition session routing with a fresh catalog authorization check.

use mount_rs_core::diagnostics::profile::{Event, Span};
use mount_rs_core::turn_cell::TurnCell;
use mount_rs_core::turn_gate::TurnLock;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwapOption;
use mount_rs_core::driver::CreateEntryRequest;
use mount_rs_core::{FileHandle, FsDriver, MkdirOptions, Stats};
use mount_rs_remote_protocol::binary::{IoRequest, IoResult};
use mount_rs_remote_protocol::inline::{self, OpenReadResult};
use mount_rs_remote_protocol::{
    MAX_SESSION_HANDLES as HANDLE_LIMIT, Operation, OperationName, WireError,
};
use serde_json::Value;

use crate::auth::MatchingGrants;
use crate::catalog::{CatalogSnapshot, CatalogStore, Permission};
use crate::request_metadata::{AuditRecord, policy_matches, write_audit};

mod coordinator;
mod exclusive;
use exclusive::{RegisteredDrive, SessionAccess};

#[derive(Debug, Clone)]
pub struct SessionIdentity {
    pub partition_id: String,
    pub policy_id: String,
    pub issuer: String,
    pub subject: String,
    pub signing_algorithm: String,
    pub claims: Value,
    pub expires_at: i64,
}

type ProvisionedViews = TurnLock<BTreeMap<String, (u64, Arc<RegisteredDrive>)>>;

/// One session's open handles, with lock-free slot operations. A handle lives in
/// the slot its id selects, so a lookup is one atomic load and an id check.
/// Ids only grow and are never reused; an id whose slot is still held by an
/// older handle is skipped.
///
/// An insert publishes its entry and then re-reads `closed` and `revision`;
/// `close_all` and `refresh_revision` set those and then sweep the slots.
/// One side therefore always sees the other. An entry leaves its slot by one
/// atomic swap, and only the caller whose swap removed it closes the handle.
#[derive(Default)]
pub struct SessionHandles {
    worker: OnceLock<coordinator::WorkerSession>,
    // Native provisioned views hold repository pins only for the active session.
    provisioned_views: OnceLock<ProvisionedViews>,
    /// The last id handed out.
    next: AtomicU64,
    /// Handles admitted: published entries plus inserts still publishing.
    len: AtomicUsize,
    closed: AtomicBool,
    /// The catalog revision plus one; zero until the first refresh.
    revision: AtomicU64,
    /// Allocated by the first insert, so a session that opens no handle
    /// needs no slot table.
    slots: OnceLock<Box<[ArcSwapOption<Entry>]>>,
    /// Only cancellation and session teardown touch this list. A removed
    /// handle is no longer visible to a sweep of the slots.
    interrupted: TurnCell<Vec<CloseWork>>,
    /// Most connections never request a single-host Drive.
    exclusive: OnceLock<Box<SessionAccess>>,
}

// Charge capacity before a provider can create or truncate a file. A
// cancelled or failed open returns the charge until a published slot owns it.
struct OpenReservation<'a> {
    count: &'a AtomicUsize,
    published: bool,
}

impl Drop for OpenReservation<'_> {
    fn drop(&mut self) {
        if !self.published {
            self.count.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

type CloseWork = std::pin::Pin<Box<dyn Future<Output = mount_rs_core::Result<()>> + Send>>;

struct PendingClose<'a> {
    session: &'a SessionHandles,
    work: Option<CloseWork>,
}

impl Drop for PendingClose<'_> {
    fn drop(&mut self) {
        if let Some(work) = self.work.take() {
            // Disconnect joins all stream tasks before the final close_all.
            // Resume the very same future, including any unstarted tail
            // of a revision sweep. A second close need not be idempotent.
            self.session.closed.store(true, Ordering::SeqCst);
            if !std::thread::panicking() {
                self.session.interrupted.lock_recovered().push(work);
            } else {
                self.session.close_failed();
            }
        }
    }
}

struct Entry {
    id: u64,
    drive: String,
    revision: u64,
    handle: Arc<dyn FileHandle>,
}

type Slot = ArcSwapOption<Entry>;

fn stored_revision(revision: u64) -> u64 {
    revision.saturating_add(1)
}

fn slot_of(slots: &[Slot], id: u64) -> &Slot {
    &slots[(id % slots.len() as u64) as usize]
}

/// Empties `slot` if it still holds exactly the entry `seen`. True only for
/// the one caller whose swap removed it.
fn take_seen(slot: &Slot, seen: &arc_swap::Guard<Option<Arc<Entry>>>) -> bool {
    let Some(expected) = seen.as_ref() else {
        return false;
    };
    slot.compare_and_swap(seen, None)
        .as_ref()
        .is_some_and(|held| Arc::ptr_eq(held, expected))
}

fn handle_matches(
    stored_drive: &str,
    requested_drive: &str,
    stored_revision: u64,
    requested_revision: u64,
) -> bool {
    stored_drive == requested_drive && stored_revision == requested_revision
}

fn permission_allows(granted: Permission, required: mount_rs_remote_protocol::Permission) -> bool {
    granted == Permission::Write || required == mount_rs_remote_protocol::Permission::Read
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandleRejection {
    Closed,
    Stale,
    Full,
}
impl HandleRejection {
    fn code(self) -> &'static str {
        match self {
            Self::Closed => "EBADF",
            Self::Stale => "ESTALE",
            Self::Full => "EMFILE",
        }
    }
}

fn admit_handle(
    closed: bool,
    current: Option<u64>,
    revision: u64,
    count: usize,
    next: u64,
) -> Result<u64, HandleRejection> {
    if closed {
        return Err(HandleRejection::Closed);
    }
    if current != Some(revision) {
        return Err(HandleRejection::Stale);
    }
    if count >= HANDLE_LIMIT {
        return Err(HandleRejection::Full);
    }
    next.checked_add(1).ok_or(HandleRejection::Full)
}

impl SessionHandles {
    async fn finish(&self, work: CloseWork) -> mount_rs_core::Result<()> {
        let mut pending = PendingClose {
            session: self,
            work: Some(work),
        };
        let result = pending.work.as_mut().expect("new close").await;
        pending.work = None;
        if result.is_err() {
            self.close_failed();
        }
        result
    }

    async fn close_handle(&self, handle: Arc<dyn FileHandle>) -> mount_rs_core::Result<()> {
        self.finish(Box::pin(async move { handle.close().await }))
            .await
    }

    fn close_removed(handles: Vec<Arc<dyn FileHandle>>) -> CloseWork {
        Box::pin(async move {
            let mut result = Ok(());
            for handle in handles {
                // A failure bars an exclusive handoff. Still close the tail.
                result = result.and(handle.close().await);
            }
            result
        })
    }

    fn current_revision(&self) -> Option<u64> {
        self.revision.load(Ordering::SeqCst).checked_sub(1)
    }

    async fn insert(
        &self,
        drive: &str,
        revision: u64,
        handle: Arc<dyn FileHandle>,
    ) -> Result<u64, WireError> {
        self.insert_reserved(drive, revision, handle, None).await
    }

    async fn insert_reserved(
        &self,
        drive: &str,
        revision: u64,
        handle: Arc<dyn FileHandle>,
        reservation: Option<OpenReservation<'_>>,
    ) -> Result<u64, WireError> {
        let admission = match reservation {
            Some(slot) => Ok(slot),
            None => self.reserve(revision),
        };
        match admission
            .map_err(|reason| (reason, true))
            .and_then(|slot| self.publish(drive, revision, &handle, slot))
        {
            Ok(id) => Ok(id),
            Err((reason, close)) => {
                if close {
                    let _ = self.close_handle(handle).await;
                }
                Err(error(reason.code()))
            }
        }
    }

    fn reserve(&self, revision: u64) -> Result<OpenReservation<'_>, HandleRejection> {
        admit_handle(
            self.closed.load(Ordering::SeqCst),
            self.current_revision(),
            revision,
            self.len.load(Ordering::SeqCst),
            self.next.load(Ordering::SeqCst),
        )?;
        if self.len.fetch_add(1, Ordering::SeqCst) >= HANDLE_LIMIT {
            self.len.fetch_sub(1, Ordering::SeqCst);
            return Err(HandleRejection::Full);
        }
        Ok(OpenReservation {
            count: &self.len,
            published: false,
        })
    }

    /// Publishes `handle` under a new id. On rejection the flag says whether
    /// the caller still owns the handle and must close it; it is false when a
    /// concurrent `close_all` or revision change already took and closed it.
    fn publish(
        &self,
        drive: &str,
        revision: u64,
        handle: &Arc<dyn FileHandle>,
        mut reservation: OpenReservation<'_>,
    ) -> Result<u64, (HandleRejection, bool)> {
        let slots = self
            .slots
            .get_or_init(|| (0..HANDLE_LIMIT).map(|_| Slot::empty()).collect());
        // Fewer handles than slots are admitted, so a free slot exists.
        let (id, slot, entry) = loop {
            let Ok(previous) = self
                .next
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |next| {
                    next.checked_add(1)
                })
            else {
                return Err((HandleRejection::Full, true));
            };
            let id = previous + 1;
            let slot = slot_of(slots, id);
            let current = slot.load();
            if current.is_some() {
                continue;
            }
            let entry = Arc::new(Entry {
                id,
                drive: drive.to_owned(),
                revision,
                handle: Arc::clone(handle),
            });
            if slot
                .compare_and_swap(&current, Some(Arc::clone(&entry)))
                .is_none()
            {
                reservation.published = true;
                break (id, slot, entry);
            }
        };
        // Published. A shutdown or revision change that began before this
        // point may have swept past the slot already, so look again.
        let reason = if self.closed.load(Ordering::SeqCst) {
            HandleRejection::Closed
        } else if self.revision.load(Ordering::SeqCst) != stored_revision(revision) {
            HandleRejection::Stale
        } else {
            return Ok(id);
        };
        let current = slot.load();
        let mine = current
            .as_ref()
            .is_some_and(|held| Arc::ptr_eq(held, &entry))
            && take_seen(slot, &current);
        if mine {
            self.len.fetch_sub(1, Ordering::SeqCst);
        }
        Err((reason, mine))
    }

    /// The handle `id` names, if it was opened on `drive` at `revision`.
    /// With `remove`, also takes it out of the table; `None` then means
    /// another caller removed it first.
    fn lookup(
        &self,
        id: u64,
        drive: &str,
        revision: u64,
        remove: bool,
    ) -> Option<Arc<dyn FileHandle>> {
        let slot = slot_of(self.slots.get()?, id);
        let current = slot.load();
        let entry = current.as_ref()?;
        if entry.id != id || !handle_matches(&entry.drive, drive, entry.revision, revision) {
            return None;
        }
        let handle = Arc::clone(&entry.handle);
        if remove {
            if !take_seen(slot, &current) {
                return None;
            }
            self.len.fetch_sub(1, Ordering::SeqCst);
        }
        Some(handle)
    }

    /// Removes every entry older than `revision` (all of them for `None`)
    /// and returns the handles this caller removed.
    fn sweep(&self, older_than: Option<u64>) -> Vec<Arc<dyn FileHandle>> {
        let mut removed = Vec::new();
        let Some(slots) = self.slots.get() else {
            return removed;
        };
        for slot in slots.iter() {
            let current = slot.load();
            let Some(entry) = current.as_ref() else {
                continue;
            };
            if older_than.is_some_and(|revision| entry.revision >= revision) {
                continue;
            }
            if take_seen(slot, &current) {
                self.len.fetch_sub(1, Ordering::SeqCst);
                removed.push(Arc::clone(&entry.handle));
            }
        }
        removed
    }

    async fn refresh_revision(&self, revision: u64) {
        let stored = stored_revision(revision);
        // The common case, an unchanged revision, is one load and no write.
        if self.closed.load(Ordering::SeqCst) || self.revision.load(Ordering::SeqCst) >= stored {
            return;
        }
        if self.revision.fetch_max(stored, Ordering::SeqCst) >= stored {
            return;
        }
        // An exclusive client must remount after a catalog change. Draining
        // the whole session also releases a revoked owner's reservation.
        if let Some(session) = self.exclusive.get()
            && session.revision < revision
        {
            self.close_all().await;
            return;
        }
        let stale = self.sweep(Some(revision));
        if let Some(views) = self.provisioned_views.get() {
            views.lock().await.retain(|_, (seen, _)| *seen >= revision);
        }
        if !stale.is_empty() {
            let _ = self.finish(Self::close_removed(stale)).await;
        }
    }

    pub(crate) async fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn close_failed(&self) {
        if let Some(session) = self.exclusive.get() {
            session.quarantine();
        }
    }

    /// Stop new requests before deciding how to drain outstanding streams.
    pub(crate) fn disconnect(&self) -> bool {
        self.closed.store(true, Ordering::SeqCst);
        // Also cover the first handshake between publishing the ownership
        // token and recording its writer for the final flush.
        self.exclusive.get().is_some()
    }

    /// Permanently retire this session. An exclusive Drive is available for
    /// handoff only after in-flight operations, closes and final sync finish.
    pub async fn close_all(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(views) = self.provisioned_views.get() {
            views.lock().await.clear();
        }
        if let Some(session) = self.exclusive.get() {
            let _drain = session.drain.write().await;
            self.close_entries().await;
            session.release(self).await;
        } else {
            self.close_entries().await;
        }
    }

    async fn close_entries(&self) {
        let mut interrupted = std::mem::take(&mut *self.interrupted.lock_recovered());
        let removed = self.sweep(None);
        if !removed.is_empty() {
            interrupted.push(Self::close_removed(removed));
        }
        if interrupted.is_empty() {
            return;
        }
        // Interrupted closes may already hold driver gates that others
        // need. Drive them and the fresh sweep together. On cancellation
        // retain only unfinished jobs, with no nesting of sweep futures.
        let mut pending: Vec<_> = interrupted
            .into_iter()
            .map(|work| PendingClose {
                session: self,
                work: Some(work),
            })
            .collect();
        std::future::poll_fn(|cx| {
            pending.retain_mut(|job| {
                let result = job.work.as_mut().expect("pending close").as_mut().poll(cx);
                let std::task::Poll::Ready(outcome) = result else {
                    return true;
                };
                if outcome.is_err() {
                    self.close_failed();
                }
                job.work = None;
                false
            });
            if pending.is_empty() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }

    async fn open_read(
        &self,
        drive: &str,
        revision: u64,
        handle: Arc<dyn FileHandle>,
    ) -> Result<Value, WireError> {
        // Register before the first read. The usual handle limit, revision
        // sweep and session teardown also cover a stalled or cancelled read.
        let id = self.insert(drive, revision, Arc::clone(&handle)).await?;
        let prefix = read_prefix(handle.as_ref()).await;
        let keep = matches!(prefix, Ok((_, false)));
        let current = self
            .lookup(id, drive, revision, !keep)
            .ok_or_else(|| error("EBADF"))?;
        if !keep {
            self.close_handle(current).await.map_err(fs_error)?;
        }
        let (data, eof) = prefix?;
        let data_base64 = inline::encode(&data).map_err(|_| error("EIO"))?;
        let result = if eof {
            OpenReadResult::Complete(data_base64)
        } else {
            OpenReadResult::More {
                handle: std::num::NonZeroU64::new(id).ok_or_else(|| error("EIO"))?,
                data_base64,
            }
        };
        Ok(open_read_value(result))
    }
}

// Converting a serializable string through to_value copies it. Move the
// encoded prefix into the response, retaining the protocol's exact shape.
fn open_read_value(result: OpenReadResult) -> Value {
    match result {
        OpenReadResult::Complete(data) => {
            let mut value = Value::Object(Default::default());
            value["complete"] = Value::String(data);
            value
        }
        OpenReadResult::More {
            handle,
            data_base64,
        } => {
            let mut value = serde_json::json!({"more":{"handle":handle}});
            value["more"]["data_base64"] = Value::String(data_base64);
            value
        }
    }
}

async fn read_prefix(handle: &dyn FileHandle) -> Result<(Vec<u8>, bool), WireError> {
    // A continuation must read the same version as this first frame.
    handle.pin_read_version().await.map_err(fs_error)?;
    // A short read does not imply EOF. Allow one follow-up to confirm it,
    // then give the client the same handle and the exact bytes read so far.
    let mut data = vec![0; inline::MAX_BYTES];
    let mut used = 0;
    for _ in 0..2 {
        let count = handle
            .read(&mut data[used..], Some(used as u64))
            .await
            .map_err(fs_error)?;
        if count > data.len() - used {
            return Err(error("EIO"));
        }
        if count == 0 {
            data.truncate(used);
            return Ok((data, true));
        }
        used += count;
        if used == data.len() {
            break;
        }
    }
    data.truncate(used);
    Ok((data, false))
}

#[derive(Clone, Copy)]
enum PayloadMode<'a> {
    Json,
    Read {
        handle: u64,
        position: Option<u64>,
        length: usize,
    },
    Write {
        handle: u64,
        position: Option<u64>,
        data: &'a [u8],
    },
}

/// One ordered list of candidate grant IDs per (partition, drive). Keep
/// the source Arc so even an out-of-band edit with the same revision must
/// select a different index. Claims and permissions are never cached.
struct GrantIndex {
    snapshot: Arc<CatalogSnapshot>,
    by_drive: BTreeMap<String, BTreeMap<String, Vec<Arc<str>>>>,
}

impl GrantIndex {
    fn new(snapshot: &Arc<CatalogSnapshot>) -> Self {
        let mut index = Self {
            snapshot: snapshot.clone(),
            by_drive: BTreeMap::new(),
        };
        // BTreeMap iteration preserves the order used in audit records.
        for (id, grant) in &snapshot.grants {
            let id = Arc::<str>::from(id.as_str());
            let partition = index
                .by_drive
                .entry(grant.partition_id.clone())
                .or_default();
            for drive in grant.drives.keys() {
                partition.entry(drive.clone()).or_default().push(id.clone());
            }
        }
        index
    }

    fn candidates(&self, partition: &str, drive: &str) -> &[Arc<str>] {
        self.by_drive
            .get(partition)
            .and_then(|p| p.get(drive))
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

pub struct DriveDispatcher {
    coordinators: coordinator::Routes,
    catalog: Arc<dyn CatalogStore>,
    grant_index: ArcSwapOption<GrantIndex>,
    drives: BTreeMap<String, BTreeMap<String, RegisteredDrive>>,
    has_exclusive: bool,
    definitions: BTreeMap<String, BTreeMap<String, Value>>,
    provisioned_repositories: coordinator::Routes,
}

impl DriveDispatcher {
    #[must_use]
    pub fn new(catalog: Arc<dyn CatalogStore>) -> Self {
        Self {
            catalog,
            grant_index: ArcSwapOption::empty(),
            drives: BTreeMap::new(),
            coordinators: BTreeMap::new(),
            has_exclusive: false,
            definitions: BTreeMap::new(),
            provisioned_repositories: BTreeMap::new(),
        }
    }

    async fn provisioned_view(
        &self,
        catalog: &CatalogSnapshot,
        partition: &str,
        drive: &str,
        handles: &SessionHandles,
    ) -> Result<Arc<RegisteredDrive>, WireError> {
        const MAX_PROVISIONED_VIEWS: usize = 16;
        let definition = &catalog
            .partitions
            .get(partition)
            .and_then(|p| p.drives.get(drive))
            .ok_or_else(|| error("EACCES"))?
            .driver;
        let service = definition["repository"]
            .as_str()
            .and_then(|repository| {
                self.provisioned_repositories
                    .get(partition)?
                    .get(repository)
            })
            .ok_or_else(|| error("EACCES"))?;
        if definition["mount_revision"].as_u64().is_none() {
            return Err(error("EACCES"));
        }
        let mut views = handles
            .provisioned_views
            .get_or_init(Default::default)
            .lock()
            .await;
        if handles.closed.load(Ordering::SeqCst)
            || handles.revision.load(Ordering::SeqCst) != stored_revision(catalog.revision)
        {
            return Err(error("ESTALE"));
        }
        if let Some((revision, registered)) = views.get(drive)
            && *revision == catalog.revision
        {
            return Ok(registered.clone());
        }
        views.retain(|_, (seen, _)| *seen >= catalog.revision);
        if views.len() >= MAX_PROVISIONED_VIEWS {
            return Err(error("EAGAIN"));
        }
        // Do not keep a newly opened pin if a parallel request retired this session
        // or observed a newer authorization policy while the view was opening.
        let driver = service.provisioned_view(catalog, drive).await?;
        if handles.closed.load(Ordering::SeqCst)
            || handles.revision.load(Ordering::SeqCst) != stored_revision(catalog.revision)
        {
            return Err(error("ESTALE"));
        }
        let registered = Arc::new(RegisteredDrive::new(driver));
        views.insert(drive.into(), (catalog.revision, registered.clone()));
        Ok(registered)
    }

    pub(crate) fn uses_catalog(&self, catalog: &Arc<dyn CatalogStore>) -> bool {
        Arc::ptr_eq(&self.catalog, catalog)
    }

    pub(crate) fn registered(&self, partition_id: &str, drive_id: &str) -> bool {
        self.drives
            .get(partition_id)
            .is_some_and(|drives| drives.contains_key(drive_id))
            || self
                .coordinators
                .get(partition_id)
                .is_some_and(|drives| drives.contains_key(drive_id))
    }

    fn index_for(&self, catalog: &Arc<CatalogSnapshot>) -> Option<Arc<GrantIndex>> {
        // A provider that returns a new owned snapshot on every load
        // cannot amortize a reverse index. Scan small catalogs directly.
        if catalog.grants.len() < 16 || Arc::strong_count(catalog) == 1 {
            return None;
        }
        let cached = self.grant_index.load_full();
        if let Some(index) = cached.as_ref()
            && Arc::ptr_eq(&index.snapshot, catalog)
        {
            return cached;
        }
        let index = Arc::new(GrantIndex::new(catalog));
        // Keep this request's own index even if another catalog won a
        // concurrent refresh. Never substitute another request's grants.
        self.grant_index
            .compare_and_swap(&cached, Some(index.clone()));
        Some(index)
    }

    pub fn register(
        &mut self,
        partition_id: &str,
        drive_id: &str,
        driver: Arc<dyn FsDriver>,
    ) -> Result<(), &'static str> {
        if self.has_exclusive
            && self
                .drives
                .values()
                .flat_map(BTreeMap::values)
                .any(|entry| entry.exclusive() && Arc::ptr_eq(&entry.driver, &driver))
        {
            return Err("exclusive Drive already registered");
        }
        if self.registered(partition_id, drive_id) {
            return Err("duplicate Drive registration");
        }
        let partition = self.drives.entry(partition_id.to_owned()).or_default();
        partition.insert(drive_id.to_owned(), RegisteredDrive::new(driver));
        Ok(())
    }

    pub fn register_definition(
        &mut self,
        partition_id: &str,
        drive_id: &str,
        definition: Value,
        driver: Arc<dyn FsDriver>,
    ) -> Result<(), &'static str> {
        self.register(partition_id, drive_id, driver)?;
        self.definitions
            .entry(partition_id.to_owned())
            .or_default()
            .insert(drive_id.to_owned(), definition);
        Ok(())
    }

    pub async fn renewal_matches(&self, current: &SessionIdentity, next: &SessionIdentity) -> bool {
        let Ok(catalog) = self.catalog.load_shared_current().await else {
            return false;
        };
        catalog
            .grants
            .values()
            .filter(|g| g.partition_id == current.partition_id && g.policy_id == current.policy_id)
            .flat_map(|g| g.claim_conditions.keys())
            .all(|pointer| {
                crate::request_metadata::claim_pointer(&current.claims, pointer)
                    == crate::request_metadata::claim_pointer(&next.claims, pointer)
            })
    }

    pub async fn dispatch(
        &self,
        identity: &SessionIdentity,
        drive_id: &str,
        operation: &Operation,
    ) -> Result<Value, WireError> {
        let handles = SessionHandles::default();
        let result = self
            .dispatch_with_handles(identity, drive_id, operation, &handles)
            .await;
        handles.close_all().await;
        result
    }

    pub async fn dispatch_with_handles(
        &self,
        identity: &SessionIdentity,
        drive_id: &str,
        operation: &Operation,
        handles: &SessionHandles,
    ) -> Result<Value, WireError> {
        self.dispatch_request(identity, drive_id, operation, handles, 0)
            .await
    }

    pub async fn dispatch_request(
        &self,
        identity: &SessionIdentity,
        drive_id: &str,
        operation: &Operation,
        handles: &SessionHandles,
        request_id: u64,
    ) -> Result<Value, WireError> {
        self.dispatch_mode(
            identity,
            drive_id,
            operation,
            handles,
            request_id,
            PayloadMode::Json,
            &mut None,
        )
        .await
    }

    pub async fn dispatch_io<D: AsRef<str>>(
        &self,
        identity: &SessionIdentity,
        request: &IoRequest<D>,
        handles: &SessionHandles,
        request_id: u64,
        length: usize,
        data: Option<&[u8]>,
    ) -> Result<IoResult, WireError> {
        let operation = Operation {
            name: if data.is_some() {
                OperationName::HandleWrite
            } else {
                OperationName::HandleRead
            },
            body: Value::Null,
        };
        let mut output = None;
        let mode = match data {
            Some(data) => PayloadMode::Write {
                handle: request.handle,
                position: request.position,
                data,
            },
            None => PayloadMode::Read {
                handle: request.handle,
                position: request.position,
                length,
            },
        };
        self.dispatch_mode(
            identity,
            request.drive_id.as_ref(),
            &operation,
            handles,
            request_id,
            mode,
            &mut output,
        )
        .await?;
        output.ok_or_else(|| error("EIO"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_mode(
        &self,
        identity: &SessionIdentity,
        drive_id: &str,
        operation: &Operation,
        handles: &SessionHandles,
        request_id: u64,
        mode: PayloadMode<'_>,
        raw_output: &mut Option<IoResult>,
    ) -> Result<Value, WireError> {
        let _dispatch_profile = Span::new(Event::Dispatch);
        let authorization_profile = Span::new(Event::Authorization);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| error("EIO"))?
            .as_secs() as i64;
        if now >= identity.expires_at {
            handles.close_all().await;
            return Err(error("EACCES"));
        }
        let catalog = match self.catalog.load_shared_current().await {
            Ok(catalog) => catalog,
            Err(_) => {
                handles.close_all().await;
                return Err(error("EACCES"));
            }
        };
        handles.refresh_revision(catalog.revision).await;
        let policy = catalog
            .issuer_policies
            .get(&identity.policy_id)
            .ok_or_else(|| error("EACCES"))?;
        if !policy_matches(policy, identity) {
            return Err(error("EACCES"));
        }
        let index = self.index_for(&catalog);
        let grants = MatchingGrants {
            catalog: &catalog,
            policy_id: &identity.policy_id,
            claims: &identity.claims,
            partition_id: &identity.partition_id,
            drive_id,
            candidates: index
                .as_ref()
                .map(|i| i.candidates(&identity.partition_id, drive_id)),
        };
        let permission = grants.permission().ok_or_else(|| error("EACCES"))?;
        if !permission_allows(permission, operation.required_permission()) {
            return Err(error("EACCES"));
        }
        if let Some(definition) = self
            .definitions
            .get(identity.partition_id.as_str())
            .and_then(|partition| partition.get(drive_id))
            && catalog
                .partitions
                .get(&identity.partition_id)
                .and_then(|p| p.drives.get(drive_id))
                .is_none_or(|d| d.driver != *definition)
        {
            return Err(error("ESTALE"));
        }
        if let Some(session) = handles.exclusive.get()
            && session.revision != catalog.revision
        {
            return Err(error("ESTALE"));
        }
        let audit = |result: &Result<Value, WireError>| {
            if request_id != 0 {
                let _audit_profile = Span::new(Event::Audit);
                let record = AuditRecord {
                    event: "remote_access",
                    partition_id: &identity.partition_id,
                    drive_id,
                    grant_ids: grants,
                    operation: operation.name,
                    request_id,
                    workspace_io: (operation.name == OperationName::WorkspaceIo && result.is_ok())
                        .then(|| {
                            let items = operation
                                .body
                                .as_array()
                                .expect("validated workspace batch");
                            let writes = items.iter().filter(|item| item["op"] == "write").count();
                            crate::request_metadata::WorkspaceIoCounts {
                                writes,
                                closes: items.len() - writes,
                            }
                        }),
                    outcome: result
                        .as_ref()
                        .map(|_| "ok")
                        .unwrap_or_else(|error| &error.code),
                };
                write_audit(&mut std::io::stderr().lock(), &record)
                    .expect("remote audit output failed");
            }
        };
        if matches!(
            operation.name,
            OperationName::BranchControl | OperationName::BranchWorker
        ) {
            drop(authorization_profile);
            let result = self
                .coordinate(&catalog, identity, drive_id, operation, handles)
                .await;
            audit(&result);
            return result;
        }
        let provisioned;
        let registered = if let Some(registered) = self
            .drives
            .get(identity.partition_id.as_str())
            .and_then(|partition| partition.get(drive_id))
        {
            registered
        } else {
            if operation.required_permission() == mount_rs_remote_protocol::Permission::Write {
                return Err(error("EACCES"));
            }
            provisioned = self
                .provisioned_view(&catalog, &identity.partition_id, drive_id, handles)
                .await?;
            &provisioned
        };
        if operation.name == OperationName::ReleaseSession && !operation.body.is_null() {
            return Err(error("EINVAL"));
        }
        let admission =
            registered.admit(handles, identity, catalog.revision, permission, operation)?;
        let driver = &registered.driver;
        drop(authorization_profile);
        if operation.name == OperationName::ReleaseSession {
            // Only an existing owner can reach this path. Drop our own read
            // guard before taking the exclusive drain. Any request admitted
            // before the seal must finish before a successor can take over.
            admission.ok_or_else(|| error("ENOTSUP"))?.complete();
            handles.close_all().await;
            let result = if handles
                .exclusive
                .get()
                .is_some_and(|session| session.released())
            {
                Ok(Value::Bool(true))
            } else {
                Err(error("EIO"))
            };
            audit(&result);
            return result;
        }
        let body = &operation.body;
        let result = async {
            match operation.name {
                OperationName::Capabilities => {
                    let mut capabilities = driver.capabilities();
                    capabilities.read_only |= permission == Permission::Read;
                    let mut value = encode(capabilities)?;
                    value["guarded_reads"] = Value::Bool(driver.supports_guarded_reads());
                    value["guarded_mutations"] = Value::Bool(driver.supports_guarded_mutations());
                    value["stable_inode_ids"] = Value::Bool(driver.stable_inode_ids());
                    value["detached_handle_attributes"] =
                        Value::Bool(driver.supports_detached_handle_attributes());
                    value["utimens"] = Value::Bool(driver.has_utimens());
                    value["inline_file_io"] = Value::Bool(driver.write_file_is_atomic());
                    if registered.exclusive() {
                        value["exclusive_session"] = Value::Bool(true);
                        if registered.workspace() {
                            value["workspace"] = Value::Bool(true);
                            value["create_entry"] = Value::Bool(true);
                            value["workspace_create"] = Value::Bool(true);
                            value["workspace_io"] = Value::Bool(true);
                            value["workspace_write_stat"] = Value::Bool(true);
                            value["workspace_set_times"] =
                                Value::Bool(driver.supports_set_times_with_stat());
                        }
                        value["clean_read_close"] = Value::Bool(driver.supports_clean_read_close());
                    }
                    Ok(value)
                }
                OperationName::GuardedRead => {
                    let request: mount_rs_core::GuardedRead =
                        serde_json::from_value(body.clone()).map_err(|_| error("EINVAL"))?;
                    validate_guarded_read(&request)?;
                    encode(driver.guarded_read(request).await.map_err(fs_error)?)
                }
                OperationName::GuardedMutation => {
                    let request: mount_rs_core::GuardedMutation =
                        serde_json::from_value(body.clone()).map_err(|_| error("EINVAL"))?;
                    validate_guarded_mutation(&request)?;
                    let reservation =
                        matches!(&request, mount_rs_core::GuardedMutation::Open { .. })
                            .then(|| handles.reserve(catalog.revision))
                            .transpose()
                            .map_err(|reason| error(reason.code()))?;
                    match driver.guarded_mutation(request).await.map_err(fs_error)? {
                        mount_rs_core::GuardedMutationResult::Applied => {
                            Ok(serde_json::json!({"kind":"applied"}))
                        }
                        mount_rs_core::GuardedMutationResult::Created(identity) => {
                            Ok(serde_json::json!({"kind":"created","identity":identity}))
                        }
                        mount_rs_core::GuardedMutationResult::Opened { handle, identity } => {
                            let id = handles
                                .insert_reserved(drive_id, catalog.revision, handle, reservation)
                                .await?;
                            Ok(serde_json::json!({"kind":"opened","identity":identity,"handle":id}))
                        }
                    }
                }
                OperationName::Stat => encode(driver.stat(path(body)?).await.map_err(fs_error)?),
                OperationName::Lstat => encode(driver.lstat(path(body)?).await.map_err(fs_error)?),
                OperationName::Statfs => {
                    encode(driver.statfs(path(body)?).await.map_err(fs_error)?)
                }
                OperationName::ReaddirBounded => {
                    let limit = number(body, "max_entries")?;
                    if limit == 0 || limit > 4096 {
                        return Err(error("EINVAL"));
                    }
                    encode(
                        driver
                            .readdir_bounded(path(body)?, limit as usize)
                            .await
                            .map_err(fs_error)?,
                    )
                }
                OperationName::Readlink => {
                    encode(driver.readlink(path(body)?).await.map_err(fs_error)?)
                }
                OperationName::OpenRead => {
                    if !driver.write_file_is_atomic() {
                        return Err(error("ENOTSUP"));
                    }
                    let handle = driver.open(path(body)?, "r", 0).await.map_err(fs_error)?;
                    handles.open_read(drive_id, catalog.revision, handle).await
                }
                OperationName::Open => {
                    let flags = body.get("flags").ok_or_else(|| error("EINVAL"))?;
                    let reservation = handles
                        .reserve(catalog.revision)
                        .map_err(|reason| error(reason.code()))?;
                    if let Some(owner) = body.get("create_owner") {
                        if !registered.workspace() {
                            return Err(error("ENOTSUP"));
                        }
                        let create = CreateEntryRequest {
                            path: path(body)?.to_owned(),
                            flags: serde_json::from_value(flags.clone())
                                .map_err(|_| error("EINVAL"))?,
                            mode: integer(body, "mode")?,
                            uid: integer(owner, "uid")?,
                            gid: integer(owner, "gid")?,
                        };
                        validate_create_flags(&create)?;
                        return encode(
                            create_workspace_entry(
                                driver.as_ref(),
                                handles,
                                drive_id,
                                catalog.revision,
                                &create,
                                reservation,
                            )
                            .await?,
                        );
                    }
                    let handle = if let Some(flags) = flags.as_str() {
                        driver
                            .open(path(body)?, flags, integer(body, "mode")?)
                            .await
                    } else {
                        let flags: mount_rs_core::OpenFlags =
                            serde_json::from_value(flags.clone()).map_err(|_| error("EINVAL"))?;
                        if !flags.has_valid_truncate_access() || (!flags.read && !flags.write) {
                            return Err(error("EINVAL"));
                        }
                        driver
                            .open_flags(path(body)?, flags, integer(body, "mode")?)
                            .await
                    }
                    .map_err(fs_error)?;
                    encode(
                        handles
                            .insert_reserved(drive_id, catalog.revision, handle, Some(reservation))
                            .await?,
                    )
                }
                OperationName::WorkspaceSetTimes => {
                    if !registered.workspace() {
                        return Err(error("ENOTSUP"));
                    }
                    #[derive(serde::Deserialize)]
                    struct Times {
                        target: mount_rs_core::PathGuard,
                        atime_ms: Option<i64>,
                        mtime_ms: Option<i64>,
                    }
                    let request: Times =
                        serde_json::from_value(body.clone()).map_err(|_| error("EINVAL"))?;
                    validate_guard(&request.target)?;
                    if request.atime_ms.is_none() && request.mtime_ms.is_none() {
                        return Err(error("EINVAL"));
                    }
                    encode(
                        driver
                            .try_set_times_with_stat(
                                &request.target,
                                request.atime_ms,
                                request.mtime_ms,
                            )
                            .await
                            .map_err(fs_error)?,
                    )
                }
                OperationName::WorkspaceCreate => {
                    if !registered.workspace() {
                        return Err(error("ENOTSUP"));
                    }
                    workspace_create(driver.as_ref(), handles, drive_id, catalog.revision, body)
                        .await
                }
                OperationName::WorkspaceIo => {
                    if !registered.workspace() {
                        return Err(error("ENOTSUP"));
                    }
                    workspace_io(handles, drive_id, catalog.revision, body).await
                }
                OperationName::HandleRead
                | OperationName::HandleStat
                | OperationName::HandleWrite
                | OperationName::HandleTruncate
                | OperationName::HandleSync
                | OperationName::HandleDatasync
                | OperationName::HandleClose => {
                    let id = match mode {
                        PayloadMode::Json => number(body, "handle")?,
                        PayloadMode::Read { handle, .. } | PayloadMode::Write { handle, .. } => {
                            handle
                        }
                    };
                    let wait_profile = Span::new(Event::HandleWait);
                    let handle = handles
                        .lookup(
                            id,
                            drive_id,
                            catalog.revision,
                            operation.name == OperationName::HandleClose,
                        )
                        .ok_or_else(|| error("EBADF"))?;
                    drop(wait_profile);
                    match operation.name {
                        OperationName::HandleRead => {
                            let (length, read_position) = match mode {
                                PayloadMode::Read {
                                    length, position, ..
                                } => (length as u64, position),
                                _ => (number(body, "length")?, position(body)?),
                            };
                            if length > 1024 * 1024 {
                                return Err(error("EINVAL"));
                            }
                            let mut data = vec![0; length as usize];
                            let count = handle
                                .read(&mut data, read_position)
                                .await
                                .map_err(fs_error)?;
                            if count > data.len() {
                                return Err(error("EIO"));
                            }
                            data.truncate(count);
                            // v2 returns the filesystem-owned raw buffer. Legacy
                            // dispatch retains its exact JSON result representation.
                            if matches!(mode, PayloadMode::Read { .. }) {
                                *raw_output = Some(IoResult::Read(data));
                                Ok(Value::Null)
                            } else {
                                encode(data)
                            }
                        }
                        OperationName::HandleWrite => {
                            if let PayloadMode::Write { data, position, .. } = mode {
                                if data.len() > MAX_WRITE_BYTES {
                                    return Err(error("EINVAL"));
                                }
                                let count = handle.write(data, position).await.map_err(fs_error)?;
                                if count > data.len() {
                                    return Err(error("EIO"));
                                }
                                *raw_output = Some(IoResult::Write(count));
                                Ok(Value::Null)
                            } else {
                                encode(
                                    handle
                                        .write(&bytes(body)?, position(body)?)
                                        .await
                                        .map_err(fs_error)?,
                                )
                            }
                        }
                        OperationName::HandleStat => encode(handle.stat().await.map_err(fs_error)?),
                        OperationName::HandleTruncate => {
                            handle
                                .truncate(number(body, "length")?)
                                .await
                                .map_err(fs_error)?;
                            Ok(Value::Null)
                        }
                        OperationName::HandleSync => {
                            handle.sync().await.map_err(fs_error)?;
                            Ok(Value::Null)
                        }
                        OperationName::HandleDatasync => {
                            handle.datasync().await.map_err(fs_error)?;
                            Ok(Value::Null)
                        }
                        OperationName::HandleClose => {
                            handles.close_handle(handle).await.map_err(fs_error)?;
                            Ok(Value::Null)
                        }
                        _ => unreachable!(),
                    }
                }
                OperationName::Write => {
                    let data = if let Some(encoded) = body.get("data_base64") {
                        if body.get("data").is_some() || !driver.write_file_is_atomic() {
                            return Err(error("EINVAL"));
                        }
                        inline::decode(encoded.as_str().ok_or_else(|| error("EINVAL"))?)
                            .map_err(|_| error("EINVAL"))?
                    } else {
                        bytes(body)?
                    };
                    driver
                        .write_file_owned(path(body)?, data)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Mkdir => encode(
                    driver
                        .mkdir(
                            path(body)?,
                            MkdirOptions {
                                recursive: body
                                    .get("recursive")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false),
                                mode: Some(integer(body, "mode")?),
                            },
                        )
                        .await
                        .map_err(fs_error)?,
                ),
                OperationName::Rmdir => {
                    driver.rmdir(path(body)?).await.map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Unlink => {
                    driver.unlink(path(body)?).await.map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Rename => {
                    driver
                        .rename(path(body)?, named_path(body, "destination")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Link => {
                    driver
                        .link(path(body)?, named_path(body, "destination")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Symlink => {
                    driver
                        .symlink(string(body, "target")?, path(body)?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Chmod => {
                    driver
                        .chmod(path(body)?, integer(body, "mode")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Chown => {
                    driver
                        .chown(path(body)?, integer(body, "uid")?, integer(body, "gid")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Lchown => {
                    driver
                        .lchown(path(body)?, integer(body, "uid")?, integer(body, "gid")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Truncate => {
                    driver
                        .truncate(path(body)?, number(body, "length")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Utimes => {
                    driver
                        .utimes(path(body)?, signed(body, "atime")?, signed(body, "mtime")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Lutimes => {
                    driver
                        .lutimes(path(body)?, signed(body, "atime")?, signed(body, "mtime")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Utimens => {
                    driver
                        .utimens(
                            path(body)?,
                            string(body, "atime")?
                                .parse()
                                .map_err(|_| error("EINVAL"))?,
                            string(body, "mtime")?
                                .parse()
                                .map_err(|_| error("EINVAL"))?,
                            body.get("follow")
                                .and_then(Value::as_bool)
                                .ok_or_else(|| error("EINVAL"))?,
                        )
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::Mknod => {
                    driver
                        .mknod(path(body)?, integer(body, "mode")?, number(body, "dev")?)
                        .await
                        .map_err(fs_error)?;
                    Ok(Value::Null)
                }
                OperationName::BranchControl
                | OperationName::BranchWorker
                | OperationName::ReleaseSession => Err(error("EACCES")),
                OperationName::Syncfs => {
                    driver.syncfs().await.map_err(fs_error)?;
                    Ok(Value::Null)
                }
            }
        }
        .await;
        if result.is_ok()
            && registered.needs_barrier(operation)
            && let Err(err) = driver.syncfs().await
        {
            // Keep the mutation guard armed. The new name may already be
            // visible locally but the durable commit has unknown outcome.
            let failed = Err(fs_error(err));
            audit(&failed);
            return failed;
        }
        if let Some(admission) = admission {
            admission.complete();
        }
        audit(&result);
        result
    }
}

fn path(body: &Value) -> Result<&str, WireError> {
    named_path(body, "path")
}

fn named_path<'a>(body: &'a Value, name: &str) -> Result<&'a str, WireError> {
    checked_path(string(body, name)?)
}

pub(crate) fn checked_path(path: &str) -> Result<&str, WireError> {
    if path.len() > 4096
        || !path.starts_with('/')
        || path.contains('\0')
        || mount_rs_core::path::normalize_path(path) != path
    {
        return Err(error("EINVAL"));
    }
    Ok(path)
}

pub(crate) fn error(code: &str) -> WireError {
    WireError {
        code: code.to_owned(),
    }
}

pub(crate) fn fs_error(error_value: mount_rs_core::FsError) -> WireError {
    error(error_value.code.as_str())
}

pub(crate) fn encode(value: impl serde::Serialize) -> Result<Value, WireError> {
    serde_json::to_value(value).map_err(|_| error("EIO"))
}
fn string<'a>(body: &'a Value, name: &str) -> Result<&'a str, WireError> {
    body.get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| error("EINVAL"))
}
fn number(body: &Value, name: &str) -> Result<u64, WireError> {
    body.get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| error("EINVAL"))
}
fn integer(body: &Value, name: &str) -> Result<u32, WireError> {
    u32::try_from(number(body, name)?).map_err(|_| error("EINVAL"))
}
fn signed(body: &Value, name: &str) -> Result<i64, WireError> {
    body.get(name)
        .and_then(Value::as_i64)
        .ok_or_else(|| error("EINVAL"))
}
fn position(body: &Value) -> Result<Option<u64>, WireError> {
    match body.get("position") {
        Some(Value::Null) => Ok(None),
        Some(value) => value.as_u64().map(Some).ok_or_else(|| error("EINVAL")),
        None => Err(error("EINVAL")),
    }
}
pub(crate) const MAX_WRITE_BYTES: usize = 1024 * 1024;

fn validate_create_flags(create: &CreateEntryRequest) -> Result<(), WireError> {
    let flags = create.flags;
    if !flags.create
        || !flags.exclusive
        || !flags.has_valid_truncate_access()
        || (!flags.read && !flags.write)
    {
        return Err(error("EINVAL"));
    }
    Ok(())
}

async fn create_workspace_entry(
    driver: &dyn FsDriver,
    handles: &SessionHandles,
    drive: &str,
    revision: u64,
    create: &CreateEntryRequest,
    reservation: OpenReservation<'_>,
) -> Result<Option<(NonZeroU64, Stats)>, WireError> {
    let Some(handle) = driver
        .try_open_with_create_owner(
            &create.path,
            create.flags,
            create.mode,
            create.uid,
            create.gid,
        )
        .await
        .map_err(fs_error)?
    else {
        return Ok(None);
    };
    let stats = match handle.stat().await {
        Ok(stats) => stats,
        Err(error) => {
            let _ = handle.close().await;
            return Err(fs_error(error));
        }
    };
    let id = handles
        .insert_reserved(drive, revision, handle, Some(reservation))
        .await?;
    Ok(Some((
        NonZeroU64::new(id).expect("assigned handle ID"),
        stats,
    )))
}

async fn workspace_create(
    driver: &dyn FsDriver,
    handles: &SessionHandles,
    drive: &str,
    revision: u64,
    body: &Value,
) -> Result<Value, WireError> {
    use mount_rs_remote_protocol::workspace_create::{MAX_ITEMS, Reply};

    if !body
        .as_array()
        .is_some_and(|items| (1..=MAX_ITEMS).contains(&items.len()))
    {
        return Err(error("EINVAL"));
    }
    let requests: Vec<CreateEntryRequest> =
        serde_json::from_value(body.clone()).map_err(|_| error("EINVAL"))?;
    let mut parents = BTreeSet::new();
    let mut paths = BTreeSet::new();
    for request in &requests {
        validate_create_flags(request)?;
        let path = checked_path(&request.path)?;
        if !paths.insert(path) {
            return Err(error("EINVAL"));
        }
        parents.insert(request.parent().ok_or_else(|| error("EINVAL"))?);
    }

    let mut reply = Reply {
        entries: Vec::with_capacity(requests.len()),
        parents: BTreeMap::new(),
    };
    for request in &requests {
        let result = match handles.reserve(revision) {
            Ok(reservation) => {
                create_workspace_entry(driver, handles, drive, revision, request, reservation).await
            }
            Err(reason) => Err(error(reason.code())),
        };
        reply.entries.push(result);
    }
    // Reusing a result from an earlier create would lose subsequent directory
    // timestamp or link-count changes. Sample each parent once at the end.
    for parent in parents {
        if let Ok(stats) = driver.lstat(parent).await
            && stats.is_directory()
        {
            reply.parents.insert(parent.to_owned(), stats);
        }
    }
    encode(reply)
}

async fn workspace_io(
    handles: &SessionHandles,
    drive: &str,
    revision: u64,
    body: &Value,
) -> Result<Value, WireError> {
    use mount_rs_remote_protocol::workspace_io::{Item, MAX_ITEMS, Reply, Written};
    let values = body.as_array().ok_or_else(|| error("EINVAL"))?;
    if values.is_empty() || values.len() > MAX_ITEMS {
        return Err(error("EINVAL"));
    }
    // Validate the full envelope before removing handles or writing data.
    let items: Vec<Item> = serde_json::from_value(body.clone()).map_err(|_| error("EINVAL"))?;
    let prepared = items
        .into_iter()
        .map(|item| match item {
            Item::Write {
                handle,
                position,
                data_base64,
                return_stat,
            } => {
                let data = inline::decode(&data_base64).map_err(|_| error("EINVAL"))?;
                Ok((handle.get(), Some((position, data, return_stat))))
            }
            Item::Close { handle } => Ok((handle.get(), None)),
        })
        .collect::<Result<Vec<_>, WireError>>()?;
    let mut results: Vec<Reply> = Vec::with_capacity(prepared.len());
    for (id, write) in prepared {
        let result = match (handles.lookup(id, drive, revision, write.is_none()), write) {
            (Some(handle), Some((position, data, return_stat))) => {
                match handle.write(&data, Some(position)).await {
                    Ok(count) if count <= data.len() => {
                        // A failed attribute observation does not undo the write.
                        let written = if return_stat
                            && let Ok(stats) = handle.stat().await
                            && let Ok(stat) = encode(stats)
                        {
                            Written::WithStat { count, stat }
                        } else {
                            Written::Count(count)
                        };
                        Ok(Some(written))
                    }
                    Ok(_) => Err(error("EIO")),
                    Err(error) => Err(fs_error(error)),
                }
            }
            (Some(handle), None) => handles
                .close_handle(handle)
                .await
                .map(|()| None)
                .map_err(fs_error),
            (None, _) => Err(error("EBADF")),
        };
        results.push(result);
    }
    encode(results)
}

fn bytes(body: &Value) -> Result<Vec<u8>, WireError> {
    let values = body
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| error("EINVAL"))?;
    if values.len() > MAX_WRITE_BYTES {
        return Err(error("EINVAL"));
    }
    values
        .iter()
        .map(|v| {
            v.as_u64()
                .and_then(|v| u8::try_from(v).ok())
                .ok_or_else(|| error("EINVAL"))
        })
        .collect()
}

fn validate_guard(path: &mount_rs_core::PathGuard) -> Result<(), WireError> {
    if path.identity.ino == 0 {
        return Err(error("EINVAL"));
    }
    named_path(&serde_json::json!({"path":path.path}), "path")?;
    Ok(())
}
fn child(name: &str) -> Result<(), WireError> {
    if name.is_empty()
        || name.len() > 255
        || name.contains('/')
        || name.contains('\0')
        || name == "."
        || name == ".."
    {
        Err(error("EINVAL"))
    } else {
        Ok(())
    }
}
fn validate_guarded_read(request: &mount_rs_core::GuardedRead) -> Result<(), WireError> {
    use mount_rs_core::GuardedRead::*;
    match request {
        Stat { target } | Readlink { target } => validate_guard(target),
        Lookup { parent, name } => {
            validate_guard(parent)?;
            if name == "." || name == ".." {
                Ok(())
            } else {
                child(name)
            }
        }
        Readdir {
            directory,
            max_entries,
        } => {
            validate_guard(directory)?;
            if *max_entries == 0 || *max_entries > 4096 {
                Err(error("EINVAL"))
            } else {
                Ok(())
            }
        }
    }
}
fn validate_guarded_mutation(request: &mount_rs_core::GuardedMutation) -> Result<(), WireError> {
    use mount_rs_core::GuardedMutation::*;
    match request {
        Setattr { target, .. } => validate_guard(target),
        Open { parent, name, .. }
        | Mkdir { parent, name, .. }
        | Symlink { parent, name, .. }
        | Mknod { parent, name, .. }
        | Unlink { parent, name, .. }
        | Rmdir { parent, name, .. } => {
            validate_guard(parent)?;
            child(name)
        }
        Rename {
            from_parent,
            from_name,
            to_parent,
            to_name,
            ..
        } => {
            validate_guard(from_parent)?;
            validate_guard(to_parent)?;
            child(from_name)?;
            child(to_name)
        }
        Link {
            source,
            to_parent,
            to_name,
            ..
        } => {
            validate_guard(source)?;
            validate_guard(to_parent)?;
            child(to_name)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn open_read_preserves_the_wire_format_and_prefix_allocation() {
        for complete in [true, false] {
            let encoded = inline::encode(&[0xfb; inline::MAX_BYTES]).unwrap();
            let ptr = encoded.as_ptr();
            let result = if complete {
                OpenReadResult::Complete(encoded)
            } else {
                OpenReadResult::More {
                    handle: std::num::NonZeroU64::new(u64::MAX).unwrap(),
                    data_base64: encoded,
                }
            };
            let expected = encode(&result).unwrap();
            let value = open_read_value(result);
            assert_eq!(
                serde_json::to_vec(&value).unwrap(),
                serde_json::to_vec(&expected).unwrap()
            );
            let prefix = if complete {
                &value["complete"]
            } else {
                &value["more"]["data_base64"]
            };
            assert_eq!(prefix.as_str().unwrap().as_ptr(), ptr);
        }
    }

    struct CountedHandle(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl FileHandle for CountedHandle {
        async fn read(&self, _: &mut [u8], _: Option<u64>) -> mount_rs_core::Result<usize> {
            Err(mount_rs_core::FsError::enosys("read"))
        }
        async fn write(&self, _: &[u8], _: Option<u64>) -> mount_rs_core::Result<usize> {
            Err(mount_rs_core::FsError::enosys("write"))
        }
        async fn stat(&self) -> mount_rs_core::Result<mount_rs_core::Stats> {
            Err(mount_rs_core::FsError::enosys("stat"))
        }
        async fn truncate(&self, _: u64) -> mount_rs_core::Result<()> {
            Err(mount_rs_core::FsError::enosys("truncate"))
        }
        async fn close(&self) -> mount_rs_core::Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    enum PrefixCase {
        Short,
        Oversized,
        Stalled,
        FailedClose,
        PauseClose(Arc<tokio::sync::Notify>),
    }

    struct PrefixHandle(PrefixCase, Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl FileHandle for PrefixHandle {
        async fn read(
            &self,
            buffer: &mut [u8],
            position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            match self.0 {
                PrefixCase::Short => {
                    buffer[0] = b'a' + position.unwrap() as u8;
                    Ok(1)
                }
                PrefixCase::Oversized => Ok(buffer.len() + 1),
                PrefixCase::Stalled => std::future::pending().await,
                PrefixCase::FailedClose | PrefixCase::PauseClose(_) => Ok(0),
            }
        }
        async fn write(&self, _: &[u8], _: Option<u64>) -> mount_rs_core::Result<usize> {
            unreachable!()
        }
        async fn stat(&self) -> mount_rs_core::Result<mount_rs_core::Stats> {
            unreachable!()
        }
        async fn truncate(&self, _: u64) -> mount_rs_core::Result<()> {
            unreachable!()
        }
        async fn close(&self) -> mount_rs_core::Result<()> {
            self.1.fetch_add(1, Ordering::SeqCst);
            if let PrefixCase::PauseClose(release) = &self.0 {
                release.notified().await;
            }
            if matches!(self.0, PrefixCase::FailedClose) {
                return Err(mount_rs_core::FsError::backend("close failed"));
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_close_cannot_hold_the_session_permit_forever() {
        let session = SessionHandles::default();
        session.refresh_revision(1).await;
        let release = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(AtomicUsize::new(0));
        let stalled = Arc::new(PrefixHandle(
            PrefixCase::PauseClose(release.clone()),
            started.clone(),
        ));
        session.insert("d", 1, stalled).await.unwrap();
        assert!(crate::server::drain_session(&session).await.is_err());
        assert!(session.is_closed().await);
        assert_eq!(started.load(Ordering::Acquire), 1);
        release.notify_one();
        crate::server::drain_session(&session).await.unwrap();
        assert_eq!(started.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn cancelled_close_and_revision_sweep_resume_without_a_second_close() {
        for sweep in [false, true] {
            let session = SessionHandles::default();
            session.refresh_revision(1).await;
            let release = Arc::new(tokio::sync::Notify::new());
            let started = Arc::new(AtomicUsize::new(0));
            let file = Arc::new(PrefixHandle(
                PrefixCase::PauseClose(release.clone()),
                started.clone(),
            ));
            let tail = Arc::new(CountedHandle(started.clone()));
            if sweep {
                session.insert("d", 1, file).await.unwrap();
                session.insert("d", 1, tail).await.unwrap();
                tokio::select! {
                    biased;
                    _ = session.refresh_revision(2) => panic!("close completed"),
                    _ = std::future::ready(()) => {}
                }
            } else {
                session.insert("d", 1, tail).await.unwrap();
                tokio::select! {
                    biased;
                    _ = session.open_read("d", 1, file) => panic!("close completed"),
                    _ = std::future::ready(()) => {}
                }
            }
            assert!(session.is_closed().await);
            assert_eq!(started.load(Ordering::Acquire), 1);
            tokio::select! {
                biased;
                _ = session.close_all() => panic!("lost a pending close"),
                _ = std::future::ready(()) => {}
            }
            release.notify_one();
            tokio::time::timeout(std::time::Duration::from_secs(2), session.close_all())
                .await
                .unwrap();
            assert_eq!(session.len.load(Ordering::Acquire), 0);
            assert_eq!(started.load(Ordering::Acquire), 2);
        }
    }

    #[tokio::test]
    async fn inline_download_continues_the_version_returned_in_the_first_response() {
        let fs = mount_rs_memfs::MemoryFs::empty();
        let handles = SessionHandles::default();
        handles.refresh_revision(1).await;
        let first = vec![17; inline::MAX_BYTES + 8];
        fs.write_file("/file", &first).await.unwrap();
        let opened = fs.open("/file", "r", 0).await.unwrap();
        let result = handles.open_read("d", 1, opened).await.unwrap();
        let OpenReadResult::More {
            handle,
            data_base64,
        } = serde_json::from_value(result).unwrap()
        else {
            panic!("expected continuation");
        };
        fs.write_file("/file", &vec![18; first.len()])
            .await
            .unwrap();
        let mut bytes = inline::decode(&data_base64).unwrap();
        assert_eq!(bytes.len(), inline::MAX_BYTES);
        let file = handles.lookup(handle.get(), "d", 1, true).unwrap();
        let mut tail = [0; 8];
        assert_eq!(
            file.read(&mut tail, Some(bytes.len() as u64))
                .await
                .unwrap(),
            8
        );
        bytes.extend(tail);
        assert_eq!(bytes, first);
        file.close().await.unwrap();
        assert_eq!(handles.len.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn inline_read_retains_a_short_prefix_and_cleans_up_on_errors_and_disconnect() {
        let handles = SessionHandles::default();
        handles.refresh_revision(1).await;
        let closed = Arc::new(AtomicUsize::new(0));
        for case in [PrefixCase::Oversized, PrefixCase::FailedClose] {
            let file = Arc::new(PrefixHandle(case, closed.clone()));
            assert_eq!(
                handles.open_read("d", 1, file).await.unwrap_err().code,
                "EIO"
            );
            assert_eq!(handles.len.load(Ordering::Acquire), 0);
        }
        let file = Arc::new(CountedHandle(closed.clone()));
        assert_eq!(
            handles.open_read("d", 1, file).await.unwrap_err().code,
            "ENOSYS"
        );
        assert_eq!(closed.load(Ordering::Acquire), 3);
        let file = Arc::new(PrefixHandle(PrefixCase::Short, closed.clone()));
        let result = handles.open_read("d", 1, file).await.unwrap();
        assert_eq!(result["more"]["data_base64"], "YWI=");
        let id = result["more"]["handle"].as_u64().unwrap();
        assert!(handles.lookup(id, "other", 1, false).is_none());
        assert!(handles.lookup(id, "d", 1, false).is_some());
        handles.refresh_revision(2).await;
        assert_eq!(closed.load(Ordering::Acquire), 4);
        assert!(handles.lookup(id, "d", 1, false).is_none());
        let file = Arc::new(PrefixHandle(PrefixCase::Stalled, closed.clone()));
        tokio::select! {
            biased;
            _ = handles.open_read("d", 2, file) => panic!("read completed"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(handles.len.load(Ordering::Acquire), 1);
        handles.close_all().await;
        assert_eq!(handles.len.load(Ordering::Acquire), 0);
        assert_eq!(closed.load(Ordering::Acquire), 5);
    }
    #[tokio::test]
    async fn in_flight_open_cannot_reinsert_after_revision_change_or_shutdown() {
        let handles = SessionHandles::default();
        let closed = Arc::new(AtomicUsize::new(0));
        handles.refresh_revision(1).await;
        handles.refresh_revision(2).await;
        let result = handles
            .insert("data", 1, Arc::new(CountedHandle(closed.clone())))
            .await;
        assert_eq!(result.unwrap_err().code, "ESTALE");
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        handles.refresh_revision(1).await;
        assert_eq!(handles.current_revision(), Some(2));
        handles.close_all().await;
        let result = handles
            .insert("data", 2, Arc::new(CountedHandle(closed.clone())))
            .await;
        assert_eq!(result.unwrap_err().code, "EBADF");
        assert_eq!(closed.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn pending_open_reserves_the_last_slot_until_cancelled() {
        let handles = SessionHandles::default();
        handles.refresh_revision(1).await;
        let mut pending = Vec::new();
        for _ in 0..HANDLE_LIMIT {
            pending.push(handles.reserve(1).unwrap());
        }
        assert!(matches!(handles.reserve(1), Err(HandleRejection::Full)));
        drop(pending.pop());
        let slot = handles.reserve(1).unwrap();
        drop((slot, pending));
        assert_eq!(handles.len.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn handle_capacity_and_counter_exhaustion_close_rejected_handles() {
        let handles = SessionHandles::default();
        let closed = Arc::new(AtomicUsize::new(0));
        handles.refresh_revision(1).await;
        for _ in 0..1024 {
            handles
                .insert("data", 1, Arc::new(CountedHandle(closed.clone())))
                .await
                .unwrap();
        }
        assert_eq!(
            handles
                .insert("data", 1, Arc::new(CountedHandle(closed.clone())))
                .await
                .unwrap_err()
                .code,
            "EMFILE"
        );
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        handles.refresh_revision(2).await;
        assert_eq!(closed.load(Ordering::SeqCst), 1025);
        handles.next.store(u64::MAX, Ordering::SeqCst);
        assert_eq!(
            handles
                .insert("data", 2, Arc::new(CountedHandle(closed.clone())))
                .await
                .unwrap_err()
                .code,
            "EMFILE"
        );
        assert_eq!(closed.load(Ordering::SeqCst), 1026);
    }

    #[tokio::test]
    async fn catalog_revision_closes_old_handles_and_releases_slots() {
        let handles = SessionHandles::default();
        let closed = Arc::new(AtomicUsize::new(0));
        handles.refresh_revision(1).await;
        let old = handles
            .insert("data", 1, Arc::new(CountedHandle(closed.clone())))
            .await
            .unwrap();
        handles.refresh_revision(2).await;
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        assert!(handles.lookup(old, "data", 1, false).is_none());
        assert_eq!(handles.len.load(Ordering::SeqCst), 0);
        let new = handles
            .insert("data", 2, Arc::new(CountedHandle(closed.clone())))
            .await
            .unwrap();
        assert_ne!(old, new);
        handles.refresh_revision(2).await;
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        handles.close_all().await;
        assert_eq!(closed.load(Ordering::SeqCst), 2);
    }

    fn counted() -> (Arc<AtomicUsize>, Arc<dyn FileHandle>) {
        let closed = Arc::new(AtomicUsize::new(0));
        (closed.clone(), Arc::new(CountedHandle(closed)))
    }

    #[tokio::test]
    async fn workspace_create_validates_before_open_and_samples_parents_after_the_batch() {
        let fs = mount_rs_memfs::MemoryFs::empty();
        let handles = SessionHandles::default();
        handles.refresh_revision(1).await;
        fs.mkdir("/dir", MkdirOptions::default()).await.unwrap();
        fs.write_file("/dir/existing", b"untouched").await.unwrap();

        let create = |path: &str| CreateEntryRequest {
            path: path.into(),
            flags: mount_rs_core::OpenFlags::parse("wx", path).unwrap(),
            mode: 0o640,
            uid: 23,
            gid: 42,
        };
        let invalid = encode([create("/dir/first"), create("/dir/../escape")]).unwrap();
        assert_eq!(
            workspace_create(&fs, &handles, "data", 1, &invalid)
                .await
                .unwrap_err()
                .code,
            "EINVAL"
        );
        assert_eq!(
            fs.lstat("/dir/first").await.unwrap_err().code,
            mount_rs_core::ErrorCode::Enoent
        );

        let body = encode([
            create("/dir/first"),
            create("/dir/existing"),
            create("/dir/last"),
        ])
        .unwrap();
        let reply: mount_rs_remote_protocol::workspace_create::Reply<Stats> =
            serde_json::from_value(
                workspace_create(&fs, &handles, "data", 1, &body)
                    .await
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(
            reply.parents,
            BTreeMap::from([("/dir".into(), fs.lstat("/dir").await.unwrap())])
        );
        assert_eq!(reply.entries[1].as_ref().unwrap_err().code, "EEXIST");
        for (idx, path) in [(0, "/dir/first"), (2, "/dir/last")] {
            let (id, stats) = reply.entries[idx].as_ref().unwrap().as_ref().unwrap();
            assert_eq!(*stats, fs.lstat(path).await.unwrap());
            assert_eq!((stats.uid, stats.gid, stats.mode & 0o777), (23, 42, 0o640));
            assert!(handles.lookup(id.get(), "data", 1, false).is_some());
        }
        handles.close_all().await;
    }

    #[tokio::test]
    async fn workspace_batch_validates_before_closing_and_keeps_drive_scope() {
        let handles = SessionHandles::default();
        handles.refresh_revision(1).await;
        let (closed, handle) = counted();
        let id = handles.insert("data", 1, handle).await.unwrap();
        let close = serde_json::json!({"op":"close","handle":id});
        let bad = serde_json::json!([close.clone(), {
            "op":"write","handle":id,"position":0,"data_base64":"!"
        }]);
        assert_eq!(
            workspace_io(&handles, "data", 1, &bad)
                .await
                .unwrap_err()
                .code,
            "EINVAL"
        );
        assert_eq!(closed.load(Ordering::SeqCst), 0);
        let batch = serde_json::json!([close]);
        let rejected: Vec<mount_rs_remote_protocol::workspace_io::Reply> =
            serde_json::from_value(workspace_io(&handles, "other", 1, &batch).await.unwrap())
                .unwrap();
        assert_eq!(rejected[0].as_ref().unwrap_err().code, "EBADF");
        assert_eq!(closed.load(Ordering::SeqCst), 0);
        let applied: Vec<mount_rs_remote_protocol::workspace_io::Reply> =
            serde_json::from_value(workspace_io(&handles, "data", 1, &batch).await.unwrap())
                .unwrap();
        assert_eq!(applied, [Ok(None)]);
        assert_eq!(closed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn an_id_whose_slot_is_still_held_is_skipped() {
        let handles = SessionHandles::default();
        handles.refresh_revision(1).await;
        let (_, first) = counted();
        let old = handles.insert("data", 1, first).await.unwrap();
        // The next id would land on the slot `old` still holds.
        handles
            .next
            .store(old + HANDLE_LIMIT as u64 - 1, Ordering::SeqCst);
        let (_, second) = counted();
        let new = handles.insert("data", 1, second).await.unwrap();
        assert_eq!(new, old + HANDLE_LIMIT as u64 + 1);
        assert!(handles.lookup(old, "data", 1, false).is_some());
        assert!(handles.lookup(new, "data", 1, false).is_some());
        assert!(
            handles
                .lookup(old + HANDLE_LIMIT as u64, "data", 1, false)
                .is_none()
        );
        assert!(handles.lookup(old, "other", 1, false).is_none());
        assert!(handles.lookup(old, "data", 2, false).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn inserts_racing_close_all_leave_every_handle_closed_exactly_once() {
        for _ in 0..200 {
            let handles = Arc::new(SessionHandles::default());
            handles.refresh_revision(1).await;
            let start = Arc::new(tokio::sync::Barrier::new(9));
            let mut inserters = Vec::new();
            for _ in 0..8 {
                let handles = handles.clone();
                let start = start.clone();
                inserters.push(tokio::spawn(async move {
                    start.wait().await;
                    let mut counters = Vec::new();
                    for _ in 0..16 {
                        let (closed, handle) = counted();
                        let result = handles.insert("data", 1, handle).await;
                        if let Err(error) = &result {
                            assert_eq!(error.code, "EBADF");
                            // Closed by this insert, or about to be by the
                            // close_all that swept it out; never twice.
                            assert!(closed.load(Ordering::SeqCst) <= 1);
                        }
                        counters.push(closed);
                        tokio::task::yield_now().await;
                    }
                    counters
                }));
            }
            start.wait().await;
            tokio::task::yield_now().await;
            handles.close_all().await;
            for inserter in inserters {
                for closed in inserter.await.unwrap() {
                    assert_eq!(closed.load(Ordering::SeqCst), 1);
                }
            }
            assert_eq!(handles.len.load(Ordering::SeqCst), 0);
            assert!(handles.sweep(None).is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn inserts_racing_a_revision_change_never_leave_a_stale_handle_open() {
        for _ in 0..200 {
            let handles = Arc::new(SessionHandles::default());
            handles.refresh_revision(1).await;
            let start = Arc::new(tokio::sync::Barrier::new(9));
            let mut inserters = Vec::new();
            for _ in 0..8 {
                let handles = handles.clone();
                let start = start.clone();
                inserters.push(tokio::spawn(async move {
                    start.wait().await;
                    let mut old = Vec::new();
                    let mut new = Vec::new();
                    for _ in 0..16 {
                        let (closed, handle) = counted();
                        match handles.insert("data", 1, handle).await {
                            Ok(id) => old.push((closed, Some(id))),
                            Err(error) => {
                                assert_eq!(error.code, "ESTALE");
                                // Closed by this insert, or about to be by
                                // the refresh that swept it out.
                                assert!(closed.load(Ordering::SeqCst) <= 1);
                                old.push((closed, None));
                            }
                        }
                        let (closed, handle) = counted();
                        match handles.insert("data", 2, handle).await {
                            Ok(id) => new.push((closed, id)),
                            Err(error) => {
                                assert_eq!(error.code, "ESTALE");
                                assert_eq!(closed.load(Ordering::SeqCst), 1);
                            }
                        }
                        tokio::task::yield_now().await;
                    }
                    (old, new)
                }));
            }
            start.wait().await;
            tokio::task::yield_now().await;
            handles.refresh_revision(2).await;
            // A second refresh to the same revision must close nothing more.
            handles.refresh_revision(2).await;
            let mut open = 0;
            for inserter in inserters {
                let (old, new) = inserter.await.unwrap();
                for (closed, id) in old {
                    assert_eq!(closed.load(Ordering::SeqCst), 1);
                    if let Some(id) = id {
                        assert!(handles.lookup(id, "data", 1, false).is_none());
                        assert!(handles.lookup(id, "data", 2, false).is_none());
                    }
                }
                for (closed, id) in new {
                    assert_eq!(closed.load(Ordering::SeqCst), 0);
                    assert!(handles.lookup(id, "data", 2, false).is_some());
                    open += 1;
                }
            }
            assert_eq!(handles.len.load(Ordering::SeqCst), open);
            assert_eq!(handles.sweep(None).len(), open);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_closes_of_one_id_have_exactly_one_winner() {
        let handles = Arc::new(SessionHandles::default());
        handles.refresh_revision(1).await;
        for _ in 0..500 {
            let (closed, handle) = counted();
            let id = handles.insert("data", 1, handle).await.unwrap();
            let start = Arc::new(std::sync::Barrier::new(4));
            let closers: Vec<_> = (0..4)
                .map(|_| {
                    let handles = handles.clone();
                    let start = start.clone();
                    tokio::task::spawn_blocking(move || {
                        start.wait();
                        // What HandleClose does: a lost race is EBADF.
                        handles.lookup(id, "data", 1, true)
                    })
                })
                .collect();
            let mut winners = 0;
            for closer in closers {
                if let Some(handle) = closer.await.unwrap() {
                    handle.close().await.unwrap();
                    winners += 1;
                }
            }
            assert_eq!(winners, 1);
            assert_eq!(closed.load(Ordering::SeqCst), 1);
            assert_eq!(handles.len.load(Ordering::SeqCst), 0);
        }
        // Every close released its slot, so the cap is still the full 1024.
        for _ in 0..HANDLE_LIMIT {
            let (_, handle) = counted();
            handles.insert("data", 1, handle).await.unwrap();
        }
        let (closed, handle) = counted();
        assert_eq!(
            handles.insert("data", 1, handle).await.unwrap_err().code,
            "EMFILE"
        );
        assert_eq!(closed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_inserts_never_exceed_the_handle_cap() {
        let handles = Arc::new(SessionHandles::default());
        handles.refresh_revision(1).await;
        let inserters: Vec<_> = (0..8)
            .map(|_| {
                let handles = handles.clone();
                tokio::spawn(async move {
                    let mut ids = Vec::new();
                    for _ in 0..200 {
                        let (closed, handle) = counted();
                        match handles.insert("data", 1, handle).await {
                            Ok(id) => ids.push(id),
                            Err(error) => {
                                assert_eq!(error.code, "EMFILE");
                                assert_eq!(closed.load(Ordering::SeqCst), 1);
                            }
                        }
                    }
                    ids
                })
            })
            .collect();
        let mut ids = Vec::new();
        for inserter in inserters {
            ids.extend(inserter.await.unwrap());
        }
        assert_eq!(ids.len(), HANDLE_LIMIT);
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), HANDLE_LIMIT);
        assert_eq!(handles.len.load(Ordering::SeqCst), HANDLE_LIMIT);
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;
    #[kani::proof]
    #[kani::unwind(3)]
    fn remote_handles_require_exact_drive_and_revision() {
        let same_drive: bool = kani::any();
        let stored_revision: u64 = kani::any();
        let requested_revision: u64 = kani::any();
        let accepted = handle_matches(
            "a",
            if same_drive { "a" } else { "b" },
            stored_revision,
            requested_revision,
        );
        assert_eq!(
            accepted,
            same_drive && stored_revision == requested_revision
        );
        kani::cover!(accepted);
        kani::cover!(!accepted && !same_drive && stored_revision == requested_revision);
        kani::cover!(!accepted && same_drive && stored_revision != requested_revision);
    }

    #[kani::proof]
    fn remote_read_grants_cannot_authorize_mutations() {
        let write_grant: bool = kani::any();
        let mutation: bool = kani::any();
        let granted = if write_grant {
            Permission::Write
        } else {
            Permission::Read
        };
        let required = if mutation {
            mount_rs_remote_protocol::Permission::Write
        } else {
            mount_rs_remote_protocol::Permission::Read
        };
        let allowed = permission_allows(granted, required);
        assert_eq!(allowed, write_grant || !mutation);
        assert!(!(allowed && mutation && !write_grant));
        kani::cover!(allowed && mutation);
        kani::cover!(allowed && !write_grant);
        kani::cover!(!allowed);
    }

    #[kani::proof]
    fn remote_handle_admission_is_fenced_and_bounded() {
        let closed: bool = kani::any();
        let present: bool = kani::any();
        let current: u64 = kani::any();
        let revision: u64 = kani::any();
        let count: usize = kani::any();
        let next: u64 = kani::any();
        let result = admit_handle(
            closed,
            if present { Some(current) } else { None },
            revision,
            count,
            next,
        );
        let allowed = !closed && present && current == revision && count < 1024 && next < u64::MAX;
        assert_eq!(result.is_ok(), allowed);
        if let Ok(id) = result {
            assert!(id > next);
            assert_eq!(id, next + 1);
        }
        kani::cover!(result.is_ok());
        kani::cover!(result == Err(HandleRejection::Closed));
        kani::cover!(result == Err(HandleRejection::Stale));
        kani::cover!(result == Err(HandleRejection::Full));
    }
}

#[cfg(test)]
#[path = "dispatch_allocations.rs"]
pub(crate) mod allocation_tests;
