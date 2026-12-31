//! One remote session per database Drive. The branch checkout's writer
//! lease excludes other servers. This guard keeps two clients of the same
//! server from taking independent kernel locks on that one checkout.
use super::*;
use arc_swap::ArcSwap;
use mount_rs_core::drain_gate::{DrainGate, DrainShared};
use std::sync::atomic::AtomicU8;

const OWNED: u8 = 0;
const RELEASED: u8 = 1;
const QUARANTINED: u8 = 2;

pub(super) struct RegisteredDrive {
    pub(super) driver: Arc<dyn FsDriver>,
    flush_namespace: bool,
    workspace: bool,
    // Compare Arc identity, never a reusable token, workload or socket.
    // Only the small state word survives a disconnected owner.
    owner: Option<ArcSwapOption<AtomicU8>>,
}

impl DriveDispatcher {
    /// Restrict a registered writable Drive to one remote session at a time.
    ///
    /// Set this before serving requests. A write grant and a successful
    /// Capabilities request are required even for reads. A catalog update
    /// retires the session on its next request. Grant other clients access
    /// to separate immutable snapshots. Use one registration per checkout.
    /// The storage provider must also exclude other servers and enforce a
    /// durable syncfs barrier.
    ///
    /// Call SessionHandles::close_all after dispatches stop. If the final
    /// barrier fails or cleanup is abandoned, the Drive stays unavailable
    /// until its owner is shut down and recovered.
    pub fn require_exclusive_session(
        &mut self,
        partition_id: &str,
        drive_id: &str,
    ) -> Result<(), &'static str> {
        let entry = self
            .drives
            .get(partition_id)
            .and_then(|partition| partition.get(drive_id))
            .ok_or("exclusive Drive is not registered")?;
        if entry.driver.capabilities().read_only {
            return Err("exclusive Drive requires a writable checkout");
        }
        if self
            .drives
            .values()
            .flat_map(BTreeMap::values)
            .filter(|other| Arc::ptr_eq(&entry.driver, &other.driver))
            .nth(1)
            .is_some()
        {
            return Err("exclusive Drive has another registration");
        }
        self.drives
            .get_mut(partition_id)
            .expect("registered partition")
            .get_mut(drive_id)
            .expect("registered drive")
            .owner
            .get_or_insert_with(ArcSwapOption::empty);
        self.has_exclusive = true;
        Ok(())
    }

    /// A client can rely on the successful removal of a SQLite rollback
    /// journal as its commit point. On writeback checkouts, publish directory
    /// changes before replying, even if no directory fsync follows. File
    /// payload writes still use the client's explicit stable-write barriers.
    pub fn require_exclusive_writeback(
        &mut self,
        partition: &str,
        drive: &str,
    ) -> Result<(), &'static str> {
        self.require_exclusive_session(partition, drive)?;
        let registration = self
            .drives
            .get_mut(partition)
            .and_then(|p| p.get_mut(drive))
            .expect("registered drive");
        if registration.workspace {
            return Err("workspace Drive cannot use database barriers");
        }
        registration.flush_namespace = true;
        Ok(())
    }

    /// A private workspace may batch ordinary mutations until an explicit
    /// sync or the final session drain. Database checkouts use a separate policy.
    pub fn require_exclusive_workspace(
        &mut self,
        partition: &str,
        drive: &str,
    ) -> Result<(), &'static str> {
        self.require_exclusive_session(partition, drive)?;
        let registration = self
            .drives
            .get_mut(partition)
            .and_then(|drives| drives.get_mut(drive))
            .expect("registered drive");
        if registration.flush_namespace {
            return Err("database Drive cannot use workspace batching");
        }
        registration.workspace = true;
        Ok(())
    }
}

/// Allocated on the first authorized exclusive handshake. A connection may
/// mount several independent Drives. They retire together on disconnect.
pub(super) struct SessionAccess {
    pub(super) drain: DrainGate,
    pub(super) revision: u64,
    state: Arc<AtomicU8>,
    partition_id: String,
    policy_id: String,
    issuer: String,
    subject: String,
    writers: ArcSwap<Vec<Arc<dyn FsDriver>>>,
    flushing: AtomicBool,
}

impl SessionAccess {
    fn new(identity: &SessionIdentity, revision: u64) -> Self {
        Self {
            drain: DrainGate::new(),
            revision,
            state: Arc::new(AtomicU8::new(OWNED)),
            partition_id: identity.partition_id.clone(),
            policy_id: identity.policy_id.clone(),
            issuer: identity.issuer.clone(),
            subject: identity.subject.clone(),
            writers: ArcSwap::from_pointee(Vec::new()),
            flushing: AtomicBool::new(false),
        }
    }

    // Renewal may replace the token. The connection remains the same,
    // and the dispatcher checks the fresh claims on every request.
    fn matches(&self, identity: &SessionIdentity) -> bool {
        self.partition_id == identity.partition_id
            && self.policy_id == identity.policy_id
            && self.issuer == identity.issuer
            && self.subject == identity.subject
    }

    pub(super) fn claimed(&self) -> bool {
        !self.writers.load().is_empty()
    }

    pub(super) fn released(&self) -> bool {
        self.state.load(Ordering::Acquire) == RELEASED
    }

    pub(super) fn quarantine(&self) {
        if self
            .state
            .compare_exchange(OWNED, QUARANTINED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
            && self.claimed()
            && !std::thread::panicking()
        {
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                r#"{{"event":"remote_close","outcome":"exclusive_drive_quarantined"}}"#
            );
        }
    }

    /// Called only under the exclusive drain, after all closes. If cancelled,
    /// the session's interrupted list retains this same flush for a retry.
    pub(super) async fn release(&self, handles: &SessionHandles) {
        if self.state.load(Ordering::Acquire) != OWNED {
            return;
        }
        if self.claimed() && !self.flushing.swap(true, Ordering::AcqRel) {
            let writers = self.writers.load_full();
            let barrier: CloseWork = Box::pin(async move {
                for driver in writers.iter() {
                    driver.syncfs().await?;
                }
                Ok(())
            });
            if handles.finish(barrier).await.is_err() {
                return;
            }
        }
        let _ = self
            .state
            .compare_exchange(OWNED, RELEASED, Ordering::Release, Ordering::Relaxed);
    }
}

impl Drop for SessionAccess {
    fn drop(&mut self) {
        // A timeout or abandoned owner cannot silently unlock the database.
        self.quarantine();
    }
}

pub(super) struct Admission<'a> {
    _drain: DrainShared<'a>,
    mutation: Option<&'a SessionAccess>,
}

impl Admission<'_> {
    pub(super) fn complete(mut self) {
        self.mutation = None;
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if let Some(session) = self.mutation {
            // Cancelling the future may leave provider-side work running.
            session.quarantine();
        }
    }
}

impl RegisteredDrive {
    pub(super) fn new(driver: Arc<dyn FsDriver>) -> Self {
        Self {
            driver,
            owner: None,
            flush_namespace: false,
            workspace: false,
        }
    }

    pub(super) fn exclusive(&self) -> bool {
        self.owner.is_some()
    }

    pub(super) fn workspace(&self) -> bool {
        self.workspace
    }

    pub(super) fn needs_barrier(&self, operation: &Operation) -> bool {
        if !self.flush_namespace {
            return false;
        }
        fn modifies(flags: &Value) -> bool {
            match flags {
                Value::Object(_) => flags["create"] == true || flags["truncate"] == true,
                Value::String(mode) => mode.starts_with(['w', 'a']),
                _ => true,
            }
        }
        match operation.name {
            OperationName::Open => modifies(&operation.body["flags"]),
            OperationName::GuardedMutation => operation
                .body
                .get("Open")
                .is_none_or(|open| modifies(&open["flags"])),
            OperationName::HandleWrite
            | OperationName::HandleSync
            | OperationName::HandleDatasync
            | OperationName::Syncfs => false,
            _ => operation.required_permission() == mount_rs_remote_protocol::Permission::Write,
        }
    }

    pub(super) fn admit<'a>(
        &self,
        handles: &'a SessionHandles,
        identity: &SessionIdentity,
        revision: u64,
        permission: Permission,
        operation: &Operation,
    ) -> Result<Option<Admission<'a>>, WireError> {
        let Some(slot) = &self.owner else {
            return Ok(None);
        };
        if permission != Permission::Write {
            return Err(error("EACCES"));
        }
        let claim = operation.name == OperationName::Capabilities;
        let session = if claim {
            let object = operation.body.as_object();
            let workspace = object.is_some_and(|map| {
                map.len() == 1 && map.get("workspace").and_then(Value::as_bool) == Some(true)
            });
            if !workspace && !operation.body.is_null() && !object.is_some_and(|map| map.is_empty())
            {
                return Err(error("EINVAL"));
            }
            // Older exclusive clients use the database durability contract.
            if self.workspace != workspace {
                return Err(error("EACCES"));
            }
            if handles.closed.load(Ordering::SeqCst) {
                return Err(error("EBADF"));
            }
            if handles.current_revision() != Some(revision) {
                return Err(error("ESTALE"));
            }
            self.driver.health().map_err(fs_error)?;
            handles
                .exclusive
                .get_or_init(|| Box::new(SessionAccess::new(identity, revision)))
        } else {
            handles.exclusive.get().ok_or_else(|| error("EACCES"))?
        };
        if !session.matches(identity) {
            return Err(error("EACCES"));
        }
        let guard = session.drain.try_read().ok_or_else(|| error("EBADF"))?;
        // After taking shared admission, recheck closing and revision.
        // close_all seals first and cannot flush until this guard is gone.
        if handles.closed.load(Ordering::SeqCst) {
            return Err(error("EBADF"));
        }
        if session.revision != revision || handles.current_revision() != Some(revision) {
            return Err(error("ESTALE"));
        }
        if session.state.load(Ordering::Acquire) != OWNED {
            return Err(error("EIO"));
        }

        loop {
            let current = slot.load();
            if let Some(owner) = current.as_ref() {
                if Arc::ptr_eq(owner, &session.state) {
                    break;
                }
                match owner.load(Ordering::Acquire) {
                    RELEASED => {}
                    QUARANTINED => return Err(error("EIO")),
                    _ => return Err(error("EBUSY")),
                }
            }
            if !claim {
                return Err(error("EACCES"));
            }
            let seen = slot.compare_and_swap(&current, Some(Arc::clone(&session.state)));
            let won = match (current.as_ref(), seen.as_ref()) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            };
            if won {
                session.writers.rcu(|writers| {
                    let mut next = Vec::clone(writers);
                    next.push(Arc::clone(&self.driver));
                    next
                });
                break;
            }
        }
        Ok(Some(Admission {
            _drain: guard,
            mutation: (operation.required_permission()
                == mount_rs_remote_protocol::Permission::Write)
                .then_some(session),
        }))
    }
}

#[cfg(test)]
mod tests;
