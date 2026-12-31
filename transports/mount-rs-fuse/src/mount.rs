//! Native FUSE mounting and connection lifecycle.
//!
//! The protocol session is deliberately kept in [`crate::session::FuseSession`].
//! This module only owns the Linux boundary around it: validating a directory,
//! opening or receiving the FUSE device, issuing the mount operation, and
//! shutting the connection down again.
//!
//! Native FUSE is Linux-only.  macOS has no `/dev/fuse` with the Linux wire
//! protocol, so [`mount`] returns [`MountError::UnsupportedPlatform`] there;
//! the workspace's NFS transport is the portable native path.

#[cfg(target_os = "linux")]
use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::OnceLock;
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::Instant;

#[cfg(target_os = "linux")]
use arc_swap::ArcSwapOption;
#[cfg(target_os = "linux")]
use futures_util::FutureExt;
#[cfg(target_os = "linux")]
use mount_rs_core::ErrorCode;
use mount_rs_core::{FsDriver, FsError};
#[cfg(target_os = "linux")]
use mount_rs_core::{S_IFDIR, S_IFMT};
#[cfg(target_os = "linux")]
use tokio::sync::{Notify, watch};

use crate::device::DEFAULT_MAX_FRAME;
#[cfg(target_os = "linux")]
use crate::device::FuseDevice;
#[cfg(target_os = "linux")]
use crate::session::PreparedRead;
#[cfg(target_os = "linux")]
use crate::session::{FuseSession, FuseSessionOptions};

/// Which Linux mount authority to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountMode {
    /// Use the direct `mount(2)` path as root and `fusermount3` otherwise.
    Auto,
    /// Open the device in this process and call `mount(2)`.  The caller needs
    /// `CAP_SYS_ADMIN` (normally uid 0).
    Privileged,
    /// Ask `fusermount3`/`fusermount` to mount and return its device fd over a
    /// Unix socket using `SCM_RIGHTS`.
    Rootless,
}

/// The native FUSE transport phase that terminated a live session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FuseTransportErrorKind {
    Read,
    Protocol,
    Write,
    Task,
}

/// An owned terminal failure from the native FUSE device/session loop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuseTransportError {
    pub kind: FuseTransportErrorKind,
    pub message: String,
    pub raw_os_error: Option<i32>,
}

/// Synchronous callback invoked once for the first terminal native-session
/// failure. The callback receives an owned value and never borrows the device,
/// session, or mount lifecycle state.
pub type FuseTransportErrorHook = Arc<dyn Fn(FuseTransportError) + Send + Sync + 'static>;

/// Optional hooks for [`FuseMount`]. Kept separate from [`MountOptions`] so
/// existing struct literals remain source-compatible.
#[derive(Clone, Default)]
pub struct FuseMountHooks {
    pub on_transport_error: Option<FuseTransportErrorHook>,
}

#[cfg(target_os = "linux")]
impl FuseTransportError {
    fn from_io(kind: FuseTransportErrorKind, error: &io::Error) -> Self {
        Self {
            kind,
            message: error.to_string(),
            raw_os_error: error.raw_os_error(),
        }
    }

    fn from_message(kind: FuseTransportErrorKind, message: String) -> Self {
        Self {
            kind,
            message,
            raw_os_error: None,
        }
    }
}

/// Options for a native Linux FUSE mount.
#[derive(Debug, Clone)]
pub struct MountOptions {
    pub mode: MountMode,
    pub fsname: String,
    pub subtype: Option<String>,
    pub default_permissions: bool,
    pub allow_other: bool,
    pub read_only: bool,
    /// Zero metadata TTLs and direct file I/O; needed without cross-mount invalidation.
    pub uncached: bool,
    /// Treat implicit close-time flushes as buffered. Explicit syncs still run.
    pub defer_close_flush: bool,
    /// Cache attributes and missing names for a private fenced workspace with server atime disabled.
    pub workspace_cache: bool,
    /// Coalesce dirty pages in the kernel for a private fenced workspace.
    pub workspace_writeback: bool,
    pub max_read: Option<u32>,
    /// Additional kernel/libfuse mount options. Each item is one option, not
    /// another argv element or a shell fragment.
    pub mount_options: Vec<String>,
    /// Device used by the privileged path. Rootless mounting never opens it.
    pub device: PathBuf,
    /// Maximum bytes accepted from one native FUSE device read. Native Linux
    /// mounts require enough room for a modern WRITE frame plus one page.
    pub max_frame: usize,
    pub init_timeout: Duration,
    pub unmount_timeout: Duration,
}

impl Default for MountOptions {
    fn default() -> Self {
        Self {
            mode: MountMode::Auto,
            fsname: "mount-rs".to_owned(),
            subtype: None,
            default_permissions: true,
            allow_other: false,
            read_only: false,
            uncached: false,
            defer_close_flush: false,
            workspace_cache: false,
            workspace_writeback: false,
            max_read: None,
            mount_options: Vec::new(),
            device: PathBuf::from("/dev/fuse"),
            max_frame: DEFAULT_MAX_FRAME,
            init_timeout: Duration::from_secs(10),
            unmount_timeout: Duration::from_secs(10),
        }
    }
}

// Native mounts only accept modern protocol sessions (7.12+), whose WRITE
// request body is 40 bytes. FUSE negotiation floors max_write at one page, so
// the receive frame must fit the request header, that body, and one page of
// payload. Keeping this floor at the mount boundary prevents INIT from
// advertising a write frame that FuseDevice would reject as oversized.
#[cfg(target_os = "linux")]
const MIN_NATIVE_MAX_FRAME: usize = crate::IN_HEADER_SIZE + 40 + crate::FUSE_PAGE_SIZE;

/// Errors from validation, the native helper, or the session lifecycle.
#[derive(Debug)]
pub enum MountError {
    UnsupportedPlatform,
    InvalidMountpoint {
        path: PathBuf,
        reason: String,
    },
    InvalidOption(String),
    Driver(FsError),
    Io(io::Error),
    Protocol(crate::ProtocolError),
    Native(String),
    Timeout {
        operation: &'static str,
        after: Duration,
    },
    Lifecycle(String),
}

impl fmt::Display for MountError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedPlatform => f.write_str(
                "native Linux FUSE is unsupported on this platform; use the NFS transport on macOS",
            ),
            Self::InvalidMountpoint { path, reason } => {
                write!(f, "mountpoint '{}' is not usable: {reason}", path.display())
            }
            Self::InvalidOption(reason) => f.write_str(reason),
            Self::Driver(error) => write!(f, "driver root is not usable: {error}"),
            Self::Io(error) => error.fmt(f),
            Self::Protocol(error) => write!(f, "FUSE protocol error: {error}"),
            Self::Native(error) => f.write_str(error),
            Self::Timeout { operation, after } => {
                write!(
                    f,
                    "{operation} did not finish within {}ms",
                    after.as_millis()
                )
            }
            Self::Lifecycle(error) => f.write_str(error),
        }
    }
}

impl std::error::Error for MountError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Driver(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Protocol(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for MountError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<crate::ProtocolError> for MountError {
    fn from(error: crate::ProtocolError) -> Self {
        Self::Protocol(error)
    }
}

/// Native request counts at the end of a session. Counts refer to decoded
/// kernel messages, including requests for which the kernel expects no reply.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FuseSessionStats {
    pub requests: u64,
    pub reads: u64,
    pub writes: u64,
    /// Writes submitted alongside at least one independent write.
    pub grouped_writes: u64,
    /// Largest group, counting only multi-write submissions.
    pub peak_write_group: usize,
    /// Reads that had to wait for a worker, including any later interrupted.
    pub queued_reads: u64,
    /// Maximum number of waiting reads, excluding active workers.
    pub peak_pending_reads: usize,
    /// Reads rejected with EAGAIN because the pending queue was full.
    pub rejected_reads: u64,
    /// Reads cancelled by an interrupt, excluding races won by the reply.
    pub interrupted_reads: u64,
}

/// A live native FUSE mount.
#[cfg(target_os = "linux")]
pub struct FuseMount {
    state: Arc<MountState>,
    mountpoint: PathBuf,
}

#[cfg(not(target_os = "linux"))]
#[derive(Debug)]
pub struct FuseMount;

#[cfg(target_os = "linux")]
impl fmt::Debug for FuseMount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FuseMount")
            .field("mountpoint", &self.mountpoint)
            .field("mode", &self.state.mode)
            .field("active", &self.is_active())
            .finish()
    }
}

#[cfg(target_os = "linux")]
impl FuseMount {
    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn mode(&self) -> MountMode {
        self.state.mode
    }

    /// Whether the session task is still serving requests.
    pub fn is_active(&self) -> bool {
        self.state.is_active()
    }

    /// Wait until the device loop has destroyed its session and dropped the
    /// device descriptor.
    pub async fn wait_closed(&self) {
        self.state
            .wait_for(|lifecycle| lifecycle.session == SessionPhase::Closed)
            .await;
    }

    /// Unmount this mount exactly once. Concurrent callers share the same
    /// operation; a failed graceful unmount leaves the mount live and permits
    /// a later retry.
    pub async fn unmount(&self) -> Result<(), MountError> {
        // Join the running attempt or start one, then wait for a published
        // result. A result left by an earlier attempt is replaced by
        // `Running` when this call starts a new one, so the value read here
        // is never older than this call.
        MountState::start_unmount(&self.state);
        let lifecycle = self
            .state
            .wait_for(|lifecycle| matches!(lifecycle.unmount, UnmountPhase::Finished(_)))
            .await;
        match lifecycle.unmount {
            UnmountPhase::Finished(result) => result.map_err(MountError::Lifecycle),
            UnmountPhase::Idle | UnmountPhase::Running => {
                unreachable!("wait_for returned an unfinished unmount")
            }
        }
    }
}

impl FuseMount {
    /// Get final counters once the native request loop has stopped. Returns
    /// `None` while serving, on unsupported platforms, or if the session was
    /// aborted before it could publish its totals.
    pub fn session_stats(&self) -> Option<FuseSessionStats> {
        #[cfg(target_os = "linux")]
        {
            self.state.stats.get().copied()
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    /// The configured `fsname` exposed as the native mount source. Unsupported
    /// platforms have no native FUSE source.
    pub fn source(&self) -> Option<&str> {
        #[cfg(target_os = "linux")]
        {
            Some(self.state.options.fsname.as_str())
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for FuseMount {
    fn drop(&mut self) {
        MountState::start_unmount(&self.state);
    }
}

/// Mount a driver at an existing directory.
///
/// No native operation is attempted until this function is called. On Linux,
/// the returned future resolves only after the kernel's `FUSE_INIT` exchange
/// has completed, so a successful call means the session is serving requests.
pub async fn mount(
    driver: Arc<dyn FsDriver>,
    mountpoint: impl AsRef<Path>,
    options: MountOptions,
) -> Result<FuseMount, MountError> {
    mount_with_hooks(driver, mountpoint, options, FuseMountHooks::default()).await
}

/// Mount a driver with native-session lifecycle hooks.
pub async fn mount_with_hooks(
    driver: Arc<dyn FsDriver>,
    mountpoint: impl AsRef<Path>,
    options: MountOptions,
    hooks: FuseMountHooks,
) -> Result<FuseMount, MountError> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (driver, mountpoint, options, hooks);
        Err(MountError::UnsupportedPlatform)
    }

    #[cfg(target_os = "linux")]
    {
        mount_linux(driver, mountpoint.as_ref(), options, hooks).await
    }
}

#[cfg(target_os = "linux")]
async fn mount_linux(
    driver: Arc<dyn FsDriver>,
    mountpoint: &Path,
    options: MountOptions,
    hooks: FuseMountHooks,
) -> Result<FuseMount, MountError> {
    use std::os::fd::AsRawFd;

    let target = validate_mountpoint(mountpoint)?;
    validate_options(&options)?;
    if mounted_at(&target) {
        return Err(MountError::InvalidMountpoint {
            path: target,
            reason: "a filesystem is already mounted there".to_owned(),
        });
    }

    let root = driver.stat("/").await.map_err(MountError::Driver)?;
    if root.mode & S_IFMT != S_IFDIR {
        return Err(MountError::InvalidMountpoint {
            path: target,
            reason: format!(
                "the driver's root must be a directory (mode 0o{:o})",
                root.mode
            ),
        });
    }

    let uid = unsafe { libc::geteuid() as u32 };
    let gid = unsafe { libc::getegid() as u32 };
    let (mode, helper) = choose_mode(options.mode, uid)?;
    let fd = match mode {
        MountMode::Privileged => {
            let fd = open_fuse_fd(&options.device)?;
            if let Err(error) =
                mount_privileged(&target, &options, fd.as_raw_fd(), root.mode, uid, gid)
            {
                return Err(MountError::Native(format!(
                    "mount(2) failed for '{}': {error}",
                    target.display()
                )));
            }
            fd
        }
        MountMode::Rootless => {
            let helper = helper
                .as_deref()
                .ok_or_else(|| MountError::Native("no fusermount helper was found".to_owned()))?;
            mount_rootless(&target, &options, helper).await?
        }
        MountMode::Auto => unreachable!("choose_mode resolves Auto"),
    };

    let device = match FuseDevice::from_owned_fd(fd, options.max_frame) {
        Ok(device) => device,
        Err(error) => {
            force_unmount_async(mode, &target, helper.as_deref(), options.unmount_timeout).await;
            return Err(MountError::Io(error));
        }
    };
    // Keep the transport buffer and protocol decoder on the same boundary.
    // The default is one MiB, but callers may deliberately choose a smaller
    // frame ceiling for a constrained device.
    let mut session_options = FuseSessionOptions {
        max_request: options.max_frame,
        workspace_cache: options.workspace_cache,
        // All namespace mutations on this workspace go through this mount,
        // so the kernel invalidates its own negative entries on creation.
        negative_timeout: Duration::from_secs(u64::from(options.workspace_cache)),
        flush_mechanism: if options.defer_close_flush {
            crate::session::FuseFlushMechanism::Noflush
        } else {
            crate::session::FuseFlushMechanism::Sync
        },
        ..FuseSessionOptions::default()
    };
    if options.workspace_writeback {
        session_options.init.flags |= crate::constants::FUSE_WRITEBACK_CACHE;
    }
    let session_options = if options.uncached {
        session_options.without_kernel_cache()
    } else {
        session_options
    };
    let session = FuseSession::with_options(driver, session_options);
    let state = Arc::new(MountState::new(
        mode,
        target.clone(),
        options.clone(),
        helper,
        hooks,
    ));
    let task_state = Arc::clone(&state);
    let task = tokio::spawn(run_session(session, device, task_state));
    state.set_task(task);
    let mounted = FuseMount {
        state: Arc::clone(&state),
        mountpoint: target,
    };

    let ready = tokio::time::timeout(options.init_timeout, state.wait_ready()).await;
    match ready {
        Ok(Ok(())) => Ok(mounted),
        Ok(Err(error)) => {
            let _ = mounted.unmount().await;
            Err(MountError::Lifecycle(error))
        }
        Err(_) => {
            let timeout = options.init_timeout;
            let _ = mounted.unmount().await;
            Err(MountError::Timeout {
                operation: "FUSE_INIT",
                after: timeout,
            })
        }
    }
}

/// Whether the session task is serving the device.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionPhase {
    /// The task is running but `FUSE_INIT` has not been answered.
    Initialising,
    Serving,
    /// The task has finished, or was aborted, and the device is closed.
    Closed,
}

/// The unmount operation. Only [`MountState::start_unmount`] moves this to
/// `Running`, and only the operation it started moves it to `Finished`, so
/// two unmount operations never overlap.
#[cfg(target_os = "linux")]
#[derive(Clone, Debug, PartialEq, Eq)]
enum UnmountPhase {
    Idle,
    Running,
    Finished(Result<(), String>),
}

/// Everything a lifecycle observer can ask about a mount, published as one
/// value so no observer sees a mixture of two transitions.
#[cfg(target_os = "linux")]
#[derive(Clone, Debug)]
struct Lifecycle {
    session: SessionPhase,
    unmount: UnmountPhase,
    /// Whether the kernel mount is believed to be present.
    mounted: bool,
}

#[cfg(target_os = "linux")]
impl Lifecycle {
    /// A mount is active while its session is alive and no teardown owns it.
    /// A failed graceful unmount leaves the session alive, so the mount is
    /// active again once that attempt finishes.
    fn active(&self) -> bool {
        self.session != SessionPhase::Closed && self.unmount != UnmountPhase::Running
    }

    /// Claim the unmount operation. Returns whether the caller now owns it.
    fn begin_unmount(&mut self) -> bool {
        match (&self.unmount, self.mounted) {
            (UnmountPhase::Running, _) => false,
            (UnmountPhase::Idle, false) => {
                self.unmount = UnmountPhase::Finished(Ok(()));
                false
            }
            (UnmountPhase::Finished(_), false) => false,
            (UnmountPhase::Idle | UnmountPhase::Finished(_), true) => {
                self.unmount = UnmountPhase::Running;
                true
            }
        }
    }

    /// Publish the result of the running unmount. `torn_down` carries whether
    /// the kernel mount is still present when the attempt stopped the
    /// session; `None` means the attempt failed before touching either.
    fn finish_unmount(&mut self, result: Result<(), String>, torn_down: Option<bool>) {
        if let Some(mounted) = torn_down {
            self.session = SessionPhase::Closed;
            self.mounted = mounted;
        }
        self.unmount = UnmountPhase::Finished(result);
    }
}

/// A one-way stop signal. The flag is the state; the notifier only wakes
/// waiters. No permit is ever stored, so one waiter cannot consume a wakeup
/// meant for another.
#[cfg(target_os = "linux")]
struct StopLatch {
    set: AtomicBool,
    notify: Notify,
}

#[cfg(target_os = "linux")]
impl StopLatch {
    fn new() -> Self {
        Self {
            set: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn is_set(&self) -> bool {
        self.set.load(Ordering::Acquire)
    }

    fn trigger(&self) {
        self.set.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Resolve once the latch is set, including when it was set before this
    /// call. The waiter is created before the flag is read: Tokio delivers
    /// `notify_waiters()` to every `Notified` that already exists, polled or
    /// not, so a trigger between the read and the await is not lost.
    async fn wait(&self) {
        let notified = self.notify.notified();
        if self.is_set() {
            return;
        }
        notified.await;
    }
}

#[cfg(target_os = "linux")]
struct MountState {
    mode: MountMode,
    mountpoint: PathBuf,
    options: MountOptions,
    helper: Option<PathBuf>,
    lifecycle: watch::Sender<Lifecycle>,
    stop: StopLatch,
    /// Stored once by `set_task` and taken by whichever teardown path gets
    /// there first; nothing reads it in place, so a swap is enough.
    task: ArcSwapOption<tokio::task::JoinHandle<()>>,
    /// The first transport error; later ones do not replace it.
    transport_error: OnceLock<String>,
    stats: OnceLock<FuseSessionStats>,
    transport_error_reported: AtomicBool,
    hooks: FuseMountHooks,
}

#[cfg(target_os = "linux")]
impl MountState {
    fn new(
        mode: MountMode,
        mountpoint: PathBuf,
        options: MountOptions,
        helper: Option<PathBuf>,
        hooks: FuseMountHooks,
    ) -> Self {
        Self {
            mode,
            mountpoint,
            options,
            helper,
            lifecycle: watch::Sender::new(Lifecycle {
                session: SessionPhase::Initialising,
                unmount: UnmountPhase::Idle,
                mounted: true,
            }),
            stop: StopLatch::new(),
            task: ArcSwapOption::empty(),
            transport_error: OnceLock::new(),
            stats: OnceLock::new(),
            transport_error_reported: AtomicBool::new(false),
            hooks,
        }
    }

    fn is_active(&self) -> bool {
        self.lifecycle.borrow().active()
    }

    #[cfg(test)]
    fn is_closed(&self) -> bool {
        self.lifecycle.borrow().session == SessionPhase::Closed
    }

    #[cfg(test)]
    fn is_mounted(&self) -> bool {
        self.lifecycle.borrow().mounted
    }

    /// Tell a synthetic test mount that there is no kernel mount to remove.
    #[cfg(test)]
    fn forget_mount(&self) {
        self.lifecycle
            .send_modify(|lifecycle| lifecycle.mounted = false);
    }

    /// Wait until the lifecycle satisfies `condition` and return that value.
    async fn wait_for(&self, condition: impl FnMut(&Lifecycle) -> bool) -> Lifecycle {
        let mut lifecycle = self.lifecycle.subscribe();
        lifecycle
            .wait_for(condition)
            .await
            .expect("the mount state owns the lifecycle sender")
            .clone()
    }

    // Linux can disconnect the device before fusermount returns. A read
    // then sees ENODEV. The kernel can also discard a background RELEASE
    // that already closed its handle, so its reply no longer has a waiter.
    // Keep reporting errors during normal service and on all data replies.
    fn device_disconnected(&self, error: &io::Error) -> bool {
        error.raw_os_error() == Some(libc::ENODEV)
            && self.lifecycle.borrow().unmount == UnmountPhase::Running
    }

    fn discarded_release(&self, opcode: u32, reply: &[u8], error: &FuseTransportError) -> bool {
        matches!(opcode, crate::FUSE_RELEASE | crate::FUSE_RELEASEDIR)
            && error.kind == FuseTransportErrorKind::Write
            && matches!(error.raw_os_error, Some(libc::ENOENT | libc::ENODEV))
            && reply.get(4..8) == Some(0i32.to_le_bytes().as_slice())
            && self.lifecycle.borrow().unmount == UnmountPhase::Running
    }

    fn record_transport_error(&self, error: FuseTransportError) {
        self.transport_error.get_or_init(|| error.message.clone());
        if self.transport_error_reported.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(hook) = &self.hooks.on_transport_error {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(error)));
        }
    }

    fn set_task(&self, task: tokio::task::JoinHandle<()>) {
        self.task.store(Some(Arc::new(task)));
    }

    fn request_stop(&self) {
        self.stop.trigger();
    }

    fn abort_task(&self) {
        if let Some(task) = self.task.swap(None).and_then(Arc::into_inner) {
            task.abort();
        }
        // Aborting the owner task drops the device descriptor without giving
        // `run_session` a chance to publish its normal terminal state. Keep
        // wait_closed() and lifecycle observers from waiting forever on that
        // bounded fallback path.
        self.mark_closed();
    }

    fn mark_serving(&self) {
        self.lifecycle.send_if_modified(|lifecycle| {
            let initialising = lifecycle.session == SessionPhase::Initialising;
            if initialising {
                lifecycle.session = SessionPhase::Serving;
            }
            initialising
        });
    }

    fn mark_closed(&self) {
        self.lifecycle.send_if_modified(|lifecycle| {
            let open = lifecycle.session != SessionPhase::Closed;
            lifecycle.session = SessionPhase::Closed;
            open
        });
    }

    async fn wait_ready(&self) -> Result<(), String> {
        let lifecycle = self
            .wait_for(|lifecycle| lifecycle.session != SessionPhase::Initialising)
            .await;
        if lifecycle.session == SessionPhase::Serving {
            return Ok(());
        }
        Err(self
            .transport_error
            .get()
            .cloned()
            .unwrap_or_else(|| "FUSE session closed before FUSE_INIT".to_owned()))
    }

    /// Start the unmount operation unless one is running or there is nothing
    /// mounted. The transition and the claim are one step, so concurrent
    /// callers, a retry and `Drop` cannot start a second operation.
    fn start_unmount(state: &Arc<Self>) {
        let mut claimed = false;
        state.lifecycle.send_if_modified(|lifecycle| {
            let before = lifecycle.unmount.clone();
            claimed = lifecycle.begin_unmount();
            lifecycle.unmount != before
        });
        if !claimed {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(Arc::clone(state).perform_unmount());
        } else {
            // A destructor can run after a runtime has gone away. We cannot
            // issue a blocking unmount there, but closing the session task's fd
            // still aborts the kernel connection and avoids an fd leak.
            state.request_stop();
            state.abort_task();
            state.lifecycle.send_modify(|lifecycle| {
                lifecycle.finish_unmount(
                    Err("cannot unmount after the Tokio runtime has stopped".to_owned()),
                    None,
                );
            });
        }
    }

    /// Run the unmount this task claimed in `start_unmount` and publish its
    /// result.
    async fn perform_unmount(self: Arc<Self>) {
        let timeout = self.options.unmount_timeout;
        if self.options.workspace_writeback && mounted_at(&self.mountpoint) {
            let result = self.sync_workspace(timeout).await;
            if let Err(error) = result {
                self.lifecycle.send_modify(|lifecycle| {
                    lifecycle.finish_unmount(Err(error.to_string()), None);
                });
                return;
            }
        }
        let mut forced_deadline = None;
        let mut forced_mount_present = None;
        // A helper waiting for an in-flight kernel request cannot make
        // progress until the serving task's descriptor is closed. Give a
        // graceful helper a short opportunity to finish normally, then stop
        // the session while the helper remains pending so a blocked backend
        // read cannot consume the entire public unmount timeout.
        let graceful = attempt_unmount(&self, timeout);
        tokio::pin!(graceful);
        let stop_grace = tokio::time::sleep(FORCED_STOP_GRACE);
        tokio::pin!(stop_grace);
        let graceful_attempt = if self.options.workspace_writeback {
            // A lazy detach could discard new dirty pages or hide a failed
            // writeback. Leave a busy workspace serving so it can be retried.
            let outcome = match graceful.await {
                UnmountAttempt::Busy(error) => Err(error),
                UnmountAttempt::TimedOut => Err(MountError::Timeout {
                    operation: "unmount",
                    after: timeout,
                }),
                attempt => Ok(attempt),
            };
            match outcome {
                Ok(attempt) => attempt,
                Err(error) => {
                    self.lifecycle.send_modify(|lifecycle| {
                        lifecycle.finish_unmount(Err(error.to_string()), None);
                    });
                    return;
                }
            }
        } else {
            tokio::select! {
                attempt = &mut graceful => attempt,
                _ = &mut stop_grace => {
                    // Let the session loop observe the stop signal and drain its
                    // positional-read workers before the helper deadline. An
                    // immediate owner-task abort drops the JoinSet without
                    // waiting for those workers to release an in-flight kernel
                    // request, which can leave fusermount blocked indefinitely.
                    self.request_stop();
                    graceful.await
                }
            }
        };
        let result: Result<(), MountError> = match graceful_attempt {
            UnmountAttempt::Done => Ok(()),
            UnmountAttempt::TimedOut => {
                // A graceful native unmount can wait for an in-flight kernel
                // request to finish. Cancel the session before asking for a
                // lazy detach so a blocked backend future cannot deadlock the
                // forced phase behind the same request.
                self.request_stop();
                let task = self.task.swap(None).and_then(Arc::into_inner);
                // Keep the forced phase within the same bounded teardown
                // contract as the graceful attempt. A third of the
                // configured timeout leaves margin below the timeout plus
                // half-timeout regression bound, while the cap prevents a
                // blocked session from extending forced teardown indefinitely.
                let forced_budget = (timeout / 3).min(READ_TASK_DRAIN_TIMEOUT);
                let forced_phase_deadline = Instant::now() + forced_budget;
                if let Some(task) = task {
                    // Give a normally polling session a short opportunity to
                    // observe the stop request and run its terminal cleanup.
                    // A session blocked in the kernel's device read cannot
                    // observe that request; the drain helper aborts the owner
                    // task when this shared deadline expires, closing the
                    // descriptor before lazy detach starts.
                    drain_session_task(&self, task, Some(forced_phase_deadline)).await;
                }
                force_unmount_until(
                    self.mode,
                    &self.mountpoint,
                    self.helper.as_deref(),
                    forced_phase_deadline,
                )
                .await;
                forced_deadline = Some(forced_phase_deadline);
                let mount_still_present = mounted_at(&self.mountpoint);
                forced_mount_present = Some(mount_still_present);
                self.record_transport_error(FuseTransportError::from_message(
                    FuseTransportErrorKind::Task,
                    if mount_still_present {
                        format!(
                            "FUSE unmount of '{}' exceeded {}ms; forced teardown was requested but the mount remains present",
                            self.mountpoint.display(),
                            timeout.as_millis()
                        )
                    } else {
                        format!(
                            "FUSE unmount of '{}' exceeded {}ms; forced teardown was requested",
                            self.mountpoint.display(),
                            timeout.as_millis()
                        )
                    },
                ));
                Err(MountError::Timeout {
                    operation: "unmount",
                    after: timeout,
                })
            }
            UnmountAttempt::Busy(error) => {
                // fusermount can report EBUSY after the session has stopped
                // while the kernel is still draining an in-flight request.
                // Treat that specific helper outcome as a forced-teardown
                // handoff; unrelated helper failures remain ordinary errors.
                self.request_stop();
                let forced_phase_deadline = Instant::now() + FORCED_STOP_GRACE;
                let task = self.task.swap(None).and_then(Arc::into_inner);
                if let Some(task) = task {
                    // The normal helper returned EBUSY before the session
                    // descriptor had necessarily been dropped. Drain the
                    // aborted owner task before asking fusermount for a lazy
                    // detach, otherwise the helper can observe the same
                    // outstanding FUSE connection and fail again with EBUSY.
                    drain_session_task(&self, task, Some(forced_phase_deadline)).await;
                }
                let forced = force_unmount_until(
                    self.mode,
                    &self.mountpoint,
                    self.helper.as_deref(),
                    forced_phase_deadline,
                )
                .await;
                forced_deadline = Some(forced_phase_deadline);
                let mount_still_present = mounted_at(&self.mountpoint);
                // A successful lazy detach may leave the mount listed until
                // the kernel releases the blocked request. Treat the helper
                // success as the authoritative teardown handoff; the
                // blocked request is expected to complete with an error after
                // the serving descriptor has been closed.
                forced_mount_present = Some(if forced { false } else { mount_still_present });
                if !forced && mount_still_present {
                    self.record_transport_error(FuseTransportError::from_message(
                        FuseTransportErrorKind::Task,
                        format!(
                            "FUSE unmount helper reported a busy mount; forced teardown was requested but '{}' remains present",
                            self.mountpoint.display()
                        ),
                    ));
                    Err(error)
                } else {
                    Ok(())
                }
            }
            UnmountAttempt::Failed(_error) if !mounted_at(&self.mountpoint) => Ok(()),
            UnmountAttempt::Failed(error) => {
                // The helper failed and the mount is still there: the session
                // keeps serving and a later call may retry.
                self.lifecycle.send_modify(|lifecycle| {
                    lifecycle.finish_unmount(Err(error.to_string()), None);
                });
                return;
            }
        };

        self.request_stop();
        let task = self.task.swap(None).and_then(Arc::into_inner);
        if let Some(task) = task {
            drain_session_task(&self, task, forced_deadline).await;
        }
        // A normal task exit closes the session from `run_session`; the
        // timeout/cancellation branches above do not necessarily get there.
        // Publishing the closed session, the mount's presence and the result
        // together means no observer sees a result for a session that still
        // looks open.
        let mounted = forced_mount_present.unwrap_or(false);
        let result = result.map_err(|error| error.to_string());
        self.lifecycle.send_modify(|lifecycle| {
            lifecycle.finish_unmount(result, Some(mounted));
        });
    }

    async fn sync_workspace(&self, timeout: Duration) -> Result<(), MountError> {
        let arguments = [
            PathBuf::from("-f"),
            PathBuf::from("--"),
            self.mountpoint.clone(),
        ];
        match run_child(OsStr::new("sync"), &arguments, timeout).await? {
            Some(outcome) if outcome.status.success() => Ok(()),
            Some(outcome) => Err(MountError::Native(format!(
                "workspace sync failed for '{}': {}",
                self.mountpoint.display(),
                outcome.stderr
            ))),
            None => Err(MountError::Timeout {
                operation: "workspace sync",
                after: timeout,
            }),
        }
    }
}

#[cfg(target_os = "linux")]
async fn drain_session_task(
    state: &MountState,
    mut task: tokio::task::JoinHandle<()>,
    deadline: Option<Instant>,
) {
    // A forced unmount has already consumed part of its phase budget while
    // running the abort/lazy-detach ladder. Drain the session only for the
    // time left in that same budget; otherwise a stuck task turns the
    // documented two-phase bound into a third full timeout.
    let remaining = deadline
        .map(|deadline| deadline.saturating_duration_since(Instant::now()))
        .unwrap_or(state.options.unmount_timeout);
    if remaining.is_zero() {
        task.abort();
        let _ = task.await;
    } else {
        match tokio::time::timeout(remaining, &mut task).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                state.record_transport_error(FuseTransportError::from_message(
                    FuseTransportErrorKind::Task,
                    format!("FUSE task failed during teardown: {error}"),
                ));
            }
            Err(_) => {
                task.abort();
                let _ = task.await;
            }
        }
    }
}

#[cfg(target_os = "linux")]
async fn run_session(mut session: FuseSession, device: FuseDevice, state: Arc<MountState>) {
    let device = Arc::new(device);
    let mut failure = match std::panic::AssertUnwindSafe(run_session_loop(
        &mut session,
        Arc::clone(&device),
        Arc::clone(&state),
    ))
    .catch_unwind()
    .await
    {
        Ok(failure) => failure,
        Err(_) => Some(FuseTransportError::from_message(
            FuseTransportErrorKind::Task,
            "FUSE session task panicked".to_owned(),
        )),
    };

    let cleanup = tokio::time::timeout(
        state.options.unmount_timeout,
        std::panic::AssertUnwindSafe(session.destroy()).catch_unwind(),
    )
    .await;
    match cleanup {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            failure.get_or_insert_with(|| {
                FuseTransportError::from_message(
                    FuseTransportErrorKind::Task,
                    "FUSE session cleanup panicked".to_owned(),
                )
            });
        }
        Err(_) => {
            failure.get_or_insert_with(|| {
                FuseTransportError::from_message(
                    FuseTransportErrorKind::Task,
                    format!(
                        "FUSE session cleanup did not finish within {}ms",
                        state.options.unmount_timeout.as_millis()
                    ),
                )
            });
        }
    }

    if let Some(error) = failure {
        state.record_transport_error(error);
    }
    state.mark_closed();
}

#[cfg(target_os = "linux")]
const MAX_PARALLEL_READS: usize = 16;

#[cfg(target_os = "linux")]
// A buffered read can generate several requests, including readahead.
// Queue descriptors only. The same 16 workers still bound backend I/O
// and reply buffers. A hard cap leaves the pump responsive to interrupts
// and DESTROY even when a backend has stopped making progress.
const MAX_PENDING_READS: usize = 1024;

// Bound scratch space separately from the negotiated frame size. Large
// writes still borrow the original message in the serial dispatcher.
#[cfg(target_os = "linux")]
const WRITE_GROUP_LIMIT: usize = 8;
#[cfg(target_os = "linux")]
const WRITE_BUFFER_LIMIT: usize = 64 * 1024;

#[cfg(target_os = "linux")]
#[derive(Default)]
struct WriteGroup {
    jobs: Vec<crate::session::PreparedWrite>,
    payloads: [Vec<u8>; WRITE_GROUP_LIMIT],
}

#[cfg(target_os = "linux")]
impl WriteGroup {
    fn push(&mut self, session: &mut FuseSession, request: &crate::Request<'_>) -> bool {
        let Some((job, data)) = session.prepare_write(request) else {
            return false;
        };
        if data.len() > WRITE_BUFFER_LIMIT
            || self.jobs.len() == WRITE_GROUP_LIMIT
            || self.jobs.iter().any(|w| w.identity == job.identity)
        {
            return false;
        }
        let bytes = &mut self.payloads[self.jobs.len()];
        bytes.clear();
        bytes.reserve_exact(data.len());
        bytes.extend_from_slice(data);
        self.jobs.push(job);
        true
    }

    // Only consume messages already available. Never delay a lone
    // writer to fill a group. Preserve the first other message (or
    // device error) for dispatch after all the preceding replies.
    fn collect_ready(
        &mut self,
        device: &FuseDevice,
        session: &mut FuseSession,
        receive: &mut [u8],
    ) -> Option<io::Result<Option<usize>>> {
        while self.jobs.len() < WRITE_GROUP_LIMIT {
            let frame = device.read_frame_into(receive).now_or_never()?;
            match frame {
                Ok(Some(bytes)) => {
                    if bytes.get(4..8) == Some(crate::FUSE_WRITE.to_le_bytes().as_slice())
                        && let Ok(request) = crate::Request::decode(bytes, session.max_request)
                        && self.push(session, &request)
                    {
                        continue;
                    }
                    return Some(Ok(Some(bytes.len())));
                }
                Ok(None) => return Some(Ok(None)),
                Err(error) => return Some(Err(error)),
            }
        }
        None
    }

    async fn reply(
        &self,
        device: &FuseDevice,
        state: &MountState,
        i: usize,
    ) -> Result<Option<mount_rs_core::Stats>, FuseTransportError> {
        if state.stop.is_set() {
            return Ok(None);
        }
        let mut buf = [0; crate::OUT_HEADER_SIZE + 8];
        let (reply, stat) = self.jobs[i].reply(&self.payloads[i], &mut buf).await;
        write_reply_until_stop(device, state, reply).await?;
        Ok(stat)
    }

    async fn run(
        &mut self,
        device: &FuseDevice,
        state: &MountState,
        session: &mut FuseSession,
    ) -> Result<(), FuseTransportError> {
        if self.jobs.len() == 1 {
            if let Some(stat) = self.reply(device, state, 0).await? {
                session.remember_write_stat(self.jobs[0].node, &stat);
            }
        } else {
            // One backend failure becomes one errno reply. Finish every
            // job even if writing a different reply to the device fails.
            let tasks = (0..self.jobs.len()).map(|i| self.reply(device, state, i));
            let writes = futures_util::future::join_all(tasks);
            for (job, result) in self
                .jobs
                .iter()
                .zip(mount_rs_core::storage::write_group::run(writes).await)
            {
                if let Some(stat) = result? {
                    session.remember_write_stat(job.node, &stat);
                }
            }
        }
        self.jobs.clear();
        Ok(())
    }
}

#[cfg(target_os = "linux")]
const READ_TASK_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

#[cfg(target_os = "linux")]
const FORCED_STOP_GRACE: Duration = Duration::from_millis(250);

#[cfg(target_os = "linux")]
type ReadTaskResult = (u64, Result<(), FuseTransportError>);

#[cfg(target_os = "linux")]
async fn write_reply_until_stop(
    device: &FuseDevice,
    state: &MountState,
    reply: &[u8],
) -> Result<(), FuseTransportError> {
    if state.stop.is_set() {
        return Ok(());
    }
    // The device takes each reply as one whole message, so concurrent
    // replies need no lock. `biased` checks the stop signal before every
    // poll of the write, so a reply that waited for the descriptor to become
    // writable is still dropped after a stop.
    tokio::select! {
        biased;
        _ = state.stop.wait() => Ok(()),
        result = device.write_frame(reply) => result.map_err(|error| {
            FuseTransportError::from_io(FuseTransportErrorKind::Write, &error)
        }),
    }
}

#[cfg(target_os = "linux")]
async fn write_terminal_reply(
    device: Arc<FuseDevice>,
    reply: Vec<u8>,
) -> Result<(), FuseTransportError> {
    device
        .write_frame(&reply)
        .await
        .map_err(|error| FuseTransportError::from_io(FuseTransportErrorKind::Write, &error))
}

#[cfg(target_os = "linux")]
async fn prepared_read_reply(prepared: PreparedRead, state: Arc<MountState>) -> Vec<u8> {
    let unique = prepared.unique();
    if state.stop.is_set() {
        crate::error_reply(unique, ErrorCode::Eio).to_vec()
    } else {
        tokio::select! {
            _ = state.stop.wait() => crate::error_reply(unique, ErrorCode::Eio).to_vec(),
            reply = prepared.reply() => reply,
        }
    }
}

#[cfg(target_os = "linux")]
fn read_task_join_error(error: tokio::task::JoinError) -> FuseTransportError {
    FuseTransportError::from_message(
        FuseTransportErrorKind::Task,
        if error.is_panic() {
            "FUSE read task panicked".to_owned()
        } else {
            format!("FUSE read task failed: {error}")
        },
    )
}

#[cfg(target_os = "linux")]
fn read_worker_drain_timeout_error() -> FuseTransportError {
    FuseTransportError::from_message(
        FuseTransportErrorKind::Task,
        format!(
            "FUSE read worker did not cancel within {}ms",
            READ_TASK_DRAIN_TIMEOUT.as_millis()
        ),
    )
}

#[cfg(target_os = "linux")]
fn spawn_prepared_read(
    read_tasks: &mut tokio::task::JoinSet<ReadTaskResult>,
    in_flight: &mut std::collections::HashMap<u64, tokio::task::AbortHandle>,
    prepared: PreparedRead,
    device: &Arc<FuseDevice>,
    state: &Arc<MountState>,
) {
    let unique = prepared.unique();
    let device = Arc::clone(device);
    let state = Arc::clone(state);
    let abort = read_tasks.spawn(async move {
        let reply = prepared_read_reply(prepared, Arc::clone(&state)).await;
        (unique, write_terminal_reply(device, reply).await)
    });
    in_flight.insert(unique, abort);
}

#[cfg(target_os = "linux")]
async fn drain_read_tasks(
    read_tasks: &mut tokio::task::JoinSet<ReadTaskResult>,
    in_flight: &mut std::collections::HashMap<u64, tokio::task::AbortHandle>,
) -> Option<FuseTransportError> {
    let mut failure = None;
    while let Some(task) = read_tasks.join_next().await {
        match task {
            Ok((unique, Ok(()))) => {
                in_flight.remove(&unique);
            }
            Ok((unique, Err(error))) => {
                in_flight.remove(&unique);
                failure.get_or_insert(error);
            }
            Err(error) if error.is_cancelled() => {}
            Err(error) => {
                in_flight.clear();
                failure.get_or_insert(read_task_join_error(error));
            }
        }
    }
    failure
}

#[cfg(target_os = "linux")]
async fn run_session_loop(
    session: &mut FuseSession,
    device: Arc<FuseDevice>,
    state: Arc<MountState>,
) -> Option<FuseTransportError> {
    let mut failure = None;
    // A completed worker keeps its slot until it is joined. This bounds
    // both live payloads and uncollected cancellation handles, and makes
    // pending reads FIFO even if a worker finishes during a device read.
    let mut read_tasks = tokio::task::JoinSet::<ReadTaskResult>::new();
    let mut in_flight: std::collections::HashMap<u64, tokio::task::AbortHandle> =
        std::collections::HashMap::new();
    let mut pending_reads = std::collections::VecDeque::<PreparedRead>::new();
    // The receiver is the sole writer. Publish once at shutdown so a
    // successful read needs no extra synchronization with its worker.
    let mut stats = FuseSessionStats::default();
    // This loop is the sole receiver. Prepared reads own everything they
    // need, so the next kernel request can reuse the same allocation.
    let mut receive = device.frame_buffer();
    let mut writes = WriteGroup::default();
    let mut buffered: Option<io::Result<Option<usize>>> = None;
    let mut serving = false;
    loop {
        if state.stop.is_set() {
            break;
        }
        while read_tasks.len() < MAX_PARALLEL_READS {
            let Some(prepared) = pending_reads.pop_front() else {
                break;
            };
            spawn_prepared_read(&mut read_tasks, &mut in_flight, prepared, &device, &state);
        }
        if state.stop.is_set() {
            break;
        }
        let frame = tokio::select! {
            _ = state.stop.wait() => break,
            task = read_tasks.join_next(), if !read_tasks.is_empty() => {
                match task {
                    Some(Ok((unique, Ok(())))) => {
                        in_flight.remove(&unique);
                    }
                    Some(Ok((unique, Err(error)))) => {
                        in_flight.remove(&unique);
                        failure = Some(error);
                        break;
                    }
                    None => {}
                    Some(Err(error)) if error.is_cancelled() => {
                        // Only an interrupt can cancel a worker while serving.
                        // Wait for its join result to decide who owns the one
                        // terminal reply. If the write won the race, joining
                        // succeeds and we send nothing further.
                        let target = in_flight.iter().find_map(|(&unique, task)| {
                            (task.id() == error.id()).then_some(unique)
                        });
                        let Some(target) = target else {
                            failure = Some(read_task_join_error(error));
                            break;
                        };
                        in_flight.remove(&target);
                        stats.interrupted_reads += 1;
                        let reply = crate::error_reply(target, ErrorCode::Eintr);
                        if let Err(error) = write_reply_until_stop(&device, &state, &reply).await {
                            failure = Some(error);
                            break;
                        }
                    }
                    Some(Err(error)) => {
                        in_flight.clear();
                        failure = Some(read_task_join_error(error));
                        break;
                    }
                }
                continue;
            }
            // Poll completed read tasks even if a stream of writes
            // to the same inode keeps filling the lookahead slot.
            result = async {
                match buffered.take() {
                    Some(frame) => frame.map(|message| message.map(|n| &receive[..n])),
                    None => device.read_frame_into(&mut receive).await,
                }
            } => result,
        };
        let frame = match frame {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(error) if state.device_disconnected(&error) => break,
            Err(error) => {
                failure = Some(FuseTransportError::from_io(
                    FuseTransportErrorKind::Read,
                    &error,
                ));
                break;
            }
        };
        if state.stop.is_set() {
            break;
        }
        let request = match session.decode(frame) {
            Ok(request) => request,
            Err(error) => {
                failure = Some(FuseTransportError::from_message(
                    FuseTransportErrorKind::Protocol,
                    error.to_string(),
                ));
                break;
            }
        };
        stats.requests += 1;
        match request.header.opcode {
            crate::FUSE_READ => stats.reads += 1,
            crate::FUSE_WRITE => stats.writes += 1,
            _ => {}
        }
        if request.header.opcode == crate::FUSE_DESTROY {
            // FUSE_DESTROY is a terminal request with no reply. The kernel
            // waits for the userspace device to close, so continuing through
            // ordinary dispatch would leave fusermount blocked waiting for a
            // frame that can never arrive. Abort read workers here; the
            // bounded terminal drain below prevents an uncooperative backend
            // future from keeping the device open forever, while
            // run_session() performs the final session-owned cleanup.
            pending_reads.clear();
            state.request_stop();
            // DESTROY has no reply path, so retaining blocked read workers
            // until the one-second drain deadline only delays device close
            // and can race the native teardown deadline. Abort the workers
            // immediately; drain_read_tasks still observes their cancellation
            // and preserves any already-recorded transport failure.
            read_tasks.abort_all();
            break;
        }
        if let Some(first) = session.prepare_create(&request) {
            let mut creates = vec![first];
            // Keep the first conflicting or unrelated request for normal
            // dispatch. Never reorder a create across a namespace mutation.
            while creates.len() < 8 {
                let Some(frame) = device.read_frame_into(&mut receive).now_or_never() else {
                    break;
                };
                if let Ok(Some(bytes)) = frame
                    && let Ok(request) = crate::Request::decode(bytes, session.max_request)
                    && let Some(create) = session.prepare_create(&request)
                    && !creates.iter().any(|pending| pending.path == create.path)
                {
                    creates.push(create);
                    continue;
                }
                buffered = Some(frame.map(|bytes| bytes.map(<[u8]>::len)));
                break;
            }
            stats.requests += creates.len() as u64 - 1;
            let mut trace = mount_rs_core::diagnostics::RequestTrace::new("fuse", "create_group");
            trace.stage("submit", format_args!("count={}", creates.len()));
            let dispatch = session.create_group(creates);
            tokio::pin!(dispatch);
            let result = tokio::select! {
                biased;
                _ = state.stop.wait() => {
                    let limit = (state.options.unmount_timeout / 3).min(READ_TASK_DRAIN_TIMEOUT);
                    match tokio::time::timeout(limit, dispatch).await {
                        Ok(result) => result,
                        Err(_) => {
                            failure = Some(FuseTransportError::from_message(
                                FuseTransportErrorKind::Task,
                                "timed out draining in-flight FUSE creates".to_owned(),
                            ));
                            break;
                        }
                    }
                }
                result = &mut dispatch => result,
            };
            let replies = match result {
                Ok(replies) => replies,
                Err(error) => {
                    failure = Some(FuseTransportError::from_message(
                        FuseTransportErrorKind::Protocol,
                        error.to_string(),
                    ));
                    break;
                }
            };
            for reply in replies {
                if let Err(error) =
                    write_reply_until_stop(&device, &state, &reply.encode(&mut [])).await
                {
                    failure = Some(error);
                    break;
                }
            }
            if failure.is_some() {
                break;
            }
            continue;
        }

        if request.header.opcode == crate::FUSE_WRITE && writes.push(session, &request) {
            buffered = writes.collect_ready(&device, session, &mut receive);
            let count = writes.jobs.len();
            if count > 1 {
                stats.requests += count as u64 - 1;
                stats.writes += count as u64 - 1;
                stats.grouped_writes += count as u64;
                stats.peak_write_group = stats.peak_write_group.max(count);
            }
            let finish_on_stop = writes.jobs.iter().any(|job| job.requires_completion());
            let run = writes.run(&device, &state, session);
            tokio::pin!(run);
            let result = tokio::select! {
                biased;
                _ = state.stop.wait() => {
                    if !finish_on_stop {
                        break;
                    }
                    // A publishing backend can lose its lease if a commit is
                    // cancelled. Keep polling within the teardown budget.
                    // Stopping still suppresses pending device replies.
                    let limit = (state.options.unmount_timeout / 3).min(READ_TASK_DRAIN_TIMEOUT);
                    match tokio::time::timeout(limit, run).await {
                        Ok(result) => result,
                        Err(_) => {
                            failure = Some(FuseTransportError::from_message(
                                FuseTransportErrorKind::Task,
                                "timed out draining in-flight FUSE writes".to_owned(),
                            ));
                            break;
                        }
                    }
                }
                result = &mut run => result,
            };
            if let Err(error) = result {
                failure = Some(error);
                break;
            }
            continue;
        }
        if let Some(prepared) = session.prepare_read(&request) {
            if read_tasks.len() < MAX_PARALLEL_READS {
                spawn_prepared_read(&mut read_tasks, &mut in_flight, prepared, &device, &state);
            } else if pending_reads.len() < MAX_PENDING_READS {
                pending_reads.push_back(prepared);
                stats.queued_reads += 1;
                stats.peak_pending_reads = stats.peak_pending_reads.max(pending_reads.len());
            } else {
                stats.rejected_reads += 1;
                let reply = crate::error_reply(prepared.unique(), ErrorCode::Eagain);
                if let Err(error) = write_reply_until_stop(&device, &state, &reply).await {
                    failure = Some(error);
                    break;
                }
            }
            continue;
        }
        // Linux waits for the original operation. EAGAIN on INTERRUPT
        // requeues it and can starve the entire mount. This sole receiver
        // knows all outstanding reads. A late interrupt for a completed
        // operation can be ignored without writing to a stale kernel ID.
        if serving && let Some(target) = FuseSession::interrupt_target(&request) {
            if let Some(abort) = in_flight.get(&target) {
                abort.abort();
            } else if let Some(index) = pending_reads.iter().position(|r| r.unique() == target) {
                pending_reads.remove(index);
                stats.interrupted_reads += 1;
                let reply = crate::error_reply(target, ErrorCode::Eintr);
                if let Err(error) = write_reply_until_stop(&device, &state, &reply).await {
                    failure = Some(error);
                    break;
                }
            }
            continue;
        }
        let opcode = request.header.opcode;
        let result = {
            let dispatch = session.handle_request(request);
            tokio::pin!(dispatch);
            tokio::select! {
                biased;
                _ = state.stop.wait() => {
                    // Linux need not wait for RELEASE before unmounting.
                    // RELEASE and FORGET can remove the last handle or
                    // replacement pin before awaiting its close. destroy()
                    // cannot recover that handle, and cancelling a remote
                    // close can poison the connection needed for handoff.
                    if !matches!(opcode, crate::FUSE_RELEASE | crate::constants::FUSE_FORGET | crate::FUSE_BATCH_FORGET) {
                        break;
                    }
                    let limit = (state.options.unmount_timeout / 3).min(READ_TASK_DRAIN_TIMEOUT);
                    match tokio::time::timeout(limit, dispatch).await {
                        Ok(result) => result,
                        Err(_) => {
                            failure = Some(FuseTransportError::from_message(
                                FuseTransportErrorKind::Task,
                                "timed out draining a FUSE handle close".to_owned(),
                            ));
                            break;
                        }
                    }
                }
                result = &mut dispatch => result,
            }
        };
        let reply = match result {
            Ok(reply) => reply,
            Err(error) => {
                failure = Some(FuseTransportError::from_message(
                    FuseTransportErrorKind::Protocol,
                    error.to_string(),
                ));
                break;
            }
        };
        if let Some(reply) = reply {
            // Dispatch has finished borrowing the request. Only this loop
            // uses the receive buffer, and it awaits the write before reading.
            let bytes = reply.encode(&mut receive);
            if let Err(error) = write_reply_until_stop(&device, &state, &bytes).await {
                if state.discarded_release(opcode, &bytes, &error) {
                    // A busy unmount can still fail. Keep serving until
                    // the stop signal or the device itself ends the loop.
                    continue;
                }
                failure = Some(error);
                break;
            }
        }
        if !serving && session.negotiated.is_some() {
            serving = true;
            state.mark_serving();
        }
    }
    let _ = state.stats.set(stats);
    pending_reads.clear();
    // Wake positional-read workers before joining them. Each worker turns the
    // stop signal into an EIO reply, which releases a kernel read that would
    // otherwise keep FUSE_DESTROY and the native unmount helper blocked.
    state.request_stop();
    match tokio::time::timeout(
        READ_TASK_DRAIN_TIMEOUT,
        drain_read_tasks(&mut read_tasks, &mut in_flight),
    )
    .await
    {
        Ok(Some(error)) => {
            failure.get_or_insert(error);
        }
        Ok(None) => {}
        Err(_) => {
            failure.get_or_insert_with(read_worker_drain_timeout_error);
            read_tasks.abort_all();
            // Dropping the JoinSet releases any worker that did not honor
            // cancellation within the bound. The native device must be
            // released even when a backend future is not cancellation
            // cooperative.
        }
    }
    in_flight.clear();
    failure
}

#[cfg(target_os = "linux")]
fn validate_mountpoint(path: &Path) -> Result<PathBuf, MountError> {
    let target = std::fs::canonicalize(path).map_err(|error| MountError::InvalidMountpoint {
        path: path.to_owned(),
        reason: error.to_string(),
    })?;
    let metadata = std::fs::metadata(&target).map_err(|error| MountError::InvalidMountpoint {
        path: target.clone(),
        reason: error.to_string(),
    })?;
    if !metadata.is_dir() {
        return Err(MountError::InvalidMountpoint {
            path: target,
            reason: "not a directory".to_owned(),
        });
    }
    Ok(target)
}

#[cfg(target_os = "linux")]
fn validate_options(options: &MountOptions) -> Result<(), MountError> {
    validate_token("fsname", &options.fsname)?;
    if let Some(subtype) = &options.subtype {
        validate_token("subtype", subtype)?;
    }
    for (index, option) in options.mount_options.iter().enumerate() {
        validate_mount_option(index, option)?;
    }
    if options.max_frame < MIN_NATIVE_MAX_FRAME {
        return Err(MountError::InvalidOption(format!(
            "max_frame must fit a modern FUSE WRITE frame of at least {MIN_NATIVE_MAX_FRAME} bytes"
        )));
    }
    if options.max_read == Some(0) {
        return Err(MountError::InvalidOption(
            "max_read must be greater than zero".to_owned(),
        ));
    }
    if (options.workspace_cache || options.workspace_writeback)
        && (!options.defer_close_flush
            || options.uncached
            || options.allow_other
            || options.read_only
            || !options.default_permissions)
    {
        return Err(MountError::InvalidOption(
            "workspace caching requires a private buffered mount with kernel permission checks"
                .to_owned(),
        ));
    }
    if options.init_timeout.is_zero() || options.unmount_timeout.is_zero() {
        return Err(MountError::InvalidOption(
            "mount timeouts must be non-zero".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn validate_mount_option(index: usize, value: &str) -> Result<(), MountError> {
    let key = value.split_once('=').map_or(value, |(key, _)| key);
    let reserved = matches!(
        key,
        "fd" | "rootmode"
            | "user_id"
            | "group_id"
            | "fsname"
            | "subtype"
            | "default_permissions"
            | "allow_other"
            | "ro"
            | "max_read"
    );
    if value.is_empty()
        || value.starts_with('-')
        || key.is_empty()
        || value.chars().any(|character| {
            character == ',' || character.is_whitespace() || character.is_control()
        })
    {
        return Err(MountError::InvalidOption(format!(
            "mount_options[{index}] must be one non-empty option token without commas, whitespace, control characters or a leading '-'"
        )));
    }
    if reserved {
        return Err(MountError::InvalidOption(format!(
            "mount_options[{index}] may not override the transport-owned '{key}' option"
        )));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn validate_token(name: &str, value: &str) -> Result<(), MountError> {
    if value.is_empty()
        || value.starts_with('-')
        || value
            .chars()
            .any(|c| c == ',' || c == '=' || c.is_whitespace())
    {
        return Err(MountError::InvalidOption(format!(
            "{name} may not be empty, begin with '-' or contain a comma, equals sign or whitespace"
        )));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn choose_mode(mode: MountMode, uid: u32) -> Result<(MountMode, Option<PathBuf>), MountError> {
    match mode {
        MountMode::Privileged => Ok((MountMode::Privileged, None)),
        MountMode::Rootless => Ok((MountMode::Rootless, Some(find_helper()?))),
        MountMode::Auto if uid == 0 => Ok((MountMode::Privileged, None)),
        MountMode::Auto => Ok((MountMode::Rootless, Some(find_helper()?))),
    }
}

#[cfg(target_os = "linux")]
fn find_helper() -> Result<PathBuf, MountError> {
    let names = ["fusermount3", "fusermount"];
    for directory in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
        for name in names {
            let candidate = directory.join(name);
            if is_executable(&candidate) {
                return Ok(candidate);
            }
        }
    }
    for directory in ["/usr/bin", "/bin", "/usr/sbin", "/sbin"] {
        for name in names {
            let candidate = Path::new(directory).join(name);
            if is_executable(&candidate) {
                return Ok(candidate);
            }
        }
    }
    Err(MountError::Native(
        "rootless FUSE mounting requires fusermount3 or fusermount on PATH".to_owned(),
    ))
}

#[cfg(target_os = "linux")]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.metadata()
        .map(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(target_os = "linux")]
fn open_fuse_fd(path: &Path) -> io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::FromRawFd;
    let path = path_to_cstring(path)?;
    let fd = unsafe {
        libc::open(
            path.as_ptr(),
            libc::O_RDWR | libc::O_NONBLOCK | libc::O_CLOEXEC,
            0,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is freshly returned by open and is transferred into the
    // OwnedFd immediately.
    Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
fn mount_privileged(
    mountpoint: &Path,
    options: &MountOptions,
    fd: std::os::fd::RawFd,
    root_mode: u32,
    uid: u32,
    gid: u32,
) -> io::Result<()> {
    let source = path_to_cstring(Path::new(&options.fsname))?;
    let target = path_to_cstring(mountpoint)?;
    let fstype = std::ffi::CString::new("fuse").expect("literal has no NUL");
    let data = mount_data(options, Some((fd, root_mode, uid, gid)))?;
    // Keep the privileged path aligned with fusermount3's safety defaults.
    // Without these flags, a direct mount(2) call can be rejected by the FUSE
    // kernel driver even though the equivalent rootless helper mount works.
    let flags = libc::MS_NOSUID
        | libc::MS_NODEV
        | if options.read_only {
            libc::MS_RDONLY
        } else {
            0
        };
    let result = unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            fstype.as_ptr(),
            flags,
            data.as_ptr().cast::<libc::c_void>(),
        )
    };
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(target_os = "linux")]
async fn mount_rootless(
    mountpoint: &Path,
    options: &MountOptions,
    helper: &Path,
) -> Result<std::os::fd::OwnedFd, MountError> {
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;

    let (ours, theirs) = socket_pair().map_err(MountError::Io)?;
    let child_fd = theirs.as_raw_fd();
    let comm_fd = 3;
    let mount_options = mount_data(options, None).map_err(MountError::Io)?;
    let mut command = tokio::process::Command::new(helper);
    command
        .args([
            "-o",
            mount_options
                .as_c_str()
                .to_str()
                .expect("mount options are UTF-8"),
            "--",
        ])
        .arg(mountpoint)
        .env("_FUSE_COMMFD", comm_fd.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    // The helper expects the fd number named by _FUSE_COMMFD to survive exec.
    // socketpair uses CLOEXEC, so dup2 is needed even when the original number
    // already happens to be three.
    // Before the dup2, as comm_fd may reuse a device's number.
    crate::device::prepare_child(command.as_std_mut());
    unsafe {
        command.as_std_mut().pre_exec(move || {
            if libc::dup2(child_fd, comm_fd) < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::fcntl(comm_fd, libc::F_SETFD, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            if child_fd != comm_fd {
                libc::close(child_fd);
            }
            Ok(())
        });
    }
    let mut child = command.spawn().map_err(|error| {
        MountError::Native(format!("could not run {}: {error}", helper.display()))
    })?;
    let mut stderr = child.stderr.take();
    let stderr_task = tokio::spawn(async move {
        let mut bytes = Vec::new();
        if let Some(stderr) = &mut stderr {
            let _ = stderr.read_to_end(&mut bytes).await;
        }
        bytes
    });
    let status = match tokio::time::timeout(options.init_timeout, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            let _ = child.start_kill();
            stderr_task.abort();
            drop(ours);
            drop(theirs);
            return Err(MountError::Native(format!(
                "{} wait failed: {error}",
                helper.display()
            )));
        }
        Err(_) => {
            // A helper can be stuck in mount(2), so do not await its reaping
            // here. Sending SIGKILL and dropping the child is bounded even
            // when the helper is in an uninterruptible kernel wait.
            let _ = child.start_kill();
            stderr_task.abort();
            drop(ours);
            drop(theirs);
            drop(child);
            let _ = undo_rootless_mount(mountpoint, helper, options.init_timeout).await;
            return Err(MountError::Timeout {
                operation: "rootless FUSE mount helper",
                after: options.init_timeout,
            });
        }
    };
    drop(theirs);
    let stderr = stderr_task
        .await
        .map_err(|error| MountError::Lifecycle(format!("stderr worker failed: {error}")))?;
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr);
        return Err(MountError::Native(format!(
            "{} failed to mount '{}': {}",
            helper.display(),
            mountpoint.display(),
            stderr.trim()
        )));
    }
    match recv_fd_async(ours, options.init_timeout).await {
        Ok(fd) => Ok(fd),
        Err(error) => {
            // A helper can theoretically mount successfully and exit without
            // sending its fd. Do not leave an unservable mount behind.  Use a
            // normal unmount first: the mount has not been handed to a
            // session, so this should quiesce immediately and gives the
            // helper a definite answer.  A lazy detach is only a last resort
            // for a genuinely stuck kernel teardown.
            if let Some(cleanup) =
                undo_rootless_mount(mountpoint, helper, options.init_timeout).await
            {
                return Err(MountError::Native(format!(
                    "could not receive the FUSE device descriptor: {error}; {cleanup}"
                )));
            }
            Err(MountError::Io(error))
        }
    }
}

#[cfg(target_os = "linux")]
async fn undo_rootless_mount(
    mountpoint: &Path,
    helper: &Path,
    timeout: Duration,
) -> Option<String> {
    let normal = run_child(
        helper.as_os_str(),
        &[
            PathBuf::from("-u"),
            PathBuf::from("--"),
            mountpoint.to_owned(),
        ],
        timeout,
    )
    .await;
    if child_succeeded(&normal) {
        return None;
    }
    let normal_detail = child_failure_detail(helper, &normal);
    let lazy = run_child(
        helper.as_os_str(),
        &[
            PathBuf::from("-u"),
            PathBuf::from("-z"),
            PathBuf::from("--"),
            mountpoint.to_owned(),
        ],
        timeout,
    )
    .await;
    if child_succeeded(&lazy) {
        return None;
    }
    Some(format!(
        "could not clean up the rootless mount at '{}'; normal unmount: {}; lazy unmount: {}",
        mountpoint.display(),
        normal_detail,
        child_failure_detail(helper, &lazy)
    ))
}

#[cfg(target_os = "linux")]
fn child_succeeded(result: &Result<Option<ChildOutcome>, MountError>) -> bool {
    matches!(result, Ok(Some(outcome)) if outcome.status.success())
}

#[cfg(target_os = "linux")]
fn child_failure_detail(
    helper: &Path,
    result: &Result<Option<ChildOutcome>, MountError>,
) -> String {
    match result {
        Ok(None) => format!("{} timed out", helper.display()),
        Ok(Some(outcome)) => {
            if outcome.stderr.is_empty() {
                format!("{} exited with status {}", helper.display(), outcome.status)
            } else {
                format!(
                    "{} exited with status {}: {}",
                    helper.display(),
                    outcome.status,
                    outcome.stderr
                )
            }
        }
        Err(error) => error.to_string(),
    }
}

#[cfg(target_os = "linux")]
fn mount_data(
    options: &MountOptions,
    privileged: Option<(std::os::fd::RawFd, u32, u32, u32)>,
) -> io::Result<std::ffi::CString> {
    let mut parts = Vec::new();
    if let Some((fd, root_mode, uid, gid)) = privileged {
        parts.push(format!("fd={fd}"));
        // The kernel expects only the root inode's file-type bits here. The
        // driver stat includes normal permission bits as well, so mask them
        // before serializing the privileged mount boundary.
        parts.push(format!("rootmode={:o}", root_mode & S_IFMT));
        parts.push(format!("user_id={uid}"));
        parts.push(format!("group_id={gid}"));
    }
    // The helper consumes source metadata and generic mount flags from its
    // option string. The privileged mount(2) path supplies the source and
    // flags through its syscall arguments instead, so forwarding them as
    // kernel data would make the FUSE driver reject the mount with EINVAL.
    if privileged.is_none() {
        parts.push(format!("fsname={}", options.fsname));
    }
    if options.default_permissions {
        parts.push("default_permissions".to_owned());
    }
    if options.allow_other {
        parts.push("allow_other".to_owned());
    }
    if privileged.is_none() && options.read_only {
        parts.push("ro".to_owned());
    }
    if let Some(max_read) = options.max_read {
        parts.push(format!("max_read={max_read}"));
    }
    if privileged.is_none()
        && let Some(subtype) = &options.subtype
    {
        parts.push(format!("subtype={subtype}"));
    }
    parts.extend(options.mount_options.iter().cloned());
    std::ffi::CString::new(parts.join(",")).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "FUSE mount options contain an embedded NUL",
        )
    })
}

#[cfg(target_os = "linux")]
enum UnmountAttempt {
    Done,
    TimedOut,
    Busy(MountError),
    Failed(MountError),
}

#[cfg(target_os = "linux")]
struct ChildOutcome {
    status: std::process::ExitStatus,
    stderr: String,
}

#[cfg(target_os = "linux")]
async fn run_child(
    program: &OsStr,
    arguments: &[PathBuf],
    timeout: Duration,
) -> Result<Option<ChildOutcome>, MountError> {
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;

    let mut command = tokio::process::Command::new(program);
    command
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = crate::device::spawn_child(command).map_err(|error| {
        MountError::Native(format!(
            "could not run {}: {error}",
            program.to_string_lossy()
        ))
    })?;
    let mut stderr = child.stderr.take();
    let stderr_task = tokio::spawn(async move {
        let mut bytes = Vec::new();
        if let Some(stderr) = &mut stderr {
            let _ = stderr.read_to_end(&mut bytes).await;
        }
        bytes
    });
    let status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            let _ = child.kill().await;
            let _ = stderr_task.await;
            return Err(MountError::Native(format!(
                "{} wait failed: {error}",
                program.to_string_lossy()
            )));
        }
        Err(_) => {
            // Do not await child reaping: a helper blocked in an uninterruptible
            // kernel mount/umount syscall cannot be reaped on our deadline.
            // `kill_on_drop` supplies the same SIGKILL backstop, while closing
            // the stderr task's pipe ensures this process does not retain a
            // child stream after the timeout.
            let _ = child.start_kill();
            stderr_task.abort();
            return Ok(None);
        }
    };
    let stderr = stderr_task
        .await
        .map_err(|error| MountError::Lifecycle(format!("stderr worker failed: {error}")))?;
    Ok(Some(ChildOutcome {
        status,
        stderr: String::from_utf8_lossy(&stderr).trim().to_owned(),
    }))
}

#[cfg(target_os = "linux")]
async fn attempt_unmount(state: &MountState, timeout: Duration) -> UnmountAttempt {
    let (program, arguments) = match state.mode {
        MountMode::Privileged => (OsStr::new("umount"), vec![state.mountpoint.clone()]),
        MountMode::Rootless => {
            let Some(helper) = state.helper.as_deref() else {
                return UnmountAttempt::Failed(MountError::Native(
                    "rootless mount helper path was lost".to_owned(),
                ));
            };
            (
                helper.as_os_str(),
                vec![
                    PathBuf::from("-u"),
                    PathBuf::from("--"),
                    state.mountpoint.clone(),
                ],
            )
        }
        MountMode::Auto => unreachable!("mounted mode is resolved before state creation"),
    };
    match run_child(program, &arguments, timeout).await {
        Ok(None) => UnmountAttempt::TimedOut,
        Ok(Some(outcome)) if outcome.status.success() => UnmountAttempt::Done,
        Ok(Some(outcome)) => {
            let error = MountError::Native(format!(
                "unmount of '{}' failed (status {}): {}",
                state.mountpoint.display(),
                outcome.status,
                if outcome.stderr.is_empty() {
                    "no diagnostic output"
                } else {
                    &outcome.stderr
                }
            ));
            if is_busy_unmount_error(&error) {
                UnmountAttempt::Busy(error)
            } else {
                UnmountAttempt::Failed(error)
            }
        }
        Err(error) => UnmountAttempt::Failed(error),
    }
}

#[cfg(target_os = "linux")]
fn is_busy_unmount_error(error: &MountError) -> bool {
    let MountError::Native(message) = error else {
        return false;
    };
    let message = message.to_ascii_lowercase();
    message.contains("device or resource busy")
        || message.contains("resource busy")
        || message.contains("ebusy")
}

#[cfg(target_os = "linux")]
async fn force_unmount_async(
    mode: MountMode,
    mountpoint: &Path,
    helper: Option<&Path>,
    timeout: Duration,
) -> Instant {
    let deadline = Instant::now() + timeout;
    force_unmount_until(mode, mountpoint, helper, deadline).await;
    deadline
}

#[cfg(target_os = "linux")]
async fn force_unmount_until(
    mode: MountMode,
    mountpoint: &Path,
    helper: Option<&Path>,
    deadline: Instant,
) -> bool {
    match mode {
        MountMode::Rootless => {
            if let Some(helper) = helper {
                let remaining = deadline.saturating_duration_since(Instant::now());
                return matches!(
                    run_child(
                    helper.as_os_str(),
                    &[
                        PathBuf::from("-u"),
                        PathBuf::from("-z"),
                        PathBuf::from("--"),
                        mountpoint.to_owned(),
                    ],
                    remaining,
                )
                .await,
                    Ok(Some(outcome)) if outcome.status.success()
                );
            }
            false
        }
        MountMode::Privileged => {
            let mut detached = false;
            for arguments in [
                vec![PathBuf::from("-f"), mountpoint.to_owned()],
                vec![PathBuf::from("-l"), mountpoint.to_owned()],
            ] {
                if !mounted_at(mountpoint) {
                    break;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                if matches!(
                    run_child(OsStr::new("umount"), &arguments, remaining).await,
                    Ok(Some(outcome)) if outcome.status.success()
                ) {
                    detached = true;
                    break;
                }
            }
            detached
        }
        MountMode::Auto => unreachable!("mounted mode is resolved before state creation"),
    }
}

#[cfg(target_os = "linux")]
fn socket_pair() -> io::Result<(std::os::fd::OwnedFd, std::os::fd::OwnedFd)> {
    use std::os::fd::FromRawFd;
    let mut fds = [-1; 2];
    let result = unsafe {
        libc::socketpair(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC,
            0,
            fds.as_mut_ptr(),
        )
    };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: socketpair initialized both descriptors and ownership is
    // transferred immediately.
    Ok((
        unsafe { std::os::fd::OwnedFd::from_raw_fd(fds[0]) },
        unsafe { std::os::fd::OwnedFd::from_raw_fd(fds[1]) },
    ))
}

#[cfg(target_os = "linux")]
async fn recv_fd_async(
    socket: std::os::fd::OwnedFd,
    timeout: Duration,
) -> io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::AsRawFd;

    set_nonblocking(socket.as_raw_fd())?;
    // SAFETY: `socket` is an owned, open descriptor that the `AsyncFd` takes
    // and keeps for its whole life; nothing else closes or replaces it.
    let socket = unsafe { tokio::io::unix::AsyncFd::register(socket) }?;
    let receive = async {
        loop {
            let mut ready = socket.readable().await?;
            match ready.try_io(|inner| recv_fd(inner.get_ref().as_raw_fd())) {
                Ok(Ok(fd)) => return Ok(fd),
                Ok(Err(error))
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Ok(Err(error)) => return Err(error),
                Err(_would_block) => {}
            }
        }
    };
    tokio::time::timeout(timeout, receive).await.map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "timed out waiting for fusermount to send the FUSE device",
        )
    })?
}

#[cfg(target_os = "linux")]
fn set_nonblocking(fd: std::os::fd::RawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn recv_fd(socket: std::os::fd::RawFd) -> io::Result<std::os::fd::OwnedFd> {
    use std::mem::{size_of, zeroed};
    use std::os::fd::{FromRawFd, RawFd};
    use std::ptr;

    let mut byte = [0_u8; 1];
    let mut iov = libc::iovec {
        iov_base: byte.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: byte.len(),
    };
    let control_len = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) as usize };
    let mut control = vec![0_u8; control_len];
    // SAFETY: msghdr/iovec are initialized below before recvmsg reads them.
    let mut message: libc::msghdr = unsafe { zeroed() };
    message.msg_iov = &mut iov;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast::<libc::c_void>();
    message.msg_controllen = control.len();
    let result = unsafe { libc::recvmsg(socket, &mut message, libc::MSG_CMSG_CLOEXEC) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    if result == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "fusermount closed the fd-passing socket without sending a device",
        ));
    }
    let mut header = unsafe { libc::CMSG_FIRSTHDR(&message) };
    while !header.is_null() {
        let header_ref = unsafe { &*header };
        if header_ref.cmsg_level == libc::SOL_SOCKET
            && header_ref.cmsg_type == libc::SCM_RIGHTS
            && header_ref.cmsg_len >= unsafe { libc::CMSG_LEN(size_of::<RawFd>() as u32) } as usize
        {
            let data = unsafe { libc::CMSG_DATA(header) };
            let fd = unsafe { ptr::read_unaligned(data.cast::<RawFd>()) };
            if fd < 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "fusermount sent an invalid device descriptor",
                ));
            }
            // SAFETY: the descriptor was freshly received from SCM_RIGHTS and
            // ownership is transferred to this OwnedFd.
            return Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) });
        }
        header = unsafe { libc::CMSG_NXTHDR(&message, header) };
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "fusermount reply did not contain an SCM_RIGHTS descriptor",
    ))
}

#[cfg(target_os = "linux")]
fn path_to_cstring(path: &Path) -> io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "FUSE path contains an embedded NUL",
        )
    })
}

#[cfg(target_os = "linux")]
fn mounted_at(target: &Path) -> bool {
    let Ok(table) = std::fs::read_to_string("/proc/self/mounts") else {
        return false;
    };
    let target = target.to_string_lossy();
    table.lines().any(|line| {
        line.split_whitespace()
            .nth(1)
            .map(unescape_mount_path)
            .is_some_and(|path| path == target)
    })
}

#[cfg(target_os = "linux")]
fn unescape_mount_path(path: &str) -> String {
    path.replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    use async_trait::async_trait;
    #[cfg(target_os = "linux")]
    use std::sync::Mutex;

    #[test]
    fn defaults_are_safe_for_a_single_mount() {
        let options = MountOptions::default();
        assert_eq!(options.mode, MountMode::Auto);
        assert_eq!(options.fsname, "mount-rs");
        assert!(options.subtype.is_none());
        assert!(options.default_permissions);
        assert!(!options.allow_other);
        assert!(!options.read_only);
        assert!(options.max_read.is_none());
        assert!(options.mount_options.is_empty());
        assert_eq!(options.device, Path::new("/dev/fuse"));
        assert_eq!(options.max_frame, DEFAULT_MAX_FRAME);
        assert_eq!(options.init_timeout, Duration::from_secs(10));
        assert_eq!(options.unmount_timeout, Duration::from_secs(10));
    }

    #[test]
    fn mount_error_exposes_only_nested_error_sources() {
        use std::error::Error;

        let io = MountError::Io(io::Error::other("device unavailable"));
        assert_eq!(io.to_string(), "device unavailable");
        assert_eq!(
            io.source().map(ToString::to_string).as_deref(),
            Some("device unavailable")
        );

        let option = MountError::InvalidOption("bad option".to_owned());
        assert!(option.source().is_none());
        let timeout = MountError::Timeout {
            operation: "unmount",
            after: Duration::from_millis(25),
        };
        assert_eq!(timeout.to_string(), "unmount did not finish within 25ms");
        assert!(timeout.source().is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn privileged_mount_data_excludes_helper_metadata_and_flags() {
        let options = MountOptions {
            fsname: "mount-rs-test".to_owned(),
            subtype: Some("mount-rs".to_owned()),
            read_only: true,
            ..MountOptions::default()
        };

        let privileged = mount_data(&options, Some((3, 0o040755, 1000, 1000)))
            .expect("privileged mount data should be valid");
        assert_eq!(
            privileged.to_str().expect("mount data is UTF-8"),
            "fd=3,rootmode=40000,user_id=1000,group_id=1000,default_permissions"
        );

        let helper = mount_data(&options, None).expect("helper mount data should be valid");
        assert_eq!(
            helper.to_str().expect("mount data is UTF-8"),
            "fsname=mount-rs-test,default_permissions,ro,subtype=mount-rs"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn only_discarded_close_replies_and_disconnects_during_unmount_are_expected() {
        let state = MountState::new(
            MountMode::Rootless,
            PathBuf::from("/tmp/mount-rs-fuse-disconnect-test"),
            MountOptions::default(),
            None,
            FuseMountHooks::default(),
        );
        state.mark_serving();
        let disconnected = io::Error::from_raw_os_error(libc::ENODEV);
        let detached = FuseTransportError::from_io(FuseTransportErrorKind::Write, &disconnected);
        let missing = FuseTransportError::from_io(
            FuseTransportErrorKind::Write,
            &io::Error::from_raw_os_error(libc::ENOENT),
        );
        let failed = FuseTransportError::from_io(
            FuseTransportErrorKind::Write,
            &io::Error::from_raw_os_error(libc::EIO),
        );
        let reply = crate::protocol::encode_out_header(crate::protocol::FuseOutHeader {
            len: crate::OUT_HEADER_SIZE as u32,
            error: 0,
            unique: 7,
        });
        let check_active = || {
            assert!(!state.device_disconnected(&disconnected));
            assert!(!state.discarded_release(crate::FUSE_RELEASE, &reply, &missing));
            assert!(!state.discarded_release(crate::FUSE_RELEASE, &reply, &detached));
        };
        check_active();
        state
            .lifecycle
            .send_modify(|lifecycle| assert!(lifecycle.begin_unmount()));
        assert!(state.device_disconnected(&disconnected));
        assert!(!state.device_disconnected(&io::Error::from_raw_os_error(libc::ECONNABORTED)));
        for opcode in [crate::FUSE_RELEASE, crate::FUSE_RELEASEDIR] {
            assert!(state.discarded_release(opcode, &reply, &missing));
            assert!(state.discarded_release(opcode, &reply, &detached));
            assert!(!state.discarded_release(opcode, &reply, &failed));
            let error = crate::error_reply(7, ErrorCode::Eio);
            assert!(!state.discarded_release(opcode, &error, &missing));
            assert!(!state.discarded_release(opcode, &error, &detached));
        }
        for opcode in [
            crate::FUSE_FLUSH,
            crate::FUSE_FSYNC,
            crate::FUSE_READ,
            crate::FUSE_WRITE,
        ] {
            assert!(!state.discarded_release(opcode, &reply, &missing));
            assert!(!state.discarded_release(opcode, &reply, &detached));
        }
        state
            .lifecycle
            .send_modify(|lifecycle| lifecycle.finish_unmount(Err("busy".into()), None));
        check_active();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn session_protocol_failure_reports_one_owned_transport_error() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use tokio::io::AsyncWriteExt;

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-hook-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let task = tokio::spawn(run_session(
            FuseSession::new(Arc::new(mount_rs_memfs::MemoryFs::empty())),
            device,
            Arc::clone(&state),
        ));

        // A zero-length FUSE header is a protocol failure, not a peer EOF.
        peer.write_all(&[0; crate::IN_HEADER_SIZE])
            .await
            .expect("send malformed FUSE frame");
        task.await.expect("session task should finish");
        state.record_transport_error(FuseTransportError::from_message(
            FuseTransportErrorKind::Task,
            "duplicate test failure".to_owned(),
        ));

        let observed = observed.lock().expect("callback observation lock");
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, FuseTransportErrorKind::Protocol);
        assert!(observed[0].message.contains("FUSE"));
        assert!(state.is_closed());
        assert_eq!(
            state.transport_error.get().map(String::as_str),
            Some(observed[0].message.as_str())
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn closed_reply_peer_reports_one_owned_write_error() {
        use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd};
        use tokio::io::AsyncWriteExt;

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-write-error-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init before closing reply peer");
        // Full peer shutdown keeps the queued INIT readable but rejects the
        // reply write. Dropping the peer here can race a readable EOF against
        // the write failure and report a Read error instead.
        let shut_down = unsafe { libc::shutdown(peer.as_raw_fd(), libc::SHUT_RDWR) };
        assert_eq!(
            shut_down,
            0,
            "shut down reply peer: {}",
            io::Error::last_os_error()
        );
        let task = tokio::spawn(run_session(
            FuseSession::new(Arc::new(mount_rs_memfs::MemoryFs::empty())),
            device,
            Arc::clone(&state),
        ));

        task.await
            .expect("session task should finish after reply peer closes");
        drop(peer);
        let observed = observed.lock().expect("callback observation lock");
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, FuseTransportErrorKind::Write);
        assert!(!state.is_active());
        assert!(state.is_closed());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn invalid_device_read_reports_one_owned_read_error() {
        use std::os::fd::{FromRawFd, OwnedFd};

        // A ready eventfd makes the epoll descriptor readable, but read(2)
        // on that descriptor fails with EINVAL. An eventfd alone returns an
        // eight-byte counter, which is a malformed FUSE frame instead.
        let event_fd = unsafe { libc::eventfd(1, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        assert!(event_fd >= 0, "eventfd should be available on Linux");
        // SAFETY: eventfd returned one owned descriptor.
        let event_fd = unsafe { OwnedFd::from_raw_fd(event_fd) };
        let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        assert!(epoll_fd >= 0, "epoll should be available on Linux");
        // SAFETY: epoll_create1 returned one owned descriptor.
        let epoll_fd = unsafe { OwnedFd::from_raw_fd(epoll_fd) };
        let mut event = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: 0,
        };
        use std::os::fd::AsRawFd;
        let registered = unsafe {
            libc::epoll_ctl(
                epoll_fd.as_raw_fd(),
                libc::EPOLL_CTL_ADD,
                event_fd.as_raw_fd(),
                &mut event,
            )
        };
        assert_eq!(registered, 0, "register ready eventfd with epoll");
        let device_fd = epoll_fd;
        let device = FuseDevice::adopt(device_fd, DEFAULT_MAX_FRAME)
            .expect("epoll should satisfy the descriptor boundary");

        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-read-error-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let task = tokio::spawn(run_session(
            FuseSession::new(Arc::new(mount_rs_memfs::MemoryFs::empty())),
            device,
            Arc::clone(&state),
        ));

        task.await
            .expect("session task should finish after device read failure");
        let observed = observed.lock().expect("callback observation lock");
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, FuseTransportErrorKind::Read);
        assert!(!state.is_active());
        assert!(state.is_closed());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn panicking_transport_error_hook_isolated_and_reported_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = Arc::clone(&calls);
        let state = MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-hook-panic-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |_error| {
                    callback_calls.fetch_add(1, Ordering::AcqRel);
                    panic!("injected transport-error hook panic");
                })),
            },
        );

        state.record_transport_error(FuseTransportError::from_message(
            FuseTransportErrorKind::Protocol,
            "first transport failure".to_owned(),
        ));
        state.record_transport_error(FuseTransportError::from_message(
            FuseTransportErrorKind::Task,
            "second transport failure".to_owned(),
        ));

        assert_eq!(calls.load(Ordering::Acquire), 1);
        assert_eq!(
            state.transport_error.get().map(String::as_str),
            Some("first transport failure")
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn aborting_session_task_marks_mount_closed() {
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-abort-close-test"),
            MountOptions::default(),
            None,
            FuseMountHooks::default(),
        ));
        state.set_task(tokio::spawn(std::future::pending::<()>()));
        let mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: PathBuf::from("/tmp/mount-rs-fuse-abort-close-test"),
        };

        state.abort_task();
        tokio::time::timeout(Duration::from_secs(1), mount.wait_closed())
            .await
            .expect("aborted session should publish closed state");
        assert!(!mount.is_active());
        assert!(state.is_closed());

        // The test did not create a real native mount. Prevent Drop from
        // attempting the production unmount fallback for this synthetic state.
        state.forget_mount();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn all_wait_closed_observers_wake_on_terminal_cleanup() {
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-wait-closed-test"),
            MountOptions::default(),
            None,
            FuseMountHooks::default(),
        ));
        let mountpoint = PathBuf::from("/tmp/mount-rs-fuse-wait-closed-test");
        let first_mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: mountpoint.clone(),
        };
        let second_mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint,
        };

        let first = tokio::spawn(async move { first_mount.wait_closed().await });
        let second = tokio::spawn(async move { second_mount.wait_closed().await });
        tokio::task::yield_now().await;
        assert!(!state.is_closed());

        state.mark_closed();
        tokio::time::timeout(Duration::from_secs(1), first)
            .await
            .expect("first wait_closed observer should wake")
            .expect("first wait_closed task should finish");
        tokio::time::timeout(Duration::from_secs(1), second)
            .await
            .expect("second wait_closed observer should wake")
            .expect("second wait_closed task should finish");

        state.forget_mount();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn source_reports_the_configured_fsname() {
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-source-test"),
            MountOptions {
                fsname: "mount-rs-source-test".to_owned(),
                ..MountOptions::default()
            },
            None,
            FuseMountHooks::default(),
        ));
        let mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: PathBuf::from("/tmp/mount-rs-fuse-source-test"),
        };

        assert_eq!(mount.source(), Some("mount-rs-source-test"));
        assert_eq!(mount.mode(), MountMode::Privileged);
        assert_eq!(
            mount.mountpoint(),
            Path::new("/tmp/mount-rs-fuse-source-test")
        );
        state.forget_mount();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stop_reaches_every_waiter_whenever_it_starts_waiting() {
        let latch = Arc::new(StopLatch::new());
        // A waiter that exists before the trigger but has not been polled,
        // which is where the session loop sits between its flag check and
        // its next `select!`.
        let unpolled = latch.wait();
        let polled = tokio::spawn({
            let latch = Arc::clone(&latch);
            async move { latch.wait().await }
        });
        tokio::task::yield_now().await;

        latch.trigger();

        // Earlier waiters finishing must not use up the signal for later ones.
        for _ in 0..4 {
            tokio::time::timeout(Duration::from_secs(1), latch.wait())
                .await
                .expect("a waiter that starts after the trigger still sees it");
        }
        tokio::time::timeout(Duration::from_secs(1), unpolled)
            .await
            .expect("an unpolled waiter sees the trigger");
        tokio::time::timeout(Duration::from_secs(1), polled)
            .await
            .expect("a parked waiter sees the trigger")
            .expect("waiter task");
        assert!(latch.is_set());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn only_one_unmount_runs_and_only_a_live_mount_can_be_retried() {
        let mut lifecycle = Lifecycle {
            session: SessionPhase::Serving,
            unmount: UnmountPhase::Idle,
            mounted: true,
        };
        assert!(lifecycle.active());

        assert!(lifecycle.begin_unmount(), "the first caller owns teardown");
        assert!(!lifecycle.active());
        assert!(!lifecycle.begin_unmount(), "a second caller joins it");

        // A helper failure leaves the session serving and the mount active.
        lifecycle.finish_unmount(Err("helper failed".to_owned()), None);
        assert!(lifecycle.active());
        assert!(lifecycle.begin_unmount(), "a live mount can be retried");

        // A forced teardown that leaves the kernel mount behind closes the
        // session: retryable, but never active again.
        lifecycle.finish_unmount(Err("timed out".to_owned()), Some(true));
        assert!(!lifecycle.active());
        assert!(lifecycle.begin_unmount());
        assert!(!lifecycle.active());

        lifecycle.finish_unmount(Ok(()), Some(false));
        assert!(!lifecycle.begin_unmount(), "nothing is left to unmount");
        assert_eq!(lifecycle.unmount, UnmountPhase::Finished(Ok(())));
        assert!(!lifecycle.active());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unmounting_a_mount_that_is_already_gone_reports_success() {
        let mut lifecycle = Lifecycle {
            session: SessionPhase::Closed,
            unmount: UnmountPhase::Idle,
            mounted: false,
        };
        assert!(!lifecycle.begin_unmount());
        assert_eq!(lifecycle.unmount, UnmountPhase::Finished(Ok(())));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn unmount_marks_mount_inactive_before_helper_returns() {
        let state = Arc::new(MountState::new(
            MountMode::Rootless,
            PathBuf::from("/tmp/mount-rs-fuse-active-transition-test"),
            MountOptions {
                mode: MountMode::Rootless,
                ..MountOptions::default()
            },
            Some(PathBuf::from("/bin/sh")),
            FuseMountHooks::default(),
        ));
        let mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: PathBuf::from("/tmp/mount-rs-fuse-active-transition-test"),
        };

        MountState::start_unmount(&state);
        assert!(
            !mount.is_active(),
            "teardown should publish inactive immediately"
        );
        tokio::time::timeout(Duration::from_secs(1), mount.unmount())
            .await
            .expect("unmount helper should settle")
            .expect("a non-mounted synthetic path should be idempotent");
        assert!(state.is_closed());
        assert!(!state.is_mounted());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn concurrent_unmount_callers_share_one_terminal_result() {
        let state = Arc::new(MountState::new(
            MountMode::Rootless,
            PathBuf::from("/tmp/mount-rs-fuse-concurrent-unmount-test"),
            MountOptions {
                mode: MountMode::Rootless,
                ..MountOptions::default()
            },
            Some(PathBuf::from("/bin/true")),
            FuseMountHooks::default(),
        ));
        let mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: PathBuf::from("/tmp/mount-rs-fuse-concurrent-unmount-test"),
        };

        let (first, second) = tokio::join!(mount.unmount(), mount.unmount());
        assert!(first.is_ok(), "first unmount failed: {first:?}");
        assert!(second.is_ok(), "second unmount failed: {second:?}");
        assert!(!mount.is_active());
        assert!(state.is_closed());
        assert!(!state.is_mounted());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn completed_unmount_is_idempotent_for_later_callers() {
        let state = Arc::new(MountState::new(
            MountMode::Rootless,
            PathBuf::from("/tmp/mount-rs-fuse-idempotent-unmount-test"),
            MountOptions {
                mode: MountMode::Rootless,
                ..MountOptions::default()
            },
            Some(PathBuf::from("/bin/true")),
            FuseMountHooks::default(),
        ));
        let mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: PathBuf::from("/tmp/mount-rs-fuse-idempotent-unmount-test"),
        };

        mount
            .unmount()
            .await
            .expect("initial unmount should succeed");
        mount
            .unmount()
            .await
            .expect("later unmount should remain idempotent");
        assert!(state.is_closed());
        assert!(!state.is_mounted());
    }

    #[cfg(target_os = "linux")]
    struct PanicDriver {
        inner: Arc<mount_rs_memfs::MemoryFs>,
    }

    #[cfg(target_os = "linux")]
    #[async_trait]
    impl mount_rs_core::FsDriver for PanicDriver {
        fn capabilities(&self) -> mount_rs_core::Capabilities {
            self.inner.capabilities()
        }

        async fn stat(&self, _path: &str) -> mount_rs_core::Result<mount_rs_core::Stats> {
            panic!("injected FUSE backend panic");
        }

        async fn readdir(&self, path: &str) -> mount_rs_core::Result<Vec<mount_rs_core::DirEntry>> {
            self.inner.readdir(path).await
        }

        async fn open(
            &self,
            path: &str,
            flags: &str,
            mode: u32,
        ) -> mount_rs_core::Result<Arc<dyn mount_rs_core::FileHandle>> {
            self.inner.open(path, flags, mode).await
        }
    }

    #[cfg(target_os = "linux")]
    fn test_frame(opcode: u32, unique: u64, nodeid: u64, body: &[u8]) -> Vec<u8> {
        let mut frame = crate::RequestHeader {
            len: (crate::IN_HEADER_SIZE + body.len()) as u32,
            opcode,
            unique,
            nodeid,
            uid: 0,
            gid: 0,
            pid: 0,
            total_extlen: 0,
        }
        .encode()
        .to_vec();
        frame.extend_from_slice(body);
        frame
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn session_panic_closes_state_and_reports_one_owned_task_error() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use tokio::io::AsyncWriteExt;

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-panic-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let driver = Arc::new(PanicDriver {
            inner: Arc::new(mount_rs_memfs::MemoryFs::empty()),
        });
        let task = tokio::spawn(run_session(
            FuseSession::new(driver),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        // Consume the INIT reply before sending the next request.
        let _ = read_test_reply(&mut peer).await;
        peer.write_all(&test_frame(1, 2, 1, b"panic\0"))
            .await
            .expect("send panicking lookup");

        task.await
            .expect("session task should absorb backend panic");

        let observed = observed.lock().expect("callback observation lock");
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, FuseTransportErrorKind::Task);
        assert_eq!(observed[0].message, "FUSE session task panicked");
        assert!(!state.is_active());
        assert!(state.is_closed());
        assert_eq!(
            state.transport_error.get().map(String::as_str),
            Some("FUSE session task panicked")
        );
    }

    #[cfg(target_os = "linux")]
    struct BlockingDriver {
        inner: Arc<mount_rs_memfs::MemoryFs>,
        entered: Arc<tokio::sync::Notify>,
    }

    #[cfg(target_os = "linux")]
    #[async_trait]
    impl mount_rs_core::FsDriver for BlockingDriver {
        fn capabilities(&self) -> mount_rs_core::Capabilities {
            self.inner.capabilities()
        }

        async fn stat(&self, _path: &str) -> mount_rs_core::Result<mount_rs_core::Stats> {
            self.entered.notify_one();
            std::future::pending().await
        }

        async fn readdir(&self, path: &str) -> mount_rs_core::Result<Vec<mount_rs_core::DirEntry>> {
            self.inner.readdir(path).await
        }

        async fn open(
            &self,
            path: &str,
            flags: &str,
            mode: u32,
        ) -> mount_rs_core::Result<Arc<dyn mount_rs_core::FileHandle>> {
            self.inner.open(path, flags, mode).await
        }
    }

    #[cfg(target_os = "linux")]
    #[derive(Default)]
    struct CloseProbe {
        entered: tokio::sync::Notify,
        resume: tokio::sync::Notify,
        calls: std::sync::atomic::AtomicUsize,
        completed: std::sync::atomic::AtomicUsize,
    }

    #[cfg(target_os = "linux")]
    struct BlockingCloseHandle {
        inner: Arc<dyn mount_rs_core::FileHandle>,
        probe: Arc<CloseProbe>,
    }

    #[cfg(target_os = "linux")]
    #[async_trait]
    impl mount_rs_core::FileHandle for BlockingCloseHandle {
        fn fd(&self) -> Option<u64> {
            self.inner.fd()
        }

        async fn read(
            &self,
            buffer: &mut [u8],
            position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            self.inner.read(buffer, position).await
        }

        async fn write(
            &self,
            buffer: &[u8],
            position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            self.inner.write(buffer, position).await
        }

        async fn stat(&self) -> mount_rs_core::Result<mount_rs_core::Stats> {
            self.inner.stat().await
        }

        async fn truncate(&self, length: u64) -> mount_rs_core::Result<()> {
            self.inner.truncate(length).await
        }

        async fn sync(&self) -> mount_rs_core::Result<()> {
            self.inner.sync().await
        }

        async fn datasync(&self) -> mount_rs_core::Result<()> {
            self.inner.datasync().await
        }

        async fn close(&self) -> mount_rs_core::Result<()> {
            if self.probe.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.probe.entered.notify_one();
                self.probe.resume.notified().await;
            }
            self.inner.close().await?;
            self.probe.completed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[cfg(target_os = "linux")]
    struct BlockingCloseDriver {
        inner: Arc<mount_rs_memfs::MemoryFs>,
        probe: Arc<CloseProbe>,
    }

    #[cfg(target_os = "linux")]
    #[async_trait]
    impl mount_rs_core::FsDriver for BlockingCloseDriver {
        fn capabilities(&self) -> mount_rs_core::Capabilities {
            self.inner.capabilities()
        }

        async fn stat(&self, path: &str) -> mount_rs_core::Result<mount_rs_core::Stats> {
            self.inner.stat(path).await
        }

        async fn readdir(&self, path: &str) -> mount_rs_core::Result<Vec<mount_rs_core::DirEntry>> {
            self.inner.readdir(path).await
        }

        async fn open(
            &self,
            path: &str,
            flags: &str,
            mode: u32,
        ) -> mount_rs_core::Result<Arc<dyn mount_rs_core::FileHandle>> {
            let inner = self.inner.open(path, flags, mode).await?;
            Ok(Arc::new(BlockingCloseHandle {
                inner,
                probe: Arc::clone(&self.probe),
            }))
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn destroy_bounds_backend_handle_cleanup_and_reports_task_error() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use tokio::io::AsyncWriteExt;

        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let file = inner.open("/file", "w", 0o644).await.expect("create file");
        file.close().await.expect("close seed file");
        let driver = Arc::new(BlockingCloseDriver {
            inner,
            probe: Arc::default(),
        });

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-blocking-close-test"),
            MountOptions {
                unmount_timeout: Duration::from_millis(25),
                ..MountOptions::default()
            },
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let task = tokio::spawn(run_session(
            FuseSession::new(driver),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        let _ = read_test_reply(&mut peer).await;
        peer.write_all(&test_frame(1, 2, 1, b"file\0"))
            .await
            .expect("send lookup");
        let lookup = read_test_reply(&mut peer).await;
        let nodeid = u64::from_le_bytes(lookup[16..24].try_into().unwrap());
        peer.write_all(&test_frame(14, 3, nodeid, &[0; 8]))
            .await
            .expect("send open");
        let open = read_test_reply(&mut peer).await;
        assert_eq!(i32::from_le_bytes(open[4..8].try_into().unwrap()), 0);

        peer.write_all(&test_frame(crate::constants::FUSE_DESTROY, 4, 0, &[]))
            .await
            .expect("send destroy");
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("blocking close must not keep the session alive")
            .expect("session task should finish after bounded cleanup");

        assert!(state.is_closed());
        let observed = observed.lock().expect("callback observation lock");
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, FuseTransportErrorKind::Task);
        assert!(observed[0].message.contains("session cleanup"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn destroy_remains_readable_when_read_concurrency_is_saturated() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use std::sync::atomic::AtomicUsize;
        use tokio::net::UnixDatagram;

        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let file = inner.open("/file", "w", 0o644).await.expect("create file");
        file.write(b"data", Some(0)).await.expect("seed file");
        file.close().await.expect("close seed file");
        let active = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let max_active = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(MAX_PARALLEL_READS + 1));
        let driver = Arc::new(IoBarrierDriver {
            inner,
            active: Arc::clone(&active),
            max_active: Arc::clone(&max_active),
            barrier: Arc::clone(&barrier),
            entered: Arc::clone(&entered),
        });

        let (device_socket, mut peer) = UnixDatagram::pair().expect("datagram pair");
        let standard = device_socket.into_std().expect("standard Unix datagram");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("datagram descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-saturated-read-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let task = tokio::spawn(run_session(
            FuseSession::new(driver),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.send(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        let _ = read_test_datagram(&mut peer).await;
        peer.send(&test_frame(1, 2, 1, b"file\0"))
            .await
            .expect("send lookup");
        let lookup = read_test_datagram(&mut peer).await;
        let nodeid = u64::from_le_bytes(lookup[16..24].try_into().unwrap());
        peer.send(&test_frame(14, 3, nodeid, &[0; 8]))
            .await
            .expect("send open");
        let open = read_test_datagram(&mut peer).await;
        let handle = u64::from_le_bytes(open[16..24].try_into().unwrap());

        for (index, unique) in (4_u64..).take(MAX_PARALLEL_READS).enumerate() {
            peer.send(&test_frame(15, unique, nodeid, &read_body(handle)))
                .await
                .expect("send saturated read");
            let expected = index + 1;
            tokio::time::timeout(Duration::from_secs(1), async {
                while active.load(Ordering::SeqCst) < expected {
                    entered.notified().await;
                }
            })
            .await
            .expect("saturated read should enter its worker");
        }

        // A full batch of kernel reads may arrive before the first
        // backend operation completes. GETATTR proves that the pump
        // consumed the batch while the workers are still waiting.
        let burst = 64_u64;
        tokio::time::timeout(Duration::from_secs(5), async {
            for unique in (4 + MAX_PARALLEL_READS as u64)..(4 + burst) {
                peer.send(&test_frame(15, unique, nodeid, &read_body(handle)))
                    .await
                    .expect("queue read");
            }
            peer.send(&test_frame(
                crate::FUSE_GETATTR,
                4 + burst,
                nodeid,
                &[0; 16],
            ))
            .await
            .expect("send getattr");
            let marker = read_test_datagram(&mut peer).await;
            let header = crate::protocol::decode_out_header(&marker).unwrap();
            assert_eq!(header.error, 0, "a queued read was rejected: {header:?}");
            assert_eq!(header.unique, 4 + burst);

            // The pending target has no worker to write its final reply.
            // Cancelling it cannot consume a worker or disturb the batch.
            peer.send(&test_frame(15, 70, nodeid, &read_body(handle)))
                .await
                .expect("send pending read");
            peer.send(&test_frame(
                crate::constants::FUSE_INTERRUPT,
                71,
                0,
                &70_u64.to_le_bytes(),
            ))
            .await
            .expect("cancel pending read");
            let interrupted = read_test_datagram(&mut peer).await;
            assert_eq!(interrupted, crate::error_reply(70, ErrorCode::Eintr));
            assert_eq!(active.load(Ordering::SeqCst), MAX_PARALLEL_READS);

            let mut seen = std::collections::HashSet::new();
            for _ in 0..burst as usize / MAX_PARALLEL_READS {
                barrier.wait().await;
                for _ in 0..MAX_PARALLEL_READS {
                    let reply = read_test_datagram(&mut peer).await;
                    let header = crate::protocol::decode_out_header(&reply).unwrap();
                    assert_eq!(header.error, 0);
                    assert!((4..4 + burst).contains(&header.unique));
                    assert!(seen.insert(header.unique));
                    assert_eq!(&reply[crate::OUT_HEADER_SIZE..], b"data");
                }
            }
            assert_eq!(seen.len(), burst as usize);
            assert_eq!(max_active.load(Ordering::SeqCst), MAX_PARALLEL_READS);

            // A real overload must still leave room for DESTROY. Only the
            // extra request gets EAGAIN, with no new read buffer or worker.
            let extra = 100 + (MAX_PARALLEL_READS + MAX_PENDING_READS) as u64;
            for unique in 100..=extra {
                peer.send(&test_frame(15, unique, nodeid, &read_body(handle)))
                    .await
                    .expect("send read during overload");
                if unique == 99 + MAX_PARALLEL_READS as u64 {
                    while active.load(Ordering::SeqCst) < MAX_PARALLEL_READS {
                        entered.notified().await;
                    }
                }
            }
            let rejected = read_test_datagram(&mut peer).await;
            assert_eq!(rejected, crate::error_reply(extra, ErrorCode::Eagain));
            assert_eq!(max_active.load(Ordering::SeqCst), MAX_PARALLEL_READS);
        })
        .await
        .expect("the read pump must keep making progress");
        peer.send(&test_frame(crate::constants::FUSE_DESTROY, 4096, 0, &[]))
            .await
            .expect("send destroy");

        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("destroy must remain serviceable at the read limit")
            .expect("saturated session task should finish");
        assert!(state.is_closed());
        let stats = state.stats.get().expect("final counters");
        assert_eq!(stats.requests, stats.reads + 6); // INIT, LOOKUP, OPEN, GETATTR, INTERRUPT, DESTROY
        assert_eq!(
            stats.reads,
            burst + (MAX_PARALLEL_READS + MAX_PENDING_READS) as u64 + 2
        );
        assert_eq!(stats.writes, 0);
        // The next batch may arrive before the last completed workers
        // have been reaped, briefly queueing up to one additional wave.
        let queued = burst - MAX_PARALLEL_READS as u64 + 1 + MAX_PENDING_READS as u64;
        assert!((queued..=queued + MAX_PARALLEL_READS as u64).contains(&stats.queued_reads));
        assert_eq!(stats.peak_pending_reads, MAX_PENDING_READS);
        assert_eq!(stats.rejected_reads, 1);
        assert_eq!(stats.interrupted_reads, 1);
        assert!(
            observed
                .lock()
                .expect("callback observation lock")
                .is_empty()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stop_cancels_an_inflight_request_and_closes_without_transport_error() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use tokio::io::AsyncWriteExt;

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-cancel-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let entered = Arc::new(tokio::sync::Notify::new());
        let driver = Arc::new(BlockingDriver {
            inner: Arc::new(mount_rs_memfs::MemoryFs::empty()),
            entered: Arc::clone(&entered),
        });
        let task = tokio::spawn(run_session(
            FuseSession::new(driver),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        let _ = read_test_reply(&mut peer).await;
        peer.write_all(&test_frame(1, 2, 1, b"blocked\0"))
            .await
            .expect("send blocking lookup");
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("lookup should enter the blocking backend");

        state.request_stop();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("stop should cancel the in-flight request")
            .expect("session task should finish after cancellation");

        assert!(!state.is_active());
        assert!(state.is_closed());
        assert!(
            observed
                .lock()
                .expect("callback observation lock")
                .is_empty()
        );
        assert!(state.transport_error.get().is_none());
    }

    #[cfg(target_os = "linux")]
    struct IoBarrierHandle {
        inner: Arc<dyn mount_rs_core::FileHandle>,
        active: Arc<std::sync::atomic::AtomicUsize>,
        max_active: Arc<std::sync::atomic::AtomicUsize>,
        barrier: Arc<tokio::sync::Barrier>,
        entered: Arc<tokio::sync::Notify>,
    }

    #[cfg(target_os = "linux")]
    struct ActiveIoGuard<'a>(&'a std::sync::atomic::AtomicUsize);

    #[cfg(target_os = "linux")]
    impl Drop for ActiveIoGuard<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[cfg(target_os = "linux")]
    impl IoBarrierHandle {
        async fn enter(&self) -> ActiveIoGuard<'_> {
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            let guard = ActiveIoGuard(self.active.as_ref());
            self.max_active.fetch_max(active, Ordering::SeqCst);
            self.entered.notify_one();
            self.barrier.wait().await;
            guard
        }
    }

    #[cfg(target_os = "linux")]
    #[async_trait]
    impl mount_rs_core::FileHandle for IoBarrierHandle {
        fn fd(&self) -> Option<u64> {
            self.inner.fd()
        }

        async fn read(
            &self,
            buffer: &mut [u8],
            position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            let _active = self.enter().await;
            self.inner.read(buffer, position).await
        }

        async fn write(
            &self,
            buffer: &[u8],
            position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            let _active = self.enter().await;
            self.inner.write(buffer, position).await
        }

        fn write_requires_completion(&self) -> bool {
            true
        }

        async fn stat(&self) -> mount_rs_core::Result<mount_rs_core::Stats> {
            self.inner.stat().await
        }

        async fn truncate(&self, length: u64) -> mount_rs_core::Result<()> {
            self.inner.truncate(length).await
        }

        async fn sync(&self) -> mount_rs_core::Result<()> {
            self.inner.sync().await
        }

        async fn datasync(&self) -> mount_rs_core::Result<()> {
            self.inner.datasync().await
        }

        async fn close(&self) -> mount_rs_core::Result<()> {
            self.inner.close().await
        }
    }

    #[cfg(target_os = "linux")]
    struct IoBarrierDriver {
        inner: Arc<mount_rs_memfs::MemoryFs>,
        active: Arc<std::sync::atomic::AtomicUsize>,
        max_active: Arc<std::sync::atomic::AtomicUsize>,
        barrier: Arc<tokio::sync::Barrier>,
        entered: Arc<tokio::sync::Notify>,
    }

    #[cfg(target_os = "linux")]
    #[async_trait]
    impl mount_rs_core::FsDriver for IoBarrierDriver {
        fn capabilities(&self) -> mount_rs_core::Capabilities {
            self.inner.capabilities()
        }

        fn stable_inode_ids(&self) -> bool {
            self.inner.stable_inode_ids()
        }

        fn supports_parallel_create_entries(&self) -> bool {
            true
        }

        async fn try_create_entry(
            &self,
            path: &str,
            flags: mount_rs_core::OpenFlags,
            mode: u32,
            _uid: u32,
            _gid: u32,
        ) -> mount_rs_core::Result<Option<(Arc<dyn mount_rs_core::FileHandle>, mount_rs_core::Stats)>>
        {
            let handle = self.inner.open_flags(path, flags, mode).await?;
            let stats = handle.stat().await?;
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(active, Ordering::SeqCst);
            self.barrier.wait().await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(Some((handle, stats)))
        }

        async fn stat(&self, path: &str) -> mount_rs_core::Result<mount_rs_core::Stats> {
            self.inner.stat(path).await
        }

        async fn readdir(&self, path: &str) -> mount_rs_core::Result<Vec<mount_rs_core::DirEntry>> {
            self.inner.readdir(path).await
        }

        async fn open(
            &self,
            path: &str,
            flags: &str,
            mode: u32,
        ) -> mount_rs_core::Result<Arc<dyn mount_rs_core::FileHandle>> {
            let inner = self.inner.open(path, flags, mode).await?;
            Ok(Arc::new(IoBarrierHandle {
                inner,
                active: Arc::clone(&self.active),
                max_active: Arc::clone(&self.max_active),
                barrier: Arc::clone(&self.barrier),
                entered: Arc::clone(&self.entered),
            }))
        }
    }

    /// A `SOCK_SEQPACKET` pair, message framed like the kernel FUSE device:
    /// one write is one request or reply. Both ends are wrapped as Tokio
    /// Unix streams only for their async read and write calls.
    #[cfg(target_os = "linux")]
    fn message_socket_pair() -> (tokio::net::UnixStream, tokio::net::UnixStream) {
        use std::os::fd::{FromRawFd, OwnedFd};

        let mut descriptors = [-1; 2];
        let result = unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                0,
                descriptors.as_mut_ptr(),
            )
        };
        assert_eq!(result, 0, "socketpair: {}", io::Error::last_os_error());
        let wrap = |descriptor| {
            // SAFETY: socketpair returned this descriptor and nothing else owns it.
            let owned = unsafe { OwnedFd::from_raw_fd(descriptor) };
            tokio::net::UnixStream::from_std(std::os::unix::net::UnixStream::from(owned))
                .expect("register socket")
        };
        (wrap(descriptors[0]), wrap(descriptors[1]))
    }

    #[cfg(target_os = "linux")]
    async fn read_test_reply(peer: &mut tokio::net::UnixStream) -> Vec<u8> {
        read_test_reply_or_eof(peer).await.expect("read FUSE reply")
    }

    #[cfg(target_os = "linux")]
    async fn read_test_reply_or_eof(peer: &mut tokio::net::UnixStream) -> Option<Vec<u8>> {
        // One read is one whole reply. `AsyncReadExt::read` takes a short
        // read to mean the socket is empty, which is true of a byte stream
        // but not here, where a second reply may already be queued; it would
        // then wait for an event that never comes. `try_read` forgets
        // readiness only when the socket says it would block.
        let mut reply = vec![0; DEFAULT_MAX_FRAME];
        let length = loop {
            peer.readable().await.expect("wait for a reply");
            match peer.try_read(&mut reply) {
                Ok(length) => break length,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("read reply or EOF: {error}"),
            }
        };
        if length == 0 {
            return None;
        }
        reply.truncate(length);
        assert!(length >= crate::OUT_HEADER_SIZE);
        assert_eq!(
            u32::from_le_bytes(reply[..4].try_into().unwrap()) as usize,
            length
        );
        Some(reply)
    }

    #[cfg(target_os = "linux")]
    async fn read_test_datagram(peer: &mut tokio::net::UnixDatagram) -> Vec<u8> {
        let mut reply = vec![0; DEFAULT_MAX_FRAME];
        let length = peer.recv(&mut reply).await.expect("read FUSE datagram");
        reply.truncate(length);
        assert!(reply.len() >= crate::OUT_HEADER_SIZE);
        reply
    }

    #[cfg(target_os = "linux")]
    fn read_body(handle: u64) -> Vec<u8> {
        let mut body = vec![0; 40];
        body[..8].copy_from_slice(&handle.to_le_bytes());
        body[16..20].copy_from_slice(&4_u32.to_le_bytes());
        body
    }

    #[cfg(target_os = "linux")]
    async fn write_test_session(
        driver: Arc<dyn FsDriver>,
        files: &[(&str, u32)],
    ) -> (FuseSession, Vec<(u64, u64)>) {
        let mut session = FuseSession::new(driver);
        let init: Vec<_> = [7u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        session
            .handle(&test_frame(26, 1, 0, &init))
            .await
            .unwrap()
            .unwrap();
        let mut handles = Vec::new();
        for (file, flags) in files {
            let name = format!("{file}\0");
            let lookup = session
                .handle(&test_frame(1, 2, 1, name.as_bytes()))
                .await
                .unwrap()
                .unwrap();
            let node = u64::from_le_bytes(lookup[16..24].try_into().unwrap());
            let mut body = [0; 8];
            body[..4].copy_from_slice(&flags.to_le_bytes());
            let opened = session
                .handle(&test_frame(14, 3, node, &body))
                .await
                .unwrap()
                .unwrap();
            let handle = u64::from_le_bytes(opened[16..24].try_into().unwrap());
            handles.push((node, handle));
        }
        (session, handles)
    }

    #[cfg(target_os = "linux")]
    fn write_frame(unique: u64, (node, fh): (u64, u64), data: &[u8]) -> Vec<u8> {
        let mut body = read_body(fh);
        body[16..20].copy_from_slice(&(data.len() as u32).to_le_bytes());
        body.extend_from_slice(data);
        test_frame(crate::FUSE_WRITE, unique, node, &body)
    }

    #[cfg(target_os = "linux")]
    async fn queued_session(
        session: FuseSession,
        frames: &[Vec<u8>],
    ) -> (
        tokio::net::UnixStream,
        Arc<MountState>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::AsyncWriteExt;
        let (socket, mut peer) = message_socket_pair();
        let device =
            FuseDevice::from_owned_fd(socket.into_std().unwrap().into(), DEFAULT_MAX_FRAME)
                .unwrap();
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-write-test"),
            MountOptions::default(),
            None,
            FuseMountHooks::default(),
        ));
        // Queue all messages before starting the pump so that this
        // exercises the ready path independently of test scheduling.
        for frame in frames {
            peer.write_all(frame).await.unwrap();
        }
        let task = tokio::spawn(run_session(session, device, Arc::clone(&state)));
        (peer, state, task)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn exclusive_creates_overlap_but_duplicate_names_keep_their_order() {
        use std::sync::atomic::AtomicUsize;
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let max_active = Arc::new(AtomicUsize::new(0));
        let driver = Arc::new(IoBarrierDriver {
            inner: Arc::new(mount_rs_memfs::MemoryFs::empty()),
            active: Arc::new(AtomicUsize::new(0)),
            max_active: max_active.clone(),
            barrier: barrier.clone(),
            entered: Arc::new(tokio::sync::Notify::new()),
        });
        let (session, _) = write_test_session(driver, &[]).await;
        let frame = |unique, name: &[u8]| {
            let mut body = [0; 16].to_vec();
            body[..4].copy_from_slice(&(libc::O_RDWR | libc::O_CREAT | libc::O_EXCL).to_le_bytes());
            body[4..8].copy_from_slice(&0o600u32.to_le_bytes());
            body.extend_from_slice(name);
            test_frame(crate::FUSE_CREATE, unique, 1, &body)
        };
        let frames = [
            frame(101, b"first\0"),
            frame(102, b"second\0"),
            frame(103, b"first\0"),
            test_frame(1, 104, 1, b"second\0"),
            test_frame(crate::FUSE_DESTROY, 105, 0, &[]),
        ];
        tokio::time::timeout(Duration::from_secs(3), async {
            let (mut peer, state, task) = queued_session(session, &frames).await;
            barrier.wait().await;
            assert_eq!(max_active.load(Ordering::SeqCst), 2);
            for unique in [101, 102, 103, 104] {
                let reply = read_test_reply(&mut peer).await;
                let header = crate::protocol::decode_out_header(&reply).unwrap();
                assert_eq!(header.unique, unique);
                if unique == 103 {
                    assert_eq!(reply, crate::error_reply(unique, ErrorCode::Eexist));
                } else {
                    assert_eq!(header.error, 0);
                }
            }
            task.await.unwrap();
            assert!(state.transport_error.get().is_none());
        })
        .await
        .expect("independent creates should reach the backend together");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn independent_writes_overlap_and_reply_before_the_next_operation() {
        use std::sync::atomic::AtomicUsize;
        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let names = (0..WRITE_GROUP_LIMIT)
            .map(|i| format!("file{i}"))
            .collect::<Vec<_>>();
        for name in &names {
            inner
                .open(&format!("/{name}"), "w", 0o600)
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
        }
        let barrier = Arc::new(tokio::sync::Barrier::new(WRITE_GROUP_LIMIT + 1));
        let max_active = Arc::new(AtomicUsize::new(0));
        let driver = Arc::new(IoBarrierDriver {
            inner: Arc::clone(&inner),
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::clone(&max_active),
            barrier: Arc::clone(&barrier),
            entered: Arc::new(tokio::sync::Notify::new()),
        });
        // One read-only handle must fail independently of the others.
        let files = names
            .iter()
            .enumerate()
            .map(|(i, name)| (name.as_str(), if i == 0 { 0 } else { 2 }))
            .collect::<Vec<_>>();
        let (session, handles) = write_test_session(driver, &files).await;
        let mut frames = handles
            .iter()
            .enumerate()
            .map(|(i, &h)| write_frame(100 + i as u64, h, &[i as u8; 4]))
            .collect::<Vec<_>>();
        frames.push(test_frame(3, 200, handles[1].0, &[0; 16]));
        frames.push(test_frame(crate::FUSE_DESTROY, 201, 0, &[]));
        tokio::time::timeout(Duration::from_secs(3), async {
            let (mut peer, state, task) = queued_session(session, &frames).await;
            barrier.wait().await;
            assert_eq!(max_active.load(Ordering::SeqCst), WRITE_GROUP_LIMIT);
            let mut seen = std::collections::HashSet::new();
            for _ in &handles {
                let reply = read_test_reply(&mut peer).await;
                let header = crate::protocol::decode_out_header(&reply).unwrap();
                assert!(seen.insert(header.unique));
                if header.unique == 100 {
                    assert_eq!(reply, crate::error_reply(100, ErrorCode::Ebadf));
                } else {
                    assert!((101..100 + WRITE_GROUP_LIMIT as u64).contains(&header.unique));
                    assert_eq!(
                        reply,
                        crate::protocol::encode_reply(header.unique, &4u64.to_le_bytes()).unwrap()
                    );
                }
            }
            let attrs = read_test_reply(&mut peer).await;
            assert_eq!(
                crate::protocol::decode_out_header(&attrs).unwrap().unique,
                200
            );
            task.await.unwrap();
            assert!(state.transport_error.get().is_none());
            let stats = state.stats.get().unwrap();
            assert_eq!(stats.writes, WRITE_GROUP_LIMIT as u64);
            assert_eq!(stats.grouped_writes, stats.writes);
            assert_eq!(stats.peak_write_group, WRITE_GROUP_LIMIT);
            assert_eq!(stats.requests, stats.writes + 2);
            for (i, name) in names.iter().enumerate().skip(1) {
                assert_eq!(
                    inner.read_file(&format!("/{name}")).await.unwrap(),
                    [i as u8; 4]
                );
            }
        })
        .await
        .expect("independent writes should enter the backend together");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stop_drains_a_started_release_before_session_cleanup() {
        for stalled in [false, true] {
            let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
            inner
                .open("/file", "w", 0o600)
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
            let probe = Arc::new(CloseProbe::default());
            let driver = Arc::new(BlockingCloseDriver {
                inner,
                probe: probe.clone(),
            });
            let (session, h) = write_test_session(driver, &[("file", 0), ("file", 2)]).await;
            let mut body = [0u8; 24];
            body[..8].copy_from_slice(&h[0].1.to_le_bytes());
            let frames = [test_frame(crate::FUSE_RELEASE, 10, h[0].0, &body)];
            tokio::time::timeout(Duration::from_secs(3), async {
                let (mut peer, state, task) = queued_session(session, &frames).await;
                probe.entered.notified().await;
                state.request_stop();
                tokio::task::yield_now().await;
                if !stalled {
                    probe.resume.notify_one();
                }
                task.await.unwrap();
                // The released handle has left the table. Only the second
                // handle can be closed by the final session.destroy().
                assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
                assert_eq!(
                    probe.completed.load(Ordering::SeqCst),
                    if stalled { 1 } else { 2 }
                );
                assert_eq!(state.transport_error.get().is_some(), stalled);
                assert_eq!(read_test_reply_or_eof(&mut peer).await, None);
            })
            .await
            .expect("a stalled release must stay within the teardown budget");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stop_finishes_a_started_write_without_replying_or_accepting_more() {
        use std::sync::atomic::AtomicUsize;
        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        inner
            .open("/file", "w", 0o600)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let driver = Arc::new(IoBarrierDriver {
            inner: Arc::clone(&inner),
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
            barrier: Arc::clone(&barrier),
            entered: Arc::clone(&entered),
        });
        let (session, h) = write_test_session(driver, &[("file", 2)]).await;
        let frames = [
            write_frame(10, h[0], b"first"),
            write_frame(11, h[0], b"later"),
        ];
        tokio::time::timeout(Duration::from_secs(3), async {
            let (mut peer, state, task) = queued_session(session, &frames).await;
            entered.notified().await;
            state.request_stop();
            tokio::task::yield_now().await;
            barrier.wait().await;
            task.await.unwrap();
            assert!(state.transport_error.get().is_none());
            assert_eq!(state.stats.get().unwrap().writes, 1);
            assert_eq!(inner.read_file("/file").await.unwrap(), b"first");
            assert_eq!(read_test_reply_or_eof(&mut peer).await, None);
        })
        .await
        .expect("a write in progress should finish during teardown");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn large_write_keeps_the_serial_path_between_small_writes() {
        let fs = Arc::new(mount_rs_memfs::MemoryFs::empty());
        for name in ["/first", "/large"] {
            fs.open(name, "w", 0o600)
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
        }
        let (session, h) = write_test_session(fs.clone(), &[("first", 2), ("large", 2)]).await;
        let large = vec![0x2a; WRITE_BUFFER_LIMIT + 1];
        let frames = [
            write_frame(10, h[0], b"first"),
            write_frame(11, h[1], &large),
            write_frame(12, h[0], b"final"),
            test_frame(crate::FUSE_DESTROY, 13, 0, &[]),
        ];
        tokio::time::timeout(Duration::from_secs(3), async {
            let (mut peer, state, task) = queued_session(session, &frames).await;
            for (id, count) in [(10, 5u64), (11, large.len() as u64), (12, 5)] {
                assert_eq!(
                    read_test_reply(&mut peer).await,
                    crate::protocol::encode_reply(id, &count.to_le_bytes()).unwrap()
                );
            }
            task.await.unwrap();
            assert!(state.transport_error.get().is_none());
            let stats = state.stats.get().unwrap();
            assert_eq!((stats.writes, stats.grouped_writes), (3, 0));
            assert_eq!(fs.read_file("/first").await.unwrap(), b"final");
            assert_eq!(fs.read_file("/large").await.unwrap(), large);
        })
        .await
        .expect("large writes retain their original frame");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn writes_stop_at_inode_aliases_invalid_frames_and_release() {
        let fs = Arc::new(mount_rs_memfs::MemoryFs::empty());
        for name in ["/one", "/two"] {
            fs.open(name, "w", 0o600)
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
        }
        fs.link("/one", "/alias").await.unwrap();
        let (session, h) =
            write_test_session(fs.clone(), &[("one", 1), ("alias", 1), ("two", 1)]).await;
        assert_eq!(h[0].0, h[1].0);
        let mut release = vec![0; 24];
        release[..8].copy_from_slice(&h[1].1.to_le_bytes());
        let mut invalid = write_frame(14, h[2], b"invalid");
        invalid[crate::IN_HEADER_SIZE + 16] = 42;
        let frames = [
            write_frame(10, h[0], b"first"),
            write_frame(11, h[1], b"later"),
            write_frame(12, h[2], b"other"),
            test_frame(18, 13, h[1].0, &release),
            invalid,
            write_frame(15, h[1], b"after close"),
            write_frame(16, h[2], b"again"),
            test_frame(crate::FUSE_DESTROY, 17, 0, &[]),
        ];
        tokio::time::timeout(Duration::from_secs(3), async {
            let (mut peer, state, task) = queued_session(session, &frames).await;
            let mut order = vec![];
            for _ in 10..=16 {
                let reply = read_test_reply(&mut peer).await;
                let header = crate::protocol::decode_out_header(&reply).unwrap();
                order.push(header.unique);
                match header.unique {
                    14 => assert_eq!(reply, crate::error_reply(14, ErrorCode::Einval)),
                    15 => assert_eq!(reply, crate::error_reply(15, ErrorCode::Ebadf)),
                    _ => assert_eq!(header.error, 0),
                }
            }
            order[1..3].sort_unstable();
            assert_eq!(order, [10, 11, 12, 13, 14, 15, 16]);
            task.await.unwrap();
            assert!(state.transport_error.get().is_none());
            let stats = state.stats.get().unwrap();
            assert_eq!(
                (
                    stats.requests,
                    stats.writes,
                    stats.grouped_writes,
                    stats.peak_write_group
                ),
                (8, 6, 2, 2)
            );
            assert_eq!(fs.read_file("/one").await.unwrap(), b"later");
            assert_eq!(fs.read_file("/two").await.unwrap(), b"again");
        })
        .await
        .expect("buffered requests must be dispatched exactly once");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn positional_reads_run_in_parallel_with_bounded_session_state() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncWriteExt;

        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let file = inner.open("/file", "w", 0o644).await.expect("create file");
        file.write(b"data", Some(0)).await.expect("seed file");
        file.close().await.expect("close seed file");
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let driver = Arc::new(IoBarrierDriver {
            inner,
            active,
            max_active: Arc::clone(&max_active),
            barrier: Arc::new(tokio::sync::Barrier::new(2)),
            entered: Arc::clone(&entered),
        });

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-read-concurrency-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let task = tokio::spawn(run_session(
            FuseSession::new(driver),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        assert_eq!(read_test_reply(&mut peer).await.len(), 80);

        peer.write_all(&test_frame(1, 2, 1, b"file\0"))
            .await
            .expect("send lookup");
        let lookup = read_test_reply(&mut peer).await;
        assert_eq!(i32::from_le_bytes(lookup[4..8].try_into().unwrap()), 0);
        let nodeid = u64::from_le_bytes(lookup[16..24].try_into().unwrap());

        peer.write_all(&test_frame(14, 3, nodeid, &[0; 8]))
            .await
            .expect("send open");
        let open = read_test_reply(&mut peer).await;
        assert_eq!(i32::from_le_bytes(open[4..8].try_into().unwrap()), 0);
        let handle = u64::from_le_bytes(open[16..24].try_into().unwrap());

        let body = read_body(handle);
        // Wait until the first worker has entered before sending the second
        // request, so the two reads are known to overlap.
        let first_entered = entered.notified();
        peer.write_all(&test_frame(15, 4, nodeid, &body))
            .await
            .expect("send first read");
        tokio::time::timeout(Duration::from_secs(1), first_entered)
            .await
            .expect("first read should enter the worker");
        let second_entered = entered.notified();
        peer.write_all(&test_frame(15, 5, nodeid, &body))
            .await
            .expect("send second read");
        tokio::time::timeout(Duration::from_secs(1), second_entered)
            .await
            .expect("second read should enter the worker");
        let first = tokio::time::timeout(Duration::from_secs(1), read_test_reply(&mut peer))
            .await
            .expect("first parallel read reply");
        let second = tokio::time::timeout(Duration::from_secs(1), read_test_reply(&mut peer))
            .await
            .expect("second parallel read reply");
        assert_eq!(&first[16..], b"data");
        assert_eq!(&second[16..], b"data");
        assert_eq!(max_active.load(Ordering::SeqCst), 2);

        state.request_stop();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("stop should close the read session")
            .expect("read session task should finish");
        assert!(state.is_closed());
        assert!(
            observed
                .lock()
                .expect("callback observation lock")
                .is_empty()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn interrupt_aborts_an_inflight_read_without_closing_the_session() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncWriteExt;

        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let file = inner.open("/file", "w", 0o644).await.expect("create file");
        file.write(b"data", Some(0)).await.expect("seed file");
        file.close().await.expect("close seed file");
        let driver = Arc::new(IoBarrierDriver {
            inner,
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
            barrier: Arc::new(tokio::sync::Barrier::new(3)),
            entered: Arc::new(tokio::sync::Notify::new()),
        });

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-interrupt-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let active = Arc::clone(&driver.active);
        let entered = Arc::clone(&driver.entered);
        let task = tokio::spawn(run_session(
            FuseSession::new(driver),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        let _ = read_test_reply(&mut peer).await;
        peer.write_all(&test_frame(1, 2, 1, b"file\0"))
            .await
            .expect("send lookup");
        let lookup = read_test_reply(&mut peer).await;
        let nodeid = u64::from_le_bytes(lookup[16..24].try_into().unwrap());
        peer.write_all(&test_frame(14, 3, nodeid, &[0; 8]))
            .await
            .expect("send open");
        let open = read_test_reply(&mut peer).await;
        let handle = u64::from_le_bytes(open[16..24].try_into().unwrap());

        peer.write_all(&test_frame(15, 4, nodeid, &read_body(handle)))
            .await
            .expect("send blocking read");
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("read should enter the worker");

        let second_entered = entered.notified();
        peer.write_all(&test_frame(15, 6, nodeid, &read_body(handle)))
            .await
            .expect("send unrelated blocking read");
        tokio::time::timeout(Duration::from_secs(1), second_entered)
            .await
            .expect("unrelated read should enter the worker");

        peer.write_all(&test_frame(
            crate::constants::FUSE_INTERRUPT,
            5,
            0,
            &4_u64.to_le_bytes(),
        ))
        .await
        .expect("send interrupt");
        let interrupt = tokio::time::timeout(Duration::from_secs(1), read_test_reply(&mut peer))
            .await
            .expect("interrupt reply");
        // Completing the original read releases the kernel waiter. EAGAIN
        // on the interrupt itself would cause the kernel to requeue it.
        assert_eq!(interrupt, crate::error_reply(4, ErrorCode::Eintr));
        assert_eq!(active.load(Ordering::SeqCst), 1);
        assert!(!state.is_closed());

        // A late interrupt may race a reply. There is no outstanding
        // operation to answer and no second reply for the first read.
        for target in [4_u64, 6] {
            peer.write_all(&test_frame(
                crate::constants::FUSE_INTERRUPT,
                target + 1,
                0,
                &target.to_le_bytes(),
            ))
            .await
            .expect("interrupt read");
        }
        let unrelated = tokio::time::timeout(Duration::from_secs(1), read_test_reply(&mut peer))
            .await
            .expect("second read reply");
        assert_eq!(unrelated, crate::error_reply(6, ErrorCode::Eintr));
        assert_eq!(active.load(Ordering::SeqCst), 0);

        peer.write_all(&test_frame(crate::FUSE_GETATTR, 8, nodeid, &[0; 16]))
            .await
            .expect("send marker");
        let marker = tokio::time::timeout(Duration::from_secs(1), read_test_reply(&mut peer))
            .await
            .expect("marker");
        let header = crate::protocol::decode_out_header(&marker).unwrap();
        assert_eq!((header.unique, header.error), (8, 0));

        state.request_stop();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("stop should close the interrupted session")
            .expect("interrupted session task should finish");
        assert!(state.is_closed());
        assert_eq!(
            state.stats.get().expect("final counters").interrupted_reads,
            2
        );
        assert!(
            observed
                .lock()
                .expect("callback observation lock")
                .is_empty()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn destroy_aborts_inflight_read_workers_before_session_cleanup() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncWriteExt;

        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let file = inner.open("/file", "w", 0o644).await.expect("create file");
        file.write(b"data", Some(0)).await.expect("seed file");
        file.close().await.expect("close seed file");
        let driver = Arc::new(IoBarrierDriver {
            inner,
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
            barrier: Arc::new(tokio::sync::Barrier::new(2)),
            entered: Arc::new(tokio::sync::Notify::new()),
        });

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-destroy-read-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let entered = Arc::clone(&driver.entered);
        let task = tokio::spawn(run_session(
            FuseSession::new(driver.clone()),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        let _ = read_test_reply(&mut peer).await;
        peer.write_all(&test_frame(1, 2, 1, b"file\0"))
            .await
            .expect("send lookup");
        let lookup = read_test_reply(&mut peer).await;
        let nodeid = u64::from_le_bytes(lookup[16..24].try_into().unwrap());
        peer.write_all(&test_frame(14, 3, nodeid, &[0; 8]))
            .await
            .expect("send open");
        let open = read_test_reply(&mut peer).await;
        let handle = u64::from_le_bytes(open[16..24].try_into().unwrap());

        peer.write_all(&test_frame(15, 4, nodeid, &read_body(handle)))
            .await
            .expect("send blocking read");
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("read should enter the worker");

        peer.write_all(&test_frame(crate::constants::FUSE_DESTROY, 5, 0, &[]))
            .await
            .expect("send destroy");
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("FUSE_DESTROY should close the session")
            .expect("destroyed session task should finish");
        // A stop-aware worker may reply EIO before the destroy branch aborts
        // it. If abort wins, the peer instead reaches clean EOF without a
        // reply. A partial reply is still a framing failure.
        let read_reply =
            tokio::time::timeout(Duration::from_secs(1), read_test_reply_or_eof(&mut peer))
                .await
                .expect("destroyed session should close the reply peer");
        if let Some(read_reply) = read_reply {
            assert_eq!(i32::from_le_bytes(read_reply[4..8].try_into().unwrap()), -5);
            assert_eq!(u64::from_le_bytes(read_reply[8..16].try_into().unwrap()), 4);
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(1), read_test_reply_or_eof(&mut peer))
                .await
                .expect("DESTROY must not produce a reply")
                .is_none()
        );
        assert_eq!(driver.max_active.load(Ordering::SeqCst), 1);
        assert_eq!(driver.active.load(Ordering::SeqCst), 0);
        assert!(state.is_closed());
        assert!(
            observed
                .lock()
                .expect("callback observation lock")
                .is_empty()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_cancels_blocked_positional_read_before_next_device_frame() {
        use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
        use tokio::io::AsyncWriteExt;

        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let file = inner.open("/file", "w", 0o644).await.expect("create file");
        file.write(b"data", Some(0)).await.expect("seed file");
        file.close().await.expect("close seed file");
        let entered = Arc::new(tokio::sync::Notify::new());
        let driver = Arc::new(IoBarrierDriver {
            inner,
            active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            max_active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            barrier: Arc::new(tokio::sync::Barrier::new(2)),
            entered: Arc::clone(&entered),
        });

        let (device_stream, mut peer) = message_socket_pair();
        let standard = device_stream.into_std().expect("standard Unix stream");
        // SAFETY: the raw descriptor is transferred immediately into OwnedFd.
        let descriptor = unsafe { OwnedFd::from_raw_fd(standard.into_raw_fd()) };
        let device = FuseDevice::from_owned_fd(descriptor, DEFAULT_MAX_FRAME)
            .expect("socket descriptor should satisfy the device boundary");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-stop-blocked-read-test"),
            MountOptions::default(),
            None,
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("callback observation lock")
                        .push(error);
                })),
            },
        ));
        let task = tokio::spawn(run_session(
            FuseSession::new(driver),
            device,
            Arc::clone(&state),
        ));

        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        peer.write_all(&test_frame(26, 1, 0, &init))
            .await
            .expect("send init");
        let _ = read_test_reply(&mut peer).await;
        peer.write_all(&test_frame(1, 2, 1, b"file\0"))
            .await
            .expect("send lookup");
        let lookup = read_test_reply(&mut peer).await;
        let nodeid = u64::from_le_bytes(lookup[16..24].try_into().unwrap());
        peer.write_all(&test_frame(14, 3, nodeid, &[0; 8]))
            .await
            .expect("send open");
        let open = read_test_reply(&mut peer).await;
        let handle = u64::from_le_bytes(open[16..24].try_into().unwrap());
        peer.write_all(&test_frame(15, 4, nodeid, &read_body(handle)))
            .await
            .expect("send blocked read");
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("read should enter the worker");

        state.request_stop();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("stop should cancel a blocked read before the next frame")
            .expect("stopped read session should finish");
        assert!(state.is_closed());
        assert!(
            observed
                .lock()
                .expect("transport error observation lock")
                .is_empty()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn terminal_read_drain_is_bounded_for_blocking_workers() {
        let mut read_tasks = tokio::task::JoinSet::<ReadTaskResult>::new();
        let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
        let abort = read_tasks.spawn_blocking(move || {
            let _ = started_sender.send(());
            std::thread::sleep(Duration::from_millis(1_250));
            (7, Ok(()))
        });
        let mut in_flight = std::collections::HashMap::from([(7, abort)]);

        started_receiver
            .await
            .expect("blocking read worker should start");
        for abort in in_flight.drain().map(|(_, abort)| abort) {
            abort.abort();
        }

        let result = tokio::time::timeout(
            READ_TASK_DRAIN_TIMEOUT,
            drain_read_tasks(&mut read_tasks, &mut in_flight),
        )
        .await;
        assert!(
            result.is_err(),
            "terminal cleanup must not wait indefinitely for a blocking worker"
        );
        drop(read_tasks);
    }

    #[test]
    fn mode_and_option_validation_have_no_native_side_effects() {
        #[cfg(target_os = "linux")]
        {
            assert!(validate_token("fsname", "plain-name").is_ok());
            assert!(validate_token("fsname", "bad,allow_other").is_err());
            assert!(validate_token("subtype", "bad=option").is_err());
            assert!(validate_token("fsname", "-option").is_err());

            assert!(validate_mount_option(0, "nodev").is_ok());
            assert!(validate_mount_option(1, "context=system_u:object_r:fusefs_t:s0").is_ok());
            assert!(validate_mount_option(2, "bad,allow_other").is_err());
            assert!(validate_mount_option(3, "bad option").is_err());
            assert!(validate_mount_option(4, "=missing-key").is_err());
            assert!(validate_mount_option(5, "-o").is_err());
            assert!(validate_mount_option(6, "fsname=caller-controlled").is_err());
            assert!(validate_mount_option(7, "fd=99").is_err());

            let options = MountOptions {
                mount_options: vec!["nodev".to_owned()],
                ..MountOptions::default()
            };
            assert!(validate_options(&options).is_ok());
            let options = MountOptions {
                mount_options: vec!["fsname=caller-controlled".to_owned()],
                ..MountOptions::default()
            };
            assert!(validate_options(&options).is_err());

            let options = MountOptions {
                max_frame: MIN_NATIVE_MAX_FRAME - 1,
                ..MountOptions::default()
            };
            assert!(validate_options(&options).is_err());
            let options = MountOptions {
                max_frame: MIN_NATIVE_MAX_FRAME,
                ..MountOptions::default()
            };
            assert!(validate_options(&options).is_ok());
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn zero_read_limit_and_mount_timeouts_are_rejected() {
        let options = MountOptions {
            max_read: Some(0),
            ..MountOptions::default()
        };
        assert!(matches!(
            validate_options(&options),
            Err(MountError::InvalidOption(message)) if message.contains("max_read")
        ));

        let options = MountOptions {
            init_timeout: Duration::ZERO,
            ..MountOptions::default()
        };
        assert!(matches!(
            validate_options(&options),
            Err(MountError::InvalidOption(message)) if message.contains("timeouts")
        ));

        let options = MountOptions {
            unmount_timeout: Duration::ZERO,
            ..MountOptions::default()
        };
        assert!(matches!(
            validate_options(&options),
            Err(MountError::InvalidOption(message)) if message.contains("timeouts")
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn invalid_mountpoints_fail_before_native_side_effects() {
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before Unix epoch")
            .as_nanos();
        let file = std::env::temp_dir().join(format!(
            "mount-rs-fuse-invalid-mountpoint-{}-{suffix}",
            std::process::id()
        ));
        std::fs::write(&file, b"not a directory").expect("write regular-file fixture");

        let regular_file = validate_mountpoint(&file);
        assert!(matches!(
            regular_file,
            Err(MountError::InvalidMountpoint { .. })
        ));

        let missing = file.with_extension("missing");
        let absent = validate_mountpoint(&missing);
        assert!(matches!(absent, Err(MountError::InvalidMountpoint { .. })));

        let _ = std::fs::remove_file(file);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn privileged_and_root_auto_modes_do_not_require_a_helper() {
        assert_eq!(
            choose_mode(MountMode::Privileged, 1000).expect("privileged mode"),
            (MountMode::Privileged, None)
        );
        assert_eq!(
            choose_mode(MountMode::Auto, 0).expect("root auto mode"),
            (MountMode::Privileged, None)
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn privileged_mount_data_masks_root_permissions() {
        let data = mount_data(
            &MountOptions::default(),
            Some((3, S_IFDIR | 0o755, 1000, 1001)),
        )
        .expect("mount data should be valid");
        assert_eq!(
            data.to_bytes(),
            b"fd=3,rootmode=40000,user_id=1000,group_id=1001,default_permissions"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn mount_path_unescape_matches_proc_mounts() {
        assert_eq!(unescape_mount_path("/tmp/a\\040b\\134c"), "/tmp/a b\\c");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn child_timeout_returns_without_waiting_for_a_stuck_helper() {
        let started = std::time::Instant::now();
        let result = run_child(
            OsStr::new("/bin/sh"),
            &[PathBuf::from("-c"), PathBuf::from("while true; do :; done")],
            Duration::from_millis(25),
        )
        .await
        .expect("helper should spawn");
        assert!(
            result.is_none(),
            "a timed-out helper must not look successful"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "timeout path waited for helper reaping"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn forced_unmount_reuses_escalation_deadline_for_task_drain() {
        use std::os::unix::fs::PermissionsExt;

        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before Unix epoch")
            .as_nanos();
        let helper = std::env::temp_dir().join(format!(
            "mount-rs-fuse-stuck-unmount-{}-{suffix}",
            std::process::id()
        ));
        std::fs::write(&helper, b"#!/bin/sh\nwhile :; do :; done\n").expect("write stuck helper");
        let mut permissions = std::fs::metadata(&helper)
            .expect("stuck helper metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&helper, permissions).expect("make stuck helper executable");

        let timeout = Duration::from_millis(200);
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_callback = Arc::clone(&observed);
        let state = Arc::new(MountState::new(
            MountMode::Rootless,
            PathBuf::from(format!("/tmp/mount-rs-fuse-stuck-unmount-{suffix}")),
            MountOptions {
                mode: MountMode::Rootless,
                unmount_timeout: timeout,
                ..MountOptions::default()
            },
            Some(helper.clone()),
            FuseMountHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    observed_callback
                        .lock()
                        .expect("forced teardown callback lock")
                        .push(error);
                })),
            },
        ));
        state.set_task(tokio::spawn(std::future::pending::<()>()));

        let started = std::time::Instant::now();
        Arc::clone(&state).perform_unmount().await;
        let elapsed = started.elapsed();
        let _ = std::fs::remove_file(&helper);

        assert_eq!(
            state.lifecycle.borrow().unmount,
            UnmountPhase::Finished(Err(MountError::Timeout {
                operation: "unmount",
                after: timeout,
            }
            .to_string()))
        );
        assert!(
            elapsed < timeout + timeout / 2,
            "forced teardown spent an extra full task timeout: {elapsed:?}"
        );
        assert!(!state.is_active());
        assert!(state.is_closed());
        assert!(!state.is_mounted());
        let observed = observed
            .lock()
            .expect("forced teardown callback observation");
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, FuseTransportErrorKind::Task);
        assert!(
            observed[0]
                .message
                .contains("forced teardown was requested")
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn forced_unmount_stops_session_before_lazy_detach() {
        use std::os::unix::fs::PermissionsExt;

        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before Unix epoch")
            .as_nanos();
        let helper = std::env::temp_dir().join(format!(
            "mount-rs-fuse-ordering-helper-{}-{suffix}",
            std::process::id()
        ));
        let marker = std::env::temp_dir().join(format!(
            "mount-rs-fuse-ordering-marker-{}-{suffix}",
            std::process::id()
        ));
        let forced_marker = PathBuf::from(format!("{}.forced", marker.display()));
        let script = b"#!/bin/sh\nif [ \"$2\" = \"-z\" ]; then\n    while [ ! -f \"$4\" ]; do\n        sleep 0.01\n    done\n    : > \"$4.forced\"\n    exit 0\nfi\nwhile [ ! -f \"$3\" ]; do\n    sleep 0.01\ndone\nexit 0\n";
        std::fs::write(&helper, script).expect("write ordering helper");
        let mut permissions = std::fs::metadata(&helper)
            .expect("ordering helper metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&helper, permissions).expect("make ordering helper executable");

        let state = Arc::new(MountState::new(
            MountMode::Rootless,
            marker.clone(),
            MountOptions {
                mode: MountMode::Rootless,
                unmount_timeout: Duration::from_millis(100),
                ..MountOptions::default()
            },
            Some(helper.clone()),
            FuseMountHooks::default(),
        ));
        let task_state = Arc::clone(&state);
        let task_marker = marker.clone();
        state.set_task(tokio::spawn(async move {
            task_state.stop.wait().await;
            std::fs::write(task_marker, b"stopped").expect("write stop marker");
        }));

        Arc::clone(&state).perform_unmount().await;

        assert!(matches!(
            state.lifecycle.borrow().unmount,
            UnmountPhase::Finished(Err(_))
        ));
        assert!(state.stop.is_set());
        assert!(state.is_closed());
        assert!(!state.is_mounted());
        assert!(
            forced_marker.exists(),
            "lazy detach must start only after the session stop request"
        );

        let _ = std::fs::remove_file(&helper);
        let _ = std::fs::remove_file(&marker);
        let _ = std::fs::remove_file(forced_marker);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn forced_unmount_preserves_state_when_kernel_mount_remains_present() {
        use std::os::unix::fs::PermissionsExt;

        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before Unix epoch")
            .as_nanos();
        let helper = std::env::temp_dir().join(format!(
            "mount-rs-fuse-stuck-present-unmount-{}-{suffix}",
            std::process::id()
        ));
        std::fs::write(&helper, b"#!/bin/sh\nwhile :; do :; done\n").expect("write stuck helper");
        let mut permissions = std::fs::metadata(&helper)
            .expect("stuck helper metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&helper, permissions).expect("make stuck helper executable");

        let timeout = Duration::from_millis(100);
        let state = Arc::new(MountState::new(
            MountMode::Rootless,
            PathBuf::from("/"),
            MountOptions {
                mode: MountMode::Rootless,
                unmount_timeout: timeout,
                ..MountOptions::default()
            },
            Some(helper.clone()),
            FuseMountHooks::default(),
        ));
        state.set_task(tokio::spawn(std::future::pending::<()>()));

        assert!(mounted_at(Path::new("/")));
        let mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: PathBuf::from("/"),
        };
        let result = tokio::time::timeout(Duration::from_secs(1), mount.unmount())
            .await
            .expect("forced unmount should settle within its bounded phases");
        let _ = std::fs::remove_file(&helper);

        assert!(result.is_err());
        assert!(
            state.is_mounted(),
            "forced teardown must not claim a still-present kernel mount is gone"
        );
        assert!(!state.is_active());
        assert!(state.is_closed());
        assert!(matches!(
            state.lifecycle.borrow().unmount,
            UnmountPhase::Finished(Err(_))
        ));

        // This synthetic test deliberately leaves `/` mounted. Prevent the
        // mount object's Drop fallback from starting another helper attempt.
        state.forget_mount();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn child_failure_preserves_helper_diagnostic() {
        let result = run_child(
            OsStr::new("/bin/sh"),
            &[
                PathBuf::from("-c"),
                PathBuf::from("printf helper-failure >&2; exit 7"),
            ],
            Duration::from_secs(1),
        )
        .await
        .expect("helper should spawn")
        .expect("helper should finish before the deadline");
        assert_eq!(result.status.code(), Some(7));
        assert_eq!(result.stderr, "helper-failure");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn failed_graceful_unmount_restores_retryable_active_state() {
        use std::os::unix::fs::PermissionsExt;

        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before Unix epoch")
            .as_nanos();
        let helper = std::env::temp_dir().join(format!(
            "mount-rs-fuse-retry-unmount-{}-{suffix}",
            std::process::id()
        ));
        let script = b"#!/bin/sh\nmarker=\"$0.marker\"\nif [ -e \"$marker\" ]; then exit 0; fi\n: > \"$marker\"\nprintf retryable-failure >&2\nexit 7\n";
        std::fs::write(&helper, script).expect("write retry helper");
        let mut permissions = std::fs::metadata(&helper)
            .expect("retry helper metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&helper, permissions).expect("make retry helper executable");

        let state = Arc::new(MountState::new(
            MountMode::Rootless,
            PathBuf::from("/"),
            MountOptions {
                mode: MountMode::Rootless,
                ..MountOptions::default()
            },
            Some(helper.clone()),
            FuseMountHooks::default(),
        ));
        let mount = FuseMount {
            state: Arc::clone(&state),
            mountpoint: PathBuf::from("/"),
        };

        let first = mount.unmount().await;
        assert!(first.is_err(), "first helper attempt should fail");
        assert!(state.is_mounted());
        assert!(state.is_active());
        assert!(matches!(
            state.lifecycle.borrow().unmount,
            UnmountPhase::Finished(Err(_))
        ));

        let second = mount.unmount().await;
        assert!(
            second.is_ok(),
            "retry helper attempt should succeed: {second:?}"
        );
        assert!(!state.is_mounted());
        assert!(state.is_closed());

        let _ = std::fs::remove_file(&helper);
        let _ = std::fs::remove_file(helper.with_extension("marker"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn received_device_descriptor_is_close_on_exec_and_async_safe() {
        use std::fs::File;
        use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd};

        let (ours, theirs) = socket_pair().expect("socketpair");
        let source = File::open("/dev/null").expect("/dev/null");
        let source_fd = source.as_raw_fd();
        let sender = std::thread::spawn(move || {
            send_fd(theirs.as_raw_fd(), source_fd).expect("send SCM_RIGHTS descriptor");
            drop(theirs);
            drop(source);
        });
        let received = recv_fd_async(ours, Duration::from_secs(1))
            .await
            .expect("receive SCM_RIGHTS descriptor");
        sender.join().expect("sender thread");
        let flags = unsafe { libc::fcntl(received.as_raw_fd(), libc::F_GETFD) };
        assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
        let _file = unsafe { File::from_raw_fd(received.into_raw_fd()) };
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn descriptor_receive_times_out_when_helper_sends_nothing() {
        let (ours, _theirs) = socket_pair().expect("socketpair");
        let error = recv_fd_async(ours, Duration::from_millis(20))
            .await
            .expect_err("descriptor receive must be bounded");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[cfg(target_os = "linux")]
    fn send_fd(socket: std::os::fd::RawFd, fd: std::os::fd::RawFd) -> io::Result<()> {
        use std::mem::{size_of, zeroed};
        use std::ptr;

        let mut byte = [0_u8; 1];
        let mut iov = libc::iovec {
            iov_base: byte.as_mut_ptr().cast::<libc::c_void>(),
            iov_len: byte.len(),
        };
        let control_len =
            unsafe { libc::CMSG_SPACE(size_of::<std::os::fd::RawFd>() as u32) as usize };
        let mut control = vec![0_u8; control_len];
        // SAFETY: msghdr/iovec are initialized before sendmsg, and the
        // control buffer is large enough for one RawFd.
        let mut message: libc::msghdr = unsafe { zeroed() };
        message.msg_iov = &mut iov;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast::<libc::c_void>();
        message.msg_controllen = control.len();
        let header = unsafe { libc::CMSG_FIRSTHDR(&message) };
        if header.is_null() {
            return Err(io::Error::other("could not allocate an SCM_RIGHTS header"));
        }
        unsafe {
            (*header).cmsg_level = libc::SOL_SOCKET;
            (*header).cmsg_type = libc::SCM_RIGHTS;
            (*header).cmsg_len = libc::CMSG_LEN(size_of::<std::os::fd::RawFd>() as u32) as usize;
            ptr::write_unaligned(libc::CMSG_DATA(header).cast::<std::os::fd::RawFd>(), fd);
        }
        let sent = unsafe { libc::sendmsg(socket, &message, libc::MSG_NOSIGNAL) };
        if sent < 0 {
            Err(io::Error::last_os_error())
        } else if sent == 1 {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "SCM_RIGHTS test message was not sent in full",
            ))
        }
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn mount_is_explicitly_unsupported_without_touching_the_path() {
        let result = mount(
            Arc::new(mount_rs_memfs::MemoryFs::empty()),
            "/definitely/not/a/native/fuse/mount",
            MountOptions::default(),
        )
        .await;
        assert!(matches!(result, Err(MountError::UnsupportedPlatform)));
    }

    /// Kinds of socket pair the reply-writer benchmark and race tests run on.
    #[cfg(target_os = "linux")]
    fn typed_socket_pair(kind: libc::c_int) -> (std::os::fd::OwnedFd, std::os::fd::OwnedFd) {
        use std::os::fd::FromRawFd;
        let mut fds = [-1; 2];
        let result = unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                kind | libc::SOCK_CLOEXEC,
                0,
                fds.as_mut_ptr(),
            )
        };
        assert_eq!(result, 0, "socketpair: {}", io::Error::last_os_error());
        // SAFETY: socketpair initialized both descriptors and ownership is
        // transferred immediately.
        (
            unsafe { std::os::fd::OwnedFd::from_raw_fd(fds[0]) },
            unsafe { std::os::fd::OwnedFd::from_raw_fd(fds[1]) },
        )
    }

    #[cfg(target_os = "linux")]
    fn blocking_send(fd: &std::os::fd::OwnedFd, frame: &[u8]) {
        use std::os::fd::AsRawFd;
        let written = unsafe {
            libc::write(
                fd.as_raw_fd(),
                frame.as_ptr().cast::<libc::c_void>(),
                frame.len(),
            )
        };
        assert_eq!(
            written,
            frame.len() as isize,
            "send request: {}",
            io::Error::last_os_error()
        );
    }

    /// Read one reply on the blocking peer end: a message socket returns
    /// exactly one reply per call.
    #[cfg(target_os = "linux")]
    fn blocking_recv_reply(fd: &std::os::fd::OwnedFd, buffer: &mut [u8]) -> usize {
        use std::os::fd::AsRawFd;
        let bytes = unsafe {
            libc::recv(
                fd.as_raw_fd(),
                buffer.as_mut_ptr().cast::<libc::c_void>(),
                buffer.len(),
                0,
            )
        };
        assert!(bytes > 0, "receive reply: {}", io::Error::last_os_error());
        let length = bytes as usize;
        assert_eq!(
            u32::from_le_bytes(buffer[..4].try_into().unwrap()) as usize,
            length,
            "a message socket must deliver exactly one whole reply"
        );
        length
    }

    #[cfg(target_os = "linux")]
    #[derive(Clone, Copy)]
    enum BenchRequest {
        /// Answered inline by the session loop.
        Getattr,
        /// Answered by a spawned positional-read worker.
        Read,
    }

    /// Drive `ops` request/reply round trips through `run_session`, keeping
    /// `window` requests outstanding, and return (ops/s, p50, p99).
    #[cfg(target_os = "linux")]
    fn reply_round_trips(
        kind: libc::c_int,
        request: BenchRequest,
        window: usize,
        ops: usize,
    ) -> (f64, Duration, Duration) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("benchmark runtime");
        let inner = Arc::new(mount_rs_memfs::MemoryFs::empty());
        runtime.block_on(async {
            let file = inner.open("/file", "w", 0o644).await.expect("create file");
            file.write(b"data", Some(0)).await.expect("seed file");
            file.close().await.expect("close seed file");
        });
        let (device_fd, peer) = typed_socket_pair(kind);
        let state = Arc::new(MountState::new(
            MountMode::Privileged,
            PathBuf::from("/tmp/mount-rs-fuse-reply-bench"),
            MountOptions::default(),
            None,
            FuseMountHooks::default(),
        ));
        let task = {
            let _enter = runtime.enter();
            let device = FuseDevice::from_owned_fd(device_fd, DEFAULT_MAX_FRAME)
                .expect("socket descriptor should satisfy the device boundary");
            runtime.spawn(run_session(
                FuseSession::new(inner),
                device,
                Arc::clone(&state),
            ))
        };

        let mut buffer = vec![0_u8; 4096];
        let init: Vec<u8> = [7_u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        blocking_send(&peer, &test_frame(26, 1, 0, &init));
        assert_eq!(blocking_recv_reply(&peer, &mut buffer), 80);
        blocking_send(&peer, &test_frame(1, 2, 1, b"file\0"));
        blocking_recv_reply(&peer, &mut buffer);
        assert_eq!(i32::from_le_bytes(buffer[4..8].try_into().unwrap()), 0);
        let nodeid = u64::from_le_bytes(buffer[16..24].try_into().unwrap());
        blocking_send(&peer, &test_frame(14, 3, nodeid, &[0; 8]));
        blocking_recv_reply(&peer, &mut buffer);
        assert_eq!(i32::from_le_bytes(buffer[4..8].try_into().unwrap()), 0);
        let handle = u64::from_le_bytes(buffer[16..24].try_into().unwrap());

        const FIRST_UNIQUE: u64 = 100;
        let mut frame = match request {
            BenchRequest::Getattr => test_frame(3, 0, nodeid, &[0; 16]),
            BenchRequest::Read => test_frame(15, 0, nodeid, &read_body(handle)),
        };
        let mut send = |index: usize| {
            frame[8..16].copy_from_slice(&(FIRST_UNIQUE + index as u64).to_le_bytes());
            blocking_send(&peer, &frame);
        };
        let start = Instant::now();
        let mut sent_at = vec![start; ops];
        let mut latencies = vec![Duration::ZERO; ops];
        let mut next = 0;
        while next < window.min(ops) {
            sent_at[next] = Instant::now();
            send(next);
            next += 1;
        }
        for _ in 0..ops {
            let length = blocking_recv_reply(&peer, &mut buffer);
            let now = Instant::now();
            assert_eq!(
                i32::from_le_bytes(buffer[4..8].try_into().unwrap()),
                0,
                "benchmark request failed"
            );
            let index =
                (u64::from_le_bytes(buffer[8..16].try_into().unwrap()) - FIRST_UNIQUE) as usize;
            if matches!(request, BenchRequest::Read) {
                assert_eq!(&buffer[16..length], b"data");
            }
            latencies[index] = now.duration_since(sent_at[index]);
            if next < ops {
                sent_at[next] = Instant::now();
                send(next);
                next += 1;
            }
        }
        let elapsed = start.elapsed();

        state.request_stop();
        runtime
            .block_on(async { tokio::time::timeout(Duration::from_secs(5), task).await })
            .expect("stop should close the benchmark session")
            .expect("benchmark session task should finish");
        latencies.sort_unstable();
        (
            ops as f64 / elapsed.as_secs_f64(),
            latencies[ops / 2],
            latencies[ops * 99 / 100],
        )
    }

    /// Parallel read workers and the session loop reply on a message-framed
    /// descriptor with no lock between them. Every reply must arrive whole
    /// (`blocking_recv_reply` checks one message is one reply) and carry the
    /// data of its own request.
    #[cfg(target_os = "linux")]
    #[test]
    fn parallel_read_replies_stay_whole_without_a_reply_lock() {
        reply_round_trips(libc::SOCK_SEQPACKET, BenchRequest::Read, 16, 20_000);
        reply_round_trips(libc::SOCK_DGRAM, BenchRequest::Read, 16, 5_000);
        reply_round_trips(libc::SOCK_SEQPACKET, BenchRequest::Getattr, 1, 2_000);
    }

    /// Reply-path benchmark: request/reply round trips through the session
    /// loop over a socket pair, message framed like `/dev/fuse`.
    ///
    /// ```sh
    /// cargo test --release -p mount-rs-fuse --lib bench_reply_writer_round_trips -- --ignored --nocapture
    /// ```
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "benchmark: run with --release --ignored --nocapture"]
    fn bench_reply_writer_round_trips() {
        let ops = std::env::var("MOUNT_RS_FUSE_BENCH_OPS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(200_000);
        let cases = [
            (
                "seqpacket getattr inline  window=1 ",
                libc::SOCK_SEQPACKET,
                BenchRequest::Getattr,
                1,
            ),
            (
                "seqpacket read    worker  window=1 ",
                libc::SOCK_SEQPACKET,
                BenchRequest::Read,
                1,
            ),
            (
                "seqpacket read    worker  window=4 ",
                libc::SOCK_SEQPACKET,
                BenchRequest::Read,
                4,
            ),
            (
                "seqpacket read    worker  window=16",
                libc::SOCK_SEQPACKET,
                BenchRequest::Read,
                16,
            ),
        ];
        for (label, kind, request, window) in cases {
            let (rate, p50, p99) = reply_round_trips(kind, request, window, ops);
            println!(
                "reply-bench {label} {rate:>10.0} ops/s  p50 {:>7.1}us  p99 {:>7.1}us",
                p50.as_secs_f64() * 1e6,
                p99.as_secs_f64() * 1e6,
            );
        }
    }
}
