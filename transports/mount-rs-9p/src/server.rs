//! Portable 9P listeners and attached-stream serving.
//!
//! TCP, Unix-domain sockets, and an already-connected Tokio stream all enter
//! the same per-connection session. The transport owns framing and lifecycle;
//! [`P9Session`] remains independent of the socket type so its wire behavior is
//! testable on every host supported by this crate.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwapOption;
use mount_rs_core::FsDriver;
use mount_rs_core::park_cell::ParkCell;
use mount_rs_core::turn_gate::TurnLock;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::{Notify, oneshot};
use tokio::task::{Id, JoinHandle, JoinSet};

use crate::constants::{P9_DEFAULT_MAX_FRAME, P9_HDRSZ, P9_TFLUSH, P9_TVERSION};
use crate::locks::P9LockTable;
use crate::protocol::{
    P9FrameAssembler, P9VersionScan, decode_message_as, read_tflush, read_tversion,
};
use crate::session::{P9Session, P9SessionHooks, P9SessionOptions};
use crate::wire::P9Error;

pub const DEFAULT_P9_PORT: u16 = 564;
pub const DEFAULT_MAX_IN_FLIGHT: usize = 16;
pub const DEFAULT_SOCKET_MODE: u32 = 0o600;

/// The transport phase that terminated a 9P connection or listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum P9TransportErrorKind {
    Accept,
    PeerRefused,
    Read,
    Frame,
    Write,
    Task,
}

/// A transport failure reported to an embedding server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct P9TransportError {
    pub kind: P9TransportErrorKind,
    pub peer: Option<String>,
    pub message: String,
    pub raw_os_error: Option<i32>,
}

/// Synchronous callback used by the transport task to report one terminal
/// failure. The callback receives an owned value so it can cross an embedding
/// boundary without borrowing the Tokio task or its socket.
pub type P9TransportErrorHook = Arc<dyn Fn(P9TransportError) + Send + Sync + 'static>;

/// Optional hooks for a [`P9Server`]. Kept separate from
/// [`P9ServerOptions`] so existing struct literals remain source and ABI
/// compatible.
#[derive(Clone, Default)]
pub struct P9ServerHooks {
    pub on_transport_error: Option<P9TransportErrorHook>,
}

impl P9TransportError {
    fn from_io(kind: P9TransportErrorKind, peer: Option<String>, error: &io::Error) -> Self {
        Self {
            kind,
            peer,
            message: error.to_string(),
            raw_os_error: error.raw_os_error(),
        }
    }

    fn from_message(kind: P9TransportErrorKind, peer: Option<String>, message: String) -> Self {
        Self {
            kind,
            peer,
            message,
            raw_os_error: None,
        }
    }
}

#[derive(Clone)]
pub struct P9ServerOptions {
    pub host: String,
    pub port: u16,
    /// A Unix-domain socket path selects the Unix listener instead of TCP.
    pub path: Option<PathBuf>,
    pub allow_remote: bool,
    pub socket_mode: u32,
    pub allow_shared_directory: bool,
    pub max_frame: usize,
    pub max_in_flight: usize,
    pub msize: Option<u32>,
    pub use_driver_ino: bool,
    pub read_only: bool,
    pub claim_ownership: bool,
    pub debug: bool,
    pub locks: Option<crate::locks::P9LockTable>,
}

impl Default for P9ServerOptions {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: 0,
            path: None,
            allow_remote: false,
            socket_mode: DEFAULT_SOCKET_MODE,
            allow_shared_directory: false,
            max_frame: P9_DEFAULT_MAX_FRAME,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            msize: None,
            use_driver_ino: true,
            read_only: false,
            claim_ownership: true,
            debug: cfg!(debug_assertions),
            locks: None,
        }
    }
}

impl P9ServerOptions {
    pub fn session_options(&self) -> P9SessionOptions {
        P9SessionOptions {
            msize: self.msize,
            use_driver_ino: self.use_driver_ino,
            read_only: self.read_only,
            claim_ownership: self.claim_ownership,
            debug: self.debug,
            locks: self.locks.clone(),
        }
    }
}

/// How an already-connected stream is identified and who requested teardown.
///
/// A stream is passed by value to [`P9Server::attach`], so the server necessarily
/// owns its local half. `own` is still recorded because it distinguishes a
/// socket handed to the server from a composed test/embedding stream: the
/// former is explicitly shutdown on close, while the latter is only dropped.
#[derive(Clone, Debug)]
pub struct P9AttachOptions {
    pub peer: Option<String>,
    pub own: bool,
}

impl Default for P9AttachOptions {
    fn default() -> Self {
        Self {
            peer: None,
            own: true,
        }
    }
}

struct InterruptedSession {
    id: u64,
    registry: std::sync::Weak<ConnectionRegistry>,
    session: P9Session,
}

struct ConnectionControl {
    shutdown: Notify,
    closed: Notify,
    done: AtomicBool,
    // Only interrupted connections need recovery state.
    interrupted: OnceLock<Box<InterruptedSession>>,
}

impl ConnectionControl {
    fn new() -> Self {
        Self {
            shutdown: Notify::new(),
            closed: Notify::new(),
            done: AtomicBool::new(false),
            interrupted: OnceLock::new(),
        }
    }

    fn stop(&self) {
        // There is one connection task. Keep a permit when close wins the
        // race with that task registering its select branch.
        self.shutdown.notify_one();
    }

    fn finish(&self) {
        self.done.store(true, Ordering::Release);
        self.closed.notify_waiters();
    }

    async fn wait(&self) {
        // Create the waiter before reading the flag: `notify_waiters` keeps
        // no permit, but it does reach every `Notified` that already exists.
        let notified = self.closed.notified();
        if !self.done.load(Ordering::Acquire) {
            notified.await;
        }
        // A dropped runtime cannot run async driver cleanup. A caller
        // waiting on a live runtime can still close any abandoned fids.
        if let Some(interrupted) = self.interrupted.get() {
            interrupted.session.finish_destroy().await;
            if let Some(registry) = interrupted.registry.upgrade() {
                registry
                    .interrupted
                    .lock_recovered()
                    .remove(&interrupted.id);
            }
        }
    }
}

/// One client session and its transport lifecycle.
#[derive(Clone)]
pub struct P9Connection {
    pub session: P9Session,
    /// TCP `address:port`, the Unix socket path, or an attached-stream label.
    pub peer: Option<String>,
    id: u64,
    control: Arc<ConnectionControl>,
}

impl P9Connection {
    /// Stable identity useful when adopting the connection created by a mount.
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn is_closed(&self) -> bool {
        self.control.done.load(Ordering::Acquire)
    }

    /// Request transport/session teardown and wait until the stream task is gone.
    pub async fn close(&self) -> io::Result<()> {
        self.control.stop();
        self.control.wait().await;
        Ok(())
    }

    /// Wait for EOF, an explicit close, or a server shutdown.
    pub async fn wait_closed(&self) {
        self.control.wait().await;
    }
}

// Updating a persistent map copies just the affected path. Share the entries
// too, so connecting one client need not clone other clients' peer strings.
type LiveConnections = imbl::HashMap<u64, Arc<P9Connection>>;

/// The live connections of one server, published as atomic snapshots.
///
/// `None` means the server closed: `close` takes the map and leaves `None`
/// in one swap, so there is no moment at which a connection can be added
/// that close will not see.
struct ConnectionRegistry {
    live: ArcSwapOption<LiveConnections>,
    // Only failed tasks reach this map. They are no longer live clients,
    // but a server close still owns their unfinished provider cleanup.
    interrupted: ParkCell<HashMap<u64, P9Connection>>,
}

impl ConnectionRegistry {
    fn new() -> Self {
        Self {
            live: ArcSwapOption::from_pointee(LiveConnections::new()),
            interrupted: ParkCell::new(HashMap::new()),
        }
    }

    /// Add a connection. `false` once the server has closed.
    fn insert(&self, connection: &P9Connection) -> bool {
        let connection = Arc::new(connection.clone());
        self.live
            .rcu(|current| {
                current
                    .as_ref()
                    .map(|map| Arc::new(map.update(connection.id, Arc::clone(&connection))))
            })
            .is_some()
    }

    fn remove(&self, id: u64) -> bool {
        self.live
            .rcu(|current| match current {
                Some(connections) if connections.contains_key(&id) => {
                    Some(Arc::new(connections.without(&id)))
                }
                unchanged => unchanged.clone(),
            })
            .is_some_and(|previous| previous.contains_key(&id))
    }

    fn interrupt(&self, connection: &P9Connection) {
        // Hold this section across removal. If close took the live map
        // first, it already has the control. Otherwise its second step
        // below cannot miss this handoff.
        let mut interrupted = self.interrupted.lock_recovered();
        if self.remove(connection.id) {
            interrupted.insert(connection.id, connection.clone());
        }
    }

    /// Close the registry and return the connections it held.
    fn close(&self) -> Vec<P9Connection> {
        let mut clients: Vec<_> = self
            .live
            .swap(None)
            .map(|connections| connections.values().map(Arc::as_ref).cloned().collect())
            .unwrap_or_default();
        let interrupted = std::mem::take(&mut *self.interrupted.lock_recovered());
        clients.extend(interrupted.into_values());
        clients
    }

    fn snapshot(&self) -> Vec<P9Connection> {
        self.live
            .load()
            .as_ref()
            .map(|connections| connections.values().map(Arc::as_ref).cloned().collect())
            .unwrap_or_default()
    }

    fn len(&self) -> usize {
        self.live
            .load()
            .as_ref()
            .map_or(0, |connections| connections.len())
    }
}

enum P9Listener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(UnixListener),
}

/// A running or attach-only 9P server.
pub struct P9Server {
    /// Stored by the bind and taken by `serve` or `close`, whichever comes
    /// first; nothing reads it in place.
    listener: ArcSwapOption<P9Listener>,
    driver: Arc<dyn FsDriver>,
    options: P9ServerOptions,
    hooks: P9ServerHooks,
    session_hooks: P9SessionHooks,
    locks: P9LockTable,
    shutdown: Arc<Notify>,
    shutdown_requested: Arc<AtomicBool>,
    // Stopping admission and finishing cleanup are different transitions.
    // Keep only the outstanding controls across cancelled close calls.
    draining: TurnLock<Vec<Option<Arc<ConnectionControl>>>>,
    closed: AtomicBool,
    serving: AtomicBool,
    next_id: AtomicU64,
    connections: Arc<ConnectionRegistry>,
    /// Set once, by the constructor that binds the TCP listener.
    tcp_addr: OnceLock<SocketAddr>,
    /// Filesystem identity of the socket this server actually bound.
    #[cfg(unix)]
    unix_socket: OnceLock<(u64, u64)>,
    #[cfg(target_os = "linux")]
    adoption: TurnLock<()>,
}

impl P9Server {
    /// Construct an attach-only server. Call [`P9Server::bind`] or
    /// [`P9Server::bind_unix`] when a listener is desired.
    pub fn new<D>(driver: D, options: P9ServerOptions) -> Self
    where
        D: FsDriver + 'static,
    {
        Self::new_with_hooks(driver, options, P9ServerHooks::default())
    }

    pub fn new_arc(driver: Arc<dyn FsDriver>, options: P9ServerOptions) -> Self {
        Self::new_arc_with_hooks(driver, options, P9ServerHooks::default())
    }

    /// Construct an attach-only server with transport failure reporting.
    pub fn new_with_hooks<D>(driver: D, options: P9ServerOptions, hooks: P9ServerHooks) -> Self
    where
        D: FsDriver + 'static,
    {
        Self::new_arc_with_hooks(Arc::new(driver), options, hooks)
    }

    pub fn new_arc_with_hooks(
        driver: Arc<dyn FsDriver>,
        options: P9ServerOptions,
        hooks: P9ServerHooks,
    ) -> Self {
        Self::new_arc_with_hooks_and_session_hooks(
            driver,
            options,
            hooks,
            P9SessionHooks::default(),
        )
    }

    /// Construct an attach-only server with transport and session hooks.
    pub fn new_arc_with_hooks_and_session_hooks(
        driver: Arc<dyn FsDriver>,
        options: P9ServerOptions,
        hooks: P9ServerHooks,
        session_hooks: P9SessionHooks,
    ) -> Self {
        let locks = options
            .locks
            .clone()
            .unwrap_or_else(|| P9LockTable::new(Default::default()));
        Self {
            listener: ArcSwapOption::empty(),
            driver,
            options,
            hooks,
            session_hooks,
            locks,
            shutdown: Arc::new(Notify::new()),
            shutdown_requested: Arc::new(AtomicBool::new(false)),
            draining: TurnLock::new(Vec::new()),
            closed: AtomicBool::new(false),
            serving: AtomicBool::new(false),
            next_id: AtomicU64::new(1),
            connections: Arc::new(ConnectionRegistry::new()),
            tcp_addr: OnceLock::new(),
            #[cfg(unix)]
            unix_socket: OnceLock::new(),
            #[cfg(target_os = "linux")]
            adoption: TurnLock::new(()),
        }
    }

    pub async fn bind<D>(driver: D, options: P9ServerOptions) -> io::Result<Self>
    where
        D: FsDriver + 'static,
    {
        Self::bind_with_hooks(driver, options, P9ServerHooks::default()).await
    }

    pub async fn bind_arc(driver: Arc<dyn FsDriver>, options: P9ServerOptions) -> io::Result<Self> {
        Self::bind_arc_with_hooks(driver, options, P9ServerHooks::default()).await
    }

    pub async fn bind_with_hooks<D>(
        driver: D,
        options: P9ServerOptions,
        hooks: P9ServerHooks,
    ) -> io::Result<Self>
    where
        D: FsDriver + 'static,
    {
        Self::bind_arc_with_hooks(Arc::new(driver), options, hooks).await
    }

    pub async fn bind_arc_with_hooks(
        driver: Arc<dyn FsDriver>,
        options: P9ServerOptions,
        hooks: P9ServerHooks,
    ) -> io::Result<Self> {
        Self::bind_arc_with_hooks_and_session_hooks(
            driver,
            options,
            hooks,
            P9SessionHooks::default(),
        )
        .await
    }

    /// Bind a listener with transport and session hooks.
    pub async fn bind_arc_with_hooks_and_session_hooks(
        driver: Arc<dyn FsDriver>,
        options: P9ServerOptions,
        hooks: P9ServerHooks,
        session_hooks: P9SessionHooks,
    ) -> io::Result<Self> {
        let server = Self::new_arc_with_hooks_and_session_hooks(
            driver,
            options.clone(),
            hooks,
            session_hooks,
        );
        if let Some(path) = options.path {
            #[cfg(unix)]
            {
                server.bind_unix_listener(path).await?;
                return Ok(server);
            }
            #[cfg(not(unix))]
            {
                let _ = path;
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "Unix-domain 9P listeners are unavailable on this platform",
                ));
            }
        }
        server.bind_tcp_listener().await?;
        Ok(server)
    }

    /// Bind a Unix-domain listener. The parent directory must be private
    /// (0700 and owned by the current uid) unless `allow_shared_directory` is
    /// explicitly set, because 9P2000.L has no authentication exchange.
    #[cfg(unix)]
    pub async fn bind_unix<D, P>(driver: D, path: P, options: P9ServerOptions) -> io::Result<Self>
    where
        D: FsDriver + 'static,
        P: AsRef<Path>,
    {
        Self::bind_unix_with_hooks(driver, path, options, P9ServerHooks::default()).await
    }

    #[cfg(unix)]
    pub async fn bind_unix_with_hooks<D, P>(
        driver: D,
        path: P,
        mut options: P9ServerOptions,
        hooks: P9ServerHooks,
    ) -> io::Result<Self>
    where
        D: FsDriver + 'static,
        P: AsRef<Path>,
    {
        options.path = Some(path.as_ref().to_path_buf());
        Self::bind_unix_arc_with_hooks(Arc::new(driver), path, options, hooks).await
    }

    #[cfg(unix)]
    pub async fn bind_unix_arc<P>(
        driver: Arc<dyn FsDriver>,
        path: P,
        options: P9ServerOptions,
    ) -> io::Result<Self>
    where
        P: AsRef<Path>,
    {
        Self::bind_unix_arc_with_hooks(driver, path, options, P9ServerHooks::default()).await
    }

    #[cfg(unix)]
    pub async fn bind_unix_arc_with_hooks<P>(
        driver: Arc<dyn FsDriver>,
        path: P,
        mut options: P9ServerOptions,
        hooks: P9ServerHooks,
    ) -> io::Result<Self>
    where
        P: AsRef<Path>,
    {
        options.path = Some(path.as_ref().to_path_buf());
        let server = Self::new_arc_with_hooks(driver, options, hooks);
        server
            .bind_unix_listener(path.as_ref().to_path_buf())
            .await?;
        Ok(server)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.tcp_addr
            .get()
            .copied()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "server is not TCP"))
    }

    pub fn unix_path(&self) -> Option<&Path> {
        self.options.path.as_deref()
    }

    pub fn options(&self) -> &P9ServerOptions {
        &self.options
    }

    /// Return the server-owned driver for a higher-level lifecycle wrapper.
    /// The returned trait object is the same shared driver used by every
    /// session; no new ownership or filesystem instance is created.
    pub fn driver(&self) -> Arc<dyn FsDriver> {
        Arc::clone(&self.driver)
    }

    pub fn shutdown_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.shutdown)
    }

    pub fn shutdown(&self) {
        // Store the state before broadcasting. The accept loop and every
        // connection task can therefore observe shutdown even when the
        // notification happens before one of them reaches its select.
        self.shutdown_requested.store(true, Ordering::Release);
        self.shutdown.notify_waiters();
    }

    /// Return live connections in arrival order.
    pub fn clients(&self) -> io::Result<Vec<P9Connection>> {
        let mut clients = self.connections.snapshot();
        clients.sort_by_key(P9Connection::id);
        Ok(clients)
    }

    pub fn connection_count(&self) -> io::Result<usize> {
        Ok(self.connections.len())
    }

    /// Close every client and unlink a Unix listener path. The serve task, if
    /// one is running, observes the same shutdown notification and returns.
    /// Concurrent callers wait for the same drain. If one is cancelled,
    /// the next caller resumes all unfinished connections.
    pub async fn close(&self) -> io::Result<()> {
        let mut draining = self.draining.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        self.shutdown();
        // Taking the registry also fences a concurrent attach. On a retry
        // the registry is empty and the previous drain remains in place.
        let mut clients = self.connections.close();
        clients.sort_by_key(P9Connection::id);
        draining.extend(clients.into_iter().map(|client| Some(client.control)));
        // Signal everyone before polling any waiter. A later interrupted
        // close can hold a driver lock that an earlier one needs. Drive
        // them together here, with at most one waiter per admitted client.
        let mut waiters: Vec<_> = draining
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| {
                let control = Arc::clone(slot.as_ref()?);
                control.stop();
                Some((index, Box::pin(async move { control.wait().await })))
            })
            .collect();
        std::future::poll_fn(|cx| {
            waiters.retain_mut(|(index, waiter)| {
                if waiter.as_mut().poll(cx).is_pending() {
                    return true;
                }
                // Drop finished clients immediately. Cancellation drops the
                // local waiters, leaving unfinished controls and their original
                // provider futures available to the next caller.
                draining[*index] = None;
                false
            });
            if waiters.is_empty() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
        *draining = Vec::new();

        // If serve() has not taken the listener yet, drop it here. If it
        // has, its select loop drops it when the notification is seen.
        drop(self.listener.swap(None));
        #[cfg(unix)]
        self.unlink_unix_socket()?;
        self.closed.store(true, Ordering::Release);
        Ok(())
    }

    /// Accept connections until [`P9Server::shutdown`] or [`P9Server::close`].
    pub async fn serve(&self) -> io::Result<()> {
        if self.serving.swap(true, Ordering::AcqRel) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "server is already serving",
            ));
        }
        let result = self.serve_inner().await;
        self.serving.store(false, Ordering::Release);
        result
    }

    /// Start accepting in a spawned Tokio task. A shared server may already be
    /// serving; callers can treat `AlreadyExists` as an existing accept loop.
    pub fn start(self: &Arc<Self>) -> io::Result<JoinHandle<io::Result<()>>> {
        if self.closed.load(Ordering::Acquire) || self.shutdown_requested.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "9P server is closed",
            ));
        }
        if self.serving.swap(true, Ordering::AcqRel) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "server is already serving",
            ));
        }
        let server = Arc::clone(self);
        Ok(tokio::spawn(async move {
            let result = server.serve_inner().await;
            server.serving.store(false, Ordering::Release);
            result
        }))
    }

    async fn serve_inner(&self) -> io::Result<()> {
        let listener = self.listener.swap(None).and_then(Arc::into_inner);
        if self.closed.load(Ordering::Acquire) || self.shutdown_requested.load(Ordering::Acquire) {
            return Ok(());
        }
        let listener = listener.ok_or_else(|| {
            io::Error::new(io::ErrorKind::AlreadyExists, "server has no listener")
        })?;
        match listener {
            P9Listener::Tcp(listener) => self.serve_tcp(listener).await,
            #[cfg(unix)]
            P9Listener::Unix(listener) => self.serve_unix(listener).await,
        }
    }

    pub async fn run(&self) -> io::Result<()> {
        self.serve().await
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn adoption_lock(&self) -> &TurnLock<()> {
        &self.adoption
    }

    /// Serve an already-connected stream, such as a socketpair end or a test
    /// duplex. The returned connection is live before this method returns.
    pub fn attach<S>(&self, stream: S, options: P9AttachOptions) -> io::Result<P9Connection>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        self.attach_halves(tokio::io::split(stream), options)
    }

    async fn bind_tcp_listener(&self) -> io::Result<()> {
        if self.options.path.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP and Unix listener options cannot be combined",
            ));
        }
        let address = bind_address(&self.options.host, self.options.port);
        let listener = TcpListener::bind(&address).await?;
        let local = listener.local_addr()?;
        let _ = self.tcp_addr.set(local);
        self.listener
            .store(Some(Arc::new(P9Listener::Tcp(listener))));
        Ok(())
    }

    #[cfg(unix)]
    fn unlink_unix_socket(&self) -> io::Result<()> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        let (Some(path), Some(&bound)) = (&self.options.path, self.unix_socket.get()) else {
            return Ok(());
        };
        // A cancelled drain can be resumed after the name was rebound.
        // Only unlink the socket we observed at bind time.
        let result = std::fs::symlink_metadata(path).and_then(|metadata| {
            if metadata.file_type().is_socket() && (metadata.dev(), metadata.ino()) == bound {
                std::fs::remove_file(path)?;
            }
            Ok(())
        });
        match result {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    #[cfg(unix)]
    async fn bind_unix_listener(&self, path: PathBuf) -> io::Result<()> {
        if !self.options.allow_shared_directory {
            check_socket_directory(&path)?;
        }
        use std::os::unix::fs::MetadataExt;

        let listener = UnixListener::bind(&path)?;
        let metadata = std::fs::symlink_metadata(&path)?;
        let _ = self.unix_socket.set((metadata.dev(), metadata.ino()));
        let mode = std::os::unix::fs::PermissionsExt::from_mode(self.options.socket_mode);
        std::fs::set_permissions(&path, mode)?;
        self.listener
            .store(Some(Arc::new(P9Listener::Unix(listener))));
        Ok(())
    }

    async fn serve_tcp(&self, listener: TcpListener) -> io::Result<()> {
        loop {
            if self.shutdown_requested.load(Ordering::Acquire) {
                return Ok(());
            }
            let shutdown_notified = self.shutdown.notified();
            tokio::pin!(shutdown_notified);
            shutdown_notified.as_mut().enable();
            if self.shutdown_requested.load(Ordering::Acquire) {
                return Ok(());
            }
            tokio::select! {
                _ = shutdown_notified => return Ok(()),
                accepted = listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            self.report(P9TransportError::from_io(
                                P9TransportErrorKind::Accept,
                                None,
                                &error,
                            ));
                            return Err(error);
                        }
                    };
                    if self.shutdown_requested.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    if !self.options.allow_remote && !is_loopback(peer.ip()) {
                        self.report(P9TransportError::from_message(
                            P9TransportErrorKind::PeerRefused,
                            Some(peer.to_string()),
                            "remote 9P peer is not allowed".to_owned(),
                        ));
                        continue;
                    }
                    if let Err(error) = self.attach_halves(
                        stream.into_split(),
                        P9AttachOptions { peer: Some(peer.to_string()), own: true },
                    ) {
                        self.report(P9TransportError::from_io(
                            P9TransportErrorKind::Accept,
                            Some(peer.to_string()),
                            &error,
                        ));
                    }
                }
            }
        }
    }

    #[cfg(unix)]
    async fn serve_unix(&self, listener: UnixListener) -> io::Result<()> {
        loop {
            if self.shutdown_requested.load(Ordering::Acquire) {
                return Ok(());
            }
            let shutdown_notified = self.shutdown.notified();
            tokio::pin!(shutdown_notified);
            shutdown_notified.as_mut().enable();
            if self.shutdown_requested.load(Ordering::Acquire) {
                return Ok(());
            }
            tokio::select! {
                _ = shutdown_notified => return Ok(()),
                accepted = listener.accept() => {
                    let (stream, _) = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            self.report(P9TransportError::from_io(
                                P9TransportErrorKind::Accept,
                                self.unix_path().map(|path| path.display().to_string()),
                                &error,
                            ));
                            return Err(error);
                        }
                    };
                    if self.shutdown_requested.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    if let Err(error) = self.attach_halves(
                        stream.into_split(),
                        P9AttachOptions {
                            peer: self.unix_path().map(|path| path.display().to_string()),
                            own: true,
                        },
                    ) {
                        self.report(P9TransportError::from_io(
                            P9TransportErrorKind::Accept,
                            self.unix_path().map(|path| path.display().to_string()),
                            &error,
                        ));
                    }
                }
            }
        }
    }

    fn session_options(&self) -> P9SessionOptions {
        let mut options = self.options.session_options();
        // Every connection gets its own client identity but all clients on a
        // server must observe the same byte-range lock table.
        options.locks = Some(self.locks.clone());
        options
    }

    fn report(&self, error: P9TransportError) {
        if let Some(hook) = &self.hooks.on_transport_error {
            hook(error);
        }
    }

    // Accepted sockets have native halves. Only arbitrary attached
    // streams need Tokio's generic synchronized split.
    fn attach_halves<R, W>(
        &self,
        (mut reader, mut writer): (R, W),
        attach: P9AttachOptions,
    ) -> io::Result<P9Connection>
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        if self.closed.load(Ordering::Acquire) || self.shutdown_requested.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "9P server is closed",
            ));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let connection = P9Connection {
            session: P9Session::with_options_and_hooks(
                Arc::clone(&self.driver),
                self.session_options(),
                self.session_hooks.clone(),
            ),
            peer: attach.peer,
            id,
            control: Arc::new(ConnectionControl::new()),
        };
        // The registry itself refuses once close() has taken it, which
        // closes the race where close observes an empty client map just
        // before attach inserts the new connection.
        if self.closed.load(Ordering::Acquire)
            || self.shutdown_requested.load(Ordering::Acquire)
            || !self.connections.insert(&connection)
        {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "9P server is closed",
            ));
        }
        // Construct the guard before spawn. Runtime shutdown can drop the
        // future without ever polling its body.
        let exit = ConnectionExit {
            connection: connection.clone(),
            registry: Arc::clone(&self.connections),
        };
        let runtime = ConnectionRuntime {
            exit,
            server_shutdown: Arc::clone(&self.shutdown),
            server_shutdown_requested: Arc::clone(&self.shutdown_requested),
            hooks: self.hooks.clone(),
            reported: Arc::new(AtomicBool::new(false)),
            own: attach.own,
            max_frame: self.options.max_frame,
            max_in_flight: self.options.max_in_flight.max(1),
        };
        tokio::spawn(async move { run_connection(runtime, &mut reader, &mut writer).await });
        Ok(connection)
    }
}

struct ConnectionExit {
    connection: P9Connection,
    registry: Arc<ConnectionRegistry>,
}

impl Drop for ConnectionExit {
    fn drop(&mut self) {
        let connection = &self.connection;
        if connection.session.destroy_complete() {
            self.registry.remove(connection.id);
        } else {
            // A runtime can disappear before destroy starts or inside an
            // asynchronous handle close. Publish recovery before waking
            // waiters, without running a provider in the destructor.
            if !connection.session.destroyed() {
                connection.session.lock_client().release_all();
            }
            let _ = connection
                .control
                .interrupted
                .set(Box::new(InterruptedSession {
                    session: connection.session.clone(),
                    id: connection.id,
                    registry: Arc::downgrade(&self.registry),
                }));
            self.registry.interrupt(connection);
        }
        connection.control.finish();
    }
}

struct ConnectionRuntime {
    exit: ConnectionExit,
    server_shutdown: Arc<Notify>,
    server_shutdown_requested: Arc<AtomicBool>,
    hooks: P9ServerHooks,
    reported: Arc<AtomicBool>,
    own: bool,
    max_frame: usize,
    max_in_flight: usize,
}

enum PendingFrame {
    Request(Vec<u8>),
    Version(Vec<u8>),
}

struct Reply {
    bytes: Option<Vec<u8>>,
    version: bool,
}

/// The connection owns the only writer. Completed replies still consume an
/// in-flight slot until flushed. A blocked write must not prevent reading
/// EOF or a Tversion, so keep the progress outside the select future.
#[derive(Default)]
struct Replies {
    queue: VecDeque<Reply>,
    offset: usize,
    running: Vec<(Id, u16)>,
    flush_waiters: Vec<(Id, oneshot::Sender<()>)>,
}

impl Replies {
    fn discard_unsent(&mut self) {
        // Preserve only a reply whose prefix is already on the wire.
        self.queue.truncate(usize::from(self.offset != 0));
        self.running.clear();
        self.flush_waiters.clear();
    }

    // Tflush may run before the request task registers its tag, or wake
    // before we join that task. In both cases the original reply must
    // enter the FIFO first. Only a flush that overlaps an earlier task
    // needs a channel. Use the task identity so later tag reuse is safe.
    fn flush_fence(&mut self, frame: &[u8]) -> Option<oneshot::Receiver<()>> {
        if frame[4] != P9_TFLUSH {
            return None;
        }
        let (_, flush) = decode_message_as(frame, read_tflush).ok()?;
        let &(id, _) = self.running.iter().find(|(_, tag)| *tag == flush.oldtag)?;
        let (ordered, wait) = oneshot::channel();
        self.flush_waiters.push((id, ordered));
        Some(wait)
    }

    fn publish(&mut self, id: Id, reply: Reply) {
        self.queue.push_back(reply);
        let index = self
            .running
            .iter()
            .position(|(task, _)| *task == id)
            .expect("completed an admitted request");
        self.running.swap_remove(index);
        for (_, signal) in self.flush_waiters.extract_if(.., |(task, _)| *task == id) {
            let _ = signal.send(());
        }
    }

    async fn write_next(
        &mut self,
        writer: &mut (impl AsyncWrite + Unpin + ?Sized),
    ) -> io::Result<bool> {
        let reply = self.queue.front().expect("write requires a queued reply");
        if let Some(bytes) = &reply.bytes {
            while self.offset < bytes.len() {
                let n = writer.write(&bytes[self.offset..]).await?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                self.offset += n;
            }
            writer.flush().await?;
        }
        let version = reply.version;
        self.queue.pop_front();
        self.offset = 0;
        Ok(version)
    }
}

const MAX_FRAMES_PER_PARSE: usize = 4_096;
const INITIAL_READ: usize = 1024;
const PAGE_READ: usize = 4 * 1024;
const MAX_READ: usize = 64 * 1024;

impl PendingFrame {
    fn len(&self) -> usize {
        match self {
            Self::Request(bytes) | Self::Version(bytes) => bytes.len(),
        }
    }
}

fn enqueue_frames(
    assembler: &mut P9FrameAssembler,
    chunk: &[u8],
    pending_frames: &mut VecDeque<PendingFrame>,
    pending_bytes: &mut usize,
    pending_limit: usize,
    pending_frame_limit: usize,
) -> Result<bool, P9Error> {
    let mut chunk = chunk;
    let mut version_queued = false;
    let mut parsed_frames = 0;
    loop {
        if parsed_frames >= MAX_FRAMES_PER_PARSE || pending_frames.len() >= pending_frame_limit {
            assembler.hold_unparsed(chunk);
            break;
        }
        let frame = assembler.push_one(chunk)?;
        chunk = &[];
        let Some(frame) = frame else {
            break;
        };
        parsed_frames += 1;
        // A malformed Tversion is an ordinary request error. It must not
        // discard established I/O or change the framing limit.
        let version = frame[4] == P9_TVERSION && decode_message_as(&frame, read_tversion).is_ok();
        let pending = if version {
            PendingFrame::Version(frame)
        } else {
            PendingFrame::Request(frame)
        };
        if pending.len() > pending_limit.saturating_sub(*pending_bytes) {
            return Err(P9Error::new(format!(
                "9P pending request queue exceeds {pending_limit} bytes"
            )));
        }
        *pending_bytes += pending.len();
        pending_frames.push_back(pending);
        if version {
            version_queued = true;
            break;
        }
    }
    if assembler.pending() > pending_limit.saturating_sub(*pending_bytes) {
        return Err(P9Error::new(format!(
            "9P pending request queue exceeds {pending_limit} bytes"
        )));
    }
    Ok(version_queued)
}

fn discard_prior_calls_for_version(
    pending_frames: &mut VecDeque<PendingFrame>,
    pending_bytes: &mut usize,
    tasks: &mut JoinSet<Reply>,
    replies: &mut Replies,
) {
    // Tversion aborts outstanding I/O and releases fids. Earlier requests
    // still in the queue must not start in the new session generation.
    while matches!(pending_frames.front(), Some(PendingFrame::Request(_))) {
        if let Some(frame) = pending_frames.pop_front() {
            *pending_bytes = pending_bytes.saturating_sub(frame.len());
        }
    }
    tasks.abort_all();
    replies.discard_unsent();
}

async fn read_chunk(
    reader: &mut (impl AsyncRead + Unpin + ?Sized),
    buffer: &mut Vec<u8>,
) -> io::Result<usize> {
    let count = reader.read(buffer).await?;
    if count == buffer.len() && count < MAX_READ {
        // A full metadata packet should not commit a bulk buffer for the
        // lifetime of the connection. Grow again if a page also fills.
        let next = if count == INITIAL_READ {
            PAGE_READ
        } else {
            MAX_READ
        };
        buffer.resize(next, 0);
    }
    Ok(count)
}

async fn run_connection(
    runtime: ConnectionRuntime,
    reader: &mut (dyn AsyncRead + Send + Unpin),
    writer: &mut (dyn AsyncWrite + Send + Unpin),
) {
    let ConnectionRuntime {
        exit,
        server_shutdown,
        server_shutdown_requested,
        hooks,
        reported,
        own,
        max_frame,
        max_in_flight,
    } = runtime;
    let connection = &exit.connection;
    let control = &connection.control;
    let session = connection.session.clone();
    let mut assembler = match P9FrameAssembler::new(max_frame.max(P9_HDRSZ)) {
        Ok(assembler) => assembler,
        Err(error) => {
            report_once(
                &hooks,
                &reported,
                P9TransportError::from_message(
                    P9TransportErrorKind::Frame,
                    connection.peer.clone(),
                    error.to_string(),
                ),
            );
            session.finish_destroy().await;
            return;
        }
    };
    let mut tasks = JoinSet::<Reply>::new();
    let mut replies = Replies::default();
    // Keep metadata-only connections small. Queue bounds still allow a
    // full bulk read, independent of when the first large request arrives.
    let mut buffer = vec![0_u8; INITIAL_READ];
    // Keep reading while request work is at the in-flight bound so a peer's
    // EOF can still terminate a connection whose replies are backpressured.
    // The previous per-delivery permit wait could stop before the next read:
    // a paused peer then left the connection task waiting forever for a permit
    // that only a readable peer could release.
    let pending_limit = max_frame.saturating_mul(max_in_flight).max(MAX_READ);
    // A byte cap alone permits millions of tiny frames and much larger queue
    // metadata. Keep one full read's minimal frames, then bound queued items.
    let pending_frame_limit = max_in_flight
        .saturating_mul(1_024)
        .clamp(MAX_READ / P9_HDRSZ, 65_536);
    let mut pending_frames: VecDeque<PendingFrame> = VecDeque::new();
    let mut pending_bytes = 0_usize;
    let mut version_fenced = false;
    let mut version_running = false;
    let mut version_aborting = false;
    let mut resume_frames = false;

    // Both notifications terminate the connection. Keep their waiters
    // registered across reads, request completions and partial writes.
    // In particular, an unrelated request must not remove and reinsert
    // this connection in the server-wide shutdown wait list.
    let server_shutdown_notified = server_shutdown.notified();
    let connection_stopped = control.shutdown.notified();
    tokio::pin!(server_shutdown_notified, connection_stopped);
    server_shutdown_notified.as_mut().enable();
    connection_stopped.as_mut().enable();

    loop {
        if server_shutdown_requested.load(Ordering::Acquire) {
            break;
        }
        if resume_frames
            || (!version_fenced
                && assembler.pending() > 0
                && pending_frames.len() < pending_frame_limit)
        {
            resume_frames = false;
            match enqueue_frames(
                &mut assembler,
                &[],
                &mut pending_frames,
                &mut pending_bytes,
                pending_limit,
                pending_frame_limit,
            ) {
                Ok(fenced) => {
                    version_fenced = fenced;
                    if fenced && session.msize().is_some() {
                        discard_prior_calls_for_version(
                            &mut pending_frames,
                            &mut pending_bytes,
                            &mut tasks,
                            &mut replies,
                        );
                        version_aborting = true;
                    }
                }
                Err(error) => {
                    report_once(
                        &hooks,
                        &reported,
                        P9TransportError::from_message(
                            P9TransportErrorKind::Frame,
                            connection.peer.clone(),
                            error.to_string(),
                        ),
                    );
                    break;
                }
            }
        }
        let mut scan_again = false;
        if !version_fenced
            && session.msize().is_some()
            && pending_frames.len() >= pending_frame_limit
            && assembler.pending() > 0
        {
            match assembler.scan_for_version(MAX_FRAMES_PER_PARSE) {
                Ok(P9VersionScan::Found) => {
                    discard_prior_calls_for_version(
                        &mut pending_frames,
                        &mut pending_bytes,
                        &mut tasks,
                        &mut replies,
                    );
                    version_aborting = true;
                    match enqueue_frames(
                        &mut assembler,
                        &[],
                        &mut pending_frames,
                        &mut pending_bytes,
                        pending_limit,
                        pending_frame_limit,
                    ) {
                        Ok(true) => version_fenced = true,
                        Ok(false) => {
                            report_once(
                                &hooks,
                                &reported,
                                P9TransportError::from_message(
                                    P9TransportErrorKind::Frame,
                                    connection.peer.clone(),
                                    "9P version scan lost its complete frame".to_owned(),
                                ),
                            );
                            break;
                        }
                        Err(error) => {
                            report_once(
                                &hooks,
                                &reported,
                                P9TransportError::from_message(
                                    P9TransportErrorKind::Frame,
                                    connection.peer.clone(),
                                    error.to_string(),
                                ),
                            );
                            break;
                        }
                    }
                }
                Ok(P9VersionScan::More) => scan_again = true,
                Ok(P9VersionScan::Incomplete) => {}
                Err(error) => {
                    report_once(
                        &hooks,
                        &reported,
                        P9TransportError::from_message(
                            P9TransportErrorKind::Frame,
                            connection.peer.clone(),
                            error.to_string(),
                        ),
                    );
                    break;
                }
            }
        }
        tokio::select! {
            _ = &mut connection_stopped => break,
            _ = &mut server_shutdown_notified => break,
            _ = tokio::task::yield_now(), if scan_again => {},
            written = replies.write_next(writer), if !replies.queue.is_empty() => {
                match written {
                    Ok(false) => {}
                    Ok(true) => {
                        version_running = false;
                        version_fenced = false;
                        version_aborting = false;
                        let limit = session.msize().map_or(max_frame.max(P9_HDRSZ), |msize| msize as usize);
                        if let Err(error) = assembler.set_limit(limit) {
                            report_once(
                                &hooks,
                                &reported,
                                P9TransportError::from_message(
                                    P9TransportErrorKind::Frame,
                                    connection.peer.clone(),
                                    error.to_string(),
                                ),
                            );
                            break;
                        }
                        resume_frames = true;
                    }
                    Err(error) => {
                        if !is_expected_disconnect(&error) {
                            report_once(
                                &hooks,
                                &reported,
                                P9TransportError::from_io(
                                    P9TransportErrorKind::Write,
                                    connection.peer.clone(),
                                    &error,
                                ),
                            );
                        }
                        control.stop();
                        break;
                    }
                }
            }
            completed = tasks.join_next_with_id(), if !tasks.is_empty() => {
                match completed {
                    // An old task may already have completed when abort_all
                    // ran. Join every old task before starting Tversion.
                    Some(Ok(_)) if version_aborting && !version_running => {}
                    Some(Ok((id, reply))) => replies.publish(id, reply),
                    None => {}
                    Some(Err(error)) if error.is_cancelled() && version_aborting && !version_running => {}
                    Some(Err(error)) => {
                        report_once(
                            &hooks,
                            &reported,
                            P9TransportError::from_message(
                                P9TransportErrorKind::Task,
                                connection.peer.clone(),
                                format!("9P connection task failed: {error}"),
                            ),
                        );
                        break;
                    }
                }
            }
            // A valid Tversion can reset fids while one old reply is
            // finishing. Its own response queues behind that write.
            () = std::future::ready(()), if !scan_again && !version_running
                && match pending_frames.front() {
                    Some(PendingFrame::Version(_)) => tasks.is_empty()
                        && (version_aborting || replies.queue.is_empty()),
                    Some(PendingFrame::Request(_)) => tasks.len() + replies.queue.len() < max_in_flight,
                    None => false,
                } => {
                let Some(frame) = pending_frames.pop_front() else {
                    continue;
                };
                pending_bytes = pending_bytes.saturating_sub(frame.len());
                let is_version = matches!(&frame, PendingFrame::Version(_));
                if is_version {
                    version_running = true;
                }
                let session = session.clone();
                let (PendingFrame::Request(frame) | PendingFrame::Version(frame)) = frame;
                let tag = u16::from_le_bytes([frame[5], frame[6]]);
                let fence = replies.flush_fence(&frame);
                let task = tasks.spawn(async move {
                    let bytes = session.handle_call(&frame).await;
                    if let Some(ordered) = fence {
                        let _ = ordered.await;
                    }
                    Reply { bytes, version: is_version }
                });
                replies.running.push((task.id(), tag));
            }
            read = read_chunk(reader, &mut buffer) => {
                let count = match read {
                    Ok(count) => count,
                    Err(error) => {
                        if !is_expected_disconnect(&error) {
                            report_once(
                                &hooks,
                                &reported,
                                P9TransportError::from_io(
                                    P9TransportErrorKind::Read,
                                    connection.peer.clone(),
                                    &error,
                                ),
                            );
                        }
                        break;
                    }
                };
                if count == 0 {
                    break;
                }
                if pending_bytes.saturating_add(assembler.pending()) >= pending_limit {
                    report_once(
                        &hooks,
                        &reported,
                        P9TransportError::from_message(
                            P9TransportErrorKind::Frame,
                            connection.peer.clone(),
                            format!(
                                "9P pending request queue exceeds {} bytes",
                                pending_limit
                            ),
                        ),
                    );
                    break;
                }
                if !version_fenced && let Some(msize) = session.msize()
                    && let Err(error) = assembler.set_limit(msize as usize)
                {
                    report_once(
                        &hooks,
                        &reported,
                        P9TransportError::from_message(
                            P9TransportErrorKind::Frame,
                            connection.peer.clone(),
                            error.to_string(),
                        ),
                    );
                    break;
                }
                if version_fenced {
                    if count > pending_limit.saturating_sub(pending_bytes.saturating_add(assembler.pending())) {
                        report_once(
                            &hooks,
                            &reported,
                            P9TransportError::from_message(
                                P9TransportErrorKind::Frame,
                                connection.peer.clone(),
                                format!("9P pending request queue exceeds {pending_limit} bytes"),
                            ),
                        );
                        break;
                    }
                    assembler.hold_unparsed(&buffer[..count]);
                    continue;
                }
                match enqueue_frames(
                    &mut assembler,
                    &buffer[..count],
                    &mut pending_frames,
                    &mut pending_bytes,
                    pending_limit,
                    pending_frame_limit,
                ) {
                    Ok(fenced) => {
                        version_fenced = fenced;
                        if fenced && session.msize().is_some() {
                            discard_prior_calls_for_version(
                                &mut pending_frames,
                                &mut pending_bytes,
                                &mut tasks,
                                &mut replies,
                            );
                            version_aborting = true;
                        }
                    }
                    Err(error) => {
                        report_once(
                            &hooks,
                            &reported,
                            P9TransportError::from_message(
                                P9TransportErrorKind::Frame,
                                connection.peer.clone(),
                                error.to_string(),
                            ),
                        );
                        break;
                    }
                }
            }
        }
    }
    tasks.abort_all();
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result
            && !error.is_cancelled()
        {
            report_once(
                &hooks,
                &reported,
                P9TransportError::from_message(
                    P9TransportErrorKind::Task,
                    connection.peer.clone(),
                    format!("9P connection task failed: {error}"),
                ),
            );
        }
    }
    drop(replies);
    if own {
        let _ = writer.shutdown().await;
    }
    session.finish_destroy().await;
}

fn report_once(hooks: &P9ServerHooks, reported: &AtomicBool, error: P9TransportError) {
    if reported
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
        && let Some(hook) = &hooks.on_transport_error
    {
        hook(error);
    }
}

fn is_expected_disconnect(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
    )
}

#[cfg(unix)]
fn check_socket_directory(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let directory = path.parent().unwrap_or_else(|| Path::new("."));
    let metadata = std::fs::metadata(directory)?;
    let mode = metadata.permissions().mode() & 0o777;
    let uid = current_uid();
    if mode & 0o077 != 0 || uid != Some(metadata.uid()) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing 9P socket in {}: directory must be uid {} mode 0700",
                directory.display(),
                uid.map_or_else(|| "the current user".to_owned(), |uid| uid.to_string()),
            ),
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn current_uid() -> Option<u32> {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    // `geteuid` has no failure mode and is present on both macOS and Linux.
    Some(unsafe { geteuid() })
}

fn is_loopback(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => address.is_loopback(),
        IpAddr::V6(address) => {
            address.is_loopback()
                || address
                    .to_ipv4_mapped()
                    .is_some_and(|mapped| mapped.is_loopback())
        }
    }
}

fn bind_address(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::P9_TCLUNK;

    #[tokio::test]
    async fn version_can_discard_a_write_that_accepted_no_bytes() {
        let (mut tx, mut rx) = tokio::io::duplex(1);
        tx.write_all(b"a").await.unwrap();
        let mut replies = Replies::default();
        replies.queue.push_back(Reply {
            bytes: Some(b"b".to_vec()),
            version: false,
        });
        tokio::select! {
            biased;
            written = replies.write_next(&mut tx) => panic!("unexpected completion: {written:?}"),
            () = std::future::ready(()) => {}
        }
        replies.discard_unsent();
        assert!(replies.queue.is_empty());
        assert_eq!(rx.read_u8().await.unwrap(), b'a');
    }

    #[tokio::test]
    async fn flush_waits_only_for_the_target_to_enter_the_fifo() {
        use crate::protocol::{Tflush, encode_message, write_tflush};
        let mut replies = Replies::default();
        let old = tokio::spawn(async {});
        let other = tokio::spawn(async {});
        replies.running.extend([(old.id(), 7), (other.id(), 8)]);
        let flush = encode_message(P9_TFLUSH, 9, 32, |w| {
            write_tflush(w, Tflush { oldtag: 7 });
            Ok(())
        })
        .unwrap();
        let mut wait = replies.flush_fence(&flush).unwrap();
        assert_eq!(wait.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        replies.publish(
            old.id(),
            Reply {
                bytes: Some(vec![7]),
                version: false,
            },
        );
        assert_eq!(wait.try_recv(), Ok(()));
        assert_eq!(
            replies.queue.front().unwrap().bytes.as_deref(),
            Some(&[7][..])
        );
        assert_eq!(replies.running, [(other.id(), 8)]);
        assert!(replies.flush_fence(&flush).is_none());
        old.await.unwrap();
        other.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_write_resumes_at_prefix_and_version_discards_only_unsent_replies() {
        let (mut tx, mut rx) = tokio::io::duplex(2);
        let mut replies = Replies::default();
        for bytes in [b"abcd", b"skip"] {
            replies.queue.push_back(Reply {
                bytes: Some(bytes.to_vec()),
                version: false,
            });
        }
        // The read arm of the connection loop can win after a short write.
        tokio::select! {
            biased;
            written = replies.write_next(&mut tx) => panic!("unexpected completion: {written:?}"),
            () = std::future::ready(()) => {}
        }
        assert_eq!(replies.offset, 2);
        replies.discard_unsent();
        assert_eq!(replies.queue.len(), 1);
        replies.queue.push_back(Reply {
            bytes: Some(b"ok".to_vec()),
            version: true,
        });
        let mut pair = [0; 2];
        rx.read_exact(&mut pair).await.unwrap();
        assert_eq!(&pair, b"ab");
        assert!(!replies.write_next(&mut tx).await.unwrap());
        rx.read_exact(&mut pair).await.unwrap();
        assert_eq!(&pair, b"cd");
        assert!(replies.write_next(&mut tx).await.unwrap());
        rx.read_exact(&mut pair).await.unwrap();
        assert_eq!(&pair, b"ok");
        assert!(replies.queue.is_empty());
    }

    #[tokio::test]
    async fn read_buffer_grows_in_stages_and_preserves_each_chunk() {
        let mut buffer = vec![0; INITIAL_READ];
        let data: Vec<_> = (0..INITIAL_READ + PAGE_READ + MAX_READ)
            .map(|i| (i % 251) as u8)
            .collect();
        let mut input = data.as_slice();
        for (size, next) in [(1024, 4096), (4096, MAX_READ), (MAX_READ, MAX_READ)] {
            let mut small = b"small".as_slice();
            assert_eq!(read_chunk(&mut small, &mut buffer).await.unwrap(), 5);
            assert_eq!(buffer.len(), size);
            let expected = &input[..size];
            let count = read_chunk(&mut input, &mut buffer).await.unwrap();
            assert_eq!(count, size);
            assert_eq!(&buffer[..count], expected);
            assert_eq!(buffer.len(), next);
        }
        assert!(input.is_empty());
    }

    #[test]
    fn one_extraction_pass_keeps_a_large_coalesced_tail_for_the_next_turn() {
        let frame = [11, 0, 0, 0, P9_TCLUNK, 7, 0, 1, 0, 0, 0];
        let burst = frame.repeat(4_097);
        let mut assembler = P9FrameAssembler::new(8_192).unwrap();
        let mut queue = VecDeque::new();
        let mut queued_bytes = 0;

        assert!(
            !enqueue_frames(
                &mut assembler,
                &burst,
                &mut queue,
                &mut queued_bytes,
                64 * 1024,
                9_362,
            )
            .unwrap()
        );
        assert!(
            queue.len() <= 4_096,
            "one turn queued {} frames",
            queue.len()
        );
        assert!(assembler.pending() > 0, "unparsed tail must remain bounded");

        assert!(
            !enqueue_frames(
                &mut assembler,
                &[],
                &mut queue,
                &mut queued_bytes,
                64 * 1024,
                9_362,
            )
            .unwrap()
        );
        assert_eq!(queue.len(), 4_097);
        assert_eq!(assembler.pending(), 0);
        assert_eq!(queued_bytes, burst.len());
    }

    #[test]
    fn deferred_tiny_frames_stay_in_raw_bytes_when_the_queue_is_full() {
        let frame = [11, 0, 0, 0, P9_TCLUNK, 7, 0, 1, 0, 0, 0];
        let burst = frame.repeat(12_000);
        let mut assembler = P9FrameAssembler::new(8_192).unwrap();
        let mut queue = VecDeque::new();
        let mut queued_bytes = 0;

        for chunk in [&burst[..], &[][..], &[][..]] {
            assert!(
                !enqueue_frames(
                    &mut assembler,
                    chunk,
                    &mut queue,
                    &mut queued_bytes,
                    256 * 1024,
                    8_192,
                )
                .unwrap()
            );
        }
        assert_eq!(queue.len(), 8_192);
        assert_eq!(assembler.pending(), (12_000 - 8_192) * frame.len());
        assert_eq!(queued_bytes + assembler.pending(), burst.len());

        for _ in 0..4_096 {
            queued_bytes -= queue.pop_front().unwrap().len();
        }
        assert!(
            !enqueue_frames(
                &mut assembler,
                &[],
                &mut queue,
                &mut queued_bytes,
                256 * 1024,
                8_192,
            )
            .unwrap()
        );
        assert_eq!(queue.len(), 12_000 - 4_096);
        assert_eq!(assembler.pending(), 0);
        assert_eq!(queued_bytes, queue.len() * frame.len());
    }

    fn poll_once<F: Future>(future: F) -> std::task::Poll<F::Output> {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        std::pin::pin!(future).poll(&mut cx)
    }

    #[test]
    fn dropped_runtime_before_first_poll_retires_connection_and_locks() {
        let server = P9Server::new(
            mount_rs_memfs::MemoryFs::empty(),
            P9ServerOptions::default(),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (_peer, stream) = tokio::io::duplex(64);
        let connection = {
            // Entering permits spawn but never polls the connection task.
            let _entered = runtime.enter();
            server.attach(stream, Default::default()).unwrap()
        };
        connection.session.fid_create(1, "/file").unwrap();
        let locks = connection.session.lock_client();
        locks
            .lock(&crate::locks::P9LockRequest {
                path: "/file".to_owned(),
                fid: 1,
                type_: crate::constants::P9_LOCK_TYPE_WRLCK,
                start: 0,
                length: 1,
                proc_id: 1,
                client_id: "lost-runtime".to_owned(),
            })
            .unwrap();
        assert_eq!(locks.held(), 1);
        assert_eq!(server.connection_count().unwrap(), 1);
        drop(runtime);

        assert!(connection.is_closed());
        assert_eq!(locks.held(), 0);
        assert_eq!(server.connection_count().unwrap(), 0);
        assert!(poll_once(connection.wait_closed()).is_ready());
        assert!(connection.session.destroyed());
        assert_eq!(connection.session.fid_size(), 0);
    }

    #[test]
    fn dropped_runtime_during_server_close_allows_retry_on_another_runtime() {
        let server = P9Server::new(
            mount_rs_memfs::MemoryFs::empty(),
            P9ServerOptions::default(),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (mut peer, stream) = tokio::io::duplex(1);
        let connection = runtime.block_on(async {
            let connection = server.attach(stream, Default::default()).unwrap();
            // With one byte of capacity the second byte cannot be sent until
            // the connection task has started reading the partial frame.
            peer.write_all(&[11, 0]).await.unwrap();
            assert!(poll_once(server.close()).is_pending());
            assert_eq!(server.connection_count().unwrap(), 0);
            assert!(!connection.is_closed());
            connection
        });
        drop(runtime);

        // One poll is enough: no task from the previous runtime can wake us.
        let retry = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        retry.block_on(async {
            assert!(matches!(
                poll_once(server.close()),
                std::task::Poll::Ready(Ok(()))
            ));
            assert!(connection.is_closed());
            assert!(connection.session.destroyed());
            assert!(matches!(
                poll_once(connection.close()),
                std::task::Poll::Ready(Ok(()))
            ));
        });
    }

    #[tokio::test]
    async fn close_signals_siblings_before_waiting_for_first_connection() {
        let server = P9Server::new(
            mount_rs_memfs::MemoryFs::empty(),
            P9ServerOptions::default(),
        );
        let (_first_peer, first) = tokio::io::duplex(64);
        let (_second_peer, second) = tokio::io::duplex(64);
        let first = server.attach(first, Default::default()).unwrap();
        let second = server.attach(second, Default::default()).unwrap();

        // Neither connection task has run yet. The first cannot have
        // completed, but both must already have their own shutdown permit.
        assert!(poll_once(server.close()).is_pending());
        assert!(!first.is_closed());
        assert!(poll_once(first.control.shutdown.notified()).is_ready());
        assert!(poll_once(second.control.shutdown.notified()).is_ready());
        server.close().await.unwrap();
        assert!(first.is_closed() && second.is_closed());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_close_resumes_client_drain_and_unlinks_socket_once() {
        use std::os::unix::fs::DirBuilderExt;
        use std::task::Poll;

        let directory = std::env::temp_dir().join(format!("m9-close-{}", std::process::id()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
        let socket = directory.join("9p.sock");
        let server = P9Server::bind_unix(
            mount_rs_memfs::MemoryFs::empty(),
            &socket,
            P9ServerOptions::default(),
        )
        .await
        .unwrap();
        let (_peer, stream) = tokio::io::duplex(64);
        let connection = server.attach(stream, Default::default()).unwrap();

        // The current-thread runtime cannot run the connection task during
        // these single polls. Cancel after close takes the registry.
        {
            let mut first = std::pin::pin!(server.close());
            assert!(
                std::future::poll_fn(|cx| Poll::Ready(first.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            assert_eq!(server.connection_count().unwrap(), 0);
            assert!(!connection.is_closed());
            assert!(socket.exists());
        }
        assert!(
            server
                .attach(tokio::io::duplex(64).0, Default::default())
                .is_err()
        );
        let mut retry = std::pin::pin!(server.close());
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(retry.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        let (first, second) = tokio::join!(retry, server.close());
        first.unwrap();
        second.unwrap();
        assert!(connection.is_closed());
        assert!(connection.session.destroyed());
        assert!(!socket.exists());

        // A completed close must not unlink a later owner of this name.
        std::fs::write(&socket, b"replacement").unwrap();
        server.close().await.unwrap();
        assert_eq!(std::fs::read(&socket).unwrap(), b"replacement");
        std::fs::remove_file(&socket).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_close_does_not_unlink_a_rebound_socket() {
        use std::os::unix::fs::DirBuilderExt;
        use std::task::Poll;

        let directory = std::env::temp_dir().join(format!("m9-rebind-{}", std::process::id()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
        let socket = directory.join("9p.sock");
        let server = P9Server::bind_unix(
            mount_rs_memfs::MemoryFs::empty(),
            &socket,
            P9ServerOptions::default(),
        )
        .await
        .unwrap();
        let (_peer, stream) = tokio::io::duplex(64);
        let connection = server.attach(stream, Default::default()).unwrap();
        {
            let mut first = std::pin::pin!(server.close());
            assert!(
                std::future::poll_fn(|cx| Poll::Ready(first.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
        }
        let previous = directory.join("old.sock");
        std::fs::rename(&socket, &previous).unwrap();
        let replacement = UnixListener::bind(&socket).unwrap();
        server.close().await.unwrap();
        assert!(connection.is_closed());
        assert!(
            socket.exists(),
            "a retry cannot remove a replacement listener"
        );
        drop(replacement);
        std::fs::remove_file(socket).unwrap();
        std::fs::remove_file(previous).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    /// Streams attached while the server closes: each is either refused or
    /// closed by that close. None is left running on a closed server.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_connection_attached_during_close_is_closed_or_refused() {
        const ATTACHERS: usize = 8;
        const PER_ATTACHER: usize = 8;
        let mut refused = 0;
        let mut accepted = 0;
        for round in 0..40 {
            let server = Arc::new(P9Server::new(
                mount_rs_memfs::MemoryFs::empty(),
                P9ServerOptions::default(),
            ));
            let barrier = Arc::new(tokio::sync::Barrier::new(ATTACHERS + 1));
            let attachers = (0..ATTACHERS)
                .map(|_| {
                    let (server, barrier) = (Arc::clone(&server), Arc::clone(&barrier));
                    tokio::spawn(async move {
                        barrier.wait().await;
                        let mut outcomes = Vec::new();
                        for _ in 0..PER_ATTACHER {
                            let (stream, peer) = tokio::io::duplex(1024);
                            outcomes
                                .push((server.attach(stream, P9AttachOptions::default()), peer));
                            tokio::task::yield_now().await;
                        }
                        outcomes
                    })
                })
                .collect::<Vec<_>>();
            barrier.wait().await;
            for _ in 0..round % 4 {
                tokio::task::yield_now().await;
            }
            server.close().await.unwrap();
            // Close has returned: whatever it took is closed already, and
            // nothing attached after it took the registry.
            assert_eq!(server.connection_count().unwrap(), 0);
            assert!(server.clients().unwrap().is_empty());
            let mut ids = Vec::new();
            for attacher in attachers {
                for (outcome, _peer) in attacher.await.unwrap() {
                    match outcome {
                        Ok(connection) => {
                            accepted += 1;
                            ids.push(connection.id());
                            tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                connection.wait_closed(),
                            )
                            .await
                            .expect("an attached connection is closed by close");
                            assert!(connection.is_closed());
                            assert!(connection.session.destroyed());
                        }
                        Err(error) => {
                            refused += 1;
                            assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
                        }
                    }
                }
            }
            let attached = ids.len();
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), attached, "connection ids are unique");
            assert!(
                server
                    .attach(tokio::io::duplex(64).0, P9AttachOptions::default())
                    .is_err()
            );
        }
        assert_eq!(accepted + refused, 40 * ATTACHERS * PER_ATTACHER);
        assert!(
            refused > 0,
            "some attach must have lost the race with close"
        );
    }

    #[test]
    fn registry_keeps_every_concurrent_insert_until_it_closes() {
        const THREADS: u64 = 8;
        const PER_THREAD: u64 = 100;
        let server = P9Server::new(
            mount_rs_memfs::MemoryFs::empty(),
            P9ServerOptions::default(),
        );
        let registry = ConnectionRegistry::new();
        let connection = |id: u64| P9Connection {
            session: P9Session::with_options(Arc::clone(&server.driver), server.session_options()),
            peer: None,
            id,
            control: Arc::new(ConnectionControl::new()),
        };
        let barrier = std::sync::Barrier::new(THREADS as usize);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let (registry, barrier, connection) = (&registry, &barrier, &connection);
                scope.spawn(move || {
                    barrier.wait();
                    for index in 0..PER_THREAD {
                        let id = thread * PER_THREAD + index;
                        assert!(registry.insert(&connection(id)));
                        if id % 2 == 1 {
                            registry.remove(id);
                        }
                    }
                });
            }
        });
        assert_eq!(registry.len() as u64, THREADS * PER_THREAD / 2);
        let mut ids = registry
            .close()
            .iter()
            .map(P9Connection::id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(
            ids,
            (0..THREADS * PER_THREAD)
                .filter(|id| id % 2 == 0)
                .collect::<Vec<_>>()
        );
        assert!(!registry.insert(&connection(u64::MAX)));
        registry.remove(0);
        assert_eq!(registry.len(), 0);
        assert!(registry.snapshot().is_empty());
        assert!(registry.close().is_empty());
    }
}
