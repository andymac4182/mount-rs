//! TCP transport for the NFSv3 and NFSv4.1 sessions.
//!
//! RPC record marking is handled here; all protocol and filesystem behavior
//! remains in the byte-oriented session. The default bind address is loopback
//! with an ephemeral port, which keeps wire integration tests rootless on both
//! macOS and Linux. Kernel `mount(8)` use needs a caller-selected reachable
//! address and the host's own NFS client privileges; this server does not claim
//! to perform that native mount step.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arc_swap::{ArcSwap, ArcSwapOption};
use mount_rs_core::diagnostics::RequestTrace;
use mount_rs_core::turn_gate::TurnLock;
use mount_rs_core::{FsDriver, Loopback};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};

use crate::protocol::{MAX_LOCAL_READ, ReadReply, ReplyBytes};
use crate::rpc::{DEFAULT_RECORD_LIMIT, RecordAssembler, decode_call};
use crate::session::{
    Nfs3Session, NfsRequestContext, NfsSessionErrorHook, NfsSessionHooks, NfsSessionOptions,
    route_nfs_call,
};
use crate::v4::Nfs4Session;

pub const DEFAULT_NFS_PORT: u16 = 2049;

/// The transport phase that terminated an NFS connection or listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NfsTransportErrorKind {
    Accept,
    PeerRefused,
    Read,
    Record,
    Write,
}

/// A transport failure reported to an embedding server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NfsTransportError {
    pub kind: NfsTransportErrorKind,
    pub peer: Option<String>,
    pub message: String,
    pub raw_os_error: Option<i32>,
}

/// Synchronous callback used by the transport task to report one terminal
/// failure. The callback receives an owned value so it can cross an embedding
/// boundary without borrowing the Tokio task or its socket.
pub type NfsTransportErrorHook = Arc<dyn Fn(NfsTransportError) + Send + Sync + 'static>;

/// Optional hooks for an [`NfsServer`]. Kept separate from
/// [`NfsServerOptions`] so existing struct literals remain source and ABI
/// compatible.
#[derive(Clone, Default)]
pub struct NfsServerHooks {
    pub on_transport_error: Option<NfsTransportErrorHook>,
    pub on_error: Option<NfsSessionErrorHook>,
}

impl NfsTransportError {
    fn from_io(kind: NfsTransportErrorKind, peer: Option<String>, error: &io::Error) -> Self {
        Self {
            kind,
            peer,
            message: error.to_string(),
            raw_os_error: error.raw_os_error(),
        }
    }

    fn from_message(kind: NfsTransportErrorKind, peer: Option<String>, message: String) -> Self {
        Self {
            kind,
            peer,
            message,
            raw_os_error: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NfsServerOptions {
    pub bind: SocketAddr,
    pub session: NfsSessionOptions,
    pub record_limit: usize,
    /// Maximum number of RPC calls dispatched concurrently per connection.
    pub max_in_flight: usize,
    /// Accept peers other than loopback. AUTH_SYS is not a security boundary,
    /// so exporting a non-loopback bind is opt-in.
    pub allow_remote: bool,
}

impl Default for NfsServerOptions {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            session: NfsSessionOptions::default(),
            record_limit: DEFAULT_RECORD_LIMIT,
            max_in_flight: 64,
            allow_remote: false,
        }
    }
}

struct NfsConnectionControl {
    shutdown: Arc<Notify>,
    closed: Notify,
    done: AtomicBool,
}

impl NfsConnectionControl {
    fn new() -> Self {
        Self {
            shutdown: Arc::new(Notify::new()),
            closed: Notify::new(),
            done: AtomicBool::new(false),
        }
    }

    fn stop(&self) {
        // Notify retains one permit when close wins the race with the serving
        // task registering its select branch.
        self.shutdown.notify_one();
    }

    fn finish(&self) {
        self.done.store(true, Ordering::Release);
        self.closed.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.closed.notified();
            tokio::pin!(notified);
            // Register before observing done: notify_waiters does not retain
            // a permit for a waiter that has not been registered yet.
            notified.as_mut().enable();
            if self.done.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}

/// One accepted NFS client and its shared v3/v4 session lifecycle.
#[derive(Clone)]
pub struct NfsConnection {
    pub session: Nfs3Session,
    pub v4_session: Nfs4Session,
    /// The accepted TCP `address:port`.
    pub peer: Option<String>,
    id: u64,
    control: Arc<NfsConnectionControl>,
}

impl NfsConnection {
    /// Stable identity useful when inspecting or closing one accepted client.
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn is_closed(&self) -> bool {
        self.control.done.load(Ordering::Acquire)
    }

    /// Request connection/session teardown and wait until the serving task is
    /// gone. NFS uses one shared session per server, so closing this object
    /// closes only its transport and leaves the server session available to
    /// other clients.
    pub async fn close(&self) -> io::Result<()> {
        self.control.stop();
        self.control.wait().await;
        Ok(())
    }

    /// Wait for EOF, an explicit close, or server shutdown.
    pub async fn wait_closed(&self) {
        self.control.wait().await;
    }
}

/// The existing listener turn protects ownership across both shutdown
/// waits. Dropping a close future leaves the next caller the same task
/// or the same partially drained connection set to join.
#[derive(Default)]
struct ListenerTasks {
    shutdown: Option<oneshot::Sender<()>>,
    accept: Option<JoinHandle<JoinSet<()>>>,
    connections: JoinSet<()>,
}

/// TCP server with backend file handles that require asynchronous teardown.
/// Call [`Self::close`] before dropping a server while its driver is shared
/// with another live mount. Dropping only aborts transport tasks.
pub struct NfsServer {
    session: Nfs3Session,
    v4_session: Nfs4Session,
    options: NfsServerOptions,
    hooks: NfsServerHooks,
    address: Arc<OnceLock<SocketAddr>>,
    listen_lock: TurnLock<ListenerTasks>,
    /// The accept loop inserts and each task removes its own ID. The
    /// registry shares unchanged branches and connection records across
    /// snapshots, including retries when multiple disconnects race.
    clients: Arc<ArcSwap<ClientMap>>,
    next_connection_id: Arc<AtomicU64>,
    closed: AtomicBool,
}

/// Construct an NFSv3/MOUNTv3 and NFSv4.1 TCP server backed by an [`FsDriver`].
pub fn create_nfs_server<D>(driver: D, options: NfsServerOptions) -> NfsServer
where
    D: FsDriver + 'static,
{
    NfsServer::new(driver, options)
}

/// Construct an NFS server with transport failure reporting.
pub fn create_nfs_server_with_hooks<D>(
    driver: D,
    options: NfsServerOptions,
    hooks: NfsServerHooks,
) -> NfsServer
where
    D: FsDriver + 'static,
{
    NfsServer::new_with_hooks(driver, options, hooks)
}

impl NfsServer {
    pub fn new<D>(driver: D, options: NfsServerOptions) -> Self
    where
        D: FsDriver + 'static,
    {
        Self::new_with_hooks(driver, options, NfsServerHooks::default())
    }

    pub fn new_with_hooks<D>(driver: D, options: NfsServerOptions, hooks: NfsServerHooks) -> Self
    where
        D: FsDriver + 'static,
    {
        Self::from_loopback_with_hooks(Loopback::new(driver), options, hooks)
    }

    pub fn from_session(session: Nfs3Session, options: NfsServerOptions) -> Self {
        Self::from_session_with_hooks(session, options, NfsServerHooks::default())
    }

    pub fn from_session_with_hooks(
        session: Nfs3Session,
        mut options: NfsServerOptions,
        hooks: NfsServerHooks,
    ) -> Self {
        let session = session.with_hooks(NfsSessionHooks {
            on_error: hooks.on_error.clone(),
        });
        // The supplied v3 session is already constructed. Its protocol
        // options are authoritative for the shared router and v4 session,
        // including the shared-view v4 refusal.
        options.session = session.options.clone();
        let shared = session.shared_state();
        let v4_session = Nfs4Session::from_loopback_shared_with_hooks(
            session.driver.clone(),
            options.session.clone(),
            &shared,
            NfsSessionHooks {
                on_error: hooks.on_error.clone(),
            },
        );
        Self {
            session,
            v4_session,
            options,
            hooks,
            address: Arc::new(OnceLock::new()),
            listen_lock: TurnLock::default(),
            clients: Arc::new(ArcSwap::from_pointee(ClientMap::new())),
            next_connection_id: Arc::new(AtomicU64::new(1)),
            closed: AtomicBool::new(false),
        }
    }

    pub fn from_loopback(driver: Loopback, options: NfsServerOptions) -> Self {
        Self::from_loopback_with_hooks(driver, options, NfsServerHooks::default())
    }

    pub fn from_loopback_with_hooks(
        driver: Loopback,
        options: NfsServerOptions,
        hooks: NfsServerHooks,
    ) -> Self {
        Self::from_session_with_hooks(
            Nfs3Session::from_loopback(driver, options.session.clone()),
            options,
            hooks,
        )
    }

    pub fn session(&self) -> &Nfs3Session {
        &self.session
    }

    pub fn v4_session(&self) -> &Nfs4Session {
        &self.v4_session
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.address.get().copied()
    }

    pub fn port(&self) -> Option<u16> {
        self.local_addr().map(|address| address.port())
    }

    /// Return live accepted clients in arrival order.
    pub fn clients(&self) -> io::Result<Vec<NfsConnection>> {
        // IDs increase in accept order.
        Ok(self
            .clients
            .load()
            .values()
            .map(|connection| connection.as_ref().clone())
            .collect())
    }

    /// Count live clients in one registry snapshot. Updating a separate
    /// counter before or after publishing the map could expose a count
    /// that lagged an accept or ran ahead of a disconnect.
    pub fn connections(&self) -> usize {
        self.clients.load().len()
    }

    pub async fn listen(&self) -> io::Result<SocketAddr> {
        let mut tasks = self.listen_lock.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "NFS server is closed",
            ));
        }
        if let Some(address) = self.local_addr() {
            return Ok(address);
        }
        let listener = TcpListener::bind(self.options.bind).await?;
        let address = listener.local_addr()?;
        let _ = self.address.set(address);
        let (shutdown_sender, mut shutdown_receiver) = oneshot::channel();
        let session = self.session.clone();
        let v4_session = self.v4_session.clone();
        let record_limit = self.options.record_limit;
        let max_in_flight = self.options.max_in_flight.max(1);
        let allow_remote = self.options.allow_remote;
        let hooks = self.hooks.clone();
        let clients = self.clients.clone();
        let next_connection_id = self.next_connection_id.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut shutdown_receiver => break,
                    // Forget each connection as it ends, so the set holds
                    // only live ones however many have come and gone.
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                    (stream, peer) = accept_next(|| listener.accept(), |error| {
                        report(&hooks, NfsTransportError::from_io(
                            NfsTransportErrorKind::Accept,
                            None,
                            error,
                        ));
                    }) => {
                        let session = session.clone();
                        let v4_session = v4_session.clone();
                        let hooks = hooks.clone();
                        let clients = clients.clone();
                        let id = next_connection_id.fetch_add(1, Ordering::Relaxed);
                        let control = Arc::new(NfsConnectionControl::new());
                        let connection = NfsConnection {
                            session: session.clone(),
                            v4_session: v4_session.clone(),
                            peer: Some(peer.to_string()),
                            id,
                            control: Arc::clone(&control),
                        };
                        insert_client(&clients, connection);
                        let guard = ConnectionGuard {
                            clients,
                            control: Arc::clone(&control),
                            id,
                        };
                        connections.spawn(async move {
                            // The guard is constructed before spawning so an
                            // abort before the task is first polled still
                            // drops it and decrements the active count.
                            let _guard = guard;
                            serve_tcp_connection(NfsTcpConnectionRuntime {
                                stream,
                                peer,
                                session,
                                v4_session,
                                record_limit,
                                max_in_flight,
                                allow_remote,
                                hooks,
                                control,
                            })
                            .await;
                        });
                    }
                }
            }
            connections
        });
        tasks.shutdown = Some(shutdown_sender);
        tasks.accept = Some(task);
        Ok(address)
    }

    pub async fn close(&self) -> io::Result<()> {
        let mut tasks = self.listen_lock.lock().await;
        self.closed.store(true, Ordering::Release);
        if let Some(sender) = tasks.shutdown.take() {
            let _ = sender.send(());
        }
        if let Some(task) = tasks.accept.as_mut() {
            // Await by reference. Transfer the returned set before the
            // next suspension so cancellation cannot detach either phase.
            let connections = task.await.unwrap_or_default();
            tasks.accept = None;
            tasks.connections = connections;
        }
        for client in self.clients.load().values() {
            client.control.stop();
        }
        let connections = &mut tasks.connections;
        // Let serving tasks observe shutdown and drain their request workers
        // before close returns. Aborting a serving task immediately drops its
        // JoinSet without waiting for those workers to observe cancellation.
        let grace = std::time::Duration::from_millis(200);
        let graceful = tokio::time::timeout(grace, async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        if graceful.is_err() {
            connections.shutdown().await;
        }
        // A failed accept task drops its set and initiates aborts. Its
        // connection guards can still be running on another thread.
        if self.connections() != 0 {
            return Err(io::Error::other(
                "NFS connections remain active; retry server.close()",
            ));
        }
        // Both versions share the table. V3 clears it on success, so
        // first drain V4 without discarding the pins of failed closes.
        if !self.v4_session.try_destroy().await {
            return Err(io::Error::other(
                "NFSv4 backend file handles remain open; retry server.close()",
            ));
        }
        // Aborted workers may still be dropping a backend read. Let them
        // finish before closing its descriptor, but bound the extra wait.
        let v3_closed = self.session.destroy_with_reader_grace(Some(grace)).await;
        if !v3_closed {
            return Err(io::Error::other(
                "NFSv3 backend file handles remain open; retry server.close()",
            ));
        }
        Ok(())
    }
}

impl Drop for NfsServer {
    fn drop(&mut self) {
        let tasks = self.listen_lock.get_mut();
        if let Some(sender) = tasks.shutdown.take() {
            let _ = sender.send(());
        }
        // Before handoff the accept task owns the set. After handoff
        // dropping ListenerTasks aborts its remaining connections.
        if let Some(task) = tasks.accept.take() {
            task.abort();
        }
    }
}

struct NfsConnectionRuntime<R, W> {
    reader: R,
    writer: W,
    peer: SocketAddr,
    session: Nfs3Session,
    v4_session: Nfs4Session,
    record_limit: usize,
    max_in_flight: usize,
    hooks: NfsServerHooks,
    reported: Arc<AtomicBool>,
    control: Arc<NfsConnectionControl>,
}

struct NfsTcpConnectionRuntime {
    stream: TcpStream,
    peer: SocketAddr,
    session: Nfs3Session,
    v4_session: Nfs4Session,
    record_limit: usize,
    max_in_flight: usize,
    allow_remote: bool,
    hooks: NfsServerHooks,
    control: Arc<NfsConnectionControl>,
}

type ClientMap = imbl::OrdMap<u64, Arc<NfsConnection>>;

struct ConnectionGuard {
    clients: Arc<ArcSwap<ClientMap>>,
    control: Arc<NfsConnectionControl>,
    id: u64,
}

fn insert_client(clients: &ArcSwap<ClientMap>, connection: NfsConnection) {
    let connection = Arc::new(connection);
    clients.rcu(|current| {
        let mut next = ClientMap::clone(current);
        next.insert(connection.id, Arc::clone(&connection));
        next
    });
}

fn remove_client(clients: &ArcSwap<ClientMap>, id: u64) {
    clients.rcu(|current| {
        if !current.contains_key(&id) {
            return Arc::clone(current);
        }
        let mut next = ClientMap::clone(current);
        next.remove(&id);
        Arc::new(next)
    });
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        remove_client(&self.clients, self.id);
        self.control.finish();
    }
}

async fn serve_tcp_connection(runtime: NfsTcpConnectionRuntime) {
    let NfsTcpConnectionRuntime {
        mut stream,
        peer,
        session,
        v4_session,
        record_limit,
        max_in_flight,
        allow_remote,
        hooks,
        control,
    } = runtime;
    let peer_name = peer.ip().to_string();
    let reported = Arc::new(AtomicBool::new(false));
    if !allow_remote && !is_loopback(peer.ip()) {
        report_once(
            &hooks,
            &reported,
            NfsTransportError::from_message(
                NfsTransportErrorKind::PeerRefused,
                Some(peer_name),
                "remote NFS peer is not allowed".to_owned(),
            ),
        );
        let _ = stream.shutdown().await;
        return;
    }
    if let Err(error) = stream.set_nodelay(true) {
        report_once(
            &hooks,
            &reported,
            NfsTransportError::from_io(NfsTransportErrorKind::Accept, Some(peer_name), &error),
        );
        let _ = stream.shutdown().await;
        return;
    }
    let (reader, writer) = stream.into_split();
    serve_connection(NfsConnectionRuntime {
        reader,
        writer,
        peer,
        session,
        v4_session,
        record_limit,
        max_in_flight,
        hooks,
        reported,
        control,
    })
    .await;
}

// An immediately ready request never leaves the connection worker. It can
// reuse the last completed request's storage without moving a pinned value.
// Keep a single idle slot. Every outstanding pending call owns its original
// slot and permit until completion or connection shutdown.
struct FirstPoll<F>(Option<std::pin::Pin<Box<F>>>);

impl<F> FirstPoll<F>
where
    F: Future + Send + 'static,
{
    // Install before entering the async method so F is never captured by a
    // second async state machine. Pin::set drops only a completed future.
    fn set(&mut self, call: F) {
        match &mut self.0 {
            Some(done) => done.as_mut().set(call),
            None => self.0 = Some(Box::pin(call)),
        }
    }

    async fn dispatch<G>(
        &mut self,
        workers: &mut JoinSet<()>,
        resume: impl FnOnce(std::pin::Pin<Box<F>>) -> G,
    ) -> Result<Option<F::Output>, &'static str>
    where
        G: Future<Output = ()> + Send + 'static,
    {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::task::Poll;

        let call = self.0.as_mut().expect("installed NFS request");
        let first = std::future::poll_fn(|cx| {
            Poll::Ready(catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(cx))))
        })
        .await;
        match first {
            Ok(Poll::Ready(result)) => Ok(Some(result)),
            Ok(Poll::Pending) => {
                // Spawn schedules a poll even if the previous wake targeted
                // this connection. That poll gets the worker's own waker.
                // Never restart a partially executed RPC or a partial write.
                workers.spawn(resume(self.0.take().expect("pending NFS request")));
                Ok(None)
            }
            Err(_) => {
                self.0 = None;
                Err("panic while dispatching NFS request")
            }
        }
    }
}

async fn serve_connection<R, W>(runtime: NfsConnectionRuntime<R, W>)
where
    R: AsyncRead + Send + Unpin + 'static,
    // `Sync` because the write half travels between calls inside an `Arc`.
    W: AsyncWrite + Send + Sync + Unpin + 'static,
{
    let NfsConnectionRuntime {
        reader,
        writer,
        peer,
        session,
        v4_session,
        record_limit,
        max_in_flight,
        hooks,
        reported,
        control,
    } = runtime;
    let peer_name = peer.ip().to_string();
    let mut reader = reader;
    let stop = Arc::clone(&control.shutdown);
    let mut workers = JoinSet::new();
    let local = hooks.on_transport_error.is_none() && session.has_local_reads();
    let mut sending = FirstPoll(None);
    let mut completed = Vec::new();
    let mut completed_bytes = 0;
    // The reader is the only waiter. A socket failure and an explicit
    // close both stop admission. Keep one registration across reads.
    let mut stop_wait = std::pin::pin!(stop.notified());
    let replies = Arc::new(ReplyWriter::new(
        writer,
        max_in_flight.max(1),
        hooks.clone(),
        reported.clone(),
        peer_name.clone(),
        stop.clone(),
    ));
    let mut assembler = RecordAssembler::new(record_limit);
    // Most clients open with small calls. Grow after the first full
    // read, once the assembler has consumed that buffer.
    const MAX_READ: usize = 64 * 1024;
    let mut buffer = vec![0_u8; 4096];
    let mut observed = None;
    // A single socket read can contain far more calls than admission
    // allows simultaneously. A finished task stays in JoinSet until
    // joined even after its permit has been returned.
    const REAP_BATCH: usize = 16;
    let reap_at = max_in_flight.max(1).saturating_add(REAP_BATCH);
    'connection: loop {
        while let Some(result) = observed.take().or_else(|| workers.try_join_next()) {
            if let Err(error) = result {
                report_once(
                    &hooks,
                    &reported,
                    NfsTransportError::from_message(
                        NfsTransportErrorKind::Write,
                        Some(peer_name.clone()),
                        format!("NFS connection worker failed: {error}"),
                    ),
                );
                stop.notify_one();
                workers.shutdown().await;
                return;
            }
        }
        let count = tokio::select! {
            biased;
            _ = &mut stop_wait => {
                workers.shutdown().await;
                return;
            }
            // A worker can fail after the last read. Keep its completion
            // registered while idle. Drain all ready results at the top so
            // pipelined calls still release their task storage in batches.
            completed = workers.join_next(), if !workers.is_empty() => {
                observed = completed;
                continue;
            }
            read = reader.read(&mut buffer) => match read {
                Ok(count) => count,
                Err(error) => {
                    if !is_expected_disconnect(&error) {
                        report_once(
                            &hooks,
                            &reported,
                            NfsTransportError::from_io(
                                NfsTransportErrorKind::Read,
                                Some(peer_name.clone()),
                                &error,
                            ),
                        );
                    }
                    workers.shutdown().await;
                    return;
                }
            }
        };
        if count == 0 {
            workers.shutdown().await;
            return;
        }
        let records = match assembler.incoming(&buffer[..count]) {
            Ok(records) => records,
            Err(error) => {
                report_once(
                    &hooks,
                    &reported,
                    NfsTransportError::from_message(
                        NfsTransportErrorKind::Record,
                        Some(peer_name.clone()),
                        error.to_string(),
                    ),
                );
                workers.shutdown().await;
                return;
            }
        };
        let mut records = records;
        while let Some(record) = records.next() {
            let mut trace = RequestTrace::new("nfs", "rpc");
            let tracing = trace.is_enabled();
            let rpc = if tracing {
                let rpc = match decode_call(&record) {
                    Ok((call, _)) => format!(
                        "xid={} program={} version={} procedure={}",
                        call.xid, call.program, call.version, call.procedure
                    ),
                    Err(_) => "undecodable=true".to_owned(),
                };
                trace.stage(
                    "received",
                    format_args!("{rpc} peer={peer} bytes={}", record.len()),
                );
                trace.stage("permit_wait", format_args!("{rpc}"));
                rpc
            } else {
                String::new()
            };
            let permit = tokio::select! {
                biased;
                _ = &mut stop_wait => {
                    workers.shutdown().await;
                    return;
                }
                permit = replies.reserve() => match permit {
                    Ok(permit) => permit,
                    // Only a terminal writer failure closes admission.
                    // Its worker owns the diagnostic, if any.
                    Err(_) => {
                        workers.shutdown().await;
                        return;
                    }
                }
            };
            let ready = if local && !tracing && record.len() <= 512 {
                use std::panic::{AssertUnwindSafe, catch_unwind};
                match catch_unwind(AssertUnwindSafe(|| session.try_local_read(&record))) {
                    Ok(reply) => reply,
                    Err(_) => {
                        report_once(
                            &hooks,
                            &reported,
                            NfsTransportError::from_message(
                                NfsTransportErrorKind::Write,
                                Some(peer_name.clone()),
                                "panic while dispatching local read".to_owned(),
                            ),
                        );
                        workers.shutdown().await;
                        return;
                    }
                }
            } else {
                None
            };
            let mut spawned = false;
            if let Some(reply) = ready {
                completed_bytes += reply.len();
                if let Some(reply) = permit.prepare(reply, trace, rpc) {
                    completed.push(reply);
                }
            } else {
                let record = record.into_worker();
                let session = session.clone();
                let v4_session = v4_session.clone();
                let peer = peer_name.clone();
                workers.spawn(async move {
                    let context = NfsRequestContext { peer: Some(peer) };
                    trace.stage("dispatch", format_args!("{rpc}"));
                    let reply = route_nfs_call(&session, &v4_session, &record, context).await;
                    let Some(reply) = reply else {
                        trace.finish(format_args!("{rpc} outcome=no_reply"));
                        return;
                    };
                    trace.stage("reply", format_args!("{rpc} bytes={}", reply.len()));
                    permit.send(reply, trace, rpc).await;
                });
                spawned = true;
            }
            let dispatched = async {
                // Don't wait for extra work. Flush at the end of this read,
                // at the batch bound, or before our own permits can block
                // the next reservation. Only this loop reserves a permit.
                if !completed.is_empty()
                    && (completed.len() == READY_BATCH
                        || completed_bytes > READY_HIGH_WATER
                        || replies.permits.available_permits() == 0
                        // An otherwise ready reservation must yield when
                        // out of budget. Publish the replies we already have.
                        || !tokio::task::coop::has_budget_remaining()
                        || records.is_empty())
                {
                    let writer = Arc::clone(&replies);
                    let mut batch = std::mem::take(&mut completed);
                    completed_bytes = 0;
                    sending.set(async move {
                        writer.enqueue(Submission::Batch(&mut batch)).await;
                        batch
                    });
                    if let Some(empty) = sending
                        .dispatch(&mut workers, |task| async move { drop(task.await) })
                        .await?
                    {
                        completed = empty;
                    } else {
                        spawned = true;
                    }
                }
                Ok::<(), &'static str>(())
            }
            .await;
            #[cfg(test)]
            let _ = tests::PEAK_JOIN_SET.try_with(|peak| peak.set(peak.get().max(workers.len())));
            if let Err(error) = dispatched {
                report_once(
                    &replies.hooks,
                    &replies.reported,
                    NfsTransportError::from_message(
                        NfsTransportErrorKind::Write,
                        Some(peer_name.clone()),
                        format!("NFS connection worker failed: {error}"),
                    ),
                );
                workers.shutdown().await;
                return;
            }
            // Only check the set after a spawn. Keep synchronous groups
            // allocation-free and never wait behind an unfinished RPC.
            if spawned && workers.len() >= reap_at {
                for _ in 0..REAP_BATCH {
                    match workers.try_join_next() {
                        Some(Ok(())) => {}
                        Some(failed @ Err(_)) => {
                            // Use the same reporting and shutdown path as
                            // completions observed between socket reads.
                            observed = Some(failed);
                            continue 'connection;
                        }
                        None => break,
                    }
                }
            }
        }
        if count == buffer.len() && count < MAX_READ {
            buffer.resize(MAX_READ, 0);
        }
    }
}

/// A single request's in-flight slot, attached to its connection.
struct ReplyPermit<W> {
    writer: Arc<ReplyWriter<W>>,
    permit: OwnedSemaphorePermit,
}

impl<W> ReplyPermit<W>
where
    W: AsyncWrite + Send + Sync + Unpin + 'static,
{
    async fn send(self, reply: Vec<u8>, trace: RequestTrace, rpc: String) {
        let writer = self.writer.clone();
        if let Some(reply) = self.prepare(reply, trace, rpc) {
            writer.enqueue(Submission::One(reply)).await;
        }
    }

    fn prepare(
        self,
        reply: impl Into<ReplyBytes>,
        mut trace: RequestTrace,
        rpc: String,
    ) -> Option<QueuedReply> {
        let (mark, bytes) = match prepare_reply(reply, self.writer.vectored) {
            Ok(parts) => parts,
            Err(error) => {
                self.writer.permits.close();
                self.writer.stop.notify_one();
                report_once(
                    &self.writer.hooks,
                    &self.writer.reported,
                    NfsTransportError::from_message(
                        NfsTransportErrorKind::Record,
                        Some(self.writer.peer.clone()),
                        error.to_string(),
                    ),
                );
                trace.finish(format_args!("{rpc} outcome=frame_error"));
                return None;
            }
        };
        let diagnostic = if trace.is_enabled() {
            trace.stage("socket_queue", format_args!("{rpc}"));
            Some(Box::new(ReplyTrace { trace, rpc }))
        } else {
            None
        };
        Some(QueuedReply {
            mark,
            bytes,
            diagnostic,
            _permit: self.permit,
        })
    }
}

/// A late completion or the ready responses from one read. The vector is
/// lent so the connection task can reuse its capacity after an immediate write.
enum Submission<'a> {
    One(QueuedReply),
    Batch(&'a mut Vec<QueuedReply>),
}

/// Keep the original allocation for a vectored socket. A scalar-only
/// writer still gets a single contiguous frame, as before.
fn prepare_reply(
    body: impl Into<ReplyBytes>,
    vectored: bool,
) -> Result<([u8; 4], ReplyBytes), crate::xdr::XdrError> {
    let mut body = body.into();
    if !vectored && matches!(&body, ReplyBytes::Heap(_) | ReplyBytes::Shared { .. }) {
        return Ok(([0; 4], body.framed()?.into()));
    }
    Ok((body.prepare_vectored()?, body))
}

// Scalar sockets still write one contiguous record. Heap replies include
// their marker after coalescing. Inline frames already have prefix space.
fn scalar_frame<'a>(bytes: &'a ReplyBytes, mark: &'a [u8; 4]) -> &'a [u8] {
    if let ReplyBytes::Heap(frame) = bytes {
        return frame;
    }
    let (frame, tail) = bytes.vectored_parts(mark);
    debug_assert!(tail.is_empty());
    frame
}

// Tracing is optional. Keep its timestamps and formatted RPC description
// out of each socket queue slot unless the request was actually sampled.
struct ReplyTrace {
    trace: RequestTrace,
    rpc: String,
}

/// An RPC reply waiting for the connection's socket.
struct QueuedReply {
    /// Used only for vectored heap replies. For inline headers and
    /// scalar sockets the marker is already included in bytes.
    mark: [u8; 4],
    bytes: ReplyBytes,
    diagnostic: Option<Box<ReplyTrace>>,
    /// The call's in-flight slot, released only once the frame is written
    /// (or the connection ends). A peer that stops reading therefore stops
    /// new calls from being dispatched instead of growing the queue.
    _permit: OwnedSemaphorePermit,
}

/// Large worker replies retain the existing bound when draining the queue.
const REPLY_BATCH: usize = 16;
/// Group only what is ready. In-flight slots and budget still end the group.
const READY_BATCH: usize = 64;
/// Preserve the previous 64 × 16 KiB ready group plus its reply headers.
/// Leave room for the next maximum READ. Record markers are stored separately.
const READY_HIGH_WATER: usize =
    READY_BATCH * (16 * 1024 + ReadReply::DATA) - (MAX_LOCAL_READ + ReadReply::DATA);

/// Tokio allocates an entire block of reply slots per channel. Only create
/// one on the first competing send, without blocking a worker on first use.
#[derive(Default)]
struct ReplyMailbox(ArcSwapOption<ReplyChannel>);

struct ReplyChannel {
    sender: mpsc::UnboundedSender<QueuedReply>,
    waiting: ArcSwapOption<mpsc::UnboundedReceiver<QueuedReply>>,
}

impl ReplyMailbox {
    fn channel(&self) -> Arc<ReplyChannel> {
        self.0.load_full().unwrap_or_else(|| self.start())
    }

    #[cold]
    fn start(&self) -> Arc<ReplyChannel> {
        let (sender, receiver) = mpsc::unbounded_channel();
        let fresh = Arc::new(ReplyChannel {
            sender,
            waiting: ArcSwapOption::from_pointee(receiver),
        });
        // Only publish once. A racing loser drops its unused channel and
        // posts to the same winner before returning to the runtime.
        let previous = self
            .0
            .compare_and_swap(&None::<Arc<_>>, Some(Arc::clone(&fresh)));
        arc_swap::Guard::into_inner(previous).unwrap_or(fresh)
    }

    fn receiver(&self) -> mpsc::UnboundedReceiver<QueuedReply> {
        self.channel()
            .waiting
            .swap(None)
            .and_then(Arc::into_inner)
            .expect("only the socket may claim its receiver")
    }
}

/// The write half of a connection, shared by its calls without a lock.
///
/// Record frames from concurrent calls must not interleave. The first
/// sender drains all published replies. Other senders leave their frames
/// with it. The count and the socket slot together transfer ownership.
///
/// Every queued frame owns one of this connection's in-flight permits
/// through flush or cancellation. That bounds the queue at max_in_flight
/// without a second semaphore and its waiter lock on every dequeue.
struct ReplyWriter<W> {
    vectored: bool,
    permits: Arc<Semaphore>,
    // Only the live socket owns the mailbox. Unclaimed replies are dropped
    // with it or with the last competing sender already in its sync post.
    queue: std::sync::Weak<ReplyMailbox>,
    pending: AtomicUsize,
    /// `Some` while no call is writing.
    idle: ArcSwapOption<ReplySocket<W>>,
    hooks: NfsServerHooks,
    reported: Arc<AtomicBool>,
    peer: String,
    stop: Arc<Notify>,
}

/// What the writing call owns: the write half and the queue's receiving end.
struct ReplySocket<W> {
    writer: W,
    mailbox: Option<Arc<ReplyMailbox>>,
    queued: Option<mpsc::UnboundedReceiver<QueuedReply>>,
    batch: Vec<QueuedReply>,
}

impl<W> Drop for ReplySocket<W> {
    fn drop(&mut self) {
        if self.queued.is_some() {
            // The socket already owns the receiver and will drop it.
            return;
        }
        let Some(mailbox) = self.mailbox.take() else {
            return;
        };
        let channel = match Arc::try_unwrap(mailbox) {
            // This atomically prevents future Weak upgrades. A sender can
            // still hold the channel after releasing its mailbox reference.
            Ok(exclusive) => exclusive.0.into_inner(),
            // A worker may have upgraded the mailbox before the first
            // publication. Win or join that same CAS and close its receiver.
            Err(shared) => Some(shared.channel()),
        };
        if let Some(channel) = channel {
            channel.waiting.store(None);
        }
    }
}

impl<W> ReplyWriter<W>
where
    W: AsyncWrite + Send + Sync + Unpin + 'static,
{
    fn new(
        writer: W,
        max_in_flight: usize,
        hooks: NfsServerHooks,
        reported: Arc<AtomicBool>,
        peer: String,
        stop: Arc<Notify>,
    ) -> Self {
        let mailbox = Arc::new(ReplyMailbox::default());
        Self {
            vectored: writer.is_write_vectored(),
            permits: Arc::new(Semaphore::new(max_in_flight)),
            queue: Arc::downgrade(&mailbox),
            pending: AtomicUsize::new(0),
            idle: ArcSwapOption::from_pointee(ReplySocket {
                writer,
                mailbox: Some(mailbox),
                queued: None,
                // An idle client does not need a batch of replies yet.
                batch: Vec::new(),
            }),
            hooks,
            reported,
            peer,
            stop,
        }
    }

    /// Reserve before dispatch. Only this reservation can submit a reply,
    /// and it cannot be reused or moved to another connection's queue.
    async fn reserve(self: &Arc<Self>) -> Result<ReplyPermit<W>, tokio::sync::AcquireError> {
        let permit = Arc::clone(&self.permits).acquire_owned().await?;
        Ok(ReplyPermit {
            writer: Arc::clone(self),
            permit,
        })
    }

    fn post(&self, channel: Option<&ReplyChannel>, reply: QueuedReply) {
        let sent = match channel {
            Some(channel) => channel.sender.send(reply),
            None => Err(mpsc::error::SendError(reply)),
        };
        if let Err(mpsc::error::SendError(mut unsent)) = sent {
            // A cancelled receiver may have been awaiting this producer's
            // publication after finishing its own batch. Keep the last count
            // as a terminal marker. Zero would let a later completion try
            // to claim a socket that no longer exists.
            let _ = self
                .pending
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    (n > 1).then(|| n - 1)
                });
            if let Some(ReplyTrace { trace, rpc }) = unsent.diagnostic.as_deref_mut() {
                trace.finish(format_args!("{rpc} outcome=writer_stopped"));
            }
        }
    }

    async fn enqueue(&self, submission: Submission<'_>) {
        let count = match &submission {
            Submission::One(reply) => {
                debug_assert!(Arc::ptr_eq(reply._permit.semaphore(), &self.permits));
                debug_assert_eq!(reply._permit.num_permits(), 1);
                1
            }
            Submission::Batch(replies) => {
                debug_assert!(replies.iter().all(|reply| {
                    Arc::ptr_eq(reply._permit.semaphore(), &self.permits)
                        && reply._permit.num_permits() == 1
                }));
                replies.len()
            }
        };
        debug_assert!((1..=READY_BATCH).contains(&count));
        // Publish every counted reply synchronously when another call owns
        // the socket. Its receive loop already handles an interrupted producer.
        if self.pending.fetch_add(count, Ordering::AcqRel) != 0 {
            // Resolve once per submission, including a whole ready group.
            // Never hold a sender across a suspension point.
            let channel = self.queue.upgrade().map(|mailbox| mailbox.channel());
            match submission {
                Submission::One(reply) => self.post(channel.as_deref(), reply),
                Submission::Batch(batch) => {
                    for reply in batch.drain(..) {
                        self.post(channel.as_deref(), reply);
                    }
                }
            }
            return;
        }
        let mut first = Some(submission);
        loop {
            let mut socket = self
                .idle
                .swap(None)
                .expect("the first sender owns the socket");
            let owned = Arc::get_mut(&mut socket).expect("a taken socket has one owner");
            let written = loop {
                let mut return_to = None;
                let count = if let Some(submission) = first.take() {
                    debug_assert!(owned.batch.is_empty());
                    match submission {
                        Submission::One(reply) => owned.batch.push(reply),
                        Submission::Batch(batch) => {
                            std::mem::swap(&mut owned.batch, batch);
                            return_to = Some(batch);
                        }
                    }
                    owned.batch.len()
                } else {
                    // An arriving sender can be preempted just after counting
                    // its frame. Wait for a publication, not a full batch.
                    let limit = self.pending.load(Ordering::Acquire).min(REPLY_BATCH);
                    owned
                        .queued
                        .get_or_insert_with(|| {
                            owned
                                .mailbox
                                .as_ref()
                                .expect("live socket has a mailbox")
                                .receiver()
                        })
                        .recv_many(&mut owned.batch, limit)
                        .await
                };
                debug_assert_ne!(count, 0);
                if !self.write_batch(owned).await {
                    // Dropping the receiver discards queued frames and their
                    // permits. The positive count keeps late senders off the
                    // missing socket and on the closed queue's error path.
                    return;
                }
                // The socket owns the frames while blocked, so cancellation
                // drops all permits. On success return the empty vector to
                // the reader rather than retaining two local batch buffers.
                if let Some(batch) = return_to {
                    std::mem::swap(&mut owned.batch, batch);
                }
                if self.pending.load(Ordering::Acquire) == count {
                    break count;
                }
                // Only this writer subtracts while the receiver is live.
                // Other replies remain, so keep the socket and drain them.
                self.pending.fetch_sub(count, Ordering::AcqRel);
            };
            // Publish the socket before making a zero count observable.
            // A concurrent sender either saw us active (so we continue)
            // or becomes the next writer and finds the socket ready.
            self.idle.store(Some(socket));
            if self.pending.fetch_sub(written, Ordering::AcqRel) == written {
                return;
            }
        }
    }

    /// Write and flush the batch as whole frames. Returns `false` after a
    /// failed write, which it reports and which stops the connection.
    async fn write_batch(&self, socket: &mut ReplySocket<W>) -> bool {
        for reply in &mut socket.batch {
            if let Some(ReplyTrace { trace, rpc }) = reply.diagnostic.as_deref_mut() {
                trace.stage(
                    "socket_write_start",
                    format_args!(
                        "{rpc} bytes={}",
                        if self.vectored {
                            reply.bytes.len() + 4
                        } else {
                            scalar_frame(&reply.bytes, &reply.mark).len()
                        }
                    ),
                );
            }
        }
        // A suspended group can resume in another task. If the writer
        // panics there, unwinding the owner would return its permits before
        // the reader can observe the JoinError. Convert that panic into the
        // same terminal error as a failed write while the batch is still held.
        let result = {
            use std::panic::{AssertUnwindSafe, catch_unwind};
            use std::task::Poll;
            let mut send = std::pin::pin!(async {
                write_frames(&mut socket.writer, &socket.batch, self.vectored).await?;
                socket.writer.flush().await
            });
            std::future::poll_fn(|cx| {
                match catch_unwind(AssertUnwindSafe(|| send.as_mut().poll(cx))) {
                    Ok(result) => result,
                    Err(payload) => {
                        let cause = payload
                            .downcast_ref::<&str>()
                            .copied()
                            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                            .unwrap_or("panic during reply write or flush");
                        Poll::Ready(Err(io::Error::other(format!(
                            "NFS connection worker failed: {cause}"
                        ))))
                    }
                }
            })
            .await
        };
        if result.is_err() {
            // A reader may have polled stop just before the write failed.
            // Close before dropping any permits or calling an error hook,
            // so a waiting RPC cannot acquire a failed frame's slot.
            self.permits.close();
            self.stop.notify_one();
        }
        // Draining the batch releases its in-flight permits: only now, after
        // the frames have left, may the calls behind them be dispatched.
        // Every reply belongs to this socket. Release its batch in one
        // semaphore operation after the frame data and traces are retired.
        let mut returned: Option<OwnedSemaphorePermit> = None;
        for mut reply in socket.batch.drain(..) {
            if let Some(ReplyTrace { trace, rpc }) = reply.diagnostic.as_deref_mut() {
                trace.finish(format_args!(
                    "{rpc} outcome={} os_code={:?}",
                    if result.is_ok() {
                        "written"
                    } else {
                        "write_error"
                    },
                    result.as_ref().err().and_then(io::Error::raw_os_error),
                ));
            }
            match &mut returned {
                Some(permits) => permits.merge(reply._permit),
                None => returned = Some(reply._permit),
            }
        }
        drop(returned);
        let Err(error) = result else {
            return true;
        };
        if !is_expected_disconnect(&error) {
            report_once(
                &self.hooks,
                &self.reported,
                NfsTransportError::from_io(
                    NfsTransportErrorKind::Write,
                    Some(self.peer.clone()),
                    &error,
                ),
            );
        }
        false
    }
}

/// Write every frame of a batch in order. Only the byte offset lives
/// across a blocked vectored write. The slice table stays on the stack.
async fn write_frames<W>(writer: &mut W, batch: &[QueuedReply], vectored: bool) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if !vectored {
        for reply in batch {
            writer
                .write_all(scalar_frame(&reply.bytes, &reply.mark))
                .await?;
        }
        return Ok(());
    }

    let mut sent = 0;
    std::future::poll_fn(|cx| {
        if let [reply] = batch {
            let (head, tail) = reply.bytes.vectored_parts(&reply.mark);
            let mut slices = [io::IoSlice::new(head), io::IoSlice::new(tail)];
            let count = if tail.is_empty() { 1 } else { 2 };
            return poll_slices(cx, writer, &mut slices[..count], &mut sent);
        }
        // A GETATTR occupies one slice. A READ uses the marked header
        // and its data. Other replies use a separate marker and body.
        let mut table = [io::IoSlice::new(&[]); READY_BATCH * 2];
        let mut count = 0;
        for reply in batch {
            let (head, tail) = reply.bytes.vectored_parts(&reply.mark);
            table[count] = io::IoSlice::new(head);
            count += 1;
            if !tail.is_empty() {
                table[count] = io::IoSlice::new(tail);
                count += 1;
            }
        }
        poll_slices(cx, writer, &mut table[..count], &mut sent)
    })
    .await
}

fn poll_slices<W: AsyncWrite + Unpin>(
    cx: &mut std::task::Context<'_>,
    writer: &mut W,
    mut slices: &mut [io::IoSlice<'_>],
    sent: &mut usize,
) -> std::task::Poll<io::Result<()>> {
    use std::pin::Pin;
    use std::task::{Poll, ready};

    if *sent != 0 {
        io::IoSlice::advance_slices(&mut slices, *sent);
    }
    while !slices.is_empty() {
        // Tokio readiness uses the same budget as request admission. Permit
        // one nonblocking write attempt for the bounded group we just closed.
        // A partial write, queue dequeue or next request must cooperate again.
        let attempt = if *sent == 0 && !tokio::task::coop::has_budget_remaining() {
            let first =
                std::future::poll_fn(|cx| Pin::new(&mut *writer).poll_write_vectored(cx, slices));
            std::pin::pin!(tokio::task::coop::unconstrained(first)).poll(cx)
        } else {
            Pin::new(&mut *writer).poll_write_vectored(cx, slices)
        };
        let written = ready!(attempt)?;
        if written == 0 {
            return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
        }
        *sent += written;
        io::IoSlice::advance_slices(&mut slices, written);
    }
    Poll::Ready(Ok(()))
}

/// Wait for the next connection, outliving failed accepts.
///
/// An accept fails for reasons that pass: the process is briefly out of file
/// descriptors, or a client gave up before it was accepted. Ending the
/// listener on one of those leaves a mount whose server looks alive but
/// never answers the client's next reconnect. Each failure is reported, and
/// the pause keeps a persistent one from spinning.
async fn accept_next<T, F, Fut>(mut accept: F, mut failed: impl FnMut(&std::io::Error)) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::io::Result<T>>,
{
    let mut pause = std::time::Duration::from_millis(10);
    loop {
        match accept().await {
            Ok(accepted) => return accepted,
            Err(error) => {
                failed(&error);
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(std::time::Duration::from_secs(1));
            }
        }
    }
}

fn report(hooks: &NfsServerHooks, error: NfsTransportError) {
    if let Some(hook) = &hooks.on_transport_error {
        hook(error);
    }
}

fn report_once(hooks: &NfsServerHooks, reported: &AtomicBool, error: NfsTransportError) {
    if reported
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        report(hooks, error);
    }
}

fn is_expected_disconnect(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::ConnectionReset
}

fn is_loopback(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => address.is_loopback(),
        IpAddr::V6(address) => {
            address.is_loopback() || address.to_ipv4().is_some_and(|mapped| mapped.is_loopback())
        }
    }
}

#[cfg(test)]
mod scheduling_tests;

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use super::*;
    use crate::constants::{MOUNT_PROGRAM, MOUNT_V3, MOUNTPROC3_NULL};
    use crate::rpc::{RecordAssembler, decode_reply, encode_call, frame_record};
    use mount_rs_memfs::MemoryFs;
    use tokio::io::{
        AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf,
    };
    use tokio::sync::Notify;
    use tokio::time::timeout;

    tokio::task_local! {
        pub(super) static PEAK_JOIN_SET: std::cell::Cell<usize>;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn long_rpc_read_bounds_completed_workers_even_with_few_slots() {
        // 4 KiB grows the input buffer. The next read holds 1,489 real
        // MOUNTv3 NULL frames and crosses an RPC boundary at each end.
        const CALLS: u32 = 1_584;
        let input: Vec<_> = (1..=CALLS).flat_map(null_call).collect();
        assert_eq!(input.len(), CALLS as usize * 44);
        assert!(input.len() > 4096 + 64 * 1024);
        for slots in [1, 8, 64] {
            let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
            let control = Arc::new(NfsConnectionControl::new());
            let runtime = NfsConnectionRuntime {
                reader: FaultStream::new(input.clone(), None, None, None),
                writer: tokio::io::sink(),
                peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
                session: server.session.clone(),
                v4_session: server.v4_session.clone(),
                record_limit: DEFAULT_RECORD_LIMIT,
                max_in_flight: slots,
                hooks: NfsServerHooks::default(),
                reported: Arc::new(AtomicBool::new(false)),
                control: control.clone(),
            };
            let done = async {
                while server.session.stats().replies < u64::from(CALLS) {
                    tokio::task::yield_now().await;
                }
                control.stop();
            };
            let measured = PEAK_JOIN_SET.scope(std::cell::Cell::new(0), async {
                tokio::join!(serve_connection(runtime), done);
                PEAK_JOIN_SET.with(std::cell::Cell::get)
            });
            let peak = timeout(Duration::from_secs(10), measured)
                .await
                .expect("all pipelined calls must complete");
            let stats = server.session.stats();
            assert_eq!(stats.requests, u64::from(CALLS));
            assert_eq!(stats.replies, u64::from(CALLS));
            assert_eq!(stats.errors + stats.dropped, 0);
            assert!(
                peak > 0 && peak <= slots + 16,
                "{slots} slots kept {peak} workers"
            );
            server.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn stopping_precedes_an_already_ready_read_or_admission() {
        struct StopOnPoll(Arc<NfsConnectionControl>, bool);
        impl AsyncRead for StopOnPoll {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                output: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                assert!(self.1, "read after stop");
                self.1 = false;
                self.0.stop();
                output.put_slice(&null_call(5));
                Poll::Ready(Ok(()))
            }
        }

        for during_read in [false, true] {
            let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
            let control = Arc::new(NfsConnectionControl::new());
            if !during_read {
                control.stop();
            }
            let task = serve_connection(NfsConnectionRuntime {
                reader: StopOnPoll(control.clone(), during_read),
                writer: tokio::io::sink(),
                peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
                session: server.session.clone(),
                v4_session: server.v4_session.clone(),
                record_limit: DEFAULT_RECORD_LIMIT,
                max_in_flight: 1,
                hooks: NfsServerHooks::default(),
                reported: Arc::new(AtomicBool::new(false)),
                control,
            });
            timeout(Duration::from_secs(2), task).await.unwrap();
            assert_eq!(server.session.stats().requests, 0);
            server.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn connection_close_wakes_all_waiters_and_late_waiters() {
        let control = Arc::new(NfsConnectionControl::new());
        let waiters = (0..32)
            .map(|_| {
                let control = Arc::clone(&control);
                tokio::spawn(async move { control.wait().await })
            })
            .collect::<Vec<_>>();
        tokio::task::yield_now().await;
        control.finish();

        for waiter in waiters {
            timeout(Duration::from_secs(1), waiter)
                .await
                .expect("registered NFS close waiter wakes")
                .expect("NFS close waiter task succeeds");
        }
        timeout(Duration::from_secs(1), control.wait())
            .await
            .expect("late NFS close waiter sees completion");
    }

    #[tokio::test]
    async fn a_failed_accept_is_reported_and_the_listener_keeps_accepting() {
        let attempts = std::cell::Cell::new(0);
        let reported = std::cell::RefCell::new(Vec::new());
        let accepted = super::accept_next(
            || {
                attempts.set(attempts.get() + 1);
                let attempt = attempts.get();
                async move {
                    if attempt < 4 {
                        // EMFILE: the process is out of file descriptors.
                        Err(std::io::Error::from_raw_os_error(24))
                    } else {
                        Ok(attempt)
                    }
                }
            },
            |error| reported.borrow_mut().push(error.raw_os_error()),
        )
        .await;
        assert_eq!(accepted, 4);
        assert_eq!(*reported.borrow(), vec![Some(24); 3]);
    }

    #[tokio::test]
    async fn loopback_tcp_server_handles_rpc_without_native_mount() {
        let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
        let address = server.listen().await.unwrap();
        let mut stream = TcpStream::connect(address).await.unwrap();
        let call = encode_call(
            42,
            MOUNT_PROGRAM,
            MOUNT_V3,
            MOUNTPROC3_NULL,
            None,
            None,
            &[],
        );
        stream
            .write_all(&frame_record(&call).unwrap())
            .await
            .unwrap();
        let mut assembler = RecordAssembler::default();
        let mut buffer = [0_u8; 256];
        let count = stream.read(&mut buffer).await.unwrap();
        let records = assembler.push(&buffer[..count]).unwrap();
        assert_eq!(records.len(), 1);
        let (reply, results) = decode_reply(&records[0]).unwrap();
        assert_eq!(reply.xid, 42);
        assert_eq!(reply.accept_stat, Some(0));
        results.end("NULL reply").unwrap();
        assert_eq!(server.connections(), 1);
        let client = server.clients().unwrap().pop().expect("live NFS client");
        assert_eq!(client.id(), 1);
        assert_eq!(
            client.peer.as_deref().unwrap().split(':').next(),
            Some("127.0.0.1")
        );
        assert!(!client.is_closed());
        client.close().await.unwrap();
        assert!(client.is_closed());
        drop(stream);
        timeout(Duration::from_secs(1), async {
            while server.connections() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("connection task closes");
        assert!(server.clients().unwrap().is_empty());
        server.close().await.unwrap();
        assert_eq!(server.connections(), 0);
    }

    async fn interrupt_close(server: &NfsServer) {
        let mut close = std::pin::pin!(server.close());
        std::future::poll_fn(|cx| {
            assert!(close.as_mut().poll(cx).is_pending());
            assert!(server.closed.load(Ordering::Acquire));
            Poll::Ready(())
        })
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn interrupted_close_rejoins_the_accept_task_before_destroy() {
        timeout(Duration::from_secs(5), async {
            let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
            let address = server.listen().await.unwrap();
            let stream = TcpStream::connect(address).await.unwrap();
            while server.connections() == 0 {
                tokio::task::yield_now().await;
            }
            let client = server.clients().unwrap().pop().unwrap();

            // On one thread the accept task cannot acknowledge shutdown
            // during this poll. Retry immediately, with the client idle.
            interrupt_close(&server).await;
            assert_eq!(server.connections(), 1);
            assert!(!server.session().destroyed());
            server.close().await.unwrap();
            assert_eq!(server.connections(), 0);
            assert!(client.is_closed());
            assert!(server.session().destroyed());
            assert!(server.v4_session().destroyed());
            drop(stream);
            assert!(
                TcpStream::connect(address).await.is_err(),
                "listener still live"
            );
            let rebound = TcpListener::bind(address)
                .await
                .expect("listener address released");
            assert_eq!(rebound.local_addr().unwrap(), address);
        })
        .await
        .expect("retry drains listener and idle client");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn interrupted_close_keeps_an_already_handed_off_connection_set() {
        timeout(Duration::from_secs(5), async {
            let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
            let (release, held) = oneshot::channel();
            server
                .listen_lock
                .lock()
                .await
                .connections
                .spawn(async move {
                    held.await.unwrap();
                });
            // Simulate cancellation after the accept task returned its
            // set. A second close must still wait for that same task.
            interrupt_close(&server).await;
            interrupt_close(&server).await;
            assert!(!server.session().destroyed());
            assert!(!server.v4_session().destroyed());
            release.send(()).unwrap();
            server.close().await.unwrap();
            assert!(server.listen_lock.lock().await.connections.is_empty());
            assert!(server.session().destroyed());
        })
        .await
        .expect("retry joins handed-off connections");
    }

    /// Connections coming and going from many threads at once never lose
    /// an insert or resurrect a removed entry in the copy-on-write registry.
    #[test]
    fn client_registry_keeps_every_concurrent_insert_and_remove() {
        const THREADS: u64 = 8;
        const PER_THREAD: u64 = 200;
        let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
        let clients = Arc::clone(&server.clients);
        let connection = |id: u64| NfsConnection {
            session: server.session.clone(),
            v4_session: server.v4_session.clone(),
            peer: None,
            id,
            control: Arc::new(NfsConnectionControl::new()),
        };
        let barrier = std::sync::Barrier::new(THREADS as usize);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let clients = &clients;
                let barrier = &barrier;
                let connection = &connection;
                scope.spawn(move || {
                    barrier.wait();
                    for index in 0..PER_THREAD {
                        let id = thread * PER_THREAD + index;
                        insert_client(clients, connection(id));
                        assert!(clients.load().contains_key(&id));
                        // Odd ids end at once, as a refused peer does.
                        if id % 2 == 1 {
                            remove_client(clients, id);
                            assert!(!clients.load().contains_key(&id));
                        }
                    }
                });
            }
        });
        let mut ids = server
            .clients()
            .unwrap()
            .iter()
            .map(NfsConnection::id)
            .collect::<Vec<_>>();
        let expected = (0..THREADS * PER_THREAD)
            .filter(|id| id % 2 == 0)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, expected);
        // Removing an absent id leaves the same map in place.
        let before = clients.load_full();
        remove_client(&clients, u64::MAX);
        assert!(Arc::ptr_eq(&before, &clients.load_full()));
        // The accepted set and its count must change together, including
        // before spawning a serving task and when its guard is dropped.
        assert_eq!(server.connections(), expected.len());
        remove_client(&clients, 0);
        assert_eq!(server.connections(), expected.len() - 1);
        assert!(!clients.load().contains_key(&0));
        assert!(before.contains_key(&0));
    }

    /// Real connections opened and dropped concurrently are each listed
    /// while live and gone once their serving task ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_tcp_clients_are_all_listed_and_all_forgotten() {
        let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
        let address = server.listen().await.unwrap();
        let connects = (0..32)
            .map(|_| tokio::spawn(async move { TcpStream::connect(address).await.unwrap() }))
            .collect::<Vec<_>>();
        let mut streams = Vec::new();
        for connect in connects {
            streams.push(connect.await.unwrap());
        }
        timeout(Duration::from_secs(5), async {
            while server.clients().unwrap().len() != 32 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("every accepted client is listed");
        let ids = server
            .clients()
            .unwrap()
            .iter()
            .map(NfsConnection::id)
            .collect::<Vec<_>>();
        assert_eq!(ids, (1..=32).collect::<Vec<_>>());
        let kept = streams.split_off(16);
        // Drop half while as many again connect.
        let drops = streams
            .into_iter()
            .map(|stream| tokio::spawn(async move { drop(stream) }))
            .collect::<Vec<_>>();
        let connects = (0..16)
            .map(|_| tokio::spawn(async move { TcpStream::connect(address).await.unwrap() }))
            .collect::<Vec<_>>();
        let mut later = Vec::new();
        for connect in connects {
            later.push(connect.await.unwrap());
        }
        for dropped in drops {
            dropped.await.unwrap();
        }
        timeout(Duration::from_secs(5), async {
            loop {
                let clients = server.clients().unwrap();
                if clients.len() == 32 && clients.iter().filter(|c| c.id() > 32).count() == 16 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropped clients leave and new ones are listed");
        assert_eq!(server.connections(), 32);
        server.close().await.unwrap();
        assert!(server.clients().unwrap().is_empty());
        assert_eq!(server.connections(), 0);
        drop((kept, later));
    }

    #[derive(Clone)]
    struct FaultEvents {
        values: Arc<Mutex<Vec<NfsTransportError>>>,
        notify: Arc<Notify>,
    }

    impl FaultEvents {
        fn new() -> (Self, NfsServerHooks) {
            let values = Arc::new(Mutex::new(Vec::new()));
            let notify = Arc::new(Notify::new());
            let callback_values = Arc::clone(&values);
            let callback_notify = Arc::clone(&notify);
            let hooks = NfsServerHooks {
                on_transport_error: Some(Arc::new(move |error| {
                    callback_values
                        .lock()
                        .expect("NFS injected event lock")
                        .push(error);
                    callback_notify.notify_waiters();
                })),
                on_error: None,
            };
            (Self { values, notify }, hooks)
        }

        fn snapshot(&self) -> Vec<NfsTransportError> {
            self.values.lock().expect("NFS injected event lock").clone()
        }

        async fn wait_for(&self, count: usize) {
            timeout(Duration::from_secs(2), async {
                loop {
                    if self.snapshot().len() >= count {
                        return;
                    }
                    self.notify.notified().await;
                }
            })
            .await
            .expect("NFS injected transport hook callback");
        }
    }

    struct FaultStream {
        input: Vec<u8>,
        offset: usize,
        read_error: Option<io::ErrorKind>,
        write_error: Option<io::ErrorKind>,
        flush_error: Option<io::ErrorKind>,
    }

    impl FaultStream {
        fn new(
            input: Vec<u8>,
            read_error: Option<io::ErrorKind>,
            write_error: Option<io::ErrorKind>,
            flush_error: Option<io::ErrorKind>,
        ) -> Self {
            Self {
                input,
                offset: 0,
                read_error,
                write_error,
                flush_error,
            }
        }
    }

    impl AsyncRead for FaultStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let stream = self.get_mut();
            if let Some(kind) = stream.read_error {
                return Poll::Ready(Err(io::Error::new(kind, "injected read failure")));
            }
            if stream.offset == stream.input.len() {
                return Poll::Pending;
            }
            let count = (stream.input.len() - stream.offset).min(buffer.remaining());
            buffer.put_slice(&stream.input[stream.offset..stream.offset + count]);
            stream.offset += count;
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for FaultStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            let stream = self.get_mut();
            if let Some(kind) = stream.write_error {
                return Poll::Ready(Err(io::Error::new(kind, "injected write failure")));
            }
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let stream = self.get_mut();
            if let Some(kind) = stream.flush_error {
                return Poll::Ready(Err(io::Error::new(kind, "injected flush failure")));
            }
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn null_call(xid: u32) -> Vec<u8> {
        frame_record(&encode_call(
            xid,
            MOUNT_PROGRAM,
            MOUNT_V3,
            MOUNTPROC3_NULL,
            None,
            None,
            &[],
        ))
        .expect("frame injected NULL call")
    }

    fn runtime(
        stream: FaultStream,
        hooks: NfsServerHooks,
        max_in_flight: usize,
    ) -> NfsConnectionRuntime<ReadHalf<FaultStream>, WriteHalf<FaultStream>> {
        let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
        let (reader, writer) = tokio::io::split(stream);
        NfsConnectionRuntime {
            reader,
            writer,
            peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
            session: server.session.clone(),
            v4_session: server.v4_session.clone(),
            record_limit: DEFAULT_RECORD_LIMIT,
            max_in_flight,
            hooks,
            reported: Arc::new(AtomicBool::new(false)),
            control: Arc::new(NfsConnectionControl::new()),
        }
    }

    #[tokio::test]
    async fn a_worker_panic_wakes_an_idle_connection_without_another_record() {
        struct BrokenWriter(bool);
        impl AsyncWrite for BrokenWriter {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                _: &[u8],
            ) -> Poll<io::Result<usize>> {
                if !self.0 {
                    self.0 = true;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                panic!("injected asynchronous write panic")
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
        let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
        let (events, hooks) = FaultEvents::new();
        // A single complete call followed by Pending forever. This read
        // cannot wake the connection to notice a crashed worker.
        let task = tokio::spawn(serve_connection(NfsConnectionRuntime {
            reader: FaultStream::new(null_call(88), None, None, None),
            writer: BrokenWriter(false),
            peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
            session: server.session.clone(),
            v4_session: server.v4_session.clone(),
            record_limit: DEFAULT_RECORD_LIMIT,
            max_in_flight: 2,
            hooks,
            reported: Arc::new(AtomicBool::new(false)),
            control: Arc::new(NfsConnectionControl::new()),
        }));
        timeout(Duration::from_secs(2), task)
            .await
            .expect("idle connection observed worker panic")
            .expect("connection owner survived");
        let seen = events.snapshot();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].kind, NfsTransportErrorKind::Write);
        assert!(seen[0].message.contains("worker failed"));
        server.close().await.unwrap();
    }

    /// First suspend a write or flush so the panic happens in a worker.
    /// On grouped replies the reader polls once and hands off the same future.
    struct PanicOnResume {
        flushing: bool,
        suspended: bool,
    }

    impl PanicOnResume {
        fn fail<T>(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<T>> {
            assert!(!self.suspended, "injected resumed writer panic");
            self.suspended = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    impl AsyncWrite for PanicOnResume {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.flushing {
                Poll::Ready(Ok(bytes.len()))
            } else {
                self.fail(cx)
            }
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            if self.flushing {
                Poll::Ready(Ok(bytes.iter().map(|s| s.len()).sum()))
            } else {
                self.fail(cx)
            }
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.flushing {
                self.fail(cx)
            } else {
                Poll::Ready(Ok(()))
            }
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn resumed_writer_panic_stops_buffered_calls_before_releasing_their_slot() {
        for flushing in [false, true] {
            let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
            let (events, hooks) = FaultEvents::new();
            // The third call makes the reader wait for the second if it is
            // erroneously admitted. All three arrive in the same read.
            let input = [null_call(1), null_call(2), null_call(3)].concat();
            let runtime = NfsConnectionRuntime {
                reader: FaultStream::new(input, None, None, None),
                writer: PanicOnResume {
                    flushing,
                    suspended: false,
                },
                peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
                session: server.session.clone(),
                v4_session: server.v4_session.clone(),
                record_limit: DEFAULT_RECORD_LIMIT,
                max_in_flight: 1,
                hooks,
                reported: Arc::new(AtomicBool::new(false)),
                control: Arc::new(NfsConnectionControl::new()),
            };
            timeout(Duration::from_secs(2), serve_connection(runtime))
                .await
                .unwrap();
            assert_eq!(server.session.stats().requests, 1, "flush={flushing}");
            let seen = events.snapshot();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].kind, NfsTransportErrorKind::Write);
            assert!(seen[0].message.contains("injected resumed writer panic"));
            server.close().await.unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn resumed_writer_panic_closes_the_gate_before_dropping_a_ready_group() {
        for flushing in [false, true] {
            let (events, hooks) = FaultEvents::new();
            let writer = Arc::new(ReplyWriter::new(
                PanicOnResume {
                    flushing,
                    suspended: false,
                },
                3,
                hooks,
                Arc::new(AtomicBool::new(false)),
                "127.0.0.1".to_owned(),
                Arc::new(Notify::new()),
            ));
            let mut batch = Vec::new();
            for _ in 0..3 {
                let slot = writer.reserve().await.unwrap();
                batch.push(
                    slot.prepare(vec![1; 12], RequestTrace::new("nfs", "rpc"), String::new())
                        .unwrap(),
                );
            }
            let mut waiting = std::pin::pin!(writer.reserve());
            assert!(
                std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            let mut first = FirstPoll(None);
            let owner = writer.clone();
            first.set(async move { owner.enqueue(Submission::Batch(&mut batch)).await });
            let mut workers = JoinSet::new();
            assert!(
                first
                    .dispatch(&mut workers, |send| send)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(workers.len(), 1);
            assert!(
                timeout(Duration::from_secs(2), waiting)
                    .await
                    .unwrap()
                    .is_err(),
                "flush={flushing}"
            );
            timeout(Duration::from_secs(2), workers.join_next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(writer.permits.is_closed());
            assert_eq!(writer.permits.available_permits(), 3);
            assert!(writer.queue.upgrade().is_none());
            let seen = events.snapshot();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].kind, NfsTransportErrorKind::Write);
        }
    }

    #[tokio::test]
    async fn injected_read_error_reports_once() {
        let (events, hooks) = FaultEvents::new();
        timeout(
            Duration::from_secs(2),
            serve_connection(runtime(
                FaultStream::new(Vec::new(), Some(io::ErrorKind::Other), None, None),
                hooks,
                1,
            )),
        )
        .await
        .expect("injected NFS read failure returns");
        events.wait_for(1).await;
        let observed = events.snapshot();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, NfsTransportErrorKind::Read);
    }

    #[tokio::test]
    async fn injected_write_and_flush_errors_report_once() {
        for (write_error, flush_error) in [
            (Some(io::ErrorKind::Other), None),
            (None, Some(io::ErrorKind::Other)),
        ] {
            let (events, hooks) = FaultEvents::new();
            timeout(
                Duration::from_secs(2),
                serve_connection(runtime(
                    FaultStream::new(null_call(1), None, write_error, flush_error),
                    hooks,
                    1,
                )),
            )
            .await
            .expect("injected NFS write failure returns");
            events.wait_for(1).await;
            let observed = events.snapshot();
            assert_eq!(observed.len(), 1);
            assert_eq!(observed[0].kind, NfsTransportErrorKind::Write);
        }
    }

    #[tokio::test]
    async fn expected_connection_reset_is_silent_on_read_write_and_flush() {
        for (input, read_error, write_error, flush_error) in [
            (Vec::new(), Some(io::ErrorKind::ConnectionReset), None, None),
            (
                null_call(1),
                None,
                Some(io::ErrorKind::ConnectionReset),
                None,
            ),
            (
                null_call(1),
                None,
                None,
                Some(io::ErrorKind::ConnectionReset),
            ),
        ] {
            let (events, hooks) = FaultEvents::new();
            timeout(
                Duration::from_secs(2),
                serve_connection(runtime(
                    FaultStream::new(input, read_error, write_error, flush_error),
                    hooks,
                    1,
                )),
            )
            .await
            .expect("expected NFS reset returns");
            assert!(events.snapshot().is_empty());
        }
    }

    #[tokio::test]
    async fn broken_pipe_write_is_reported_per_upstream_semantics() {
        let (events, hooks) = FaultEvents::new();
        timeout(
            Duration::from_secs(2),
            serve_connection(runtime(
                FaultStream::new(null_call(1), None, Some(io::ErrorKind::BrokenPipe), None),
                hooks,
                1,
            )),
        )
        .await
        .expect("NFS broken-pipe write returns");
        events.wait_for(1).await;
        let observed = events.snapshot();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].kind, NfsTransportErrorKind::Write);
    }

    #[tokio::test]
    async fn a_failed_write_or_flush_closes_admission_before_the_error_hook() {
        for (write_error, flush_error) in [
            (Some(io::ErrorKind::Other), None),
            (None, Some(io::ErrorKind::Other)),
        ] {
            // A blocking hook can occupy a worker while the reader runs on
            // another. Observe the admission state exactly at hook entry.
            let gate = Arc::new(OnceLock::<Arc<Semaphore>>::new());
            let closed = Arc::new(AtomicBool::new(false));
            let observe = gate.clone();
            let result = closed.clone();
            let hooks = NfsServerHooks {
                on_transport_error: Some(Arc::new(move |event| {
                    assert_eq!(event.kind, NfsTransportErrorKind::Write);
                    result.store(observe.get().unwrap().is_closed(), Ordering::Release);
                })),
                on_error: None,
            };
            let replies = Arc::new(ReplyWriter::new(
                FaultStream::new(Vec::new(), None, write_error, flush_error),
                1,
                hooks,
                Arc::new(AtomicBool::new(false)),
                "127.0.0.1".to_owned(),
                Arc::new(Notify::new()),
            ));
            gate.set(replies.permits.clone()).unwrap();
            let held = replies.reserve().await.unwrap();
            let mut waiting = std::pin::pin!(replies.reserve());
            let first = std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await;
            assert!(first.is_pending());
            held.send(vec![0; 8], RequestTrace::new("nfs", "rpc"), String::new())
                .await;
            assert!(closed.load(Ordering::Acquire));
            assert!(
                timeout(Duration::from_secs(1), waiting)
                    .await
                    .unwrap()
                    .is_err()
            );
            assert!(replies.reserve().await.is_err());
        }
    }

    #[tokio::test]
    async fn failed_reply_never_admits_a_waiting_rpc_or_reports_a_second_error() {
        for error in [io::ErrorKind::ConnectionReset, io::ErrorKind::Other] {
            let (events, hooks) = FaultEvents::new();
            let mut input = null_call(1);
            input.extend(null_call(2));
            let connection = runtime(FaultStream::new(input, None, None, Some(error)), hooks, 1);
            let session = connection.session.clone();
            timeout(Duration::from_secs(2), serve_connection(connection))
                .await
                .unwrap();
            assert_eq!(session.stats().requests, 1);
            let seen = events.snapshot();
            if error == io::ErrorKind::ConnectionReset {
                assert!(seen.is_empty());
            } else {
                assert_eq!(seen.len(), 1);
                assert_eq!(seen[0].kind, NfsTransportErrorKind::Write);
            }
        }
    }

    #[tokio::test]
    async fn concurrent_response_failures_report_once() {
        let (events, hooks) = FaultEvents::new();
        let mut input = null_call(1);
        input.extend_from_slice(&null_call(2));
        timeout(
            Duration::from_secs(2),
            serve_connection(runtime(
                FaultStream::new(input, None, Some(io::ErrorKind::Other), None),
                hooks,
                2,
            )),
        )
        .await
        .expect("concurrent NFS write failures return");
        events.wait_for(1).await;
        assert_eq!(events.snapshot().len(), 1);
    }

    /// A writer that accepts a few bytes at a time, across buffer
    /// boundaries, and is sometimes not ready: any two frames written
    /// without exclusion, or a frame resumed at the wrong offset, would show
    /// in the bytes it collects.
    struct ChoppyWriter {
        written: Arc<Mutex<Vec<u8>>>,
        calls: usize,
    }

    impl ChoppyWriter {
        fn accept(&mut self, cx: &mut Context<'_>, buffers: &[&[u8]]) -> Poll<io::Result<usize>> {
            self.calls += 1;
            if self.calls.is_multiple_of(5) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let mut budget = 1 + (self.calls * 37) % 301;
            let mut total = 0;
            let mut written = self.written.lock().expect("choppy writer lock");
            for buffer in buffers {
                let count = buffer.len().min(budget);
                written.extend_from_slice(&buffer[..count]);
                total += count;
                budget -= count;
                if budget == 0 {
                    break;
                }
            }
            Poll::Ready(Ok(total))
        }
    }

    impl AsyncWrite for ChoppyWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.get_mut().accept(cx, &[buffer])
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffers: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let buffers = buffers.iter().map(|buffer| &**buffer).collect::<Vec<_>>();
            self.get_mut().accept(cx, &buffers)
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    mod replies;

    #[tokio::test]
    async fn cancelling_a_blocked_writer_releases_all_queued_reply_slots() {
        let (writer, mut peer) = tokio::io::duplex(1);
        let replies = Arc::new(ReplyWriter::new(
            writer,
            2,
            NfsServerHooks::default(),
            Arc::new(AtomicBool::new(false)),
            "127.0.0.1".to_owned(),
            Arc::new(Notify::new()),
        ));
        let send = |permit: ReplyPermit<tokio::io::DuplexStream>| {
            permit.send(vec![1; 128], RequestTrace::new("nfs", "rpc"), String::new())
        };
        let first = tokio::spawn(send(replies.reserve().await.unwrap()));
        let wait = Duration::from_secs(2);
        timeout(wait, peer.read_u8()).await.unwrap().unwrap();
        // One active writer and one frame left in its queue fill both slots.
        timeout(wait, send(replies.reserve().await.unwrap()))
            .await
            .unwrap();
        assert_eq!(replies.permits.available_permits(), 0);
        assert_eq!(replies.pending.load(Ordering::Acquire), 2);
        assert!(replies.permits.try_acquire().is_err());
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(replies.queue.upgrade().is_none());
        assert_eq!(replies.permits.available_permits(), 2);
        // A late worker that missed shutdown must release its slot too.
        timeout(wait, send(replies.reserve().await.unwrap()))
            .await
            .unwrap();
        assert_eq!(replies.permits.available_permits(), 2);
    }

    /// Many calls hand replies to one connection's writer at once. Every
    /// frame reaches the socket whole and exactly once, and none is left
    /// queued when the last call returns: a call that finds another one
    /// writing leaves its reply behind, and the writing call must pick it
    /// up however the two interleave.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_replies_are_written_whole_and_none_is_stranded() {
        const TASKS: u32 = 8;
        const PER_TASK: u32 = 1_500;
        const IN_FLIGHT: usize = 24;
        for _ in 0..4 {
            let written = Arc::new(Mutex::new(Vec::new()));
            let (events, hooks) = FaultEvents::new();
            let replies = Arc::new(ReplyWriter::new(
                ChoppyWriter {
                    written: Arc::clone(&written),
                    calls: 0,
                },
                IN_FLIGHT,
                hooks,
                Arc::new(AtomicBool::new(false)),
                "127.0.0.1".to_owned(),
                Arc::new(Notify::new()),
            ));
            let tasks = (0..TASKS)
                .map(|task| {
                    let replies = Arc::clone(&replies);
                    tokio::spawn(async move {
                        for sequence in 0..PER_TASK {
                            let id = task * PER_TASK + sequence;
                            // The body repeats the id, so a frame cut by
                            // another is not mistaken for a whole one.
                            let words = 1 + (id as usize * 7) % 190;
                            let body = id.to_be_bytes().repeat(words);
                            replies
                                .reserve()
                                .await
                                .unwrap()
                                .send(body, RequestTrace::new("nfs", "rpc"), String::new())
                                .await;
                            if sequence % 64 == 0 {
                                tokio::task::yield_now().await;
                            }
                        }
                    })
                })
                .collect::<Vec<_>>();
            for task in tasks {
                timeout(Duration::from_secs(30), task)
                    .await
                    .expect("reply senders finish")
                    .unwrap();
            }
            // No call is running any more, so nothing may still be queued
            // and every in-flight slot must be free again.
            assert_eq!(replies.permits.available_permits(), IN_FLIGHT);
            assert_eq!(replies.pending.load(Ordering::Acquire), 0);
            assert!(replies.idle.load().is_some(), "the socket was put back");
            let written = written.lock().unwrap();
            let mut seen = vec![false; (TASKS * PER_TASK) as usize];
            for record in RecordAssembler::new(DEFAULT_RECORD_LIMIT)
                .push(&written)
                .expect("written bytes are whole record frames")
            {
                let id = u32::from_be_bytes(record[..4].try_into().unwrap());
                assert_eq!(record.len(), 4 * (1 + (id as usize * 7) % 190));
                assert!(record.chunks(4).all(|word| word == id.to_be_bytes()));
                assert!(
                    !std::mem::replace(&mut seen[id as usize], true),
                    "duplicate"
                );
            }
            assert!(seen.iter().all(|seen| *seen), "a reply was never written");
            assert!(events.snapshot().is_empty());
        }
    }

    /// The same through the connection loop: pipelined calls with replies
    /// of two sizes, answered concurrently over a writer that takes a few
    /// bytes at a time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pipelined_calls_get_whole_replies_through_a_choppy_socket() {
        const CALLS: u32 = 600;
        let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
        let mut input = Vec::new();
        for xid in 1..=CALLS {
            if xid % 3 == 0 {
                input.extend(
                    frame_record(&encode_call(
                        xid,
                        MOUNT_PROGRAM,
                        MOUNT_V3,
                        crate::constants::MOUNTPROC3_MNT,
                        None,
                        None,
                        &crate::xdr::encode_xdr(|writer| writer.string("/")),
                    ))
                    .unwrap(),
                );
            } else {
                input.extend(null_call(xid));
            }
        }
        let written = Arc::new(Mutex::new(Vec::new()));
        let control = Arc::new(NfsConnectionControl::new());
        let (events, hooks) = FaultEvents::new();
        let task = tokio::spawn(serve_connection(NfsConnectionRuntime {
            reader: FaultStream::new(input, None, None, None),
            writer: ChoppyWriter {
                written: Arc::clone(&written),
                calls: 0,
            },
            peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
            session: server.session.clone(),
            v4_session: server.v4_session.clone(),
            record_limit: DEFAULT_RECORD_LIMIT,
            max_in_flight: 16,
            hooks,
            reported: Arc::new(AtomicBool::new(false)),
            control: Arc::clone(&control),
        }));
        let replies = timeout(Duration::from_secs(30), async {
            loop {
                let records = RecordAssembler::new(DEFAULT_RECORD_LIMIT)
                    .push(&written.lock().unwrap())
                    .expect("replies are whole record frames");
                if records.len() == CALLS as usize {
                    return records;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("every pipelined call is answered");
        let mut sizes = std::collections::HashMap::new();
        let mut xids = std::collections::HashSet::new();
        for record in &replies {
            let (reply, _) = decode_reply(record).expect("decode reply");
            assert_eq!(reply.accept_stat, Some(0));
            assert!(xids.insert(reply.xid), "duplicate reply");
            let size = sizes.entry(reply.xid % 3 == 0).or_insert(record.len());
            assert_eq!(*size, record.len(), "replies of one kind have one size");
        }
        assert_eq!(xids.len(), CALLS as usize);
        assert_ne!(sizes[&true], sizes[&false]);
        control.stop();
        timeout(Duration::from_secs(5), task)
            .await
            .expect("connection stops")
            .unwrap();
        assert!(events.snapshot().is_empty());
    }

    #[tokio::test]
    async fn close_cancels_a_backpressured_reply_and_queued_request() {
        let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
        let (mut request_writer, request_reader) = tokio::io::duplex(1024);
        let (reply_writer, mut reply_reader) = tokio::io::duplex(16);
        let control = Arc::new(NfsConnectionControl::new());
        let (events, hooks) = FaultEvents::new();
        let task = tokio::spawn(serve_connection(NfsConnectionRuntime {
            reader: request_reader,
            writer: reply_writer,
            peer: SocketAddr::from(([127, 0, 0, 1], 12345)),
            session: server.session.clone(),
            v4_session: server.v4_session.clone(),
            record_limit: DEFAULT_RECORD_LIMIT,
            max_in_flight: 1,
            hooks,
            reported: Arc::new(AtomicBool::new(false)),
            control: Arc::clone(&control),
        }));

        let mut requests = null_call(1);
        requests.extend_from_slice(&null_call(2));
        request_writer
            .write_all(&requests)
            .await
            .expect("write both pipelined calls");
        timeout(Duration::from_secs(2), async {
            while server.session().stats().replies < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first RPC reaches reply writer");
        assert_eq!(server.session().stats().requests, 1);

        // The peer deliberately does not read its 16-byte reply buffer. The
        // first worker holds the only permit while write_all is pending, so
        // the second framed RPC must remain undispatched.
        assert!(
            timeout(Duration::from_millis(100), async {
                while server.session().stats().requests < 2 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_err(),
            "backpressured reply must retain the in-flight slot"
        );

        control.stop();
        timeout(Duration::from_secs(2), task)
            .await
            .expect("NFS connection closes despite stalled write")
            .expect("NFS connection task succeeds");
        let mut partial_reply = Vec::new();
        timeout(
            Duration::from_secs(2),
            reply_reader.read_to_end(&mut partial_reply),
        )
        .await
        .expect("canceled writer closes reply stream")
        .expect("read partial NFS reply");
        assert_eq!(partial_reply.len(), 16, "reply writer filled its buffer");
        assert_eq!(server.session().stats().requests, 1);
        assert!(events.snapshot().is_empty(), "close is not a write error");
    }

    // ---- listen_lock ------------------------------------------------------

    /// `listen` has no await between finding no address and storing the one
    /// it bound, so two calls only meet inside it on real threads.
    #[test]
    fn concurrent_listens_from_real_threads_bind_one_listener() {
        const ROUNDS: usize = if cfg!(windows) { 20 } else { 200 };
        const CALLERS: usize = 4;
        for round in 0..ROUNDS {
            let server = NfsServer::new(MemoryFs::empty(), NfsServerOptions::default());
            let barrier = std::sync::Barrier::new(CALLERS);
            let addresses = std::thread::scope(|scope| {
                let callers = (0..CALLERS)
                    .map(|_| {
                        scope.spawn(|| {
                            let runtime = tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .expect("test runtime");
                            barrier.wait();
                            runtime.block_on(server.listen()).expect("listen")
                        })
                    })
                    .collect::<Vec<_>>();
                callers
                    .into_iter()
                    .map(|caller| caller.join().expect("listen caller"))
                    .collect::<Vec<_>>()
            });
            let address = server.local_addr().expect("listening address");
            assert!(
                addresses.iter().all(|returned| *returned == address),
                "round {round}: a caller was given a listener the server does not own: \
                 {addresses:?}, server at {address}"
            );
        }
    }

    /// A file whose READ never answers and, once cancelled, does not let go
    /// until the test says so, as a backend stuck in a blocking call does
    /// not. Its connection lasts until a close stops waiting for it.
    struct HeldReadDriver {
        backing: MemoryFs,
        entered: Arc<Notify>,
        release: Arc<Mutex<std::sync::mpsc::Receiver<()>>>,
    }

    struct HeldReadHandle {
        inner: Arc<dyn mount_rs_core::FileHandle>,
        entered: Arc<Notify>,
        release: Arc<Mutex<std::sync::mpsc::Receiver<()>>>,
    }

    struct HeldUntilReleased(Arc<Mutex<std::sync::mpsc::Receiver<()>>>);

    impl Drop for HeldUntilReleased {
        fn drop(&mut self) {
            // Returns when the test sends, or drops its sender.
            let _ = self.0.lock().unwrap().recv();
        }
    }

    #[async_trait::async_trait]
    impl mount_rs_core::FileHandle for HeldReadHandle {
        async fn read(
            &self,
            _buffer: &mut [u8],
            _position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            let _held = HeldUntilReleased(Arc::clone(&self.release));
            self.entered.notify_one();
            std::future::pending().await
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

        async fn close(&self) -> mount_rs_core::Result<()> {
            self.inner.close().await
        }
    }

    #[async_trait::async_trait]
    impl mount_rs_core::FsDriver for HeldReadDriver {
        fn capabilities(&self) -> mount_rs_core::Capabilities {
            self.backing.capabilities()
        }

        async fn stat(&self, path: &str) -> mount_rs_core::Result<mount_rs_core::Stats> {
            self.backing.stat(path).await
        }

        async fn lstat(&self, path: &str) -> mount_rs_core::Result<mount_rs_core::Stats> {
            self.backing.lstat(path).await
        }

        async fn readdir(&self, path: &str) -> mount_rs_core::Result<Vec<mount_rs_core::DirEntry>> {
            self.backing.readdir(path).await
        }

        async fn open(
            &self,
            path: &str,
            flags: &str,
            mode: u32,
        ) -> mount_rs_core::Result<Arc<dyn mount_rs_core::FileHandle>> {
            Ok(Arc::new(HeldReadHandle {
                inner: self.backing.open(path, flags, mode).await?,
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
            }))
        }

        async fn open_flags(
            &self,
            path: &str,
            flags: mount_rs_core::OpenFlags,
            mode: u32,
        ) -> mount_rs_core::Result<Arc<dyn mount_rs_core::FileHandle>> {
            Ok(Arc::new(HeldReadHandle {
                inner: self.backing.open_flags(path, flags, mode).await?,
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
            }))
        }
    }

    /// The first close is draining a connection whose READ is still in the
    /// backend. READ holds no path lock, so nothing but `listen_lock` keeps
    /// a second close from destroying the session under it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_second_close_waits_for_the_first_to_drain_its_connections() {
        let backing = MemoryFs::empty();
        let file = backing.open("/file", "w+", 0o666).await.unwrap();
        file.close().await.unwrap();
        let stats = mount_rs_core::FsDriver::stat(&backing, "/file")
            .await
            .unwrap();
        let entered = Arc::new(Notify::new());
        let (release, held) = std::sync::mpsc::channel();
        let server = Arc::new(NfsServer::new(
            HeldReadDriver {
                backing,
                entered: Arc::clone(&entered),
                release: Arc::new(Mutex::new(held)),
            },
            NfsServerOptions::default(),
        ));
        let handles = &server.session().handles;
        let file = handles.encode(&handles.bind("/file", &stats));
        let address = server.listen().await.unwrap();
        let mut stream = TcpStream::connect(address).await.unwrap();
        let read = encode_call(
            7,
            crate::constants::NFS_PROGRAM,
            crate::constants::NFS_V3,
            crate::constants::NFSPROC3_READ,
            None,
            None,
            &crate::xdr::encode_xdr(|writer| {
                crate::protocol::write_read_args(
                    writer,
                    &crate::protocol::Read3args {
                        file,
                        offset: 0,
                        count: 16,
                    },
                );
            }),
        );
        stream
            .write_all(&frame_record(&read).unwrap())
            .await
            .unwrap();
        timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("READ reaches the backend");

        let first = tokio::spawn({
            let server = Arc::clone(&server);
            async move { server.close().await }
        });
        // `closed` is set by a close that has its turn.
        timeout(Duration::from_secs(5), async {
            while !server.closed.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the first close starts");
        let second = tokio::spawn({
            let server = Arc::clone(&server);
            async move { server.close().await }
        });
        // The held READ keeps the connection alive until the first close
        // gives up on draining it. A second close that did not wait
        // reaches the session at once, well inside that time.
        let mut live_when_destroyed = None;
        while !first.is_finished() && live_when_destroyed.is_none() {
            if server.session().destroyed() {
                live_when_destroyed = Some(server.connections());
            }
            tokio::task::yield_now().await;
        }
        release.send(()).unwrap();
        assert!(
            live_when_destroyed.is_none_or(|live| live == 0),
            "a second close destroyed the session while the first was still draining \
             {live_when_destroyed:?} connection(s)"
        );
        first.await.expect("first close task").expect("first close");
        second
            .await
            .expect("second close task")
            .expect("second close");
        assert_eq!(server.connections(), 0);
    }
}
