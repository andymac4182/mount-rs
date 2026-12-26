//! The registry's connection to the primary of a Redis Sentinel deployment.
//!
//! Sentinels are asked which server is the primary of a named service; the
//! named server is connected to and must itself report the `master` role
//! before any registry command is sent to it. Commands only ever go to that
//! connection, so a replica is never read or written.
//!
//! The primary is looked up again when its connection drops, when it
//! answers `READONLY` or `MASTERDOWN` (it was demoted), when three commands
//! in a row go unanswered, and when a periodic check finds that the
//! sentinels name another server or that the connected one no longer
//! reports `master`. The check runs about once a second while commands are
//! sent; a command sent after more than two seconds without one waits up to
//! half a second for a new check first, so a connection left idle while its
//! server was cut off or demoted is not trusted once more. A command that
//! fails this way is not replayed: the caller sees the failure and
//! reconciles, as after any Redis outage.
//!
//! Redis replication is asynchronous, so the server a failover promotes can
//! lack the last writes its predecessor acknowledged, and can still hold
//! records its predecessor had already replaced or deleted. See
//! `docs/serve-http-failover.md` for what the registry's callers do then.
use arc_swap::{ArcSwap, ArcSwapOption};
use redis::aio::MultiplexedConnection;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;

/// Builds the client for the primary a sentinel named, from its host and
/// port. The caller decides TLS, credentials and whether the address is one
/// it is willing to connect to. The error text is reported as given.
pub type PrimaryClientFactory =
    Arc<dyn Fn(&str, u16) -> Result<redis::Client, String> + Send + Sync>;

/// Why no primary could be connected to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SentinelError {
    /// No sentinel named a primary for the service: none answered, or none
    /// monitors a service of that name. `detail` is the last failure.
    NoPrimaryNamed { detail: String },
    /// A sentinel named this address, which could not be connected to or
    /// did not answer.
    PrimaryUnreachable { address: String, detail: String },
    /// A sentinel named this address, but the server there does not report
    /// the `master` role (a failover is in progress, or the sentinel is out
    /// of date).
    NotPrimary { address: String },
}
impl std::fmt::Display for SentinelError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoPrimaryNamed { detail } => {
                write!(formatter, "no sentinel named a primary: {detail}")
            }
            Self::PrimaryUnreachable { address, detail } => write!(
                formatter,
                "the primary {address} named by a sentinel is unreachable: {detail}"
            ),
            Self::NotPrimary { address } => write!(
                formatter,
                "the server {address} named by a sentinel does not report the master role"
            ),
        }
    }
}
impl std::error::Error for SentinelError {}

struct SentinelNode {
    client: redis::Client,
    /// Kept between lookups; dropped when a command on it fails.
    connection: ArcSwapOption<MultiplexedConnection>,
}

struct Source {
    sentinels: Vec<SentinelNode>,
    service: String,
    primary: PrimaryClientFactory,
    connect_timeout: Duration,
    /// The sentinel that answered last; asked first next time.
    preferred: AtomicUsize,
}

/// A Sentinel-monitored service: the sentinels to ask, the service name and
/// how to connect to the server they name.
#[derive(Clone)]
pub struct SentinelPrimary {
    source: Arc<Source>,
}

/// A checked connection to the current primary.
pub struct ResolvedPrimary {
    /// `host:port` as the sentinel reported it.
    pub address: String,
    pub connection: MultiplexedConnection,
}

fn display_address(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

impl SentinelPrimary {
    /// `sentinels` are clients for the sentinel processes themselves, with
    /// whatever TLS and credentials those need. `connect_timeout` bounds
    /// each connection attempt and each lookup command separately. Nothing
    /// is connected here.
    ///
    /// Returns `None` for an empty sentinel list, an empty or oversized
    /// service name, or a timeout outside 10 ms to 30 s.
    pub fn new(
        sentinels: Vec<redis::Client>,
        service: String,
        primary: PrimaryClientFactory,
        connect_timeout: Duration,
    ) -> Option<Self> {
        if sentinels.is_empty()
            || sentinels.len() > 64
            || service.is_empty()
            || service.len() > 256
            || connect_timeout < Duration::from_millis(10)
            || connect_timeout > Duration::from_secs(30)
        {
            return None;
        }
        Some(Self {
            source: Arc::new(Source {
                sentinels: sentinels
                    .into_iter()
                    .map(|client| SentinelNode {
                        client,
                        connection: ArcSwapOption::empty(),
                    })
                    .collect(),
                service,
                primary,
                connect_timeout,
                preferred: AtomicUsize::new(0),
            }),
        })
    }

    async fn bounded<T>(
        &self,
        future: impl Future<Output = redis::RedisResult<T>>,
    ) -> Result<T, String> {
        match tokio::time::timeout(self.source.connect_timeout, future).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("timed out".to_owned()),
        }
    }

    fn connection_config(&self) -> redis::AsyncConnectionConfig {
        redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Some(self.source.connect_timeout))
    }

    /// Ask one sentinel for the primary's address. `Ok(None)` means it
    /// answered and does not know the service.
    async fn ask(&self, index: usize) -> Result<Option<(String, u16)>, String> {
        let node = &self.source.sentinels[index];
        let generation = match node.connection.load_full() {
            Some(connection) => connection,
            None => {
                let config = self.connection_config();
                let connection = self
                    .bounded(
                        node.client
                            .get_multiplexed_async_connection_with_config(&config),
                    )
                    .await?;
                // A concurrent lookup may have filled the slot while we dialled.
                let candidate = Arc::new(connection);
                let previous = node
                    .connection
                    .compare_and_swap(&None::<Arc<MultiplexedConnection>>, Some(candidate.clone()));
                previous.as_ref().cloned().unwrap_or(candidate)
            }
        };
        let mut connection = (*generation).clone();
        let mut command = redis::cmd("SENTINEL");
        command
            .arg("GET-MASTER-ADDR-BY-NAME")
            .arg(&self.source.service);
        let reply = self
            .bounded(command.query_async::<Option<(String, String)>>(&mut connection))
            .await;
        match reply {
            Ok(None) => Ok(None),
            Ok(Some((host, port))) => match port.parse::<u16>() {
                Ok(port) if port != 0 && !host.is_empty() => Ok(Some((host, port))),
                _ => Err("the sentinel returned an invalid address".to_owned()),
            },
            Err(error) => {
                // Another caller may already have replaced the failed socket.
                drop(node.connection.compare_and_swap(&generation, None));
                Err(error)
            }
        }
    }

    /// The address the sentinels currently name, from the first one that
    /// answers, starting with the one that answered last.
    pub async fn primary_address(&self) -> Result<(String, u16), SentinelError> {
        self.named().await.map(|(_, address)| address)
    }

    async fn named(&self) -> Result<(usize, (String, u16)), SentinelError> {
        self.named_from(self.source.preferred.load(Ordering::Relaxed), 0)
            .await
    }

    /// Ask the sentinels in order from `start`, skipping the first `skip`.
    async fn named_from(
        &self,
        start: usize,
        skip: usize,
    ) -> Result<(usize, (String, u16)), SentinelError> {
        let count = self.source.sentinels.len();
        let mut detail = None;
        for offset in skip..count {
            let index = (start + offset) % count;
            match self.ask(index).await {
                Ok(Some(address)) => return Ok((offset, address)),
                Ok(None) => {
                    detail = Some(format!(
                        "sentinel {} does not monitor a service named {:?}",
                        index + 1,
                        self.source.service
                    ));
                }
                Err(error) => detail = Some(format!("sentinel {}: {error}", index + 1)),
            }
        }
        Err(SentinelError::NoPrimaryNamed {
            detail: detail.unwrap_or_else(|| "every sentinel has been tried".to_owned()),
        })
    }

    /// Connect to `host:port` and require it to report the `master` role.
    async fn connect_primary(
        &self,
        host: &str,
        port: u16,
    ) -> Result<MultiplexedConnection, SentinelError> {
        let address = display_address(host, port);
        let unreachable = |detail: String| SentinelError::PrimaryUnreachable {
            address: address.clone(),
            detail,
        };
        let client = (self.source.primary)(host, port).map_err(unreachable)?;
        let config = self.connection_config();
        let mut connection = self
            .bounded(client.get_multiplexed_async_connection_with_config(&config))
            .await
            .map_err(unreachable)?;
        if self
            .bounded(is_primary(&mut connection))
            .await
            .map_err(unreachable)?
        {
            Ok(connection)
        } else {
            Err(SentinelError::NotPrimary { address })
        }
    }

    /// Find the primary and connect to it. Each sentinel is asked in turn
    /// until one names a server that is reachable and reports `master`.
    pub async fn resolve(&self) -> Result<ResolvedPrimary, SentinelError> {
        let count = self.source.sentinels.len();
        let start = self.source.preferred.load(Ordering::Relaxed);
        let mut skip = 0;
        let mut primary_error = None;
        loop {
            let (offset, (host, port)) = match self.named_from(start, skip).await {
                Ok(named) => named,
                // A named server that failed says more than the sentinels
                // that named nothing after it.
                Err(error) => return Err(primary_error.unwrap_or(error)),
            };
            match self.connect_primary(&host, port).await {
                Ok(connection) => {
                    self.source
                        .preferred
                        .store((start + offset) % count, Ordering::Relaxed);
                    return Ok(ResolvedPrimary {
                        address: display_address(&host, port),
                        connection,
                    });
                }
                Err(error) => primary_error = Some(error),
            }
            skip = offset + 1;
        }
    }
}

/// Whether the connected server reports the `master` role.
async fn is_primary(connection: &mut MultiplexedConnection) -> redis::RedisResult<bool> {
    let role: redis::Value = redis::cmd("ROLE").query_async(connection).await?;
    let name = match &role {
        redis::Value::Array(items) => match items.first() {
            Some(redis::Value::BulkString(name)) => name.as_slice(),
            Some(redis::Value::SimpleString(name)) => name.as_bytes(),
            _ => &[],
        },
        _ => &[],
    };
    Ok(name == b"master")
}

/// Consecutive unanswered commands after which the primary is looked up again.
const UNANSWERED_BEFORE_RESOLVE: u32 = 3;
/// How often a connection in use is checked against the sentinels.
const VERIFY_INTERVAL: Duration = Duration::from_secs(1);
/// A command sent this long after the last check began waits for a new
/// check before it is sent, so that a connection left idle while its
/// server was cut off or demoted is not used once more on trust.
const CHECK_OVERDUE_AFTER: Duration = Duration::from_secs(2);
/// The longest such a command waits for that check. A check that cannot
/// reach a sentinel in time is no evidence: the command is then sent on
/// the connection it has, and the check goes on without it.
const OVERDUE_CHECK_WAIT: Duration = Duration::from_millis(500);
/// The pause after a lookup that found no primary, before the next may start.
const FAILED_RESOLVE_PAUSE: Duration = Duration::from_millis(200);

// A single update publishes both the start time and the kind of check.
// A replacement connection has its own clock and its own waiters.
const PERIODIC: u64 = 1 << 62;
const OVERDUE: u64 = 1 << 63;
const CHECK_MS: u64 = !(PERIODIC | OVERDUE);

struct Generation {
    address: String,
    connection: MultiplexedConnection,
    unanswered: AtomicU32,
    /// Milliseconds after Shared::started, plus a flag while a check runs.
    check: AtomicU64,
    checked: tokio::sync::Notify,
}

struct Shared {
    primary: SentinelPrimary,
    current: ArcSwapOption<Generation>,
    /// One lookup at a time, in its own task: a caller's deadline must not
    /// cancel a lookup that the next caller would only have to start again.
    resolving: AtomicBool,
    started: Instant,
    /// Signalled when a lookup ends, whatever it found.
    resolved: tokio::sync::Notify,
    /// The last lookup failure, for the caller that waited on it.
    last_error: ArcSwap<String>,
    /// Lookups that ended with a new connection, for observation.
    connections: AtomicU64,
}

/// Sends registry commands to the current primary and finds the new one
/// after a failover.
#[derive(Clone)]
pub(crate) struct SentinelManager {
    shared: Arc<Shared>,
}

fn no_primary(detail: &str) -> redis::RedisError {
    redis::RedisError::from(std::io::Error::new(
        std::io::ErrorKind::NotConnected,
        format!("no Redis primary is connected: {detail}"),
    ))
}

/// Whether a failed command shows that the connection is no longer one to
/// the primary: it is gone, or the server refuses writes because it is (or
/// is becoming) a replica.
fn lost_primary(error: &redis::RedisError) -> bool {
    use redis::{ErrorKind, ServerErrorKind};
    if error.is_connection_dropped() || error.is_io_error() || error.is_connection_refusal() {
        return true;
    }
    if matches!(
        error.kind(),
        ErrorKind::Server(ServerErrorKind::ReadOnly | ServerErrorKind::MasterDown)
    ) {
        return true;
    }
    // A script that fails on a write reports the refusal inside its own
    // error text on some server versions.
    matches!(error.code(), Some("READONLY" | "MASTERDOWN"))
        || error
            .detail()
            .is_some_and(|detail| detail.contains("READONLY") || detail.contains("MASTERDOWN"))
}

impl SentinelManager {
    pub(crate) fn new(primary: SentinelPrimary) -> Self {
        Self {
            shared: Arc::new(Shared {
                primary,
                current: ArcSwapOption::empty(),
                resolving: AtomicBool::new(false),
                started: Instant::now(),
                resolved: tokio::sync::Notify::new(),
                last_error: ArcSwap::from_pointee(String::from("not yet looked up")),
                connections: AtomicU64::new(0),
            }),
        }
    }

    /// Start with a connection the caller already resolved and checked.
    pub(crate) fn with_resolved(primary: SentinelPrimary, resolved: ResolvedPrimary) -> Self {
        let manager = Self::new(primary);
        manager.shared.install(resolved);
        manager
    }

    #[cfg(test)]
    pub(crate) fn connections(&self) -> u64 {
        self.shared.connections.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn address(&self) -> Option<String> {
        self.shared
            .current
            .load()
            .as_ref()
            .map(|generation| generation.address.clone())
    }

    pub(crate) async fn query<T: redis::FromRedisValue>(
        &self,
        command: &redis::Cmd,
    ) -> redis::RedisResult<T> {
        struct Watch<'a> {
            shared: &'a Arc<Shared>,
            generation: Arc<Generation>,
            unanswered: bool,
        }
        impl Drop for Watch<'_> {
            fn drop(&mut self) {
                if !self.unanswered {
                    self.generation.unanswered.store(0, Ordering::Release);
                } else if self.generation.unanswered.fetch_add(1, Ordering::AcqRel) + 1
                    >= UNANSWERED_BEFORE_RESOLVE
                {
                    Shared::discard(self.shared, &self.generation);
                }
            }
        }
        let mut generation = self.current().await?;
        // Another runtime can drop the verifier before it ever runs.
        // Allow a surviving waiter one retry within the original deadline.
        let mut wait_until = None;
        for _ in 0..2 {
            if !Shared::verify_if_due(&self.shared, &generation) {
                break;
            }
            let state = generation.check.load(Ordering::Acquire);
            if state & OVERDUE != 0 {
                let deadline = *wait_until.get_or_insert_with(|| {
                    self.shared.started
                        + Duration::from_millis(state & CHECK_MS)
                        + OVERDUE_CHECK_WAIT
                });
                if Instant::now() < deadline {
                    // A previous check may notify just after this one
                    // starts. Subscribe before checking the exact epoch,
                    // and keep the same deadline across all wakeups.
                    let wait = async {
                        loop {
                            let checked = generation.checked.notified();
                            tokio::pin!(checked);
                            checked.as_mut().enable();
                            if generation.check.load(Ordering::Acquire) != state {
                                return;
                            }
                            checked.await;
                        }
                    };
                    let _ = tokio::time::timeout_at(deadline, wait).await;
                }
            }
            generation = self.current().await?;
            if wait_until.is_some_and(|until| Instant::now() >= until) {
                break;
            }
        }
        // Armed across the await: a caller's deadline drops this future,
        // and that is an unanswered command too.
        let mut watch = Watch {
            shared: &self.shared,
            generation,
            unanswered: true,
        };
        let result = command
            .query_async(&mut watch.generation.connection.clone())
            .await;
        watch.unanswered = matches!(&result, Err(error) if error.is_timeout());
        if let Err(error) = &result
            && lost_primary(error)
        {
            Shared::discard(&self.shared, &watch.generation);
        }
        result
    }

    /// The connection to use, waiting for at most one lookup when there is
    /// none. The caller's own deadline bounds the wait.
    async fn current(&self) -> redis::RedisResult<Arc<Generation>> {
        if let Some(generation) = self.shared.current.load_full() {
            return Ok(generation);
        }
        // Subscribe before checking again. The second load sees a connection
        // installed between the first miss and registration.
        let resolved = self.shared.resolved.notified();
        tokio::pin!(resolved);
        resolved.as_mut().enable();
        if let Some(generation) = self.shared.current.load_full() {
            return Ok(generation);
        }
        Shared::start_resolve(&self.shared);
        resolved.await;
        self.shared
            .current
            .load_full()
            .ok_or_else(|| no_primary(&self.shared.last_error.load()))
    }
}

impl Shared {
    fn install(&self, resolved: ResolvedPrimary) {
        self.connections.fetch_add(1, Ordering::Relaxed);
        // The lookup that found it was a check.
        self.current.store(Some(Arc::new(Generation {
            address: resolved.address,
            connection: resolved.connection,
            unanswered: AtomicU32::new(0),
            check: AtomicU64::new(self.now_ms()),
            checked: tokio::sync::Notify::new(),
        })));
    }

    /// Stop using `generation` and look the primary up again. Commands in
    /// flight on an older connection cannot discard a newer one.
    fn discard(shared: &Arc<Self>, generation: &Arc<Generation>) {
        let previous = shared.current.compare_and_swap(generation, None);
        // Only the caller that actually cleared this generation starts a lookup.
        if previous
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, generation))
        {
            Self::start_resolve(shared);
        }
    }

    fn start_resolve(shared: &Arc<Self>) {
        // A deadline can also fire while the runtime is shutting down.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if shared.resolving.swap(true, Ordering::AcqRel) {
            return;
        }
        // Own the guard before spawning. The runtime can drop the future
        // without ever polling its body, including during shutdown.
        struct Clear(Arc<Shared>);
        impl Drop for Clear {
            fn drop(&mut self) {
                self.0.resolving.store(false, Ordering::Release);
                self.0.resolved.notify_waiters();
            }
        }
        let clear = Clear(shared.clone());
        runtime.spawn(async move {
            let shared = &clear.0;
            if shared.current.load().is_some() {
                return;
            }
            match shared.primary.resolve().await {
                Ok(resolved) => shared.install(resolved),
                Err(error) => {
                    shared.last_error.store(Arc::new(error.to_string()));
                    // Tell the waiting callers now; hold the next lookup
                    // back so that a refused connection is not retried in
                    // a tight loop.
                    shared.resolved.notify_waiters();
                    tokio::time::sleep(FAILED_RESOLVE_PAUSE).await;
                }
            }
        });
    }

    /// Once per interval, while commands are being sent, check that the
    /// sentinels still name the connected server and that it still reports
    /// `master`. A demoted primary keeps answering reads, so nothing else
    /// would notice it on a connection that only reads. A check that cannot
    /// reach a sentinel or the server changes nothing: it is not evidence.
    /// Return true when the caller must join an overdue check or reload
    /// the generation after racing another check. Ordinary checks never wait.
    fn verify_if_due(shared: &Arc<Self>, generation: &Arc<Generation>) -> bool {
        let last = generation.check.load(Ordering::Acquire);
        if last & (PERIODIC | OVERDUE) != 0 {
            return last & OVERDUE != 0;
        }
        let now = shared.now_ms();
        let age = now.saturating_sub(last);
        if age < VERIFY_INTERVAL.as_millis() as u64 {
            return false;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return false;
        };
        let overdue = age >= CHECK_OVERDUE_AFTER.as_millis() as u64;
        let state = now | if overdue { OVERDUE } else { PERIODIC };
        if generation
            .check
            .compare_exchange(last, state, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return true;
        }
        // Move the guard into the future, so even dropping the task before
        // its first poll releases waiters. Caller cancellation leaves it running.
        struct Clear(Arc<Generation>, u64);
        impl Drop for Clear {
            fn drop(&mut self) {
                self.0.check.store(self.1, Ordering::Release);
                self.0.checked.notify_waiters();
            }
        }
        // If this verifier is torn down, restore the previous clock. In
        // particular, an unpolled task has learned nothing about this server.
        let mut clear = Clear(generation.clone(), last);
        let shared = shared.clone();
        runtime.spawn(async move {
            let generation = &clear.0;
            let moved = match shared.primary.primary_address().await {
                Ok((host, port)) => display_address(&host, port) != generation.address,
                Err(_) => false,
            };
            let demoted = !moved
                && matches!(
                    shared
                        .primary
                        .bounded(is_primary(&mut generation.connection.clone()))
                        .await,
                    Ok(false)
                );
            if moved || demoted {
                Self::discard(&shared, generation);
            }
            clear.1 = now;
            drop(clear);
        });
        overdue
    }

    fn now_ms(&self) -> u64 {
        self.started.elapsed().as_millis().min(CHECK_MS as u128) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_test_support::resp::{ParsedCommand, parse_command};
    use std::{
        net::SocketAddr,
        sync::atomic::{AtomicBool, AtomicU16},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    /// What a fake server says. Everything not listed is answered `+OK`.
    #[derive(Default)]
    struct Behaviour {
        /// `SENTINEL GET-MASTER-ADDR-BY-NAME`: the port to name, 0 for nil.
        names: AtomicU16,
        /// `ROLE` answers `slave`, and `EVAL` answers `READONLY`.
        replica: AtomicBool,
        /// Value returned by `GET`.
        value: &'static str,
        /// Accepted connections are closed at once.
        closed: AtomicBool,
        /// Hold one lookup or command until its connection has been replaced.
        hold: AtomicBool,
        received: tokio::sync::Notify,
        disconnect: tokio::sync::Notify,
        writes: AtomicUsize,
    }

    /// Read one command: an array of bulk strings.
    async fn read_command(
        stream: &mut tokio::net::TcpStream,
        buffer: &mut Vec<u8>,
    ) -> Option<ParsedCommand> {
        loop {
            if let Some((command, used)) = parse_command(buffer) {
                buffer.drain(..used);
                return Some(command);
            }
            let mut chunk = [0u8; 1024];
            let read = stream.read(&mut chunk).await.ok()?;
            if read == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }
    }

    async fn fake(behaviour: Arc<Behaviour>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                if behaviour.closed.load(Ordering::Relaxed) {
                    continue;
                }
                let behaviour = behaviour.clone();
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    while let Some(command) = read_command(&mut stream, &mut buffer).await {
                        if command.name == "EVAL" {
                            behaviour.writes.fetch_add(1, Ordering::Relaxed);
                        }
                        if matches!(command.name.as_str(), "SENTINEL" | "GET" | "EVAL")
                            && behaviour.hold.swap(false, Ordering::AcqRel)
                        {
                            behaviour.received.notify_one();
                            behaviour.disconnect.notified().await;
                            return;
                        }
                        let replica = behaviour.replica.load(Ordering::Relaxed);
                        let reply = match command.name.as_str() {
                            "SENTINEL" => match behaviour.names.load(Ordering::Relaxed) {
                                0 => "*-1\r\n".to_owned(),
                                port => {
                                    let port = port.to_string();
                                    format!(
                                        "*2\r\n$9\r\n127.0.0.1\r\n${}\r\n{port}\r\n",
                                        port.len()
                                    )
                                }
                            },
                            "ROLE" if replica => "*1\r\n$5\r\nslave\r\n".to_owned(),
                            "ROLE" => "*1\r\n$6\r\nmaster\r\n".to_owned(),
                            "EVAL" if replica => {
                                "-READONLY You can't write against a read only replica.\r\n"
                                    .to_owned()
                            }
                            "GET" => {
                                format!("${}\r\n{}\r\n", behaviour.value.len(), behaviour.value)
                            }
                            _ => "+OK\r\n".to_owned(),
                        };
                        if stream.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        address
    }

    fn client(address: SocketAddr) -> redis::Client {
        redis::Client::open(format!("redis://{address}/")).unwrap()
    }

    fn primary_for(sentinels: &[SocketAddr]) -> SentinelPrimary {
        SentinelPrimary::new(
            sentinels.iter().copied().map(client).collect(),
            "service".to_owned(),
            Arc::new(|host, port| {
                redis::Client::open(format!("redis://{host}:{port}/"))
                    .map_err(|error| error.to_string())
            }),
            Duration::from_millis(500),
        )
        .unwrap()
    }

    fn server(value: &'static str) -> Arc<Behaviour> {
        Arc::new(Behaviour {
            value,
            ..Behaviour::default()
        })
    }

    async fn get(manager: &SentinelManager) -> redis::RedisResult<String> {
        let mut command = redis::cmd("GET");
        command.arg("key");
        tokio::time::timeout(Duration::from_secs(5), manager.query(&command))
            .await
            .expect("the command or the lookup did not finish")
    }

    /// Retry until the manager answers from the server holding `value`.
    async fn wait_for(manager: &SentinelManager, value: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let got = get(manager).await;
            if got.as_deref() == Ok(value) {
                return;
            }
            assert!(Instant::now() < deadline, "still {got:?}, wanted {value}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[test]
    fn construction_is_bounded() {
        let factory: PrimaryClientFactory = Arc::new(|_, _| Err("unused".to_owned()));
        let one = || vec![redis::Client::open("redis://127.0.0.1:1/").unwrap()];
        let build = |sentinels, service: &str, timeout| {
            SentinelPrimary::new(sentinels, service.to_owned(), factory.clone(), timeout).is_some()
        };
        assert!(build(one(), "service", Duration::from_secs(1)));
        assert!(!build(Vec::new(), "service", Duration::from_secs(1)));
        assert!(!build(one(), "", Duration::from_secs(1)));
        assert!(!build(one(), "service", Duration::from_millis(9)));
        assert!(!build(one(), "service", Duration::from_secs(31)));
    }

    #[tokio::test]
    async fn the_primary_is_found_through_the_first_sentinel_that_answers() {
        let data = server("from-primary");
        let primary = fake(data.clone()).await;
        let sentinel = server("");
        sentinel.names.store(primary.port(), Ordering::Relaxed);
        // The first configured sentinel is down, the second does not know
        // the service, the third names the primary.
        let down = server("");
        down.closed.store(true, Ordering::Relaxed);
        let source = primary_for(&[
            fake(down).await,
            fake(server("")).await,
            fake(sentinel).await,
        ]);
        let resolved = source.resolve().await.unwrap();
        assert_eq!(resolved.address, format!("127.0.0.1:{}", primary.port()));
        // The sentinel that answered is asked first from now on.
        assert_eq!(source.source.preferred.load(Ordering::Relaxed), 2);
        let manager = SentinelManager::new(source);
        assert_eq!(get(&manager).await.unwrap(), "from-primary");
        assert_eq!(manager.connections(), 1);
    }

    #[tokio::test]
    async fn a_named_server_that_is_not_a_primary_is_never_used() {
        let replica = server("from-replica");
        replica.replica.store(true, Ordering::Relaxed);
        let replica_address = fake(replica.clone()).await;
        let sentinel = server("");
        sentinel
            .names
            .store(replica_address.port(), Ordering::Relaxed);
        let source = primary_for(&[fake(sentinel.clone()).await]);
        assert_eq!(
            source.resolve().await.err(),
            Some(SentinelError::NotPrimary {
                address: format!("127.0.0.1:{}", replica_address.port())
            })
        );
        let manager = SentinelManager::new(source.clone());
        let error = get(&manager).await.unwrap_err();
        assert!(error.to_string().contains("master role"), "{error}");
        assert_eq!(manager.connections(), 0);
        // A sentinel that names nothing, and one that is down.
        sentinel.names.store(0, Ordering::Relaxed);
        assert!(matches!(
            source.resolve().await,
            Err(SentinelError::NoPrimaryNamed { .. })
        ));
        // Once the server is promoted, the same manager uses it.
        sentinel
            .names
            .store(replica_address.port(), Ordering::Relaxed);
        replica.replica.store(false, Ordering::Relaxed);
        wait_for(&manager, "from-replica").await;
    }

    #[test]
    fn dropping_an_unpolled_resolver_releases_waiters_on_another_runtime() {
        use std::task::{Context, Waker};
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let owner = runtime();
        let survivor = runtime();
        let manager = survivor.block_on(async {
            let primary = fake(server("recovered")).await;
            let sentinel = server("");
            sentinel.names.store(primary.port(), Ordering::Relaxed);
            SentinelManager::new(primary_for(&[fake(sentinel).await]))
        });

        // Entering the owner lets current() spawn its lookup. Never driving
        // that current-thread runtime guarantees the resolver is unpolled.
        let mut context = Context::from_waker(Waker::noop());
        {
            let _entered = owner.enter();
            let mut first = std::pin::pin!(manager.current());
            assert!(first.as_mut().poll(&mut context).is_pending());
        }
        assert!(manager.shared.resolving.load(Ordering::Acquire));
        let mut waiter = std::pin::pin!(manager.current());
        {
            let _entered = survivor.enter();
            assert!(waiter.as_mut().poll(&mut context).is_pending());
        }
        drop(owner);
        assert!(!manager.shared.resolving.load(Ordering::Acquire));
        survivor.block_on(async {
            // The interrupted lookup did not find a primary. It must wake
            // the waiter, and a new command must be able to start a lookup.
            assert!(
                tokio::time::timeout(Duration::from_secs(2), waiter)
                    .await
                    .expect("aborted lookup did not wake its waiter")
                    .is_err()
            );
            assert_eq!(get(&manager).await.unwrap(), "recovered");
            assert_eq!(manager.connections(), 1);
        });
    }

    #[test]
    fn an_unpolled_verifier_does_not_refresh_the_old_primary_on_another_runtime() {
        use std::task::{Context, Waker};
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let survivor = runtime();
        let owner = runtime();
        let mut manager = survivor.block_on(async {
            let sentinel = server("");
            let old = fake(server("old")).await;
            let new = fake(server("new")).await;
            sentinel.names.store(old.port(), Ordering::Relaxed);
            let source = primary_for(&[fake(sentinel.clone()).await]);
            let resolved = source.resolve().await.unwrap();
            sentinel.names.store(new.port(), Ordering::Relaxed);
            SentinelManager::with_resolved(source, resolved)
        });
        // Age the common origin so both runtimes see the same overdue check.
        Arc::get_mut(&mut manager.shared).unwrap().started -=
            CHECK_OVERDUE_AFTER + Duration::from_millis(10);
        let generation = manager.shared.current.load_full().unwrap();
        let last = generation.check.load(Ordering::Acquire);
        let mut context = Context::from_waker(Waker::noop());
        {
            let _entered = owner.enter();
            let mut leader = std::pin::pin!(get(&manager));
            assert!(leader.as_mut().poll(&mut context).is_pending());
        }
        assert_ne!(generation.check.load(Ordering::Acquire) & OVERDUE, 0);
        let mut follower = std::pin::pin!(get(&manager));
        {
            let _entered = survivor.enter();
            assert!(follower.as_mut().poll(&mut context).is_pending());
        }
        drop(owner);
        assert_eq!(generation.check.load(Ordering::Acquire), last);
        survivor.block_on(async {
            assert_eq!(follower.await.unwrap(), "new");
            assert_eq!(get(&manager).await.unwrap(), "new");
            assert_eq!(manager.connections(), 2);
        });
    }

    #[tokio::test]
    async fn a_cancelled_waiter_does_not_strand_other_primary_lookups() {
        for available in [true, false] {
            let stalled = server("");
            stalled.hold.store(true, Ordering::Release);
            let backup = server("");
            if available {
                let primary = fake(server("successor")).await;
                backup.names.store(primary.port(), Ordering::Relaxed);
            }
            let source = primary_for(&[fake(stalled.clone()).await, fake(backup).await]);
            let manager = SentinelManager::new(source);

            // Keep the first lookup in flight while independent tasks subscribe.
            let mut leader = Box::pin(get(&manager));
            tokio::select! {
                result = &mut leader => panic!("early lookup result: {result:?}"),
                () = stalled.received.notified() => {}
            }
            let mut tasks = tokio::task::JoinSet::new();
            let (ready, mut waiting) = tokio::sync::mpsc::unbounded_channel();
            for _ in 0..8 {
                let manager = manager.clone();
                let ready = ready.clone();
                tasks.spawn(async move {
                    let mut command = std::pin::pin!(get(&manager));
                    let mut ready = Some(ready);
                    std::future::poll_fn(|cx| {
                        let result = command.as_mut().poll(cx);
                        if let Some(ready) = ready.take() {
                            assert!(result.is_pending());
                            ready.send(()).unwrap();
                        }
                        result
                    })
                    .await
                });
            }
            drop(ready);
            for _ in 0..8 {
                waiting.recv().await.unwrap();
            }
            drop(leader);
            stalled.disconnect.notify_one();
            while let Some(result) = tasks.join_next().await {
                let result = result.unwrap();
                if available {
                    assert_eq!(result.unwrap(), "successor");
                } else {
                    let error = result.unwrap_err();
                    assert!(error.to_string().contains("does not monitor"), "{error}");
                }
            }
            assert_eq!(manager.connections(), u64::from(available));
        }
    }

    #[tokio::test]
    async fn delayed_address_failure_keeps_the_replacement_sentinel_connection() {
        let sentinel = server("");
        sentinel.names.store(6379, Ordering::Relaxed);
        let source = primary_for(&[fake(sentinel.clone()).await]);
        let node = &source.source.sentinels[0];
        sentinel.hold.store(true, Ordering::Release);
        let mut delayed = std::pin::pin!(source.ask(0));
        tokio::select! {
            result = &mut delayed => panic!("early address result: {result:?}"),
            () = sentinel.received.notified() => {}
        }

        // Another query has already retired this socket and reconnected.
        let old = node.connection.swap(None).unwrap();
        assert_eq!(
            source.ask(0).await.unwrap(),
            Some(("127.0.0.1".into(), 6379))
        );
        let replacement = node.connection.load_full().unwrap();
        assert!(!Arc::ptr_eq(&old, &replacement));
        sentinel.disconnect.notify_one();
        assert!(delayed.await.is_err());
        assert!(Arc::ptr_eq(
            &node.connection.load_full().unwrap(),
            &replacement
        ));
    }

    #[tokio::test]
    async fn delayed_primary_failure_cannot_start_a_lookup_or_replay_a_write() {
        for operation in ["GET", "EVAL"] {
            let old = server("old");
            let new = server("new");
            let sentinel = server("");
            let old_address = fake(old.clone()).await;
            let new_address = fake(new.clone()).await;
            sentinel.names.store(old_address.port(), Ordering::Relaxed);
            let source = primary_for(&[fake(sentinel.clone()).await]);
            let manager = SentinelManager::new(source.clone());
            assert_eq!(get(&manager).await.unwrap(), "old");

            let mut command = redis::cmd(operation);
            if operation == "EVAL" {
                command.arg("return redis.call('INCR', KEYS[1])").arg(1);
            }
            command.arg("key");
            old.hold.store(true, Ordering::Release);
            let mut delayed = std::pin::pin!(tokio::time::timeout(
                Duration::from_secs(5),
                manager.query::<redis::Value>(&command)
            ));
            tokio::select! {
                result = &mut delayed => panic!("early {operation} result: {result:?}"),
                () = old.received.notified() => {}
            }

            sentinel.names.store(new_address.port(), Ordering::Relaxed);
            manager.shared.install(source.resolve().await.unwrap());
            old.disconnect.notify_one();
            let error = delayed
                .await
                .expect("late command did not finish")
                .unwrap_err();
            assert!(lost_primary(&error), "{error}");
            // On the current-thread runtime any redundant lookup would still
            // be marked in progress until this task next yields.
            assert!(!manager.shared.resolving.load(Ordering::Acquire));
            assert_eq!(get(&manager).await.unwrap(), "new");
            assert_eq!(manager.connections(), 2);
            assert_eq!(
                old.writes.load(Ordering::Relaxed),
                usize::from(operation == "EVAL")
            );
            assert_eq!(new.writes.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn a_refused_write_makes_the_next_command_go_to_the_new_primary() {
        let old = server("old");
        let new = server("new");
        let old_address = fake(old.clone()).await;
        let new_address = fake(new.clone()).await;
        let sentinel = server("");
        sentinel.names.store(old_address.port(), Ordering::Relaxed);
        let manager = SentinelManager::new(primary_for(&[fake(sentinel.clone()).await]));
        assert_eq!(get(&manager).await.unwrap(), "old");
        // The old primary is demoted; the sentinel names its successor.
        // Verification is not due yet, so the write is what notices.
        old.replica.store(true, Ordering::Relaxed);
        sentinel.names.store(new_address.port(), Ordering::Relaxed);
        let mut write = redis::cmd("EVAL");
        write.arg("return 1").arg(0);
        let refused = manager.query::<i64>(&write).await.unwrap_err();
        assert!(lost_primary(&refused), "{refused}");
        // The refused write is reported, not replayed; what follows goes
        // to the new primary.
        wait_for(&manager, "new").await;
        assert_eq!(old.writes.load(Ordering::Relaxed), 1);
        assert_eq!(new.writes.load(Ordering::Relaxed), 0);
        assert_eq!(
            manager.address(),
            Some(format!("127.0.0.1:{}", new_address.port()))
        );
        assert_eq!(manager.connections(), 2);
    }

    #[tokio::test]
    async fn reads_leave_a_demoted_primary_within_the_check_interval() {
        let old = server("old");
        let old_address = fake(old.clone()).await;
        let new_address = fake(server("new")).await;
        let sentinel = server("");
        sentinel.names.store(old_address.port(), Ordering::Relaxed);
        let manager = SentinelManager::new(primary_for(&[fake(sentinel.clone()).await]));
        assert_eq!(get(&manager).await.unwrap(), "old");
        // The old server keeps answering reads, as a demoted primary does.
        sentinel.names.store(new_address.port(), Ordering::Relaxed);
        let moved = Instant::now();
        wait_for(&manager, "new").await;
        assert!(
            moved.elapsed() < VERIFY_INTERVAL + Duration::from_secs(2),
            "{:?}",
            moved.elapsed()
        );
        // Sentinels that still name the old server, which says it is a
        // replica: it is left too, and nothing else is used meanwhile.
        let stale = server("");
        let demoted = server("demoted");
        let demoted_address = fake(demoted.clone()).await;
        stale.names.store(demoted_address.port(), Ordering::Relaxed);
        let manager = SentinelManager::new(primary_for(&[fake(stale.clone()).await]));
        assert_eq!(get(&manager).await.unwrap(), "demoted");
        demoted.replica.store(true, Ordering::Relaxed);
        let deadline = Instant::now() + Duration::from_secs(10);
        while get(&manager).await.is_ok() {
            assert!(Instant::now() < deadline, "the replica is still read");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(manager.address(), None);
    }

    // Skip only the idle interval. Resume the clock before issuing any
    // command so the loopback I/O and the overdue check use real deadlines.
    async fn let_check_become_overdue(manager: &SentinelManager) {
        tokio::time::pause();
        tokio::time::advance(CHECK_OVERDUE_AFTER + Duration::from_millis(100)).await;
        tokio::time::resume();
        let generation = manager.shared.current.load_full().unwrap();
        let last = generation.check.load(Ordering::Acquire) & CHECK_MS;
        assert!(manager.shared.now_ms() - last >= CHECK_OVERDUE_AFTER.as_millis() as u64);
    }

    #[tokio::test]
    async fn concurrent_reads_after_idle_wait_for_the_same_overdue_primary_check() {
        let old = fake(server("old")).await;
        let new = fake(server("new")).await;
        let first = server("");
        let backup = server("");
        first.names.store(old.port(), Ordering::Relaxed);
        backup.names.store(new.port(), Ordering::Relaxed);
        let manager = SentinelManager::new(primary_for(&[
            fake(first.clone()).await,
            fake(backup).await,
        ]));
        assert_eq!(get(&manager).await.unwrap(), "old");

        // The old server still answers GET. Sentinels have moved the primary.
        first.names.store(new.port(), Ordering::Relaxed);
        first.hold.store(true, Ordering::Release);
        let_check_become_overdue(&manager).await;
        let mut leader = std::pin::pin!(get(&manager));
        tokio::select! {
            result = &mut leader => panic!("early leader result: {result:?}"),
            () = first.received.notified() => {}
        }
        // Poll a second command before allowing verification to finish.
        let mut follower = std::pin::pin!(get(&manager));
        tokio::select! {
            biased;
            result = &mut follower => panic!("early follower result: {result:?}"),
            () = std::future::ready(()) => {}
        }
        first.disconnect.notify_one();
        let (a, b) = tokio::join!(leader, follower);
        assert_eq!(a.unwrap(), "new");
        assert_eq!(b.unwrap(), "new");
        assert_eq!(manager.connections(), 2);
    }

    #[tokio::test]
    async fn cancelling_the_overdue_leader_does_not_restart_the_wait_budget() {
        fn pending(future: std::pin::Pin<&mut impl Future>) {
            use std::task::{Context, Waker};
            assert!(
                future
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }

        let first = server("");
        let backup = server("");
        first
            .names
            .store(fake(server("old")).await.port(), Ordering::Relaxed);
        let successor = fake(server("new")).await;
        backup.names.store(successor.port(), Ordering::Relaxed);
        let mut source = primary_for(&[fake(first.clone()).await, fake(backup).await]);
        Arc::get_mut(&mut source.source).unwrap().connect_timeout = Duration::from_secs(5);
        let manager = SentinelManager::new(source);
        assert_eq!(get(&manager).await.unwrap(), "old");
        let generation = manager.shared.current.load_full().unwrap();

        first.names.store(successor.port(), Ordering::Relaxed);
        first.hold.store(true, Ordering::Release);
        tokio::time::pause();
        tokio::time::advance(CHECK_OVERDUE_AFTER + Duration::from_millis(1)).await;
        let mut leader = Box::pin(get(&manager));
        pending(leader.as_mut());
        drop(leader);
        tokio::time::advance(OVERDUE_CHECK_WAIT / 2).await;

        // Cancellation before dispatch must not count against the socket.
        let mut early = Box::pin(get(&manager));
        pending(early.as_mut());
        // The previous check cleared its state before this one began,
        // but its wakeup can still arrive after we subscribed.
        generation.checked.notify_waiters();
        pending(early.as_mut());
        drop(early);
        assert_eq!(generation.unanswered.load(Ordering::Acquire), 0);

        let mut follower = Box::pin(get(&manager));
        pending(follower.as_mut());
        tokio::time::sleep(OVERDUE_CHECK_WAIT / 2 + Duration::from_millis(5)).await;
        // The initial deadline passed, but a new 500 ms wait would still
        // be pending. Cancel on the same poll that dispatches the GET.
        pending(follower.as_mut());
        drop(follower);
        assert_eq!(generation.unanswered.load(Ordering::Acquire), 1);
        tokio::time::resume();

        // The independent check survives all three cancelled commands.
        first.disconnect.notify_one();
        wait_for(&manager, "new").await;
        assert_eq!(manager.connections(), 2);
    }

    #[tokio::test]
    async fn an_idle_connection_is_checked_before_it_is_used_again() {
        // A primary cut off from the sentinels: it still answers as a
        // primary, and the sentinels name another server meanwhile. Nothing
        // is sent in between, so no periodic check runs.
        let old = server("old");
        let old_address = fake(old.clone()).await;
        let new_address = fake(server("new")).await;
        let sentinel = server("");
        sentinel.names.store(old_address.port(), Ordering::Relaxed);
        let manager = SentinelManager::new(primary_for(&[fake(sentinel.clone()).await]));
        assert_eq!(get(&manager).await.unwrap(), "old");
        sentinel.names.store(new_address.port(), Ordering::Relaxed);
        let_check_become_overdue(&manager).await;
        // The first command after the pause already goes to the new one.
        assert_eq!(get(&manager).await.unwrap(), "new");
        assert_eq!(manager.connections(), 2);

        // A primary demoted while idle, with a sentinel that still names
        // it: the first command after the pause is not answered by the
        // replica.
        let stale = server("");
        let demoted = server("demoted");
        let demoted_address = fake(demoted.clone()).await;
        stale.names.store(demoted_address.port(), Ordering::Relaxed);
        let manager = SentinelManager::new(primary_for(&[fake(stale).await]));
        assert_eq!(get(&manager).await.unwrap(), "demoted");
        demoted.replica.store(true, Ordering::Relaxed);
        let_check_become_overdue(&manager).await;
        let error = get(&manager).await.unwrap_err();
        assert!(error.to_string().contains("master role"), "{error}");
        assert_eq!(manager.address(), None);
    }

    #[tokio::test]
    async fn an_overdue_check_that_reaches_no_sentinel_holds_a_command_back_briefly() {
        // Resolved through a sentinel that answers; checked later through
        // one that accepts and never answers.
        let data = fake(server("value")).await;
        let sentinel = server("");
        sentinel.names.store(data.port(), Ordering::Relaxed);
        let resolved = primary_for(&[fake(sentinel).await])
            .resolve()
            .await
            .unwrap();
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent_address = silent.local_addr().unwrap();
        let held = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let keep = held.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = silent.accept().await {
                keep.lock().await.push(stream);
            }
        });
        let manager = SentinelManager::with_resolved(primary_for(&[silent_address]), resolved);
        let_check_become_overdue(&manager).await;
        // No evidence against the connection: the command is sent on it,
        // after at most the overdue wait.
        let started = Instant::now();
        assert_eq!(get(&manager).await.unwrap(), "value");
        // A silent sentinel cannot end the check early. An upper bound
        // alone would also pass if the command skipped the wait entirely.
        let elapsed = started.elapsed();
        assert!(
            !held.lock().await.is_empty(),
            "the idle check never reached the silent sentinel"
        );
        assert!(elapsed >= OVERDUE_CHECK_WAIT / 2, "{elapsed:?}");
        assert!(
            elapsed < OVERDUE_CHECK_WAIT + Duration::from_millis(400),
            "{elapsed:?}"
        );
        // The check is under way; the next command does not wait again.
        let started = Instant::now();
        assert_eq!(get(&manager).await.unwrap(), "value");
        assert!(started.elapsed() < Duration::from_millis(200));
        assert_eq!(manager.connections(), 1);
    }

    #[tokio::test]
    async fn a_lookup_outlives_the_deadline_of_the_command_that_started_it() {
        // A sentinel that accepts and never answers: the lookup takes its
        // whole connect timeout, longer than the caller waits.
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent_address = silent.local_addr().unwrap();
        let held = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let keep = held.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = silent.accept().await {
                keep.lock().await.push(stream);
            }
        });
        let data = fake(server("value")).await;
        let sentinel = server("");
        sentinel.names.store(data.port(), Ordering::Relaxed);
        let manager = SentinelManager::new(primary_for(&[silent_address, fake(sentinel).await]));
        let mut command = redis::cmd("GET");
        command.arg("key");
        let first =
            tokio::time::timeout(Duration::from_millis(50), manager.query::<String>(&command))
                .await;
        assert!(first.is_err(), "the lookup cannot have finished yet");
        // Nobody is waiting, and the lookup still completes.
        let deadline = Instant::now() + Duration::from_secs(10);
        while manager.address().is_none() {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(get(&manager).await.unwrap(), "value");
        assert_eq!(manager.connections(), 1);
    }
}
