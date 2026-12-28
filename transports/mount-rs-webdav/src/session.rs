//! WebDAV request/reply session over the shared `FsDriver` contract.

use std::collections::{BTreeMap, HashMap};
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use arc_swap::ArcSwap;
use bytes::Bytes;
use mount_rs_core::{ErrorCode, FileHandle, FileType, FsDriver, FsError, MkdirOptions, Stats};

use crate::constants::{
    ALLOW_HEADER, COLLECTION_CONTENT_TYPE, DAV_COMPLIANCE, DAV_NS, MAX_DIRECTORY_ENTRIES,
    MS_AUTHOR_VIA, READ_CHUNK_BYTES, RESOURCE_CONTENT_TYPE, status_for_error,
};
use crate::locks::{
    DavLock, DavLockRequest, DavLockTable, DavLockTableOptions, LockDepth, LockRefusal,
};
use crate::protocol::{
    DavFault, DavPropertyName, Depth, FileBody, MultistatusEntry, PropfindRequest,
    ProppatchInstruction, Propstat, RangeSpec, WebdavBody, WebdavError, WebdavRequestHead,
    WebdavResponse, XmlNode, basic_authorization, condition_matches, dav_property,
    encode_lock_response, encode_multistatus, evaluate_conditionals, fault_response,
    format_http_date_ms, format_iso_date_ms, format_lock_token, href_of, lock_discovery_node,
    parse_depth, parse_destination, parse_if, parse_lock_info, parse_lock_token, parse_overwrite,
    parse_propfind, parse_proppatch, parse_range, parse_timeout, resource_etag, status_of_error,
    submitted_tokens, supported_lock_node,
};

mod overwrite;
use overwrite::{CopySource, Temporary};

// Protect handles while preparing a GET. Normal early exits await close;
// cancellation on the Tokio HTTP runtime schedules a best-effort close.
struct ReadHandleGuard(Option<Arc<dyn FileHandle>>);
impl ReadHandleGuard {
    async fn close(&mut self) -> Result<(), FsError> {
        if let Some(handle) = &self.0 {
            handle.close().await?;
            self.0 = None;
        }
        Ok(())
    }
}
impl Drop for ReadHandleGuard {
    fn drop(&mut self) {
        if let (Some(handle), Ok(runtime)) = (self.0.take(), tokio::runtime::Handle::try_current())
        {
            runtime.spawn(async move {
                let _ = handle.close().await;
            });
        }
    }
}

/// A transport-neutral stream of request-body chunks.
///
/// The WebDAV session consumes `PUT` bodies incrementally and only buffers the
/// bounded XML grammars. HTTP adapters implement this trait for their native
/// body stream; callers that already have bytes can continue using
/// [`WebdavSession::handle_request`]. A known 413 size-limit fault may be
/// followed by more chunks while the session drains the request for HTTP/1.1
/// reuse; a non-recoverable body fault closes the connection boundary instead
/// of requiring a further drain.
pub trait WebdavRequestBody {
    fn poll_next_chunk(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, WebdavError>>>;
}

struct BytesRequestBody {
    body: Option<Bytes>,
}

impl BytesRequestBody {
    fn new(body: &[u8]) -> Self {
        Self {
            body: Some(Bytes::copy_from_slice(body)),
        }
    }
}

impl WebdavRequestBody for BytesRequestBody {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, WebdavError>>> {
        Poll::Ready(self.body.take().map(Ok))
    }
}

/// Keeps a mutation-side provider handle closeable when a request future is
/// cancelled during a body read or provider write. The pinned WebDAV session
/// uses `try/finally` around the same write loop; an async `Drop` equivalent is
/// needed here because a cancelled future cannot await its normal close path.
#[derive(Default)]
struct MutationFileCloseGuard {
    handle: Option<Arc<dyn FileHandle>>,
    transfer: Option<Arc<Transfer>>,
    // Some drivers reject unlink of an open file. Retain a staged COPY
    // through the writer's close, including its cancellation fallback.
    stage: Option<Arc<Temporary>>,
}

impl MutationFileCloseGuard {
    fn new(handle: Arc<dyn FileHandle>) -> Self {
        Self {
            handle: Some(handle),
            transfer: None,
            stage: None,
        }
    }

    fn copying(handle: Arc<dyn FileHandle>, transfer: Arc<Transfer>) -> Self {
        Self {
            handle: Some(handle),
            transfer: Some(transfer),
            stage: None,
        }
    }

    fn handle(&self) -> Arc<dyn FileHandle> {
        Arc::clone(
            self.handle
                .as_ref()
                .expect("mutation file close guard handle"),
        )
    }

    async fn close(&mut self) -> Result<(), FsError> {
        let Some(handle) = self.handle.as_ref() else {
            return Ok(());
        };
        let result = handle.close().await;
        if result.is_ok() {
            self.handle = None;
        }
        result
    }
}

impl Drop for MutationFileCloseGuard {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let stage = self.stage.take();
        let transfer = self.transfer.take();
        runtime.spawn(async move {
            let _ = handle.close().await;
            drop(stage);
            drop(transfer);
        });
    }
}

/// Removes a provisional lock if its request ends before the reply is built.
/// Lock table cleanup is synchronous, so dropping a cancelled future removes
/// the grant before another request can observe it.
struct LockGrantGuard {
    locks: Arc<ArcSwap<DavLockTable>>,
    token: Option<String>,
}

/// Publish the table without `token`. The closure only builds a value, so
/// `rcu` may run it again when another writer published first.
fn remove_lock(locks: &ArcSwap<DavLockTable>, token: &str) {
    locks.rcu(|current| {
        if !current.holds(token) {
            return Arc::clone(current);
        }
        let mut next = DavLockTable::clone(current);
        next.remove(token);
        Arc::new(next)
    });
}

impl LockGrantGuard {
    fn new(locks: Arc<ArcSwap<DavLockTable>>, token: String) -> Self {
        Self {
            locks,
            token: Some(token),
        }
    }

    fn disarm(&mut self) {
        self.token = None;
    }
}

impl Drop for LockGrantGuard {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        remove_lock(&self.locks, &token);
    }
}

/// Optional server-side Basic authentication.
#[derive(Debug, Clone)]
pub struct WebdavCredentials {
    pub username: String,
    pub password: String,
}

/// Session policy.  The defaults are intentionally bounded for HTTP request
/// bodies while retaining the upstream 256 KiB XML budget.
#[derive(Clone)]
pub struct WebdavSessionOptions {
    pub credentials: Option<WebdavCredentials>,
    pub realm: String,
    pub read_chunk_bytes: usize,
    pub max_xml_bytes: usize,
    pub max_body_bytes: Option<usize>,
    pub now: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    pub locks: DavLockTableOptions,
    pub debug: bool,
}

impl std::fmt::Debug for WebdavSessionOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebdavSessionOptions")
            .field(
                "credentials",
                &self.credentials.as_ref().map(|_| "configured"),
            )
            .field("realm", &self.realm)
            .field("read_chunk_bytes", &self.read_chunk_bytes)
            .field("max_xml_bytes", &self.max_xml_bytes)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("locks", &self.locks)
            .field("debug", &self.debug)
            .finish()
    }
}

impl Default for WebdavSessionOptions {
    fn default() -> Self {
        Self {
            credentials: None,
            realm: "mountx".to_owned(),
            read_chunk_bytes: READ_CHUNK_BYTES,
            max_xml_bytes: crate::constants::MAX_XML_BYTES,
            max_body_bytes: Some(crate::constants::DEFAULT_MAX_REQUEST_BYTES),
            now: None,
            locks: DavLockTableOptions::default(),
            debug: true,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct WebdavSessionStats {
    pub requests: u64,
    pub replies: u64,
    pub errors: u64,
    pub methods: BTreeMap<String, u64>,
    pub assertions: u64,
}

/// Synchronous callback used by a session to report one request that ended in
/// an error reply. The request head is owned by the callback so adapters can
/// safely hand it to another runtime without borrowing the dispatch future.
pub type WebdavErrorHook = Arc<dyn Fn(WebdavError, WebdavRequestHead) + Send + Sync + 'static>;

/// Optional request-level hooks for a [`WebdavSession`]. Kept separate from
/// [`WebdavSessionOptions`] so existing option literals remain compatible.
#[derive(Clone, Default)]
pub struct WebdavSessionHooks {
    pub on_error: Option<WebdavErrorHook>,
}

#[derive(Debug, Clone)]
struct Failure {
    path: String,
    collection: bool,
    status: u16,
}

#[derive(Debug, Clone)]
struct Guard {
    now: i64,
    submitted: Vec<String>,
    lists: Option<Vec<crate::protocol::IfList>>,
}

#[derive(Debug, Clone)]
struct ResourceState {
    tokens: Vec<String>,
    etag: Option<String>,
}

struct PropertyOutcome {
    name: DavPropertyName,
    status: u16,
    condition: Option<String>,
    set_mtime_ms: Option<i64>,
}

/// A request/reply WebDAV session.  One session is shared by every HTTP
/// connection for a server, so its lock table is the share's lock table.
pub struct WebdavSession {
    pub driver: Arc<dyn FsDriver>,
    /// The share's lock table, replaced whole on every change. A request
    /// reads one loaded snapshot and takes no lock; expired locks are skipped
    /// by readers and dropped by the next change.
    pub locks: Arc<ArcSwap<DavLockTable>>,
    pub options: WebdavSessionOptions,
    hooks: WebdavSessionHooks,
    pub(crate) transfer_tasks: Option<crate::server::TransferTasks>,
    requests: AtomicU64,
    replies: AtomicU64,
    errors: AtomicU64,
    /// Requests by method, keyed by the client's own method string. A slot
    /// is claimed by the first method to reach it and never changes key, so
    /// counting is a scan of claimed slots and one atomic add. The scalar
    /// counters above are atomics too, so a snapshot may show a request these
    /// do not yet count.
    methods: [OnceLock<(String, AtomicU64)>; METHOD_KEY_LIMIT],
    /// Requests whose method arrived after every slot was claimed.
    other_methods: AtomicU64,
}

// Only the state an in-flight COPY or MOVE may need after its request
// has gone away. Includes a share of the server's drain accounting.
struct Transfer {
    driver: Arc<dyn FsDriver>,
    locks: Arc<ArcSwap<DavLockTable>>,
    now: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    read_chunk_bytes: usize,
    _task: Option<crate::server::StreamTaskGuard>,
}

impl Transfer {
    fn new(session: &WebdavSession) -> Arc<Self> {
        Arc::new(Self {
            driver: session.driver.clone(),
            locks: session.locks.clone(),
            now: session.options.now.clone(),
            read_chunk_bytes: session.options.read_chunk_bytes.max(1),
            _task: session.transfer_tasks.as_ref().map(|tasks| tasks.begin()),
        })
    }

    async fn committed(&self, source: Option<&str>, destination: &str) -> Result<(), WebdavError> {
        let now = self.now.as_ref().map_or_else(now_ms, |clock| clock());
        for path in source.into_iter().chain([destination]) {
            discard_unmapped(self.driver.as_ref(), &self.locks, path, now).await;
        }
        durability_barrier(self.driver.as_ref()).await
    }
}

/// How many distinct method strings are counted under their own name. The
/// string is the client's, so past this many a new one is counted as
/// [`OTHER_METHODS`] rather than growing the map without bound.
const METHOD_KEY_LIMIT: usize = 64;
const OTHER_METHODS: &str = "OTHER";

impl std::fmt::Debug for WebdavSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebdavSession")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl WebdavSession {
    pub fn new(driver: Arc<dyn FsDriver>, options: WebdavSessionOptions) -> Self {
        Self::new_with_hooks(driver, options, WebdavSessionHooks::default())
    }

    pub fn new_with_hooks(
        driver: Arc<dyn FsDriver>,
        options: WebdavSessionOptions,
        hooks: WebdavSessionHooks,
    ) -> Self {
        Self {
            driver,
            locks: Arc::new(ArcSwap::from_pointee(DavLockTable::new(
                options.locks.clone(),
            ))),
            options,
            hooks,
            transfer_tasks: None,
            requests: AtomicU64::new(0),
            replies: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            methods: [const { OnceLock::new() }; METHOD_KEY_LIMIT],
            other_methods: AtomicU64::new(0),
        }
    }

    pub fn stats(&self) -> WebdavSessionStats {
        let mut methods = BTreeMap::new();
        for (method, count) in self.methods.iter().filter_map(OnceLock::get) {
            let count = count.load(Ordering::Relaxed);
            if count != 0 {
                methods.insert(method.clone(), count);
            }
        }
        let other = self.other_methods.load(Ordering::Relaxed);
        if other != 0 {
            // A client may send the literal method "OTHER"; it shares the key.
            *methods.entry(OTHER_METHODS.to_owned()).or_default() += other;
        }
        WebdavSessionStats {
            requests: self.requests.load(Ordering::Relaxed),
            replies: self.replies.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            methods,
            // The session records no assertions.
            assertions: 0,
        }
    }

    pub fn assertions(&self) -> Vec<String> {
        // The session records no assertions.
        Vec::new()
    }

    pub fn lock_count(&self) -> usize {
        let now = self.now();
        self.locks.load().size_at(now)
    }

    /// Return the active write locks in this session after expiring stale
    /// entries. The transport keeps the lock table private to request
    /// dispatch, but embedders need a read-only state view for lifecycle and
    /// parity inspection.
    pub fn lock_records(&self) -> Vec<DavLock> {
        let now = self.now();
        self.locks
            .load()
            .all_at(now)
            .iter()
            .map(|lock| DavLock::clone(lock))
            .collect()
    }

    /// Answer one request and never reject.  Driver and protocol errors become
    /// one response, matching the upstream exactly-one-reply contract.
    pub async fn handle_request<B>(&self, head: WebdavRequestHead, body: B) -> WebdavResponse
    where
        B: AsRef<[u8]> + Send,
    {
        self.handle_request_stream(head, BytesRequestBody::new(body.as_ref()))
            .await
    }

    /// Record and answer a request rejected by an HTTP adapter before body
    /// dispatch. This keeps transport-level size preflights on the same
    /// request, error-hook, and reply-statistics path as session dispatch.
    pub(crate) fn reject_request(
        &self,
        head: &WebdavRequestHead,
        error: WebdavError,
    ) -> WebdavResponse {
        self.count_request(&head.method);
        self.report_error(&error, head);
        let mut response = fault_response(&error);
        if head.method.eq_ignore_ascii_case("HEAD") {
            response.body = None;
        }
        self.count_reply(response.status);
        response
    }

    /// Answer one request from an asynchronous body stream and never reject.
    ///
    /// `PUT` writes each non-empty chunk before asking the transport for the
    /// next one. XML request grammars remain bounded and buffered. Any body
    /// left after dispatch is drained while its framing remains trustworthy;
    /// a non-recoverable body fault is reported and closes the connection
    /// boundary instead of being treated as reusable EOF.
    pub async fn handle_request_stream<B>(
        &self,
        head: WebdavRequestHead,
        mut body: B,
    ) -> WebdavResponse
    where
        B: WebdavRequestBody + Send + Unpin,
    {
        self.count_request(&head.method);
        let result = self.dispatch_stream(&head, &mut body).await;
        let dispatch_body_fault = matches!(&result, Err(WebdavError::Body(_)));
        let drain_error = drain_body(&mut body).await;
        if let Some(error) = drain_error.as_ref()
            && !is_recoverable_body_drain_error(error)
            && result.is_ok()
        {
            self.report_error(error, &head);
        }
        let mut response = match result {
            Ok(response) => response,
            Err(error) => {
                self.report_error(&error, &head);
                fault_response(&error)
            }
        };
        if dispatch_body_fault
            || drain_error
                .as_ref()
                .is_some_and(|error| !is_recoverable_body_drain_error(error))
        {
            response
                .headers
                .insert("connection".to_owned(), "close".to_owned());
        }
        if head.method.eq_ignore_ascii_case("HEAD") {
            response.body = None;
        }
        self.count_reply(response.status);
        response
    }

    async fn dispatch_stream<B>(
        &self,
        head: &WebdavRequestHead,
        body: &mut B,
    ) -> Result<WebdavResponse, WebdavError>
    where
        B: WebdavRequestBody + Unpin,
    {
        let method = head.method.to_ascii_uppercase();
        self.authorize(head)?;
        if method == "OPTIONS" {
            return Ok(self.options_response());
        }
        let path = crate::protocol::parse_target_path(&head.target)?;
        let guard = self.guard(head, &path, method != "LOCK").await?;
        match method.as_str() {
            "GET" | "HEAD" => self.get(head, &path).await,
            "PUT" => self.put(head, &path, body, &guard).await,
            "DELETE" => self.delete(head, &path, &guard).await,
            "MKCOL" => self.mkcol(&path, body, &guard).await,
            "COPY" => self.copy_or_move(head, &path, false, &guard).await,
            "MOVE" => self.copy_or_move(head, &path, true, &guard).await,
            "PROPFIND" => self.propfind(head, &path, body, &guard).await,
            "PROPPATCH" => self.proppatch(&path, body, &guard).await,
            "LOCK" => self.lock(head, &path, body, &guard).await,
            "UNLOCK" => self.unlock(head, &path),
            _ => Err(refuse(405).with_header("allow", ALLOW_HEADER).into()),
        }
    }

    fn count_request(&self, method: &str) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        for slot in &self.methods {
            // Slots are claimed in order, so the first unclaimed one ends the
            // scan: either this request claims it or it lost to another
            // method and moves on. The key is only allocated for a claim.
            let (key, count) = match slot.get() {
                Some(claimed) => claimed,
                None => slot.get_or_init(|| (method.to_ascii_uppercase(), AtomicU64::new(0))),
            };
            if key.eq_ignore_ascii_case(method) {
                count.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        self.other_methods.fetch_add(1, Ordering::Relaxed);
    }

    fn count_reply(&self, status: u16) {
        self.replies.fetch_add(1, Ordering::Relaxed);
        if status >= 400 {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn report_error(&self, error: &WebdavError, head: &WebdavRequestHead) {
        let Some(hook) = self.hooks.on_error.as_ref().cloned() else {
            return;
        };
        let error = error.clone();
        let head = head.clone();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            hook(error, head);
        }));
    }

    fn now(&self) -> i64 {
        self.options.now.as_ref().map_or_else(now_ms, |now| now())
    }

    fn authorize(&self, head: &WebdavRequestHead) -> Result<(), WebdavError> {
        let Some(credentials) = &self.options.credentials else {
            return Ok(());
        };
        let valid = head.headers.get("authorization").is_some_and(|header| {
            basic_authorization(header, &credentials.username, &credentials.password)
        });
        if valid {
            return Ok(());
        }
        let realm = self.options.realm.replace(['"', '\\'], "");
        Err(DavFault::new(401)
            .with_header(
                "www-authenticate",
                format!("Basic realm=\"{realm}\", charset=\"UTF-8\""),
            )
            .into())
    }

    fn options_response(&self) -> WebdavResponse {
        let mut response = WebdavResponse::empty(200);
        response
            .headers
            .insert("dav".to_owned(), DAV_COMPLIANCE.to_owned());
        response
            .headers
            .insert("allow".to_owned(), ALLOW_HEADER.to_owned());
        response
            .headers
            .insert("ms-author-via".to_owned(), MS_AUTHOR_VIA.to_owned());
        response
            .headers
            .insert("accept-ranges".to_owned(), "bytes".to_owned());
        response
    }

    async fn get(
        &self,
        head: &WebdavRequestHead,
        path: &str,
    ) -> Result<WebdavResponse, WebdavError> {
        let stats = self.stat(path).await?;
        if stats.is_directory() {
            return Err(refuse(405)
                .with_header("allow", ALLOW_HEADER)
                .with_message("a collection has no GET body")
                .into());
        }
        if !stats.is_file() {
            return Err(refuse(403)
                .with_message("that resource is not a regular file")
                .into());
        }
        if head.method.eq_ignore_ascii_case("HEAD") {
            return self
                .get_headers(head, &stats)
                .map(|(response, _, _)| response);
        }
        let mut opened = ReadHandleGuard(Some(self.driver.open(path, "r", 0).await?));
        let result = async {
            let handle = opened.0.as_ref().expect("opened read handle");
            let stats = match handle.pin_read_version().await? {
                Some(stats) => stats,
                None => handle.stat().await?,
            };
            if !stats.is_file() {
                return Err(refuse(403)
                    .with_message("that resource is not a regular file")
                    .into());
            }
            self.get_headers(head, &stats)
        }
        .await;
        match result {
            Ok((mut response, start, length)) if length != 0 => {
                response.body = Some(WebdavBody::File(FileBody {
                    handle: crate::response_handle::ResponseHandle::wrap(
                        opened.0.take().expect("opened read handle"),
                    ),
                    start,
                    length,
                    chunk_size: self.options.read_chunk_bytes.max(1),
                }));
                Ok(response)
            }
            result => {
                let close = opened.close().await;
                match result {
                    Err(error) => Err(error),
                    Ok((response, _, _)) => {
                        close?;
                        Ok(response)
                    }
                }
            }
        }
    }

    fn get_headers(
        &self,
        head: &WebdavRequestHead,
        stats: &Stats,
    ) -> Result<(WebdavResponse, u64, u64), WebdavError> {
        let conditional = evaluate_conditionals(&head.headers, Some(stats), &head.method);
        if conditional.status == 304 {
            return Ok((
                WebdavResponse {
                    status: 304,
                    headers: self.resource_headers(stats),
                    body: None,
                },
                0,
                0,
            ));
        }
        if conditional.status == 412 {
            return Err(refuse(412)
                .with_message("a conditional header did not match this resource")
                .into());
        }
        let range = parse_range(head.headers.get("range").map(String::as_str), stats.size);
        let mut headers = self.resource_headers(stats);
        let (status, start, length) = match range {
            RangeSpec::Full => (200, 0, stats.size),
            RangeSpec::Range { start, length, end } => {
                headers.insert(
                    "content-range".to_owned(),
                    format!("bytes {start}-{end}/{}", stats.size),
                );
                (206, start, length)
            }
            RangeSpec::Unsatisfiable => {
                return Err(refuse(416)
                    .with_header("content-range", format!("bytes */{}", stats.size))
                    .into());
            }
        };
        headers.insert("content-length".to_owned(), length.to_string());
        Ok((
            WebdavResponse {
                status,
                headers,
                body: None,
            },
            start,
            length,
        ))
    }

    fn resource_headers(&self, stats: &Stats) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_owned(), RESOURCE_CONTENT_TYPE.to_owned());
        headers.insert(
            "last-modified".to_owned(),
            format_http_date_ms(stats.mtime_ms),
        );
        headers.insert("etag".to_owned(), resource_etag(stats));
        headers.insert("accept-ranges".to_owned(), "bytes".to_owned());
        headers
    }

    async fn put<B>(
        &self,
        head: &WebdavRequestHead,
        path: &str,
        body: &mut B,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError>
    where
        B: WebdavRequestBody + Unpin,
    {
        if head.headers.contains_key("content-range") {
            return Err(refuse(400)
                .with_message("Content-Range is not allowed on PUT")
                .into());
        }
        if path == "/" {
            return Err(refuse(405).with_header("allow", ALLOW_HEADER).into());
        }
        let existing = self.stat_or_absent(path).await?;
        if existing.as_ref().is_some_and(Stats::is_directory) {
            return Err(refuse(405).with_header("allow", ALLOW_HEADER).into());
        }
        self.require_collection(&parent(path)).await?;
        self.require_writable(path, guard, existing.is_none())?;
        self.check_conditionals(head, existing.as_ref())?;
        self.write_file_stream(path, body).await?;
        self.durability_barrier().await?;
        let stats = self.stat_or_absent(path).await?;
        let mut headers = BTreeMap::new();
        headers.insert("content-length".to_owned(), "0".to_owned());
        if let Some(stats) = stats {
            headers.insert("etag".to_owned(), resource_etag(&stats));
            headers.insert(
                "last-modified".to_owned(),
                format_http_date_ms(stats.mtime_ms),
            );
        }
        Ok(WebdavResponse {
            status: if existing.is_some() { 204 } else { 201 },
            headers,
            body: None,
        })
    }

    async fn write_file_stream<B>(&self, path: &str, body: &mut B) -> Result<(), WebdavError>
    where
        B: WebdavRequestBody + Unpin,
    {
        // Keep the destination write in place. The pinned WebDAV oracle opens
        // the resource at the first body byte and deliberately leaves a
        // written prefix when the request body fails; staging here would
        // change that supported protocol contract and would require a
        // stronger atomic-replace guarantee than FsDriver exposes.
        let cap = self.options.max_body_bytes;
        let mut close_guard = None;
        let mut written = 0_u64;
        let result: Result<(), WebdavError> = async {
            while let Some(chunk) = next_body_chunk(body).await {
                let chunk = chunk?;
                if chunk.is_empty() {
                    continue;
                }
                let chunk_len = chunk.len() as u64;
                if cap.is_some_and(|limit| {
                    written > limit as u64 || chunk_len > (limit as u64).saturating_sub(written)
                }) {
                    return Err(WebdavError::from(
                        refuse(413).with_message("the PUT body exceeds its byte budget"),
                    ));
                }
                if close_guard.is_none() {
                    close_guard = Some(MutationFileCloseGuard::new(
                        self.driver.open(path, "w", 0o666).await?,
                    ));
                }
                let file = close_guard
                    .as_ref()
                    .expect("PUT handle opened above")
                    .handle();
                let mut offset = 0_usize;
                while offset < chunk.len() {
                    let position = written.checked_add(offset as u64).ok_or_else(|| {
                        WebdavError::from(FsError::new(ErrorCode::Eio).with_syscall("write"))
                    })?;
                    let count = file.write(&chunk[offset..], Some(position)).await?;
                    if count == 0 || count > chunk.len() - offset {
                        return Err(WebdavError::from(
                            FsError::new(ErrorCode::Eio).with_syscall("write"),
                        ));
                    }
                    offset += count;
                }
                written = written.checked_add(chunk_len).ok_or_else(|| {
                    WebdavError::from(FsError::new(ErrorCode::Eio).with_syscall("write"))
                })?;
            }
            if close_guard.is_none() {
                // An empty request still creates or truncates the resource.
                close_guard = Some(MutationFileCloseGuard::new(
                    self.driver.open(path, "w", 0o666).await?,
                ));
            }
            Ok::<(), WebdavError>(())
        }
        .await;
        let close = match close_guard.as_mut() {
            Some(guard) => guard.close().await.map_err(WebdavError::from),
            None => Ok(()),
        };
        match (result, close) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    async fn write_file(&self, path: &str, body: &[u8]) -> Result<(), WebdavError> {
        let mut close_guard =
            MutationFileCloseGuard::new(self.driver.open(path, "w", 0o666).await?);
        let handle = close_guard.handle();
        let result = async {
            let mut position = 0_u64;
            while position < body.len() as u64 {
                let remaining = body.len() - position as usize;
                let count = handle
                    .write(&body[position as usize..], Some(position))
                    .await?;
                if count == 0 || count > remaining {
                    return Err(FsError::new(ErrorCode::Eio).with_syscall("write"));
                }
                position += count as u64;
            }
            Ok::<(), FsError>(())
        }
        .await;
        let close = close_guard.close().await;
        result.and(close).map_err(WebdavError::from)
    }

    /// Await the driver's persistence barrier before acknowledging a
    /// filesystem mutation. Volatile drivers remain a successful no-op;
    /// durable drivers must implement `syncfs` or the request fails rather
    /// than reporting a false durable success.
    async fn durability_barrier(&self) -> Result<(), WebdavError> {
        durability_barrier(self.driver.as_ref()).await
    }

    async fn delete(
        &self,
        head: &WebdavRequestHead,
        path: &str,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError> {
        if path == "/" {
            return Err(refuse(403)
                .with_message("the root collection is the share itself")
                .into());
        }
        let stats = self.link_stat(path).await?;
        let depth = parse_depth(
            head.headers.get("depth").map(String::as_str),
            Depth::Infinity,
        )
        .ok_or_else(|| refuse(400).with_message("Depth must be 0, 1 or infinity"))?;
        if stats.is_directory() && depth != Depth::Infinity {
            return Err(refuse(400)
                .with_message("DELETE of a collection is Depth: infinity")
                .into());
        }
        self.require_writable(path, guard, true)?;
        let locked = self.locked_members(path, guard)?;
        if !locked.is_empty() {
            return Ok(Self::multistatus(&locked));
        }
        // A failure on the request resource is an ordinary HTTP error.
        // Only recursive collection deletion collects per-resource failures
        // into a multistatus (matching mountx's #delete / #deleteTree split).
        if !stats.is_directory() {
            self.driver.unlink(path).await?;
            self.discard_unmapped(path).await?;
            self.durability_barrier().await?;
            return Ok(WebdavResponse::empty(204));
        }
        let (failures, mutated) = Self::delete_tree(self.driver.as_ref(), path).await;
        self.discard_unmapped(path).await?;
        if mutated {
            self.durability_barrier().await?;
        }
        if failures.is_empty() {
            Ok(WebdavResponse::empty(204))
        } else {
            Ok(Self::multistatus(&failures))
        }
    }

    fn delete_tree<'a>(
        driver: &'a dyn FsDriver,
        path: &'a str,
    ) -> Pin<Box<dyn Future<Output = (Vec<Failure>, bool)> + Send + 'a>> {
        Box::pin(async move {
            let entries = match driver.readdir_bounded(path, MAX_DIRECTORY_ENTRIES).await {
                Ok(entries) => entries,
                Err(error) if is_absent(&error) => return (Vec::new(), false),
                Err(error) => {
                    return (
                        vec![Failure {
                            path: path.to_owned(),
                            collection: true,
                            status: status_for_error(error.code),
                        }],
                        false,
                    );
                }
            };
            let mut failures = Vec::new();
            let mut mutated = false;
            for entry in entries {
                let child = join(path, &entry.name);
                if entry.file_type == FileType::Directory {
                    let (child_failures, child_mutated) = Self::delete_tree(driver, &child).await;
                    failures.extend(child_failures);
                    mutated |= child_mutated;
                } else {
                    match driver.unlink(&child).await {
                        Ok(()) => mutated = true,
                        Err(error) if is_absent(&error) => {}
                        Err(error) => failures.push(Failure {
                            path: child,
                            collection: false,
                            status: status_for_error(error.code),
                        }),
                    }
                }
            }
            if failures.is_empty() {
                match driver.rmdir(path).await {
                    Ok(()) => mutated = true,
                    Err(error) if is_absent(&error) => {}
                    Err(error) => failures.push(Failure {
                        path: path.to_owned(),
                        collection: true,
                        status: status_for_error(error.code),
                    }),
                }
            }
            (failures, mutated)
        })
    }

    async fn mkcol<B>(
        &self,
        path: &str,
        body: &mut B,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError>
    where
        B: WebdavRequestBody + Unpin,
    {
        let body = collect_body_stream(body, self.options.max_xml_bytes).await?;
        if !body.is_empty() {
            return Err(refuse(415)
                .with_message("this server defines no MKCOL request body")
                .into());
        }
        if path == "/" || self.stat_or_absent(path).await?.is_some() {
            return Err(refuse(405).with_header("allow", ALLOW_HEADER).into());
        }
        self.require_collection(&parent(path)).await?;
        self.require_writable(path, guard, true)?;
        self.driver.mkdir(path, MkdirOptions::default()).await?;
        self.durability_barrier().await?;
        Ok(WebdavResponse::empty(201))
    }

    async fn copy_or_move(
        &self,
        head: &WebdavRequestHead,
        path: &str,
        moving: bool,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError> {
        let destination = parse_destination(
            head.headers.get("destination").map(String::as_str),
            head.headers.get("host").map(String::as_str),
        )?;
        let overwrite = parse_overwrite(head.headers.get("overwrite").map(String::as_str))
            .ok_or_else(|| refuse(400).with_message("Overwrite must be T or F"))?;
        let depth = parse_depth(
            head.headers.get("depth").map(String::as_str),
            Depth::Infinity,
        )
        .ok_or_else(|| refuse(400).with_message("Depth is invalid"))?;
        if moving && depth != Depth::Infinity {
            return Err(refuse(400).with_message("MOVE is Depth: infinity").into());
        }
        if !moving && depth == Depth::One {
            return Err(refuse(400)
                .with_message("COPY is Depth: 0 or infinity")
                .into());
        }
        let stats = self.stat(path).await?;
        if path == "/" {
            return Err(refuse(403)
                .with_message("the root collection is the share itself")
                .into());
        }
        if destination == path {
            return Err(refuse(403)
                .with_message("the destination is the source")
                .into());
        }
        if !moving && stats.is_directory() && self.link_stat(path).await?.is_symbolic_link() {
            return Err(refuse(403)
                .with_message("a symbolic link to a collection is not a collection to copy")
                .into());
        }
        if stats.is_directory() && mount_rs_core::path::is_path_inside(&destination, path) {
            return Err(refuse(403)
                .with_message("the destination is inside the source collection")
                .into());
        }
        self.require_collection(&parent(&destination)).await?;
        let existing = self.stat_or_absent(&destination).await?;
        if moving {
            self.require_writable(path, guard, true)?;
        }
        self.require_writable(&destination, guard, existing.is_none())?;
        let mut locked = Vec::new();
        if moving {
            locked.extend(self.locked_members(path, guard)?);
        }
        if existing.is_some() {
            locked.extend(self.locked_members(&destination, guard)?);
        }
        if !locked.is_empty() {
            return Ok(Self::multistatus(&locked));
        }
        if existing.is_some() && !overwrite {
            return Err(refuse(412)
                .with_message("the destination exists and Overwrite is F")
                .into());
        }
        // Never replace a source ancestor, even for a file source or Depth: 0.
        if mount_rs_core::path::is_path_inside(path, &destination) {
            return Err(refuse(403)
                .with_message("the destination contains the source")
                .into());
        }
        if let Some(target) = &existing {
            if stats.ino != 0 && (stats.dev, stats.ino) == (target.dev, target.ino) {
                return Err(refuse(403)
                    .with_message("the destination names the source")
                    .into());
            }
            if target.is_directory() {
                self.check_collection_overlap(path, target).await?;
                // Never enumerate and delete a linked collection's children.
                if self.link_stat(&destination).await?.is_symbolic_link()
                    || self.link_stat(path).await?.is_symbolic_link()
                {
                    return Err(refuse(403)
                        .with_message("a collection overwrite cannot follow symbolic links")
                        .into());
                }
            }
        }
        // A file can also displace a directory. Its destination parent
        // must be usable for the guarded rename back from the backup.
        if stats.is_directory() || existing.as_ref().is_some_and(Stats::is_directory) {
            self.check_collection_overlap(&destination, &stats).await?;
        }
        // Even a non-atomic driver may need to read the source before
        // replacing a file. Never unlink the destination on its behalf.
        let replace_on_move =
            moving && stats.is_file() && existing.as_ref().is_some_and(Stats::is_file);
        if !moving && !stats.is_file() && !stats.is_directory() {
            return Ok(Self::multistatus(&[Failure {
                path: path.to_owned(),
                collection: false,
                status: 403,
            }]));
        }
        let transfer = Transfer::new(self);
        if let Some(target) = &existing
            && !replace_on_move
            && self.driver.capabilities().atomic_rename
        {
            return transfer
                .overwrite(path, &destination, &stats, target, moving, depth)
                .await;
        }
        // Open once before destructive overwrite. A successful stat does
        // not guarantee that the source can be opened for reading.
        let copy_source = if !moving && existing.is_some() && stats.is_file() {
            match CopySource::open(transfer.clone(), path).await {
                Ok(source) => Some(source),
                Err(error) => {
                    return Ok(Self::multistatus(&[Failure {
                        path: path.to_owned(),
                        collection: false,
                        status: status_for_error(error.code),
                    }]));
                }
            }
        } else {
            None
        };
        let mut mutated = false;
        if existing.is_some() && !replace_on_move {
            let (failures, deleted) = if existing.as_ref().is_some_and(Stats::is_directory) {
                Self::delete_tree(self.driver.as_ref(), &destination).await
            } else {
                match self.driver.unlink(&destination).await {
                    Ok(()) => (Vec::new(), true),
                    Err(FsError {
                        code: ErrorCode::Enoent,
                        ..
                    }) => (Vec::new(), false),
                    Err(error) => (
                        vec![Failure {
                            path: destination.clone(),
                            collection: false,
                            status: status_for_error(error.code),
                        }],
                        false,
                    ),
                }
            };
            mutated |= deleted;
            if !failures.is_empty() {
                if let Some(source) = copy_source {
                    let _ = source.file.finish_copy().await;
                }
                if mutated {
                    self.durability_barrier().await?;
                }
                return Ok(Self::multistatus(&failures));
            }
        }
        if moving {
            transfer.move_direct(path, &destination, &stats).await?;
        } else {
            let (failures, copied) = transfer
                .copy_tree(
                    path,
                    &destination,
                    &stats,
                    depth == Depth::Infinity,
                    copy_source,
                    None,
                )
                .await;
            mutated |= copied;
            self.discard_unmapped(&destination).await?;
            if mutated {
                self.durability_barrier().await?;
            }
            if !failures.is_empty() {
                return Ok(Self::multistatus(&failures));
            }
        }
        Ok(WebdavResponse::empty(if existing.is_some() {
            204
        } else {
            201
        }))
    }

    /// A path comparison alone misses case aliases and directory links.
    /// A link can skip an ancestor of its target entirely. Without a
    /// resolved path the driver cannot prove these trees are disjoint.
    async fn check_collection_overlap(
        &self,
        path: &str,
        collection: &Stats,
    ) -> Result<(), WebdavError> {
        for (end, _) in path.match_indices('/').skip(1) {
            let entry = self.link_stat(&path[..end]).await?;
            if entry.is_symbolic_link()
                || (entry.ino != 0 && (entry.dev, entry.ino) == (collection.dev, collection.ino))
            {
                return Err(refuse(403)
                    .with_message("the collections overlap or traverse a symbolic link")
                    .into());
            }
        }
        Ok(())
    }
}

impl Transfer {
    fn copy_tree<'a>(
        self: &'a Arc<Self>,
        source: &'a str,
        destination: &'a str,
        stats: &'a Stats,
        deep: bool,
        copy_source: Option<CopySource>,
        stage: Option<&'a Arc<Temporary>>,
    ) -> Pin<Box<dyn Future<Output = (Vec<Failure>, bool)> + Send + 'a>> {
        Box::pin(async move {
            if !stats.is_directory() {
                if !stats.is_file() {
                    return (
                        vec![Failure {
                            path: source.to_owned(),
                            collection: false,
                            status: 403,
                        }],
                        false,
                    );
                }
                return match self
                    .copy_file(source, destination, copy_source, stage)
                    .await
                {
                    Ok(()) => (Vec::new(), true),
                    Err(error) => (
                        vec![Failure {
                            path: source.to_owned(),
                            collection: false,
                            status: status_of_error(&error),
                        }],
                        false,
                    ),
                };
            }
            let created = match stage {
                Some(stage) => stage.create_subdirectory(destination).await,
                None => {
                    self.driver
                        .mkdir(destination, MkdirOptions::default())
                        .await
                }
            };
            if let Err(error) = created {
                return (
                    vec![Failure {
                        path: source.to_owned(),
                        collection: true,
                        status: status_for_error(error.code),
                    }],
                    false,
                );
            }
            (
                self.copy_children(source, destination, deep, stage).await,
                true,
            )
        })
    }

    async fn copy_children(
        self: &Arc<Self>,
        source: &str,
        destination: &str,
        deep: bool,
        stage: Option<&Arc<Temporary>>,
    ) -> Vec<Failure> {
        if !deep {
            return Vec::new();
        }
        let entries = match self
            .driver
            .readdir_bounded(source, MAX_DIRECTORY_ENTRIES)
            .await
        {
            Ok(entries) => entries,
            Err(error) => {
                return vec![Failure {
                    path: source.to_owned(),
                    collection: true,
                    status: status_for_error(error.code),
                }];
            }
        };
        let mut failures = Vec::new();
        for entry in entries {
            let child = join(source, &entry.name);
            let target = join(destination, &entry.name);
            let child_stats = match stat_or_absent(self.driver.as_ref(), &child).await {
                Ok(Some(stats)) => stats,
                // Do not replace a complete tree with a staged tree that
                // silently lost a listed source member.
                Ok(None) if stage.is_some() => {
                    failures.push(Failure {
                        path: child,
                        collection: entry.is_directory(),
                        status: 404,
                    });
                    continue;
                }
                Ok(None) => continue,
                Err(error) => {
                    failures.push(Failure {
                        path: child,
                        collection: entry.file_type == FileType::Directory,
                        status: status_of_error(&error),
                    });
                    continue;
                }
            };
            if entry.file_type == FileType::Symlink && child_stats.is_directory() {
                failures.push(Failure {
                    path: child,
                    collection: true,
                    status: 403,
                });
            } else {
                let (child_failures, _) = self
                    .copy_tree(&child, &target, &child_stats, true, None, stage)
                    .await;
                failures.extend(child_failures);
            }
        }
        failures
    }

    async fn copy_file(
        self: &Arc<Self>,
        source: &str,
        destination: &str,
        copy_source: Option<CopySource>,
        stage: Option<&Arc<Temporary>>,
    ) -> Result<(), WebdavError> {
        let from = match copy_source {
            Some(handle) => handle,
            None => CopySource::open(self.clone(), source).await?,
        };
        let opened = match stage {
            Some(stage) => stage.create_child(destination).await,
            None => self.open_copy_file(destination, "w", 0o666).await,
        };
        let to = match opened {
            Ok(handle) => handle,
            Err(error) => {
                let _ = from.file.finish_copy().await;
                return Err(error.into());
            }
        };
        self.copy_handles(from, to).await.map_err(WebdavError::from)
    }

    async fn copy_handles(
        &self,
        from: CopySource,
        mut to: MutationFileCloseGuard,
    ) -> Result<(), FsError> {
        let size = from.size;
        let from_handle = from.file.handle();
        let result = async {
            let mut position = 0_u64;
            let mut buffer = vec![0_u8; self.read_chunk_bytes];
            while position < size {
                let wanted = (size - position).min(buffer.len() as u64) as usize;
                let count = from_handle
                    .read(&mut buffer[..wanted], Some(position))
                    .await?;
                if count == 0 {
                    return Err(FsError::new(ErrorCode::Eio)
                        .with_syscall("read")
                        .with_message("short WebDAV COPY source"));
                }
                if count > wanted {
                    return Err(FsError::new(ErrorCode::Eio)
                        .with_syscall("read")
                        .with_message("driver returned more bytes than requested"));
                }
                let mut written = 0;
                while written < count {
                    let n = to
                        .write_copy(&mut buffer, written..count, position + written as u64)
                        .await?;
                    if n == 0 || n > count - written {
                        return Err(FsError::new(ErrorCode::Eio).with_syscall("write"));
                    }
                    written += n;
                }
                position += count as u64;
            }
            Ok::<(), FsError>(())
        }
        .await;
        let close_to = to.finish_copy().await;
        let close_from = from.file.finish_copy().await;
        result.and(close_to).and(close_from)
    }
}

impl WebdavSession {
    async fn propfind<B>(
        &self,
        head: &WebdavRequestHead,
        path: &str,
        body: &mut B,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError>
    where
        B: WebdavRequestBody + Unpin,
    {
        let depth = parse_depth(
            head.headers.get("depth").map(String::as_str),
            Depth::Infinity,
        )
        .ok_or_else(|| refuse(400).with_message("Depth must be 0, 1 or infinity"))?;
        if depth == Depth::Infinity {
            return Err(refuse(403)
                .with_condition("propfind-finite-depth", Vec::new())
                .into());
        }
        let body = collect_body_stream(body, self.options.max_xml_bytes).await?;
        let request = parse_propfind(&body, self.options.max_xml_bytes)?;
        let stats = self.stat(path).await?;
        let now = guard.now;
        let mut entries = vec![MultistatusEntry {
            href: href_of(path, stats.is_directory()),
            propstat: self.propstats(path, &stats, &request, now).await?,
            status: None,
        }];
        if depth == Depth::One && stats.is_directory() {
            let children = self
                .driver
                .readdir_bounded(path, MAX_DIRECTORY_ENTRIES)
                .await
                .map_err(propfind_directory_error)?;
            for entry in children {
                let child = join(path, &entry.name);
                match self.stat_or_absent(&child).await {
                    Ok(Some(child_stats)) => entries.push(MultistatusEntry {
                        href: href_of(&child, child_stats.is_directory()),
                        propstat: self.propstats(&child, &child_stats, &request, now).await?,
                        status: None,
                    }),
                    Ok(None) => {}
                    Err(error) => entries.push(MultistatusEntry {
                        href: href_of(&child, entry.file_type == FileType::Directory),
                        propstat: Vec::new(),
                        status: Some(status_of_error(&error)),
                    }),
                }
            }
        }
        Ok(crate::protocol::xml_body(
            207,
            &encode_multistatus(&entries),
            BTreeMap::new(),
        ))
    }

    async fn propstats(
        &self,
        path: &str,
        stats: &Stats,
        request: &PropfindRequest,
        now: i64,
    ) -> Result<Vec<Propstat>, WebdavError> {
        let explicit = matches!(request, PropfindRequest::Prop(_));
        let names: Vec<DavPropertyName> = match request {
            PropfindRequest::Allprop | PropfindRequest::Propname => crate::protocol::ALLPROP_NAMES
                .iter()
                .map(|name| dav_property(name))
                .collect(),
            PropfindRequest::Prop(names) => names.clone(),
        };
        let mut found = Vec::new();
        let mut missing = Vec::new();
        for name in names {
            match self.property(&name, path, stats, now).await? {
                Some(node) => found.push(if matches!(request, PropfindRequest::Propname) {
                    property_node(&name)
                } else {
                    node
                }),
                None if explicit => missing.push(property_node(&name)),
                None => {}
            }
        }
        let mut result = Vec::new();
        if !found.is_empty() || missing.is_empty() {
            result.push(Propstat {
                status: 200,
                props: found,
                condition: None,
            });
        }
        if !missing.is_empty() {
            result.push(Propstat {
                status: 404,
                props: missing,
                condition: None,
            });
        }
        Ok(result)
    }

    async fn property(
        &self,
        property: &DavPropertyName,
        path: &str,
        stats: &Stats,
        now: i64,
    ) -> Result<Option<XmlNode>, WebdavError> {
        if property.ns != DAV_NS {
            return Ok(None);
        }
        let name = property.name.as_str();
        let node = |text: String| XmlNode {
            name: name.to_owned(),
            ns: DAV_NS.to_owned(),
            text,
            children: Vec::new(),
        };
        Ok(match name {
            "creationdate" => Some(node(format_iso_date_ms(stats.birthtime_ms))),
            "displayname" => Some(node(if path == "/" {
                String::new()
            } else {
                basename(path)
            })),
            "getcontentlength" if !stats.is_directory() => Some(node(stats.size.to_string())),
            "getcontenttype" => Some(node(if stats.is_directory() {
                COLLECTION_CONTENT_TYPE.to_owned()
            } else {
                RESOURCE_CONTENT_TYPE.to_owned()
            })),
            "getetag" if !stats.is_directory() => Some(node(resource_etag(stats))),
            "getlastmodified" => Some(node(format_http_date_ms(stats.mtime_ms))),
            "resourcetype" => {
                let mut value = node(String::new());
                if stats.is_directory() {
                    value.children.push(XmlNode::dav("collection"));
                }
                Some(value)
            }
            "supportedlock" => Some(supported_lock_node()),
            "lockdiscovery" => {
                let locks = self.locks.load().covering_at(path, now);
                Some(lock_discovery_node(&locks, now))
            }
            "quota-available-bytes" | "quota-used-bytes" => self.quota(name, path).await?,
            _ => None,
        })
    }

    async fn quota(&self, name: &str, path: &str) -> Result<Option<XmlNode>, WebdavError> {
        let Ok(statfs) = self.driver.statfs(path).await else {
            return Ok(None);
        };
        let value = if name == "quota-available-bytes" {
            statfs.blocks_available.saturating_mul(statfs.block_size)
        } else {
            statfs
                .blocks
                .saturating_sub(statfs.blocks_free)
                .saturating_mul(statfs.block_size)
        };
        Ok(Some(XmlNode {
            name: name.to_owned(),
            ns: DAV_NS.to_owned(),
            text: value.to_string(),
            children: Vec::new(),
        }))
    }

    async fn proppatch<B>(
        &self,
        path: &str,
        body: &mut B,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError>
    where
        B: WebdavRequestBody + Unpin,
    {
        let body = collect_body_stream(body, self.options.max_xml_bytes).await?;
        let request = parse_proppatch(&body, self.options.max_xml_bytes)?;
        let stats = self.stat(path).await?;
        self.require_writable(path, guard, false)?;
        let mut outcomes = Vec::new();
        let writable_times = self.driver.capabilities().times;
        for instruction in request.instructions {
            match instruction {
                ProppatchInstruction::Set(instruction) => {
                    if instruction.name != dav_property("getlastmodified") || !writable_times {
                        outcomes.push(PropertyOutcome {
                            name: instruction.name,
                            status: 403,
                            condition: Some("cannot-modify-protected-property".to_owned()),
                            set_mtime_ms: None,
                        });
                    } else if let Some(mtime) =
                        crate::protocol::parse_http_date_ms(instruction.text.trim())
                    {
                        outcomes.push(PropertyOutcome {
                            name: instruction.name,
                            status: 200,
                            condition: None,
                            set_mtime_ms: Some(mtime),
                        });
                    } else {
                        outcomes.push(PropertyOutcome {
                            name: instruction.name,
                            status: 409,
                            condition: None,
                            set_mtime_ms: None,
                        });
                    }
                }
                ProppatchInstruction::Remove(name) => outcomes.push(PropertyOutcome {
                    name,
                    status: 403,
                    condition: Some("cannot-modify-protected-property".to_owned()),
                    set_mtime_ms: None,
                }),
            }
        }
        let blocked = outcomes.iter().any(|outcome| outcome.status != 200);
        let mut mutated = false;
        if !blocked {
            for outcome in &outcomes {
                if let Some(mtime) = outcome.set_mtime_ms {
                    self.driver.utimes(path, stats.atime_ms, mtime).await?;
                    mutated = true;
                }
            }
        }
        if mutated {
            self.durability_barrier().await?;
        }
        let mut propstats: Vec<Propstat> = Vec::new();
        for outcome in outcomes {
            let status = if blocked && outcome.status == 200 {
                424
            } else {
                outcome.status
            };
            let condition = if status == 424 {
                None
            } else {
                outcome.condition
            };
            if let Some(propstat) = propstats
                .iter_mut()
                .find(|propstat| propstat.status == status && propstat.condition == condition)
            {
                propstat.props.push(property_node(&outcome.name));
            } else {
                propstats.push(Propstat {
                    status,
                    props: vec![property_node(&outcome.name)],
                    condition,
                });
            }
        }
        Ok(crate::protocol::xml_body(
            207,
            &encode_multistatus(&[MultistatusEntry {
                href: href_of(path, stats.is_directory()),
                propstat: propstats,
                status: None,
            }]),
            BTreeMap::new(),
        ))
    }

    async fn lock<B>(
        &self,
        head: &WebdavRequestHead,
        path: &str,
        body: &mut B,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError>
    where
        B: WebdavRequestBody + Unpin,
    {
        let body = collect_body_stream(body, self.options.max_xml_bytes).await?;
        let info = parse_lock_info(&body, self.options.max_xml_bytes)?;
        let timeout = parse_timeout(head.headers.get("timeout").map(String::as_str));
        let Some(info) = info else {
            return self.refresh_lock(path, timeout, guard).await;
        };
        self.require_if(guard, path).await?;
        let depth = parse_depth(
            head.headers.get("depth").map(String::as_str),
            Depth::Infinity,
        )
        .ok_or_else(|| refuse(400).with_message("LOCK is Depth: 0 or infinity"))?;
        let depth = match depth {
            Depth::Zero => LockDepth::Zero,
            Depth::Infinity => LockDepth::Infinity,
            Depth::One => {
                return Err(refuse(400)
                    .with_message("LOCK does not support Depth: 1")
                    .into());
            }
        };
        let existing = self.stat_or_absent(path).await?;
        if let Some(conflict) =
            self.locks
                .load()
                .conflict_at(path, depth, info.exclusive, guard.now)
        {
            return Err(self.conflicting_lock(&conflict).into());
        }
        let collection = existing.as_ref().is_some_and(Stats::is_directory);
        if existing.is_none() {
            self.require_collection(&parent(path)).await?;
            self.require_writable(path, guard, true)?;
        }
        let grant = self.create_lock(
            &DavLockRequest {
                path: path.to_owned(),
                collection,
                depth,
                exclusive: info.exclusive,
                owner: info.owner,
                timeout,
            },
            guard.now,
        );
        let lock = match grant {
            Ok(lock) => lock,
            Err(LockRefusal::Conflict(lock)) => {
                return Err(self.conflicting_lock(&lock).into());
            }
            Err(LockRefusal::Full) => {
                return Err(refuse(503).with_message("the lock table is full").into());
            }
        };
        let mut grant_guard = LockGrantGuard::new(Arc::clone(&self.locks), lock.token.clone());
        if existing.is_none() {
            self.write_file(path, &[]).await?;
            self.durability_barrier().await?;
        }
        let mut headers = BTreeMap::new();
        headers.insert("lock-token".to_owned(), format_lock_token(&lock.token));
        let response = crate::protocol::xml_body(
            if existing.is_some() { 200 } else { 201 },
            &encode_lock_response(&lock, guard.now),
            headers,
        );
        grant_guard.disarm();
        Ok(response)
    }

    async fn refresh_lock(
        &self,
        path: &str,
        timeout: Option<crate::protocol::LockTimeout>,
        guard: &Guard,
    ) -> Result<WebdavResponse, WebdavError> {
        if guard.lists.is_none() {
            return Err(refuse(400)
                .with_message("a bodyless LOCK needs an If header")
                .into());
        }
        // The standard DAV:no-lock sentinel does not make a refresh
        // ambiguous. URI schemes are case-insensitive; other submitted token
        // URIs count even if stale, including configured DAV scheme tokens.
        let named_tokens = guard
            .submitted
            .iter()
            .filter(|token| {
                !token.split_once(':').is_some_and(|(scheme, value)| {
                    scheme.eq_ignore_ascii_case("DAV") && value == "no-lock"
                })
            })
            .count();
        if named_tokens > 1 {
            return Err(refuse(400)
                .with_message("a bodyless LOCK must name one lock token")
                .into());
        }
        let current = {
            let locks = self.locks.load();
            guard
                .submitted
                .iter()
                .filter_map(|token| locks.find_at(token, guard.now))
                .collect::<Vec<_>>()
        };
        if current.len() > 1 {
            return Err(refuse(400)
                .with_message("a bodyless LOCK must name one lock token")
                .into());
        }
        let Some(lock) = current.into_iter().next() else {
            return Err(refuse(412)
                .with_condition("lock-token-matches-request-uri", Vec::new())
                .into());
        };
        if !DavLockTable::in_scope(&lock, path) {
            return Err(refuse(412)
                .with_condition("lock-token-matches-request-uri", Vec::new())
                .into());
        }
        self.require_if(guard, path).await?;
        let mut refreshed = None;
        self.locks.rcu(
            |current| match current.with_refreshed(&lock.token, timeout, guard.now) {
                Some((next, lock)) => {
                    refreshed = Some(lock);
                    Arc::new(next)
                }
                None => {
                    refreshed = None;
                    Arc::clone(current)
                }
            },
        );
        let lock = refreshed.ok_or_else(|| {
            refuse(412).with_condition("lock-token-matches-request-uri", Vec::new())
        })?;
        Ok(crate::protocol::xml_body(
            200,
            &encode_lock_response(&lock, guard.now),
            BTreeMap::new(),
        ))
    }

    fn unlock(&self, head: &WebdavRequestHead, path: &str) -> Result<WebdavResponse, WebdavError> {
        let Some(token) = parse_lock_token(head.headers.get("lock-token").map(String::as_str))
        else {
            return Err(refuse(400)
                .with_message("UNLOCK needs a Lock-Token header")
                .into());
        };
        let now = self.now();
        // The check and the removal are one published change: a table that
        // changed in between is checked again.
        let mut unlocked = false;
        self.locks.rcu(|current| {
            unlocked = current
                .find_at(&token, now)
                .is_some_and(|lock| DavLockTable::in_scope(&lock, path));
            if !unlocked {
                return Arc::clone(current);
            }
            let mut next = DavLockTable::clone(current);
            next.remove(&token);
            Arc::new(next)
        });
        if !unlocked {
            return Err(refuse(409)
                .with_condition("lock-token-matches-request-uri", Vec::new())
                .into());
        }
        Ok(WebdavResponse::empty(204))
    }

    /// Grant `request` and publish the table holding it. A table another
    /// request changed first is tried again; the configured token generator
    /// is the embedder's callback, so its value is kept across those attempts
    /// and it runs at most once here.
    fn create_lock(&self, request: &DavLockRequest, now: i64) -> Result<Arc<DavLock>, LockRefusal> {
        let mut memo = None;
        loop {
            let current = self.locks.load_full();
            let (next, lock) = current.with_created(request, now, &mut memo)?;
            let previous = self.locks.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&previous, &current) {
                return Ok(lock);
            }
        }
    }

    fn conflicting_lock(&self, lock: &DavLock) -> DavFault {
        refuse(423).with_condition(
            "no-conflicting-lock",
            vec![href_of(&lock.path, lock.collection)],
        )
    }

    async fn guard(
        &self,
        head: &WebdavRequestHead,
        path: &str,
        evaluate: bool,
    ) -> Result<Guard, WebdavError> {
        let now = self.now();
        let lists = match head.headers.get("if") {
            None => None,
            Some(value) => Some(
                parse_if(value, head.headers.get("host").map(String::as_str)).ok_or_else(|| {
                    refuse(400).with_message("the If header is not valid RFC 4918 syntax")
                })?,
            ),
        };
        let submitted = lists
            .as_ref()
            .map_or_else(Vec::new, |lists| submitted_tokens(lists));
        let guard = Guard {
            now,
            submitted,
            lists,
        };
        if evaluate {
            self.require_if(&guard, path).await?;
        }
        Ok(guard)
    }

    async fn require_if(&self, guard: &Guard, path: &str) -> Result<(), WebdavError> {
        let Some(lists) = &guard.lists else {
            return Ok(());
        };
        if !self.evaluate_if(lists, path, guard.now).await? {
            return Err(refuse(412)
                .with_message("the If header evaluated to false")
                .into());
        }
        Ok(())
    }

    async fn evaluate_if(
        &self,
        lists: &[crate::protocol::IfList],
        path: &str,
        now: i64,
    ) -> Result<bool, WebdavError> {
        let mut states: HashMap<String, ResourceState> = HashMap::new();
        for list in lists {
            let state = if list.foreign {
                ResourceState {
                    tokens: Vec::new(),
                    etag: None,
                }
            } else {
                let resource = list.resource.as_deref().unwrap_or(path);
                if let Some(cached) = states.get(resource) {
                    cached.clone()
                } else {
                    let stats = self.stat_or_absent(resource).await?;
                    let tokens = self
                        .locks
                        .load()
                        .covering_at(resource, now)
                        .iter()
                        .map(|lock| lock.token.clone())
                        .collect();
                    let state = ResourceState {
                        tokens,
                        etag: stats
                            .as_ref()
                            .filter(|stats| !stats.is_directory())
                            .map(resource_etag),
                    };
                    states.insert(resource.to_owned(), state.clone());
                    state
                }
            };
            if list
                .conditions
                .iter()
                .all(|condition| condition_matches(condition, &state.tokens, state.etag.as_deref()))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn require_writable(
        &self,
        path: &str,
        guard: &Guard,
        membership: bool,
    ) -> Result<(), WebdavError> {
        // One snapshot answers for the path and its parent.
        let locks = self.locks.load();
        let mut blocking = locks
            .covering_at(path, guard.now)
            .into_iter()
            .filter(|lock| !guard.submitted.contains(&lock.token))
            .collect::<Vec<_>>();
        if membership && path != "/" {
            let parent = parent(path);
            for lock in locks.covering_at(&parent, guard.now) {
                if !guard.submitted.contains(&lock.token)
                    && !blocking.iter().any(|existing| existing.token == lock.token)
                {
                    blocking.push(lock);
                }
            }
        }
        if blocking.is_empty() {
            Ok(())
        } else {
            Err(refuse(423)
                .with_condition(
                    "lock-token-submitted",
                    blocking
                        .iter()
                        .map(|lock| href_of(&lock.path, lock.collection))
                        .collect(),
                )
                .into())
        }
    }

    fn locked_members(&self, path: &str, guard: &Guard) -> Result<Vec<Failure>, WebdavError> {
        Ok(self
            .locks
            .load()
            .within_at(path, guard.now)
            .into_iter()
            .filter(|lock| {
                lock.path != path && !guard.submitted.iter().any(|token| token == &lock.token)
            })
            .map(|lock| Failure {
                path: lock.path.clone(),
                collection: lock.collection,
                status: 423,
            })
            .collect())
    }

    async fn discard_unmapped(&self, path: &str) -> Result<(), WebdavError> {
        discard_unmapped(self.driver.as_ref(), &self.locks, path, self.now()).await;
        Ok(())
    }

    async fn stat(&self, path: &str) -> Result<Stats, WebdavError> {
        self.driver.stat(path).await.map_err(|error| {
            if is_absent(&error) {
                refuse(404).into()
            } else {
                error.into()
            }
        })
    }

    async fn stat_or_absent(&self, path: &str) -> Result<Option<Stats>, WebdavError> {
        stat_or_absent(self.driver.as_ref(), path).await
    }

    async fn link_stat(&self, path: &str) -> Result<Stats, WebdavError> {
        match self.driver.lstat(path).await {
            Ok(stats) => Ok(stats),
            Err(error) if error.code == ErrorCode::Enosys => self.stat(path).await,
            Err(error) if is_absent(&error) => Err(refuse(404).into()),
            Err(error) => Err(error.into()),
        }
    }

    async fn require_collection(&self, path: &str) -> Result<(), WebdavError> {
        let Some(stats) = self.stat_or_absent(path).await? else {
            return Err(refuse(409)
                .with_message("the parent collection does not exist")
                .into());
        };
        if !stats.is_directory() {
            return Err(refuse(409)
                .with_message("the parent is not a collection")
                .into());
        }
        Ok(())
    }

    fn check_conditionals(
        &self,
        head: &WebdavRequestHead,
        stats: Option<&Stats>,
    ) -> Result<(), WebdavError> {
        if evaluate_conditionals(&head.headers, stats, &head.method).status == 412 {
            Err(refuse(412)
                .with_message("a conditional header did not match this resource")
                .into())
        } else {
            Ok(())
        }
    }

    fn multistatus(failures: &[Failure]) -> WebdavResponse {
        let entries = failures
            .iter()
            .map(|failure| MultistatusEntry {
                href: href_of(&failure.path, failure.collection),
                propstat: Vec::new(),
                status: Some(failure.status),
            })
            .collect::<Vec<_>>();
        crate::protocol::xml_body(207, &encode_multistatus(&entries), BTreeMap::new())
    }
}

async fn stat_or_absent(driver: &dyn FsDriver, path: &str) -> Result<Option<Stats>, WebdavError> {
    match driver.stat(path).await {
        Ok(stats) => Ok(Some(stats)),
        Err(error) if is_absent(&error) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn discard_unmapped(
    driver: &dyn FsDriver,
    locks: &ArcSwap<DavLockTable>,
    path: &str,
    now: i64,
) {
    let affected = locks.load().within_at(path, now);
    for lock in affected {
        // A provider error leaves the namespace unknown. Retain the lock
        // until absence is confirmed instead of treating an I/O failure
        // as proof that its root was unmapped.
        if matches!(stat_or_absent(driver, &lock.path).await, Ok(None)) {
            remove_lock(locks, &lock.token);
        }
    }
}

async fn durability_barrier(driver: &dyn FsDriver) -> Result<(), WebdavError> {
    if driver.capabilities().durable_writes {
        driver.syncfs().await?;
    }
    Ok(())
}

async fn next_body_chunk<B>(body: &mut B) -> Option<Result<Bytes, WebdavError>>
where
    B: WebdavRequestBody + Unpin,
{
    poll_fn(|cx| Pin::new(&mut *body).poll_next_chunk(cx)).await
}

async fn drain_body<B>(body: &mut B) -> Option<WebdavError>
where
    B: WebdavRequestBody + Unpin,
{
    let mut limit_error = None;
    while let Some(chunk) = next_body_chunk(body).await {
        match chunk {
            Ok(_) => {}
            Err(error) if is_recoverable_body_drain_error(&error) => {
                limit_error.get_or_insert(error);
            }
            Err(error) => return Some(error),
        }
    }
    limit_error
}

fn is_recoverable_body_drain_error(error: &WebdavError) -> bool {
    matches!(error, WebdavError::Fault(fault) if fault.status == 413)
}

async fn collect_body_stream<B>(body: &mut B, limit: usize) -> Result<Vec<u8>, WebdavError>
where
    B: WebdavRequestBody + Unpin,
{
    let mut result = Vec::new();
    while let Some(chunk) = next_body_chunk(body).await {
        let chunk = chunk?;
        if result.len().saturating_add(chunk.len()) > limit {
            return Err(refuse(413)
                .with_message(format!("the request body exceeds its {limit}-byte budget"))
                .into());
        }
        result.extend_from_slice(&chunk);
    }
    Ok(result)
}

fn property_node(name: &DavPropertyName) -> XmlNode {
    XmlNode {
        name: name.name.clone(),
        ns: name.ns.clone(),
        text: String::new(),
        children: Vec::new(),
    }
}

fn is_absent(error: &FsError) -> bool {
    crate::constants::is_absent(error.code)
}

fn parent(path: &str) -> String {
    mount_rs_core::path::dirname(path)
}

fn basename(path: &str) -> String {
    mount_rs_core::path::basename(path)
}

fn join(path: &str, name: &str) -> String {
    mount_rs_core::path::normalize_path(&format!("{path}/{name}"))
}

fn now_ms() -> i64 {
    mount_rs_core::types::now_ms()
}

fn propfind_directory_error(error: FsError) -> WebdavError {
    if error.code == ErrorCode::Eoverflow {
        refuse(413)
            .with_header("connection", "close")
            .with_message("the PROPFIND directory listing exceeds its entry budget")
            .into()
    } else {
        error.into()
    }
}

fn refuse(status: u16) -> DavFault {
    crate::protocol::refuse(status)
}

#[cfg(test)]
mod read_identity_tests {
    use super::*;
    use mount_rs_core::{Capabilities, DirEntry};
    use mount_rs_memfs::MemoryFs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ReplacedFile {
        fs: MemoryFs,
        closes: Arc<AtomicUsize>,
    }
    struct CountClose {
        inner: Arc<dyn FileHandle>,
        closes: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl FileHandle for CountClose {
        async fn read(&self, b: &mut [u8], p: Option<u64>) -> mount_rs_core::Result<usize> {
            self.inner.read(b, p).await
        }
        async fn write(&self, b: &[u8], p: Option<u64>) -> mount_rs_core::Result<usize> {
            self.inner.write(b, p).await
        }
        async fn stat(&self) -> mount_rs_core::Result<Stats> {
            self.inner.stat().await
        }
        async fn truncate(&self, n: u64) -> mount_rs_core::Result<()> {
            self.inner.truncate(n).await
        }
        async fn close(&self) -> mount_rs_core::Result<()> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            self.inner.close().await
        }
    }
    #[async_trait::async_trait]
    impl FsDriver for ReplacedFile {
        fn capabilities(&self) -> Capabilities {
            self.fs.capabilities()
        }
        async fn stat(&self, _: &str) -> mount_rs_core::Result<Stats> {
            self.fs.stat("/old").await
        }
        async fn readdir(&self, p: &str) -> mount_rs_core::Result<Vec<DirEntry>> {
            self.fs.readdir(p).await
        }
        async fn open(
            &self,
            _: &str,
            flags: &str,
            mode: u32,
        ) -> mount_rs_core::Result<Arc<dyn FileHandle>> {
            Ok(Arc::new(CountClose {
                inner: self.fs.open("/replacement", flags, mode).await?,
                closes: self.closes.clone(),
            }))
        }
    }
    #[tokio::test]
    async fn cancelled_preparation_closes_on_the_live_runtime() {
        let fs = MemoryFs::empty();
        let closes = Arc::new(AtomicUsize::new(0));
        let handle: Arc<dyn FileHandle> = Arc::new(CountClose {
            inner: fs.open("/file", "w", 0o644).await.unwrap(),
            closes: closes.clone(),
        });
        let (ready, started) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _guard = ReadHandleGuard(Some(handle));
            ready.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        started.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while closes.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn download_keeps_the_selected_range_when_the_file_is_replaced() {
        let fs = MemoryFs::empty();
        fs.write_file("/file", b"first version").await.unwrap();
        let session = WebdavSession::new(
            Arc::new(fs.clone()),
            WebdavSessionOptions {
                read_chunk_bytes: 2,
                ..Default::default()
            },
        );
        let mut head = WebdavRequestHead {
            method: "GET".into(),
            target: "/file".into(),
            ..Default::default()
        };
        head.headers.insert("range".into(), "bytes=1-10".into());
        let response = session.get(&head, "/file").await.unwrap();
        assert_eq!(response.headers["content-range"], "bytes 1-10/13");
        fs.write_file("/file", b"next").await.unwrap();
        assert_eq!(
            response.body.unwrap().into_bytes().await.unwrap(),
            b"irst versi"
        );
    }

    #[tokio::test]
    async fn get_uses_opened_identity_and_closes_bodyless_responses() {
        let fs = MemoryFs::empty();
        for (path, bytes) in [
            ("/old", b"old".as_slice()),
            ("/replacement", b"replacement".as_slice()),
        ] {
            let file = fs.open(path, "w", 0o644).await.unwrap();
            file.write(bytes, None).await.unwrap();
            file.close().await.unwrap();
        }
        let replacement = fs.stat("/replacement").await.unwrap();
        let closes = Arc::new(AtomicUsize::new(0));
        let session = WebdavSession::new(
            Arc::new(ReplacedFile {
                fs,
                closes: closes.clone(),
            }),
            WebdavSessionOptions::default(),
        );
        let mut head = WebdavRequestHead {
            method: "GET".into(),
            target: "/file".into(),
            ..Default::default()
        };
        let response = session.get(&head, "/file").await.unwrap();
        assert_eq!(response.headers["content-length"], "11");
        assert_eq!(response.headers["etag"], resource_etag(&replacement));
        assert_eq!(
            response.body.unwrap().into_bytes().await.unwrap(),
            b"replacement"
        );
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        head.headers.insert("range".into(), "bytes=-4".into());
        let response = session.get(&head, "/file").await.unwrap();
        assert_eq!(response.headers["content-range"], "bytes 7-10/11");
        assert_eq!(response.body.unwrap().into_bytes().await.unwrap(), b"ment");
        assert_eq!(closes.load(Ordering::SeqCst), 2);
        head.headers.insert("range".into(), "bytes=20-".into());
        assert!(session.get(&head, "/file").await.is_err());
        assert_eq!(closes.load(Ordering::SeqCst), 3);
        head.headers.clear();
        head.headers
            .insert("if-none-match".into(), resource_etag(&replacement));
        assert_eq!(session.get(&head, "/file").await.unwrap().status, 304);
        assert_eq!(closes.load(Ordering::SeqCst), 4);
        head.headers.clear();
        head.method = "HEAD".into();
        assert_eq!(
            session.get(&head, "/file").await.unwrap().headers["content-length"],
            "3"
        );
        assert_eq!(closes.load(Ordering::SeqCst), 4);
        head.method = "GET".into();
        let response = session.get(&head, "/file").await.unwrap();
        let retained = match response.body.as_ref().unwrap() {
            WebdavBody::File(file) => file.handle.clone(),
            WebdavBody::Bytes(_) => panic!("expected file response"),
        };
        drop(response);
        tokio::task::yield_now().await;
        assert_eq!(closes.load(Ordering::SeqCst), 4);
        drop(retained);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while closes.load(Ordering::SeqCst) == 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(closes.load(Ordering::SeqCst), 5);
    }
}

#[cfg(test)]
mod method_stats_tests {
    use super::*;
    use mount_rs_memfs::MemoryFs;

    #[test]
    fn invented_method_names_stop_adding_counters() {
        let session =
            WebdavSession::new(Arc::new(MemoryFs::empty()), WebdavSessionOptions::default());
        session.count_request("patch");
        for index in 0..1_000 {
            session.count_request(&format!("M{index}"));
        }
        session.count_request("PATCH");

        let stats = session.stats();
        assert_eq!(stats.requests, 1_002);
        assert_eq!(stats.methods.len(), METHOD_KEY_LIMIT + 1);
        // A method already counted keeps its own name.
        assert_eq!(stats.methods.get("PATCH"), Some(&2));
        assert_eq!(
            stats.methods.get(OTHER_METHODS),
            Some(&(1_001 - METHOD_KEY_LIMIT as u64))
        );
        assert_eq!(stats.methods.values().sum::<u64>(), 1_002);
    }

    /// Threads racing to claim counters never lose a request and never give
    /// one method two counters.
    #[test]
    fn racing_methods_are_each_counted_exactly_once() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 2_000;
        // Fewer names than slots: every name keeps its own counter.
        const NAMES: usize = METHOD_KEY_LIMIT - 4;
        // With these as well there are more names than slots.
        const EXTRA: usize = 40;

        let session =
            WebdavSession::new(Arc::new(MemoryFs::empty()), WebdavSessionOptions::default());
        let start = std::sync::Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let session = &session;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    for round in 0..ROUNDS {
                        let name = (thread * 7 + round) % NAMES;
                        // Mixed case reaches the same counter.
                        if round % 2 == 0 {
                            session.count_request(&format!("n{name}"));
                        } else {
                            session.count_request(&format!("N{name}"));
                        }
                    }
                });
            }
        });
        let stats = session.stats();
        let total = (THREADS * ROUNDS) as u64;
        assert_eq!(stats.requests, total);
        assert_eq!(stats.methods.len(), NAMES);
        assert_eq!(stats.methods.values().sum::<u64>(), total);
        let mut expected = BTreeMap::new();
        for thread in 0..THREADS {
            for round in 0..ROUNDS {
                *expected
                    .entry(format!("N{}", (thread * 7 + round) % NAMES))
                    .or_insert(0u64) += 1;
            }
        }
        assert_eq!(stats.methods, expected);

        // Racing for the last slots: whoever loses is counted as OTHER.
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let session = &session;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    for round in 0..ROUNDS {
                        session.count_request(&format!("X{}", (thread + round) % EXTRA));
                    }
                });
            }
        });
        let stats = session.stats();
        assert_eq!(stats.requests, 2 * total);
        assert_eq!(stats.methods.len(), METHOD_KEY_LIMIT + 1);
        assert_eq!(stats.methods.values().sum::<u64>(), 2 * total);
        for (name, count) in &expected {
            assert_eq!(stats.methods.get(name), Some(count));
        }
    }
}
