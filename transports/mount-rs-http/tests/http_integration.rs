use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use mount_rs_chunked::{ChunkedFs, ChunkedOptions};
use mount_rs_core::storage::MetadataStore;
use mount_rs_core::{Capabilities, DirEntry, FileHandle, FsDriver, FsError, Result, Stats};
use mount_rs_http::{DriveConfig, DriveRegistry, HttpServer, HttpServerError, HttpServerOptions};
use mount_rs_memfs::MemoryFs;
use mount_rs_memory::{MemoryBlockStore, MemoryMetadataStore};
#[cfg(feature = "observability")]
use mount_rs_observability::{Telemetry, TelemetryConfig};
use mount_rs_sqlite_fs::open_sqlite_memory;
use reqwest::header::{
    AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_RANGE, RANGE, WWW_AUTHENTICATE,
    X_CONTENT_TYPE_OPTIONS,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;

#[path = "support/loopback.rs"]
mod loopback;

const MEMORY_TOKEN: &str = "memory-secret";
const ALIAS_TOKEN: &str = "alias-secret";
const SQLITE_TOKEN: &str = "sqlite-secret";

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

fn regular_file_stats(size: u64) -> Stats {
    Stats {
        dev: 0,
        ino: 1,
        mode: mount_rs_core::S_IFREG | 0o644,
        nlink: 1,
        uid: 0,
        gid: 0,
        rdev: 0,
        size,
        blksize: 4096,
        blocks: 1,
        atime_ms: 0,
        mtime_ms: 0,
        ctime_ms: 0,
        birthtime_ms: 0,
    }
}

#[derive(Clone)]
enum ReadClose {
    Ready,
    Wait(Arc<Notify>),
    Fail,
}

struct BlockingReadFs {
    closed: Arc<AtomicUsize>,
    close: ReadClose,
}

struct BlockingReadHandle {
    closed: Arc<AtomicUsize>,
    close: ReadClose,
    short: bool,
    empty: bool,
}

#[async_trait]
impl FileHandle for BlockingReadHandle {
    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        if self.short {
            // A read at offset 1 succeeds, then the data runs out before
            // the advertised end. A one-byte range still fits.
            if position == Some(1) {
                buffer[0] = 7;
                return Ok(1);
            }
            return Ok(0);
        }
        pending().await
    }

    async fn write(&self, _buffer: &[u8], _position: Option<u64>) -> Result<usize> {
        Err(FsError::enotsup("write"))
    }

    async fn stat(&self) -> Result<Stats> {
        Ok(regular_file_stats(if self.empty {
            0
        } else if self.short {
            3
        } else {
            1
        }))
    }

    async fn truncate(&self, _length: u64) -> Result<()> {
        Err(FsError::enotsup("truncate"))
    }

    async fn close(&self) -> Result<()> {
        // Count attempts too. A timeout must not start a second close.
        self.closed.fetch_add(1, Ordering::AcqRel);
        match &self.close {
            ReadClose::Ready => {}
            ReadClose::Wait(release) => release.notified().await,
            ReadClose::Fail => return Err(FsError::backend("file close failed")),
        }
        Ok(())
    }
}

#[async_trait]
impl FsDriver for BlockingReadFs {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            handles: true,
            ..Capabilities::default()
        }
    }

    async fn stat(&self, _path: &str) -> Result<Stats> {
        Ok(regular_file_stats(1))
    }

    async fn lstat(&self, _path: &str) -> Result<Stats> {
        Ok(regular_file_stats(1))
    }

    async fn readdir(&self, _path: &str) -> Result<Vec<DirEntry>> {
        Ok(Vec::new())
    }

    async fn read_file_snapshot(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<Option<mount_rs_core::FileReadSnapshot>> {
        let (size, bytes) = match path {
            "/snapshot" => (1, vec![7]),
            "/bad-length" => (2, vec![7]),
            "/over-limit" => (max_bytes as u64 + 1, vec![7; max_bytes + 1]),
            "/stalled-snapshot" => pending().await,
            _ => return Ok(None),
        };
        Ok(Some(mount_rs_core::FileReadSnapshot {
            stats: regular_file_stats(size),
            bytes,
            content_tag: Some("snapshot".into()),
        }))
    }

    async fn open(&self, path: &str, _flags: &str, _mode: u32) -> Result<Arc<dyn FileHandle>> {
        Ok(Arc::new(BlockingReadHandle {
            closed: Arc::clone(&self.closed),
            close: self.close.clone(),
            short: path == "/short",
            empty: path == "/empty",
        }))
    }
}

struct BlockingWriteFs {
    write_started: Arc<Notify>,
    closed: Arc<AtomicUsize>,
    close_notified: Arc<Notify>,
}

struct BlockingWriteHandle {
    write_started: Arc<Notify>,
    closed: Arc<AtomicUsize>,
    close_notified: Arc<Notify>,
}

#[async_trait]
impl FileHandle for BlockingWriteHandle {
    async fn read(&self, _buffer: &mut [u8], _position: Option<u64>) -> Result<usize> {
        Err(FsError::enotsup("read"))
    }

    async fn write(&self, _buffer: &[u8], _position: Option<u64>) -> Result<usize> {
        self.write_started.notify_waiters();
        pending().await
    }

    async fn stat(&self) -> Result<Stats> {
        Ok(regular_file_stats(0))
    }

    async fn truncate(&self, _length: u64) -> Result<()> {
        Err(FsError::enotsup("truncate"))
    }

    async fn close(&self) -> Result<()> {
        self.closed.fetch_add(1, Ordering::AcqRel);
        self.close_notified.notify_waiters();
        Ok(())
    }
}

#[async_trait]
impl FsDriver for BlockingWriteFs {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            handles: true,
            ..Capabilities::default()
        }
    }

    async fn stat(&self, _path: &str) -> Result<Stats> {
        Ok(regular_file_stats(0))
    }

    async fn lstat(&self, _path: &str) -> Result<Stats> {
        Ok(regular_file_stats(0))
    }

    async fn readdir(&self, _path: &str) -> Result<Vec<DirEntry>> {
        Ok(Vec::new())
    }

    async fn open(&self, _path: &str, _flags: &str, _mode: u32) -> Result<Arc<dyn FileHandle>> {
        Ok(Arc::new(BlockingWriteHandle {
            write_started: Arc::clone(&self.write_started),
            closed: Arc::clone(&self.closed),
            close_notified: Arc::clone(&self.close_notified),
        }))
    }
}

async fn test_server() -> HttpServer {
    let memory = Arc::new(MemoryFs::empty());
    let sqlite = Arc::new(open_sqlite_memory().await.expect("sqlite driver"));
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new("memory", memory.clone(), MEMORY_TOKEN).expect("memory drive config"),
        )
        .expect("memory drive registration");
    registry
        .register(
            DriveConfig::new("memory-alias", memory.clone(), ALIAS_TOKEN)
                .expect("shared memory drive config"),
        )
        .expect("shared memory drive registration");
    registry
        .register(
            DriveConfig::new("sqlite", sqlite.clone(), SQLITE_TOKEN).expect("sqlite drive config"),
        )
        .expect("sqlite drive registration");
    HttpServer::start(
        registry,
        HttpServerOptions {
            max_request_bytes: 1024 * 1024,
            read_chunk_bytes: 7,
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server")
}

#[cfg(feature = "observability")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observability_records_success_and_bounded_http_errors() {
    let telemetry = Telemetry::new(TelemetryConfig::enabled("mount-rs-http-test"));
    let memory = Arc::new(MemoryFs::empty());
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("memory", memory, MEMORY_TOKEN).expect("memory drive config"))
        .expect("memory drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions::default().with_telemetry(telemetry.clone()),
    )
    .await
    .expect("HTTP server");

    let client = loopback::client();
    let base = server.url();
    let discovery = client
        .get(format!("{base}/v1/drives"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .header(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )
        .send()
        .await
        .expect("discovery response");
    assert_eq!(discovery.status(), reqwest::StatusCode::OK);

    let missing = client
        .get(format!("{base}/v1/drives/missing/file"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("missing-drive response");
    assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);

    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.operations, 2);
    assert_eq!(snapshot.successes, 1);
    assert_eq!(snapshot.errors, 1);

    server.close().await.expect("server close");
}

#[cfg(feature = "observability")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observability_records_request_timeout_as_http_error() {
    let write_started = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let close_notified = Arc::new(Notify::new());
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new(
                "memory",
                Arc::new(BlockingWriteFs {
                    write_started,
                    closed: Arc::clone(&closed),
                    close_notified,
                }),
                MEMORY_TOKEN,
            )
            .expect("drive config"),
        )
        .expect("drive registration");
    let telemetry = Telemetry::new(TelemetryConfig::enabled("mount-rs-http-timeout-test"));
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            request_timeout: Duration::from_millis(50),
            ..HttpServerOptions::default()
        }
        .with_telemetry(telemetry.clone()),
    )
    .await
    .expect("HTTP server");

    let response = loopback::client()
        .put(format!("{}/v1/drives/memory/fs/slow", server.url()))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .body("payload")
        .send()
        .await
        .expect("timed-out PUT response");
    assert_eq!(response.status(), reqwest::StatusCode::GATEWAY_TIMEOUT);

    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.operations, 1);
    assert_eq!(snapshot.successes, 0);
    assert_eq!(snapshot.errors, 1);

    server.close().await.expect("server close");
    assert_eq!(closed.load(Ordering::Acquire), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_and_readiness_are_unauthenticated_and_bounded() {
    let server = test_server().await;
    let client = loopback::client();
    let base = server.url();

    let health = client
        .get(format!("{base}/healthz"))
        .send()
        .await
        .expect("health response");
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    assert_eq!(
        health
            .headers()
            .get(CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        health
            .headers()
            .get(X_CONTENT_TYPE_OPTIONS)
            .and_then(|value| value.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        health
            .json::<serde_json::Value>()
            .await
            .expect("health JSON")["status"],
        "ok"
    );

    let readiness = client
        .get(format!("{base}/readyz"))
        .send()
        .await
        .expect("readiness response");
    assert_eq!(readiness.status(), reqwest::StatusCode::OK);
    let readiness_body = readiness
        .json::<serde_json::Value>()
        .await
        .expect("readiness JSON");
    assert_eq!(readiness_body["status"], "ready");
    assert_eq!(readiness_body["drives"], 3);

    let method = client
        .post(format!("{base}/healthz"))
        .send()
        .await
        .expect("health method response");
    assert_eq!(method.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_registry_is_not_ready_but_is_healthy() {
    let server = HttpServer::start(DriveRegistry::new(), HttpServerOptions::default())
        .await
        .expect("HTTP server");
    let client = loopback::client();
    let base = server.url();

    assert_eq!(
        client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .expect("health response")
            .status(),
        reqwest::StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("{base}/readyz"))
            .send()
            .await
            .expect("readiness response")
            .status(),
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );

    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_http_exposes_isolated_memory_and_sqlite_drives() {
    let server = test_server().await;
    let client = loopback::client();
    let base = server.url();

    let unauthenticated_discovery = client
        .get(format!("{base}/v1/drives"))
        .send()
        .await
        .expect("unauthenticated discovery response");
    assert_eq!(
        unauthenticated_discovery.status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    let discovery = client
        .get(format!("{base}/v1/drives"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("discovery response");
    assert_eq!(discovery.status(), reqwest::StatusCode::OK);
    let discovery_body = discovery.text().await.expect("discovery body");
    let discovered_ids: Vec<String> =
        serde_json::from_str::<Vec<serde_json::Value>>(&discovery_body)
            .expect("discovery JSON")
            .into_iter()
            .map(|drive| drive["id"].as_str().expect("drive id").to_owned())
            .collect();
    assert_eq!(discovered_ids, vec!["memory"]);
    assert!(!discovery_body.contains(MEMORY_TOKEN));
    assert!(!discovery_body.contains(SQLITE_TOKEN));

    let invalid_discovery = client
        .get(format!("{base}/v1/drives"))
        .header(AUTHORIZATION, bearer("wrong-secret"))
        .send()
        .await
        .expect("invalid discovery response");
    assert_eq!(
        invalid_discovery.status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    let unauthorized = client
        .get(format!("{base}/v1/drives/memory/fs"))
        .send()
        .await
        .expect("unauthorized response");
    assert_eq!(unauthorized.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(
        unauthorized
            .headers()
            .get(WWW_AUTHENTICATE)
            .and_then(|value| value.to_str().ok()),
        Some("Bearer")
    );

    let cross_drive_token = client
        .get(format!("{base}/v1/drives/sqlite/fs"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("cross-drive authorization response");
    assert_eq!(
        cross_drive_token.status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    let payload: Vec<u8> = (0..=255).cycle().take(128 * 1024).collect();
    let memory_file = format!("{base}/v1/drives/memory/fs/payload.bin");
    let put = client
        .put(&memory_file)
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .body(payload.clone())
        .send()
        .await
        .expect("memory PUT");
    assert_eq!(put.status(), reqwest::StatusCode::OK);
    assert_eq!(
        put.json::<serde_json::Value>().await.expect("PUT JSON")["bytes"],
        payload.len()
    );

    let get = client
        .get(&memory_file)
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("memory GET");
    assert_eq!(get.status(), reqwest::StatusCode::OK);
    assert_eq!(get.bytes().await.expect("memory body").as_ref(), payload);

    let shared_get = client
        .get(format!("{base}/v1/drives/memory-alias/fs/payload.bin"))
        .header(AUTHORIZATION, bearer(ALIAS_TOKEN))
        .send()
        .await
        .expect("shared-driver GET");
    assert_eq!(shared_get.status(), reqwest::StatusCode::OK);
    assert_eq!(
        shared_get
            .bytes()
            .await
            .expect("shared-driver body")
            .as_ref(),
        payload
    );

    let concurrent_a = client
        .put(format!("{base}/v1/drives/memory/fs/concurrent-a"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .body("a")
        .send();
    let concurrent_b = client
        .put(format!("{base}/v1/drives/memory/fs/concurrent-b"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .body("b")
        .send();
    let (concurrent_a, concurrent_b) = tokio::join!(concurrent_a, concurrent_b);
    assert_eq!(
        concurrent_a.expect("concurrent PUT A").status(),
        reqwest::StatusCode::OK
    );
    assert_eq!(
        concurrent_b.expect("concurrent PUT B").status(),
        reqwest::StatusCode::OK
    );

    let range = client
        .get(&memory_file)
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .header(RANGE, "bytes=7-23")
        .send()
        .await
        .expect("range GET");
    assert_eq!(range.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|value| value.to_str().ok()),
        Some("bytes 7-23/131072")
    );
    assert_eq!(
        range.bytes().await.expect("range body").as_ref(),
        &payload[7..24]
    );

    let head = client
        .head(&memory_file)
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("HEAD response");
    assert_eq!(head.status(), reqwest::StatusCode::OK);
    assert_eq!(
        head.headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some("131072")
    );
    assert!(head.bytes().await.expect("HEAD body").is_empty());

    let entries = client
        .get(format!("{base}/v1/drives/memory/entries"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("entries response");
    assert_eq!(entries.status(), reqwest::StatusCode::OK);
    assert!(
        entries
            .text()
            .await
            .expect("entries body")
            .contains("payload.bin")
    );

    let mkdir = client
        .post(format!("{base}/v1/drives/memory/ops/mkdir"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .json(&json!({"path": "/nested/dir", "recursive": true}))
        .send()
        .await
        .expect("mkdir response");
    assert_eq!(mkdir.status(), reqwest::StatusCode::OK);

    let rename = client
        .post(format!("{base}/v1/drives/memory/ops/rename"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .json(&json!({"from": "/payload.bin", "to": "/nested/dir/moved.bin"}))
        .send()
        .await
        .expect("rename response");
    assert_eq!(rename.status(), reqwest::StatusCode::OK);

    let truncate = client
        .post(format!("{base}/v1/drives/memory/ops/truncate"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .json(&json!({"path": "/nested/dir/moved.bin", "length": 9}))
        .send()
        .await
        .expect("truncate response");
    assert_eq!(truncate.status(), reqwest::StatusCode::OK);
    let truncated = client
        .get(format!("{base}/v1/drives/memory/fs/nested/dir/moved.bin"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("truncated GET");
    assert_eq!(truncated.bytes().await.expect("truncated body").len(), 9);

    let sqlite_file = format!("{base}/v1/drives/sqlite/fs/record.bin");
    let sqlite_put = client
        .put(&sqlite_file)
        .header(AUTHORIZATION, bearer(SQLITE_TOKEN))
        .body("sqlite-owned")
        .send()
        .await
        .expect("sqlite PUT");
    assert_eq!(sqlite_put.status(), reqwest::StatusCode::OK);
    let sqlite_get = client
        .get(&sqlite_file)
        .header(AUTHORIZATION, bearer(SQLITE_TOKEN))
        .send()
        .await
        .expect("sqlite GET");
    assert_eq!(
        sqlite_get.text().await.expect("sqlite body"),
        "sqlite-owned"
    );

    let isolated = client
        .get(format!("{base}/v1/drives/sqlite/fs/nested/dir/moved.bin"))
        .header(AUTHORIZATION, bearer(SQLITE_TOKEN))
        .send()
        .await
        .expect("isolated GET");
    assert_eq!(isolated.status(), reqwest::StatusCode::NOT_FOUND);

    let traversal = client
        .get(format!("{base}/v1/drives/memory/fs/%2e%2e/escape"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("traversal response");
    assert!(matches!(
        traversal.status(),
        reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::NOT_FOUND
    ));

    let json_traversal = client
        .post(format!("{base}/v1/drives/memory/ops/mkdir"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .json(&json!({"path": "/../escape", "recursive": true}))
        .send()
        .await
        .expect("JSON traversal response");
    assert_eq!(json_traversal.status(), reqwest::StatusCode::BAD_REQUEST);

    let invalid_range = client
        .get(format!("{base}/v1/drives/memory/fs/nested/dir/moved.bin"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .header(RANGE, "bytes=0-1,3-4")
        .send()
        .await
        .expect("invalid range response");
    assert_eq!(
        invalid_range.status(),
        reqwest::StatusCode::RANGE_NOT_SATISFIABLE
    );
    assert_eq!(
        invalid_range
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|value| value.to_str().ok()),
        Some("bytes */9")
    );

    let unknown_drive = client
        .get(format!("{base}/v1/drives/unknown/fs"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("unknown drive response");
    // Indistinguishable from a wrong token: drive ids are not enumerable.
    assert_eq!(unknown_drive.status(), reqwest::StatusCode::UNAUTHORIZED);

    let deleted = client
        .delete(format!("{base}/v1/drives/sqlite/fs/record.bin"))
        .header(AUTHORIZATION, bearer(SQLITE_TOKEN))
        .send()
        .await
        .expect("delete response");
    assert_eq!(deleted.status(), reqwest::StatusCode::NO_CONTENT);

    server.close().await.expect("server close");
}

/// A client that sends its whole body before reading the reply, as Node's
/// `fetch` and Python's `http.client` do, must get the refusal. Closing as
/// soon as the reply is written resets the connection under the client's
/// write, which then fails with EPIPE and never reads the 413 or 401.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_upload_is_answered_after_its_body_is_sent() {
    let memory = Arc::new(MemoryFs::empty());
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("memory", memory, MEMORY_TOKEN).expect("drive config"))
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            max_request_bytes: 1024,
            max_upload_bytes: 1024,
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    const BODY: usize = 32 << 20;
    for (token, expected) in [
        (MEMORY_TOKEN, "HTTP/1.1 413"),
        ("not-the-token", "HTTP/1.1 401"),
    ] {
        let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
            .await
            .expect("upload socket");
        let head = format!(
            "PUT /v1/drives/memory/fs/big HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: {BODY}\r\nConnection: close\r\n\r\n",
            bearer(token)
        );
        socket
            .write_all(head.as_bytes())
            .await
            .expect("request head");
        socket
            .write_all(&vec![0_u8; BODY])
            .await
            .unwrap_or_else(|error| panic!("{expected}: the body write failed: {error}"));
        let mut response = Vec::new();
        socket
            .read_to_end(&mut response)
            .await
            .expect("refusal response");
        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with(expected), "{expected}: {response:.80}");
    }
}

/// Answers at once without reading the request body, as a router or
/// forwarder that refuses a request might.
struct AnswersWithoutReading(AtomicUsize);

impl mount_rs_http::HttpRequestHandler for AnswersWithoutReading {
    fn handle(
        &self,
        _request: hyper::Request<mount_rs_http::HttpBody>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = hyper::Response<mount_rs_http::HttpBody>> + Send + '_>,
    > {
        use http_body_util::BodyExt;
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            hyper::Response::new(
                http_body_util::Full::new(bytes::Bytes::new())
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_server_answers_an_oversized_upload_after_its_body_is_sent() {
    let handler = Arc::new(AnswersWithoutReading(AtomicUsize::new(0)));
    let server = HttpServer::start_with_handler(
        handler.clone(),
        HttpServerOptions {
            max_request_bytes: 1024,
            max_upload_bytes: 1024,
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    const BODY: usize = 32 << 20;
    let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("upload socket");
    let head = format!(
        "PUT /v1/drives/remote/fs/big HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: {BODY}\r\nConnection: close\r\n\r\n",
        bearer(MEMORY_TOKEN)
    );
    socket
        .write_all(head.as_bytes())
        .await
        .expect("request head");
    socket
        .write_all(&vec![0_u8; BODY])
        .await
        .unwrap_or_else(|error| panic!("the body write failed: {error}"));
    let mut response = Vec::new();
    socket
        .read_to_end(&mut response)
        .await
        .expect("refusal response");
    let response = String::from_utf8_lossy(&response);
    assert!(response.starts_with("HTTP/1.1 413"), "{response:.80}");
    assert_eq!(handler.0.load(Ordering::SeqCst), 0, "the handler saw it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn request_body_limit_is_enforced_without_unbounded_buffering() {
    let memory = Arc::new(MemoryFs::empty());
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("memory", memory, MEMORY_TOKEN).expect("drive config"))
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            max_request_bytes: 32,
            max_upload_bytes: 32,
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    let response = loopback::client()
        .put(format!("{}/v1/drives/memory/fs/too-large", server.url()))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .body(vec![0_u8; 33])
        .send()
        .await
        .expect("limited PUT");
    assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response
            .headers()
            .get("connection")
            .and_then(|value| value.to_str().ok()),
        Some("close")
    );

    let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("chunked PUT socket");
    let overflow_chunk = "x".repeat(32);
    let raw_request = format!(
        "PUT /v1/drives/memory/fs/chunked-overflow HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nhello\r\n20\r\n{}\r\n0\r\n\r\n",
        bearer(MEMORY_TOKEN),
        overflow_chunk
    );
    socket
        .write_all(raw_request.as_bytes())
        .await
        .expect("chunked PUT request");
    let mut raw_response = Vec::new();
    socket
        .read_to_end(&mut raw_response)
        .await
        .expect("chunked PUT response");
    let raw_response = String::from_utf8_lossy(&raw_response);
    assert!(raw_response.starts_with("HTTP/1.1 413"));
    assert!(raw_response.contains("\"code\":\"EFBIG\""));

    let partial = loopback::client()
        .get(format!(
            "{}/v1/drives/memory/fs/chunked-overflow",
            server.url()
        ))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("partial PUT inspection");
    // A rejected upload publishes nothing, not its accepted prefix.
    assert_eq!(partial.status(), reqwest::StatusCode::NOT_FOUND);
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_request_body_is_terminated_by_the_request_timeout() {
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new("memory", Arc::new(MemoryFs::empty()), MEMORY_TOKEN)
                .expect("drive config"),
        )
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            request_timeout: Duration::from_millis(50),
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");

    let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("stalled PUT socket");
    socket
        .write_all(
            format!(
                "PUT /v1/drives/memory/fs/stalled HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nx",
                bearer(MEMORY_TOKEN)
            )
            .as_bytes(),
        )
        .await
        .expect("partial PUT request");
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), socket.read_to_end(&mut response))
        .await
        .expect("stalled PUT timeout response")
        .expect("stalled PUT response read");
    let response = String::from_utf8_lossy(&response);
    assert!(response.starts_with("HTTP/1.1 504"), "response: {response}");
    assert!(response.contains("\"code\":\"ETIMEDOUT\""));
    assert!(response.contains("connection: close"));

    server.close().await.expect("server close");
}

// Pause after the store accepted the new revision but before the
// publication future reports it. Losing the client here must not strand
// the drive with the older in-memory revision or replay the mutation.
mod publication_disconnect {
    use super::*;
    use mount_rs_core::storage::{LoadedMetadata, Namespace, WriterLease};
    use std::future::poll_fn;
    use std::sync::atomic::AtomicBool;
    use std::task::Poll;

    #[derive(Default)]
    struct DelayedReply {
        store: MemoryMetadataStore,
        delay: AtomicBool,
        published: Notify,
        resume: Notify,
    }

    #[async_trait]
    impl MetadataStore for DelayedReply {
        fn durable(&self) -> bool {
            false
        }
        async fn load(&self) -> Result<LoadedMetadata> {
            self.store.load().await
        }
        async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
            self.store.acquire_writer(owner, ttl).await
        }
        async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
            self.store.renew_writer(lease, ttl).await
        }
        async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
            self.store.release_writer(lease).await
        }
        async fn publish(&self, revision: u64, lease: &WriterLease, ns: Namespace) -> Result<u64> {
            let committed = self.store.publish(revision, lease, ns).await?;
            if self.delay.swap(false, Ordering::AcqRel) {
                self.published.notify_one();
                self.resume.notified().await;
            }
            Ok(committed)
        }
        async fn flush(&self) -> Result<()> {
            self.store.flush().await
        }
    }

    type Drive = ChunkedFs<DelayedReply, MemoryBlockStore>;

    async fn fixture(
        name: &str,
        timeout: Duration,
    ) -> (DriveRegistry, HttpServerOptions, Arc<Drive>) {
        let drive = Arc::new(
            ChunkedFs::open(
                DelayedReply::default(),
                MemoryBlockStore::new(),
                ChunkedOptions::fixed(name, 4)
                    .unwrap()
                    .with_atime_policy(mount_rs_chunked::AtimePolicy::NoAtime),
            )
            .await
            .unwrap(),
        );
        drive.write_file("/file", b"old").await.unwrap();
        let mut registry = DriveRegistry::new();
        registry
            .register(DriveConfig::new(name, drive.clone(), MEMORY_TOKEN).unwrap())
            .unwrap();
        registry
            .register(
                DriveConfig::new("neighbour", Arc::new(MemoryFs::empty()), ALIAS_TOKEN).unwrap(),
            )
            .unwrap();
        let options = HttpServerOptions {
            max_connections: 1,
            max_request_bytes: 4,
            max_buffered_upload_bytes: Some(64 * 1024 * 1024),
            request_timeout: timeout,
            ..Default::default()
        };
        (registry, options, drive)
    }

    async fn server(name: &str, timeout: Duration) -> (HttpServer, Arc<Drive>) {
        let (registry, options, drive) = fixture(name, timeout).await;
        (HttpServer::unbound(registry, options), drive)
    }

    fn request(name: &str, data: Option<&'static [u8]>) -> hyper::Request<mount_rs_http::HttpBody> {
        use http_body_util::BodyExt;
        let method = if data.is_some() {
            hyper::Method::PUT
        } else {
            hyper::Method::DELETE
        };
        let data = data.unwrap_or_default();
        hyper::Request::builder()
            .method(method)
            .uri(format!("/v1/drives/{name}/fs/file"))
            .header(
                AUTHORIZATION,
                bearer(if name == "neighbour" {
                    ALIAS_TOKEN
                } else {
                    MEMORY_TOKEN
                }),
            )
            .header(CONTENT_LENGTH, data.len())
            .body(
                http_body_util::Full::new(bytes::Bytes::from_static(data))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap()
    }

    async fn disconnect(
        server: &HttpServer,
        drive: &Drive,
        name: &str,
        data: Option<&'static [u8]>,
    ) {
        let metadata = drive.metadata_store();
        metadata.delay.store(true, Ordering::Release);
        let mut response = Box::pin(server.handle(request(name, data)));
        tokio::select! {
            _ = metadata.published.notified() => {}
            early = &mut response => panic!("unexpected reply {}",early.status()),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("publication did not start"),
        }
        drop(response);
        assert_eq!(server.connections(), 0);
    }

    async fn verify_commit(name: &str, data: Option<&'static [u8]>) {
        let (server, drive) = server(name, Duration::from_secs(5)).await;
        let metadata = drive.metadata_store();
        let before = metadata.load().await.unwrap().revision;
        disconnect(&server, &drive, name, data).await;
        assert_eq!(metadata.load().await.unwrap().revision, before + 1);
        drive.health().expect("disconnect failed the drive");
        // The dropped request returned its socket. It must keep the
        // publication slot and its place in the server's drain count.
        let mut other = Box::pin(server.handle(request("neighbour", Some(b"x"))));
        assert!(poll_fn(|cx| Poll::Ready(other.as_mut().poll(cx).is_pending())).await);
        drop(other);
        let mut closing = Box::pin(server.close());
        assert!(poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx).is_pending())).await);
        metadata.resume.notify_one();
        tokio::time::timeout(Duration::from_secs(2), closing)
            .await
            .unwrap()
            .unwrap();
        drive.health().unwrap();
        if let Some(expected) = data {
            assert_eq!(drive.read_file("/file").await.unwrap(), expected);
        } else {
            assert_eq!(
                drive.lstat("/file").await.unwrap_err().code,
                mount_rs_core::ErrorCode::Enoent
            );
        }
        assert_eq!(metadata.load().await.unwrap().revision, before + 1);
        drive.write_file("/file", b"still usable").await.unwrap();
        drive.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn whole_put() {
        verify_commit("whole-put", Some(b"new")).await;
    }
    #[tokio::test]
    async fn streamed_put() {
        verify_commit("streamed-put", Some(b"new and longer")).await;
    }
    #[tokio::test]
    async fn delete_file() {
        verify_commit("delete-file", None).await;
    }

    // Force the adapter's other upload path. It writes a temporary
    // sibling except when a symlink requires an in-place write.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum StopAt {
        Open,
        Write,
        Rename,
    }

    struct HandleWrites(Arc<Drive>, StopAt);

    #[async_trait]
    impl FsDriver for HandleWrites {
        fn capabilities(&self) -> Capabilities {
            self.0.capabilities()
        }
        async fn stat(&self, path: &str) -> Result<Stats> {
            self.0.stat(path).await
        }
        async fn lstat(&self, path: &str) -> Result<Stats> {
            self.0.lstat(path).await
        }
        async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
            self.0.readdir(path).await
        }
        async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
            let arm = |step| {
                if flags.contains('w') && self.1 == step {
                    self.0.metadata_store().delay.store(true, Ordering::Release);
                }
            };
            arm(StopAt::Open);
            let handle = self.0.open(path, flags, mode).await?;
            arm(StopAt::Write);
            Ok(handle)
        }
        async fn unlink(&self, path: &str) -> Result<()> {
            self.0.unlink(path).await
        }
        async fn rename(&self, from: &str, to: &str) -> Result<()> {
            if self.1 == StopAt::Rename {
                self.0.metadata_store().delay.store(true, Ordering::Release);
            }
            self.0.rename(from, to).await
        }
    }

    async fn cancel_handle_write(stop: StopAt, link: bool, expected: &[u8]) {
        let (_, options, drive) = fixture("files", Duration::from_secs(5)).await;
        if link {
            drive.rename("/file", "/actual").await.unwrap();
            drive.symlink("/actual", "/file").await.unwrap();
        }
        let mut registry = DriveRegistry::new();
        registry
            .register(
                DriveConfig::new(
                    "files",
                    Arc::new(HandleWrites(drive.clone(), stop)),
                    MEMORY_TOKEN,
                )
                .unwrap(),
            )
            .unwrap();
        let server = HttpServer::unbound(registry, options);
        let metadata = drive.metadata_store();
        // The fixture accepts four bytes per buffer. The rest of the
        // frame is available but must never be consumed after cancellation.
        let mut response = Box::pin(server.handle(request("files", Some(b"more than a piece"))));
        tokio::select! {
            _=metadata.published.notified()=>{}
            early=&mut response=>panic!("unexpected reply {}",early.status()),
            _=tokio::time::sleep(Duration::from_secs(3))=>panic!("publication did not start"),
        }
        drop(response);
        drive
            .health()
            .expect("disconnect during a handle write failed the drive");
        let mut closing = Box::pin(server.close());
        assert!(poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx).is_pending())).await);
        metadata.resume.notify_one();
        tokio::time::timeout(Duration::from_secs(2), closing)
            .await
            .unwrap()
            .unwrap();
        drive.health().unwrap();
        if link {
            assert_eq!(drive.readlink("/file").await.unwrap(), "/actual");
        }
        assert_eq!(drive.read_file("/file").await.unwrap(), expected);
        assert_eq!(
            drive.readdir("/").await.unwrap().len(),
            if link { 2 } else { 1 }
        );
        drive
            .write_file("/another", b"still healthy")
            .await
            .unwrap();
        drive.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn sibling_open() {
        cancel_handle_write(StopAt::Open, false, b"old").await;
    }
    #[tokio::test]
    async fn sibling_first_piece() {
        cancel_handle_write(StopAt::Write, false, b"old").await;
    }
    #[tokio::test]
    async fn sibling_rename() {
        cancel_handle_write(StopAt::Rename, false, b"more than a piece").await;
    }
    #[tokio::test]
    async fn interrupted_stream_through_a_link_keeps_the_committed_target() {
        let (server, drive) = server("files", Duration::from_secs(5)).await;
        drive.rename("/file", "/actual").await.unwrap();
        drive.symlink("/actual", "/file").await.unwrap();
        let before = drive.metadata_store().load().await.unwrap().revision;

        // The fixture buffers four bytes at a time. Stream several pieces
        // before ending the body early, then try a stale conditional PUT.
        let mut incomplete = request("files", Some(b"partial upload"));
        incomplete
            .headers_mut()
            .insert(CONTENT_LENGTH, "32".parse().unwrap());
        assert_eq!(server.handle(incomplete).await.status(), 400);
        let mut stale = request("files", Some(b"stale version"));
        stale
            .headers_mut()
            .insert(reqwest::header::IF_MATCH, "\"old-tag\"".parse().unwrap());
        assert_eq!(server.handle(stale).await.status(), 412);
        assert_eq!(drive.read_file("/actual").await.unwrap(), b"old");
        assert_eq!(drive.readlink("/file").await.unwrap(), "/actual");
        assert_eq!(
            drive.metadata_store().load().await.unwrap().revision,
            before
        );

        let complete = request("files", Some(b"full replacement"));
        assert_eq!(server.handle(complete).await.status(), 200);
        assert_eq!(drive.readlink("/file").await.unwrap(), "/actual");
        assert_eq!(
            drive.read_file("/actual").await.unwrap(),
            b"full replacement"
        );
        assert_eq!(
            drive.metadata_store().load().await.unwrap().revision,
            before + 1
        );
        server.close().await.unwrap();
        drive.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn through_link_open() {
        cancel_handle_write(StopAt::Open, true, b"").await;
    }
    #[tokio::test]
    async fn through_link_first_piece() {
        cancel_handle_write(StopAt::Write, true, b"more").await;
    }

    async fn verify_metadata(operation: &str, body: &'static [u8]) {
        let name = "metadata";
        let (registry, mut options, drive) = fixture(name, Duration::from_secs(5)).await;
        options.max_request_bytes = 1024;
        let server = HttpServer::unbound(registry, options);
        let mut req = request(name, Some(body));
        if operation == "rmdir" {
            drive
                .mkdir("/empty", mount_rs_core::MkdirOptions::default())
                .await
                .unwrap();
            *req.method_mut() = hyper::Method::DELETE;
            *req.uri_mut() = "/v1/drives/metadata/fs/empty".parse().unwrap();
        } else {
            *req.method_mut() = hyper::Method::POST;
            *req.uri_mut() = format!("/v1/drives/metadata/ops/{operation}")
                .parse()
                .unwrap();
        }
        let metadata = drive.metadata_store();
        let before = metadata.load().await.unwrap().revision;
        metadata.delay.store(true, Ordering::Release);
        let mut response = Box::pin(server.handle(req));
        tokio::select! {
            _=metadata.published.notified()=>{}
            early=&mut response=>panic!("unexpected reply {}",early.status()),
        }
        drop(response);
        drive.health().expect("disconnect failed the drive");
        metadata.resume.notify_one();
        server.close().await.unwrap();
        assert_eq!(metadata.load().await.unwrap().revision, before + 1);
        match operation {
            "rmdir" => assert_eq!(
                drive.lstat("/empty").await.unwrap_err().code,
                mount_rs_core::ErrorCode::Enoent
            ),
            "mkdir" => assert!(drive.lstat("/new").await.unwrap().is_directory()),
            "rename" => assert_eq!(drive.read_file("/new").await.unwrap(), b"old"),
            "truncate" => assert_eq!(drive.read_file("/file").await.unwrap(), b"o"),
            _ => unreachable!(),
        }
        drive.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remove_directory() {
        verify_metadata("rmdir", b"").await;
    }
    #[tokio::test]
    async fn make_directory() {
        verify_metadata("mkdir", br#"{"path":"/new"}"#).await;
    }
    #[tokio::test]
    async fn rename_file() {
        verify_metadata("rename", br#"{"from":"/file","to":"/new"}"#).await;
    }
    #[tokio::test]
    async fn truncate_file() {
        verify_metadata("truncate", br#"{"path":"/file","length":1}"#).await;
    }

    #[tokio::test]
    async fn closing_a_tcp_socket_mid_commit_preserves_the_new_revision() {
        let (registry, options, drive) = fixture("socket", Duration::from_secs(8)).await;
        let metadata = drive.metadata_store();
        let before = metadata.load().await.unwrap().revision;
        let server = HttpServer::start(registry, options).await.unwrap();
        metadata.delay.store(true, Ordering::Release);
        let mut peer = TcpStream::connect(("127.0.0.1", server.port()))
            .await
            .unwrap();
        peer.write_all(format!(
             "PUT /v1/drives/socket/fs/file HTTP/1.1\r\nHost: localhost\r\nAuthorization: {}\r\nContent-Length: 3\r\n\r\nnew",
             bearer(MEMORY_TOKEN),
        ).as_bytes()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), metadata.published.notified())
            .await
            .unwrap();
        drop(peer);
        tokio::time::timeout(Duration::from_secs(3), async {
            while server.connections() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("server did not release the disconnected socket");
        drive.health().expect("disconnect failed the drive");
        metadata.resume.notify_one();
        server.close().await.unwrap();
        drive.health().unwrap();
        assert_eq!(metadata.load().await.unwrap().revision, before + 1);
        assert_eq!(drive.read_file("/file").await.unwrap(), b"new");
        drive.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn closing_an_http2_connection_keeps_the_commit_in_the_drain_count() {
        use hyper_util::rt::{TokioExecutor, TokioIo};
        let (registry, mut options, drive) = fixture("multiplex", Duration::from_secs(8)).await;
        options.http2_prior_knowledge = true;
        let metadata = drive.metadata_store();
        let before = metadata.load().await.unwrap().revision;
        let server = HttpServer::start(registry, options).await.unwrap();
        let peer = TcpStream::connect(("127.0.0.1", server.port()))
            .await
            .unwrap();
        let (mut tx, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(peer))
                .await
                .unwrap();
        let io = tokio::spawn(connection);
        let mut req = request("multiplex", Some(b"new"));
        *req.uri_mut() = format!(
            "http://127.0.0.1:{}/v1/drives/multiplex/fs/file",
            server.port()
        )
        .parse()
        .unwrap();
        metadata.delay.store(true, Ordering::Release);
        let mut response = Box::pin(tx.send_request(req));
        tokio::select! {
            _=metadata.published.notified()=>{}
            early=&mut response=>panic!("unexpected reply {:?}",early.map(|r|r.status())),
            _=tokio::time::sleep(Duration::from_secs(3))=>panic!("publication did not start"),
        }
        io.abort();
        let _ = io.await;
        drop(response);
        drop(tx);
        tokio::time::timeout(Duration::from_secs(3), async {
            while server.connections() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("server did not release the disconnected socket");
        let mut closing = Box::pin(server.close());
        assert!(poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx).is_pending())).await);
        drive.health().expect("disconnect failed the drive");
        metadata.resume.notify_one();
        closing.await.unwrap();
        assert_eq!(metadata.load().await.unwrap().revision, before + 1);
        assert_eq!(drive.read_file("/file").await.unwrap(), b"new");
        drive.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn the_next_conditional_write_sees_the_completed_publication() {
        let name = "conditional";
        let (server, drive) = server(name, Duration::from_secs(5)).await;
        let mut get = request(name, None);
        *get.method_mut() = hyper::Method::HEAD;
        let old = server.handle(get).await.headers()[hyper::header::ETAG].clone();
        disconnect(&server, &drive, name, Some(b"new")).await;
        let conditional = || {
            let mut put = request(name, Some(b"late"));
            put.headers_mut()
                .insert(hyper::header::IF_MATCH, old.clone());
            server.handle(put)
        };
        // The second request is waiting for the path, with no driver
        // call started. Cancelling it must release its position.
        let mut waiting = Box::pin(conditional());
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
        drop(waiting);
        let mut next = Box::pin(conditional());
        assert!(poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await);
        drive.metadata_store().resume.notify_one();
        assert_eq!(next.await.status(), 412);
        assert_eq!(drive.read_file("/file").await.unwrap(), b"new");
        server.close().await.unwrap();
        drive.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn an_incomplete_upload_is_dropped_immediately() {
        use http_body_util::{BodyExt, channel::Channel};
        let (server, drive) = server("incomplete", Duration::from_secs(5)).await;
        let mut req = request("incomplete", Some(b"new"));
        let (mut tx, body) = Channel::new(1);
        tx.send_data(bytes::Bytes::from_static(b"n")).await.unwrap();
        *req.body_mut() = body.boxed_unsync();
        let mut partial = Box::pin(server.handle(req));
        assert!(poll_fn(|cx| Poll::Ready(partial.as_mut().poll(cx).is_pending())).await);
        drop(partial);
        assert!(
            tx.send_data(bytes::Bytes::from_static(b"ew"))
                .await
                .is_err()
        );
        assert_eq!(drive.read_file("/file").await.unwrap(), b"old");
        assert_eq!(
            server
                .handle(request("incomplete", Some(b"next")))
                .await
                .status(),
            200
        );
        server.close().await.unwrap();
        drive.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_live_request_times_out_once_without_resubmission() {
        let (server, drive) = server("timeout", Duration::from_secs(4)).await;
        let metadata = drive.metadata_store();
        let before = metadata.load().await.unwrap().revision;
        metadata.delay.store(true, Ordering::Release);
        assert_eq!(
            server
                .handle(request("timeout", Some(b"new")))
                .await
                .status(),
            504
        );
        assert!(drive.health().is_err());
        assert_eq!(metadata.load().await.unwrap().revision, before + 1);
        assert_eq!(
            server
                .handle(request("neighbour", Some(b"x")))
                .await
                .status(),
            200
        );
        server.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn streamed_commit_cannot_reset_its_deadline_after_waiting_for_a_slot() {
        let timeout = Duration::from_secs(4);
        let (mut registry, options, first) = fixture("held", timeout).await;
        let (_, _, next) = fixture("next", timeout).await;
        registry
            .register(DriveConfig::new("next", next.clone(), MEMORY_TOKEN).unwrap())
            .unwrap();
        let server = HttpServer::unbound(registry, options);
        disconnect(&server, &first, "held", Some(b"new")).await;

        // The two drives have independent publication gates. The
        // first commit holds the server's only slot for three seconds.
        let metadata = next.metadata_store();
        let before = metadata.load().await.unwrap().revision;
        metadata.delay.store(true, Ordering::Release);
        let start = tokio::time::Instant::now();
        let mut reply = Box::pin(server.handle(request("next", Some(b"longer than one buffer"))));
        tokio::select! {
            _=tokio::time::sleep(Duration::from_secs(3))=>{}
            _=metadata.published.notified()=>panic!("ignored busy publication slot"),
            early=&mut reply=>panic!("unexpected reply {}",early.status()),
        }
        assert_eq!(metadata.load().await.unwrap().revision, before);
        first.metadata_store().resume.notify_one();
        tokio::select! {
            _=metadata.published.notified()=>{}
            early=&mut reply=>panic!("unexpected reply {}",early.status()),
        }
        assert_eq!(reply.await.status(), 504);
        assert!(start.elapsed() >= timeout && start.elapsed() < Duration::from_secs(5));
        assert!(next.health().is_err());
        assert_eq!(metadata.load().await.unwrap().revision, before + 1);
        assert_eq!(first.read_file("/file").await.unwrap(), b"new");
        server.close().await.unwrap();
        first.shutdown().await.unwrap();
        next.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_detached_commit_keeps_its_deadline_and_releases_its_slot() {
        let (server, drive) = server("deadline", Duration::from_secs(4)).await;
        let metadata = drive.metadata_store();
        metadata.delay.store(true, Ordering::Release);
        let mut request_in_flight = Box::pin(server.handle(request("deadline", Some(b"new"))));
        tokio::select! {
            _=metadata.published.notified()=>{}
            early=&mut request_in_flight=>panic!("unexpected reply {}",early.status()),
        }
        tokio::time::advance(Duration::from_secs(3)).await;
        drop(request_in_flight);
        tokio::task::yield_now().await;
        assert!(drive.health().is_ok());
        tokio::time::advance(Duration::from_millis(1100)).await;
        tokio::task::yield_now().await;
        // Nobody acknowledged the stored revision by the actual request
        // deadline. This is an ambiguous publication and must fail closed.
        assert!(drive.health().is_err());
        assert_eq!(
            server
                .handle(request("neighbour", Some(b"x")))
                .await
                .status(),
            200
        );
        server.close().await.unwrap();
    }
}

type SplitFs = ChunkedFs<MemoryMetadataStore, MemoryBlockStore>;

/// A split-store drive with chunks that do not line up with the server's
/// 1,024-byte upload buffer.
async fn split_drive() -> SplitFs {
    ChunkedFs::open(
        MemoryMetadataStore::new(),
        MemoryBlockStore::new(),
        ChunkedOptions::fixed("http-test", 1000).expect("chunked options"),
    )
    .await
    .expect("split-store driver")
}

/// The split store's published metadata revision.
async fn split_revision(split: &SplitFs) -> u64 {
    split
        .metadata_store()
        .load()
        .await
        .expect("metadata load")
        .revision
}

/// A server whose uploads stream past `max_request_bytes`, over a memory
/// drive (atomic `write_file`), a SQLite drive (written through a sibling)
/// and a split-store drive (a streamed whole-file write).
async fn streaming_server(
    request_timeout: Duration,
    max_upload_bytes: u64,
) -> (HttpServer, Arc<dyn FsDriver>, Arc<dyn FsDriver>, SplitFs) {
    let memory: Arc<dyn FsDriver> = Arc::new(MemoryFs::empty());
    let sqlite: Arc<dyn FsDriver> = Arc::new(open_sqlite_memory().await.expect("sqlite driver"));
    let split_fs = split_drive().await;
    let split: Arc<dyn FsDriver> = Arc::new(split_fs.clone());
    let mut registry = DriveRegistry::new();
    for (id, driver) in [("memory", &memory), ("sqlite", &sqlite), ("split", &split)] {
        registry
            .register(DriveConfig::new(id, driver.clone(), MEMORY_TOKEN).expect("drive config"))
            .expect("drive registration");
    }
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            max_request_bytes: 1024,
            max_upload_bytes,
            request_timeout,
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    (server, memory, sqlite, split_fs)
}

/// The names in a drive's root, the server's own temporary names included.
async fn root_names(driver: &Arc<dyn FsDriver>) -> Vec<String> {
    let mut names: Vec<String> = driver
        .readdir("/")
        .await
        .expect("root listing")
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    names.sort();
    names
}

async fn read_all(driver: &Arc<dyn FsDriver>, path: &str) -> Vec<u8> {
    let file = driver.open(path, "r", 0).await.expect("open for read");
    let mut out = Vec::new();
    let mut buffer = vec![0_u8; 65536];
    loop {
        let count = file
            .read(&mut buffer, Some(out.len() as u64))
            .await
            .expect("read");
        if count == 0 {
            break;
        }
        out.extend_from_slice(&buffer[..count]);
    }
    file.close().await.expect("close");
    out
}

// The successful and over-limit uploads exercise hundreds of 1 KiB writes
// on three backends. Leave room for slow debug builds and let the server
// report its own timeout before the raw client gives up waiting for EOF.
// Tests of stalled bodies use their own short server deadlines.
const STREAMING_IO_TIMEOUT: Duration = Duration::from_secs(60);

/// Send a raw request and read the whole reply.
async fn raw_exchange(port: u16, head: &str, body: &[u8]) -> String {
    let mut socket = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("upload socket");
    socket
        .write_all(head.as_bytes())
        .await
        .expect("request head");
    socket.write_all(body).await.expect("request body");
    let mut response = Vec::new();
    tokio::time::timeout(
        STREAMING_IO_TIMEOUT + Duration::from_secs(5),
        socket.read_to_end(&mut response),
    )
    .await
    .expect("response in time")
    .expect("response read");
    String::from_utf8_lossy(&response).into_owned()
}

fn chunked(body: &[u8], piece: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for part in body.chunks(piece) {
        out.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"0\r\n\r\n");
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uploads_larger_than_the_request_limit_stream_to_storage() {
    let (server, memory, sqlite, split) = streaming_server(STREAMING_IO_TIMEOUT, 1 << 20).await;
    let split: Arc<dyn FsDriver> = Arc::new(split);
    let client = loopback::client();
    for (drive, driver) in [("memory", &memory), ("sqlite", &sqlite), ("split", &split)] {
        // Declared length above the request limit, then an overwrite.
        for size in [200_000_usize, 300_001] {
            let body: Vec<u8> = (0..size).map(|index| (index * 31 % 251) as u8).collect();
            let response = client
                .put(format!("{}/v1/drives/{drive}/fs/big.bin", server.url()))
                .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
                .body(body.clone())
                .send()
                .await
                .expect("streamed PUT");
            assert_eq!(response.status(), reqwest::StatusCode::OK, "{drive} {size}");
            let reply: serde_json::Value = response.json().await.expect("PUT reply");
            assert_eq!(reply["bytes"], size, "{drive}");
            let read = client
                .get(format!("{}/v1/drives/{drive}/fs/big.bin", server.url()))
                .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
                .send()
                .await
                .expect("GET")
                .bytes()
                .await
                .expect("GET body");
            assert!(read.as_ref() == body.as_slice(), "{drive} {size} content");
        }
        // No declared length: received in memory up to the request limit,
        // then spilled to storage.
        let body: Vec<u8> = (0..70_000).map(|index| (index % 253) as u8).collect();
        let head = format!(
            "PUT /v1/drives/{drive}/fs/chunked.bin HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            bearer(MEMORY_TOKEN)
        );
        let response = raw_exchange(server.port(), &head, &chunked(&body, 4000)).await;
        assert!(
            response.starts_with("HTTP/1.1 200"),
            "{drive}: {response:.120}"
        );
        let read = client
            .get(format!("{}/v1/drives/{drive}/fs/chunked.bin", server.url()))
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .send()
            .await
            .expect("GET")
            .bytes()
            .await
            .expect("GET body");
        assert!(read.as_ref() == body.as_slice(), "{drive} chunked content");
        assert_eq!(
            root_names(driver).await,
            ["big.bin", "chunked.bin"],
            "{drive} left a temporary file"
        );
    }
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_over_the_upload_limit_leaves_the_target_unchanged() {
    let (server, memory, sqlite, split) = streaming_server(STREAMING_IO_TIMEOUT, 64 * 1024).await;
    let split: Arc<dyn FsDriver> = Arc::new(split);
    let client = loopback::client();
    for (drive, driver) in [("memory", &memory), ("sqlite", &sqlite), ("split", &split)] {
        driver.write_file("/keep", b"original").await.expect("seed");
        // Declared too large: refused before anything is written.
        let response = client
            .put(format!("{}/v1/drives/{drive}/fs/keep", server.url()))
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .body(vec![7_u8; 64 * 1024 + 1])
            .send()
            .await
            .expect("oversized PUT");
        assert_eq!(
            response.status(),
            reqwest::StatusCode::PAYLOAD_TOO_LARGE,
            "{drive}"
        );
        // No declared length: refused once it grows past the limit, after
        // part of it was written to a temporary file.
        let head = format!(
            "PUT /v1/drives/{drive}/fs/keep HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            bearer(MEMORY_TOKEN)
        );
        let response =
            raw_exchange(server.port(), &head, &chunked(&vec![9_u8; 100_000], 8192)).await;
        assert!(
            response.starts_with("HTTP/1.1 413"),
            "{drive}: {response:.120}"
        );
        let mut names = Vec::new();
        for _ in 0..100 {
            names = root_names(driver).await;
            if names == ["keep"] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(names, ["keep"], "{drive} left a temporary file");
        assert_eq!(read_all(driver, "/keep").await, b"original", "{drive}");
    }
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_upload_may_outlast_the_request_timeout_while_it_progresses() {
    let (server, memory, _, _) = streaming_server(Duration::from_millis(300), 1 << 20).await;
    const PIECES: usize = 12;
    const PIECE: usize = 4096;
    let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("upload socket");
    socket
        .write_all(
            format!(
                "PUT /v1/drives/memory/fs/slow.bin HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                bearer(MEMORY_TOKEN),
                PIECES * PIECE
            )
            .as_bytes(),
        )
        .await
        .expect("request head");
    let started = std::time::Instant::now();
    for index in 0..PIECES {
        tokio::time::sleep(Duration::from_millis(100)).await;
        socket
            .write_all(&[index as u8; PIECE])
            .await
            .expect("request body piece");
    }
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await.expect("response");
    let response = String::from_utf8_lossy(&response);
    assert!(started.elapsed() > Duration::from_millis(1000));
    assert!(response.starts_with("HTTP/1.1 200"), "{response:.120}");
    let stored = read_all(&memory, "/slow.bin").await;
    assert_eq!(stored.len(), PIECES * PIECE);
    assert!(
        stored
            .chunks(PIECE)
            .enumerate()
            .all(|(index, piece)| piece.iter().all(|byte| *byte == index as u8))
    );
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_streamed_upload_times_out_and_leaves_nothing() {
    let (server, memory, sqlite, split) =
        streaming_server(Duration::from_millis(200), 1 << 20).await;
    let split: Arc<dyn FsDriver> = Arc::new(split);
    for (drive, driver) in [("memory", &memory), ("sqlite", &sqlite), ("split", &split)] {
        let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
            .await
            .expect("upload socket");
        socket
            .write_all(
                format!(
                    "PUT /v1/drives/{drive}/fs/stalled HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: 100000\r\nConnection: close\r\n\r\n",
                    bearer(MEMORY_TOKEN)
                )
                .as_bytes(),
            )
            .await
            .expect("request head");
        socket
            .write_all(&[1_u8; 20_000])
            .await
            .expect("part of the body");
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut response))
            .await
            .expect("stalled upload answered")
            .expect("response read");
        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 504"),
            "{drive}: {response:.120}"
        );
        assert!(response.contains("\"code\":\"ETIMEDOUT\""), "{drive}");
        let mut names = vec![String::from("unchecked")];
        for _ in 0..100 {
            names = root_names(driver).await;
            if names.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(names.is_empty(), "{drive} left {names:?}");
    }
    server.close().await.expect("server close");
}

/// A split-store drive takes a streamed upload as it arrives and publishes
/// it once: no temporary sibling, one metadata revision, and nothing visible
/// at the target until the body is complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_store_publishes_a_streamed_upload_once() {
    let (server, _, _, split) = streaming_server(Duration::from_secs(10), 1 << 20).await;
    let driver: Arc<dyn FsDriver> = Arc::new(split.clone());
    driver.write_file("/doc", b"original").await.expect("seed");
    let before = split_revision(&split).await;

    const SIZE: usize = 300_000;
    let body: Vec<u8> = (0..SIZE).map(|index| (index * 7 % 249) as u8).collect();

    // Preconditions are checked once the body is stored, before publishing.
    let response = loopback::client()
        .put(format!("{}/v1/drives/split/fs/doc", server.url()))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .header(reqwest::header::IF_MATCH, "\"not-the-current-tag\"")
        .body(body.clone())
        .send()
        .await
        .expect("conditional PUT");
    assert_eq!(response.status(), reqwest::StatusCode::PRECONDITION_FAILED);
    assert_eq!(read_all(&driver, "/doc").await, b"original");
    assert_eq!(split_revision(&split).await, before);
    let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("upload socket");
    socket
        .write_all(
            format!(
                "PUT /v1/drives/split/fs/doc HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: {SIZE}\r\nConnection: close\r\n\r\n",
                bearer(MEMORY_TOKEN)
            )
            .as_bytes(),
        )
        .await
        .expect("request head");
    socket
        .write_all(&body[..SIZE / 2])
        .await
        .expect("first half of the body");
    // Half the body has been stored as blocks, but nothing is published.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(read_all(&driver, "/doc").await, b"original");
    assert_eq!(split_revision(&split).await, before);
    socket
        .write_all(&body[SIZE / 2..])
        .await
        .expect("rest of the body");
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await.expect("response");
    let response = String::from_utf8_lossy(&response);
    assert!(response.starts_with("HTTP/1.1 200"), "{response:.120}");

    assert_eq!(split_revision(&split).await, before + 1);
    assert!(read_all(&driver, "/doc").await == body);
    assert_eq!(root_names(&driver).await, ["doc"]);
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_entry_limit_bounds_both_listing_routes() {
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new("memory", Arc::new(MemoryFs::empty()), MEMORY_TOKEN)
                .expect("drive config"),
        )
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            max_directory_entries: 2,
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    let client = loopback::client();
    for name in ["one", "two", "three"] {
        let response = client
            .put(format!("{}/v1/drives/memory/fs/{name}", server.url()))
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .body(name.to_owned())
            .send()
            .await
            .expect("file creation response");
        assert_eq!(response.status(), reqwest::StatusCode::OK);
    }

    for path in [
        "entries/",
        "fs",
        "entries/?limit=1",
        "entries/?limit=1&cursor=v1.7a",
    ] {
        let response = client
            .get(format!("{}/v1/drives/memory/{path}", server.url()))
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .send()
            .await
            .expect("directory listing response");
        assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            response
                .headers()
                .get("connection")
                .and_then(|value| value.to_str().ok()),
            Some("close")
        );
    }

    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_pages_never_fall_back_to_unbounded_enumeration() {
    // This driver has a working readdir, but cannot enforce a raw limit.
    let driver = BlockingReadFs {
        closed: Arc::default(),
        close: ReadClose::Ready,
    };
    let page = mount_rs_core::DirectoryPage {
        after: None,
        exclude_prefix: None,
        limit: 1,
    };
    let error = driver
        .readdir_page_bounded("/", 100, page)
        .await
        .unwrap_err();
    assert!(error.is(mount_rs_core::ErrorCode::Enotsup));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_pages_exclude_uploads_and_can_continue_after_the_last_entry_is_removed() {
    let (server, memory, sqlite, split) = streaming_server(Duration::from_secs(10), 65536).await;
    let client = loopback::client();
    for (id, driver) in [
        ("memory", memory),
        ("sqlite", sqlite),
        ("split", Arc::new(split)),
    ] {
        let names = ["π", "m", ".mount-rs-upload.hidden", "z", "A", "💿"];
        for name in names {
            driver
                .write_file(&format!("/{name}"), b"data")
                .await
                .unwrap();
        }
        let unpaged = driver.readdir_bounded("/", names.len()).await.unwrap();
        assert_eq!(
            unpaged.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            names
        );
        let get = async |query: &str| {
            let response = client
                .get(format!("{}/v1/drives/{id}/entries?{query}", server.url()))
                .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::OK, "{id}");
            response.json::<serde_json::Value>().await.unwrap()
        };
        let listed = |page: &serde_json::Value| {
            page["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["name"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        let first = get("limit=2").await;
        assert_eq!(listed(&first), ["A", "m"]);
        let after = first["next_cursor"].as_str().unwrap();
        driver.unlink("/m").await.unwrap();
        driver.write_file("/c", b"earlier").await.unwrap();
        driver.write_file("/n", b"later").await.unwrap();
        let second = get(&format!("limit=2&cursor={after}")).await;
        assert_eq!(listed(&second), ["n", "z"]);
        let after = second["next_cursor"].as_str().unwrap();
        let last = get(&format!("limit=2&cursor={after}")).await;
        assert_eq!(listed(&last), ["π", "💿"]);
        assert!(last.get("next_cursor").is_none());
    }
    server.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_limits_list_a_directory_of_a_hundred_thousand_files() {
    const FILES: usize = 100_000;
    let fs = Arc::new(MemoryFs::empty());
    fs.mkdir("/big", mount_rs_core::MkdirOptions::default())
        .await
        .expect("directory");
    for index in 0..FILES {
        fs.write_file(&format!("/big/file-{index:07}.bin"), b"x")
            .await
            .expect("file");
    }
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("memory", fs, MEMORY_TOKEN).expect("drive config"))
        .expect("drive registration");
    let server = HttpServer::start(registry, HttpServerOptions::default())
        .await
        .expect("HTTP server");
    let client = loopback::client();
    for path in ["entries/big", "fs/big"] {
        let response = client
            .get(format!("{}/v1/drives/memory/{path}", server.url()))
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .send()
            .await
            .expect("directory listing response");
        assert_eq!(response.status(), reqwest::StatusCode::OK, "{path}");
        let body: serde_json::Value = response.json().await.expect("listing JSON");
        let entries = body
            .as_array()
            .or_else(|| body["entries"].as_array())
            .expect("entries");
        assert_eq!(entries.len(), FILES, "{path}");
    }
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_response_byte_limit_bounds_serialized_metadata() {
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new("memory", Arc::new(MemoryFs::empty()), MEMORY_TOKEN)
                .expect("drive config"),
        )
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            max_response_bytes: 32,
            max_directory_entries: 100,
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    let client = loopback::client();
    let response = client
        .put(format!(
            "{}/v1/drives/memory/fs/a-long-enough-file-name",
            server.url()
        ))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .body("content")
        .send()
        .await
        .expect("file creation response");
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    let response = client
        .get(format!("{}/v1/drives/memory/entries/", server.url()))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("directory listing response");
    assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response
            .headers()
            .get("connection")
            .and_then(|value| value.to_str().ok()),
        Some("close")
    );

    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_limit_rejects_excess_idle_connections() {
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new("memory", Arc::new(MemoryFs::empty()), MEMORY_TOKEN)
                .expect("drive config"),
        )
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            max_connections: 1,
            request_timeout: Duration::from_secs(5),
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");

    let mut first = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("first connection");
    first
        .write_all(
            format!(
                "PUT /v1/drives/memory/fs/held HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nx",
                bearer(MEMORY_TOKEN)
            )
            .as_bytes(),
        )
        .await
        .expect("held request");
    tokio::time::timeout(Duration::from_secs(1), async {
        while server.connections() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first connection did not become active");

    let mut second = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("second connection");
    second
        .write_all(
            format!(
                "GET /v1/drives HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nConnection: close\r\n\r\n",
                bearer(MEMORY_TOKEN)
            )
            .as_bytes(),
        )
        .await
        .expect("second request");
    let mut response = Vec::new();
    let read_result =
        tokio::time::timeout(Duration::from_secs(1), second.read_to_end(&mut response))
            .await
            .expect("excess connection was not closed");
    assert_eq!(server.connection_rejections(), 1);
    assert_eq!(server.accept_failures(), 0);
    assert!(
        read_result.is_err() || response.is_empty(),
        "response: {response:?}"
    );

    drop(first);
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immediate_close_is_race_free_and_idempotent() {
    for _ in 0..32 {
        let mut registry = DriveRegistry::new();
        registry
            .register(
                DriveConfig::new("memory", Arc::new(MemoryFs::empty()), MEMORY_TOKEN)
                    .expect("drive config"),
            )
            .expect("drive registration");
        let server = HttpServer::start(
            registry,
            HttpServerOptions {
                drain_timeout: Duration::from_millis(100),
                ..HttpServerOptions::default()
            },
        )
        .await
        .expect("HTTP server");
        tokio::time::timeout(Duration::from_secs(1), server.close())
            .await
            .expect("first close timeout")
            .expect("first close");
        server.close().await.expect("repeat close");
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_download_releases_its_handle_on_timeout_or_body_drop() {
    use http_body_util::{BodyExt, Empty};
    let closed = Arc::new(AtomicUsize::new(0));
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new(
                "blocked",
                Arc::new(BlockingReadFs {
                    closed: closed.clone(),
                    close: ReadClose::Ready,
                }),
                MEMORY_TOKEN,
            )
            .unwrap(),
        )
        .unwrap();
    let timeout = Duration::from_secs(5);
    let metrics = mount_rs_http::HttpMetrics::new("test");
    let server = HttpServer::unbound(
        registry,
        HttpServerOptions {
            request_timeout: timeout,
            access_log: Some(Arc::new(mount_rs_http::AccessLogs(vec![metrics.clone()]))),
            ..Default::default()
        },
    );
    let get = || {
        hyper::Request::get("/v1/drives/blocked/fs/file")
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .body(Empty::new().map_err(|never| match never {}).boxed_unsync())
            .unwrap()
    };
    let mut response = server.handle(get()).await;
    assert_eq!(response.status(), 200);
    let started = tokio::time::Instant::now();
    let frame = tokio::time::timeout(timeout * 2, response.body_mut().frame())
        .await
        .expect("read should time out")
        .expect("a failed read must not produce a clean EOF");
    assert!(frame.is_err());
    assert!(started.elapsed() >= timeout);
    drop(response);
    assert_eq!(closed.load(Ordering::Acquire), 1);

    let response = server.handle(get()).await;
    tokio::task::yield_now().await;
    drop(response);
    tokio::task::yield_now().await;
    assert_eq!(closed.load(Ordering::Acquire), 2);
    let mut head = get();
    *head.method_mut() = hyper::Method::HEAD;
    assert_eq!(server.handle(head).await.status(), 200);
    let text = metrics.render();
    for (outcome, count) in [
        ("timed_out", 1),
        ("incomplete", 1),
        ("body_error", 0),
        ("complete", 0),
    ] {
        assert!(
            text.contains(&format!(
                "mount_rs_http_downloads_total{{outcome=\"{outcome}\"}} {count}\n"
            )),
            "{text}"
        );
    }
    assert!(text.contains("mount_rs_http_requests_in_flight 0\n"));
    server.close().await.unwrap();
}

fn close_test_server(
    close: ReadClose,
    closed: Arc<AtomicUsize>,
) -> (HttpServer, Arc<mount_rs_http::HttpMetrics>) {
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new(
                "download",
                Arc::new(BlockingReadFs { closed, close }),
                MEMORY_TOKEN,
            )
            .unwrap(),
        )
        .unwrap();
    let metrics = mount_rs_http::HttpMetrics::new("test");
    let server = HttpServer::unbound(
        registry,
        HttpServerOptions {
            max_connections: 1,
            request_timeout: Duration::from_secs(5),
            access_log: Some(metrics.clone()),
            ..Default::default()
        },
    );
    (server, metrics)
}

fn test_download(path: &str, range: Option<&str>) -> hyper::Request<mount_rs_http::HttpBody> {
    use http_body_util::{BodyExt, Empty};
    let mut request = hyper::Request::get(format!("/v1/drives/download/fs/{path}"))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN));
    if let Some(range) = range {
        request = request.header(RANGE, range);
    }
    request
        .body(Empty::new().map_err(|never| match never {}).boxed_unsync())
        .unwrap()
}

async fn replace_during_download(driver: Arc<dyn FsDriver>) {
    use http_body_util::BodyExt;
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("download", driver.clone(), MEMORY_TOKEN).unwrap())
        .unwrap();
    let server = HttpServer::unbound(
        registry,
        HttpServerOptions {
            read_chunk_bytes: 512,
            ..Default::default()
        },
    );
    let old: Vec<u8> = (0..16384).map(|i| (i % 97) as u8).collect();
    for (range, begin, end, size) in [
        (None, 0, old.len(), old.len()),
        (Some("bytes=7-12005"), 7, 12006, 13),
    ] {
        driver.write_file("/file", &old).await.unwrap();
        let response = server.handle(test_download("file", range)).await;
        assert_eq!(response.status(), if range.is_some() { 206 } else { 200 });
        assert_eq!(
            response.headers()[CONTENT_LENGTH],
            (end - begin).to_string()
        );
        let mut body = response.into_body();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(&first[..], &old[begin..begin + 512]);
        // The two-frame queue cannot have read the whole file. A slow
        // client must not hold the publication lock while waiting for us.
        let new = vec![222; size];
        let put = hyper::Request::put("/v1/drives/download/fs/file")
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .header(CONTENT_LENGTH, size)
            .body(
                http_body_util::Full::new(bytes::Bytes::from(new.clone()))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap();
        let replaced = tokio::time::timeout(Duration::from_secs(5), server.handle(put))
            .await
            .expect("writer blocked behind the unfinished download");
        assert_eq!(replaced.status(), 200);
        let rest = body.collect().await.unwrap().to_bytes();
        assert!(
            rest[..] == old[begin + 512..end],
            "GET mixed bytes from different versions"
        );
        let next = server.handle(test_download("file", None)).await;
        assert_eq!(next.into_body().collect().await.unwrap().to_bytes(), new);
    }
    server.close().await.unwrap();
}

#[tokio::test]
async fn file_snapshot_rejects_inconsistent_or_oversized_downloads() {
    use http_body_util::BodyExt;
    let attempts = Arc::new(AtomicUsize::new(0));
    let (server, metrics) = close_test_server(ReadClose::Ready, attempts.clone());
    for path in ["bad-length", "over-limit"] {
        let response = server.handle(test_download(path, None)).await;
        assert_eq!(response.status(), 500);
    }
    let mut pending = Box::pin(server.handle(test_download("stalled-snapshot", None)));
    assert!(
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(pending.as_mut().poll(cx).is_pending())
        })
        .await
    );
    drop(pending);
    // The failed attempts and cancellation must return the only slot.
    let response = tokio::time::timeout(
        Duration::from_secs(1),
        server.handle(test_download("snapshot", None)),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()[CONTENT_LENGTH], "1");
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes()[..],
        [7]
    );
    assert_eq!(attempts.load(Ordering::Acquire), 0);
    assert!(
        metrics
            .render()
            .contains("mount_rs_http_downloads_total{outcome=\"complete\"} 1\n")
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn shutdown_wakes_a_blocked_file_snapshot() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let (server, _) = close_test_server(ReadClose::Ready, attempts.clone());
    let mut read = Box::pin(server.handle(test_download("stalled-snapshot", None)));
    std::future::poll_fn(|cx| {
        assert!(read.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    let (response, result) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(read, server.close())
    })
    .await
    .expect("shutdown waited for the five-second read timeout");
    result.unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(attempts.load(Ordering::Acquire), 0);
}

#[tokio::test(start_paused = true)]
async fn a_file_snapshot_uses_the_download_budget_until_its_deadline() {
    use http_body_util::BodyExt;
    let attempts = Arc::new(AtomicUsize::new(0));
    let (server, metrics) = close_test_server(ReadClose::Ready, attempts.clone());
    let request = || server.handle(test_download("snapshot", None));
    let mut read = Box::pin(server.handle(test_download("stalled-snapshot", None)));
    let mut other = Box::pin(request());
    std::future::poll_fn(|cx| {
        assert!(read.as_mut().poll(cx).is_pending());
        // The second snapshot would complete immediately with a free slot.
        assert!(other.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(other);
    let mut head = test_download("snapshot", None);
    *head.method_mut() = hyper::Method::HEAD;
    assert_eq!(server.handle(head).await.status(), 200);
    assert_eq!(read.await.status(), 504);
    let next = request().await;
    assert_eq!(next.status(), 200);
    assert_eq!(
        next.into_body().collect().await.unwrap().to_bytes()[..],
        [7]
    );
    assert_eq!(attempts.load(Ordering::Acquire), 0);
    assert!(
        metrics
            .render()
            .contains("mount_rs_http_requests_in_flight 0\n")
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn file_snapshot_headers_match_streamed_conditional_and_partial_reads() {
    use http_body_util::BodyExt;
    use reqwest::header::{ACCEPT_RANGES, CONTENT_TYPE, ETAG, IF_NONE_MATCH};
    let fs = Arc::new(
        ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            ChunkedOptions::fixed("snapshot", 3)
                .unwrap()
                .with_atime_policy(mount_rs_chunked::AtimePolicy::NoAtime)
                .with_read_lease_cache_window(Duration::from_secs(1)),
        )
        .await
        .unwrap(),
    );
    fs.write_file("/file", b"original").await.unwrap();
    fs.symlink("/file", "/alias").await.unwrap();
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("download", fs.clone(), MEMORY_TOKEN).unwrap())
        .unwrap();
    let server = HttpServer::unbound(
        registry,
        HttpServerOptions {
            read_chunk_bytes: 8,
            ..Default::default()
        },
    );
    let response = server.handle(test_download("file", None)).await;
    assert_eq!(response.status(), 200);
    let headers = response.headers();
    let etag = headers[ETAG].clone();
    let mut head = test_download("file", None);
    *head.method_mut() = hyper::Method::HEAD;
    for request in [head, test_download("alias", None)] {
        let other = server.handle(request).await;
        assert_eq!(other.status(), 200);
        for name in [CONTENT_TYPE, CONTENT_LENGTH, ACCEPT_RANGES, ETAG] {
            assert_eq!(headers[&name], other.headers()[&name]);
        }
    }
    let mut conditional = test_download("file", None);
    conditional
        .headers_mut()
        .insert(IF_NONE_MATCH, etag.clone());
    assert_eq!(server.handle(conditional).await.status(), 304);
    let partial = server
        .handle(test_download("file", Some("bytes=2-5")))
        .await;
    assert_eq!(partial.status(), 206);
    assert_eq!(partial.headers()[ETAG], etag);
    assert_eq!(
        partial.into_body().collect().await.unwrap().to_bytes(),
        "igin"
    );
    fs.write_file("/file", b"v2").await.unwrap();
    let next = server.handle(test_download("file", None)).await;
    assert_ne!(next.headers()[ETAG], etag);
    assert_eq!(next.into_body().collect().await.unwrap().to_bytes(), "v2");
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "original"
    );
    server.close().await.unwrap();
    fs.shutdown().await.unwrap();
}

#[tokio::test]
async fn split_download_keeps_one_version_during_replacement() {
    let fs = ChunkedFs::open(
        MemoryMetadataStore::new(),
        MemoryBlockStore::new(),
        ChunkedOptions::fixed("download", 4096).unwrap(),
    )
    .await
    .unwrap();
    replace_during_download(Arc::new(fs)).await;
}

#[tokio::test]
async fn memory_download_keeps_one_version_during_replacement() {
    replace_during_download(Arc::new(MemoryFs::empty())).await;
}

#[tokio::test(start_paused = true)]
async fn a_slow_close_delays_the_final_frame_and_retains_its_slot_after_timeout() {
    use http_body_util::BodyExt;
    let release = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let (server, metrics) = close_test_server(ReadClose::Wait(release.clone()), closed.clone());
    let get = || test_download("short", Some("bytes=1-1"));
    let mut body = server.handle(get()).await.into_body();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), body.frame())
            .await
            .is_err()
    );
    release.notify_one();
    assert_eq!(
        &body.frame().await.unwrap().unwrap().into_data().unwrap()[..],
        &[7]
    );
    assert_eq!(closed.load(Ordering::Acquire), 1);
    drop(body);

    let mut body = server.handle(get()).await.into_body();
    assert!(body.frame().await.unwrap().is_err());
    drop(body);
    // Accepting new downloads here would let disconnected clients pile up
    // an arbitrary number of closing handles. HEAD needs no file handle.
    assert_eq!(server.handle(get()).await.status(), 504);
    let mut head = get();
    *head.method_mut() = hyper::Method::HEAD;
    head.headers_mut().remove(RANGE);
    assert_eq!(server.handle(head).await.status(), 200);
    assert_eq!(closed.load(Ordering::Acquire), 2);
    release.notify_one();
    let mut body = server.handle(get()).await.into_body();
    release.notify_one();
    assert_eq!(
        &body.frame().await.unwrap().unwrap().into_data().unwrap()[..],
        &[7]
    );
    drop(body);
    server.close().await.unwrap();
    assert_eq!(closed.load(Ordering::Acquire), 3);
    let text = metrics.render();
    assert!(
        text.contains("mount_rs_http_downloads_total{outcome=\"timed_out\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("mount_rs_http_downloads_total{outcome=\"complete\"} 2\n"),
        "{text}"
    );
}

#[tokio::test(start_paused = true)]
async fn cancelled_and_rejected_downloads_keep_their_slot_until_close() {
    let release = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let (server, _) = close_test_server(ReadClose::Wait(release.clone()), closed.clone());
    let get = || test_download("file", None);
    drop(server.handle(get()).await);
    assert_eq!(server.handle(get()).await.status(), 504);
    release.notify_one();
    assert_eq!(
        server
            .handle(test_download("file", Some("invalid")))
            .await
            .status(),
        416
    );
    assert_eq!(server.handle(get()).await.status(), 504);
    release.notify_one();
    assert_eq!(
        server.handle(test_download("empty", None)).await.status(),
        504
    );
    assert_eq!(server.handle(get()).await.status(), 504);
    release.notify_one();
    server.close().await.unwrap();
    assert_eq!(closed.load(Ordering::Acquire), 3);
}

#[tokio::test]
async fn a_failed_close_fails_the_body_or_an_empty_response_before_success() {
    use http_body_util::BodyExt;
    let attempts = Arc::new(AtomicUsize::new(0));
    let (server, metrics) = close_test_server(ReadClose::Fail, attempts.clone());
    let response = server
        .handle(test_download("short", Some("bytes=1-1")))
        .await;
    assert_eq!(response.status(), 206);
    let mut body = response.into_body();
    assert!(body.frame().await.unwrap().is_err());
    drop(body);
    assert_eq!(
        server.handle(test_download("empty", None)).await.status(),
        500
    );
    let mut cached = test_download("short", None);
    cached
        .headers_mut()
        .insert(reqwest::header::IF_NONE_MATCH, "*".parse().unwrap());
    assert_eq!(server.handle(cached).await.status(), 500);
    server.close().await.unwrap();
    assert_eq!(attempts.load(Ordering::Acquire), 3);
    let text = metrics.render();
    assert!(
        text.contains("mount_rs_http_downloads_total{outcome=\"body_error\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("mount_rs_http_downloads_total{outcome=\"complete\"} 0\n"),
        "{text}"
    );
}

#[tokio::test]
async fn download_metrics_measure_the_selected_range_and_keep_the_status_on_read_failure() {
    use http_body_util::{BodyExt, Empty};
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new(
                "drive",
                Arc::new(BlockingReadFs {
                    closed: Arc::default(),
                    close: ReadClose::Ready,
                }),
                MEMORY_TOKEN,
            )
            .unwrap(),
        )
        .unwrap();
    let metrics = mount_rs_http::HttpMetrics::new("test");
    let server = HttpServer::unbound(
        registry,
        HttpServerOptions {
            access_log: Some(metrics.clone()),
            ..Default::default()
        },
    );
    for (range, fails) in [("bytes=1-1", false), ("bytes=1-2", true)] {
        let request = hyper::Request::get("/v1/drives/drive/fs/short")
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .header(RANGE, range)
            .body(Empty::new().map_err(|never| match never {}).boxed_unsync())
            .unwrap();
        let response = server.handle(request).await;
        assert_eq!(response.status(), 206);
        let mut body = response.into_body();
        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(frame.data_ref().unwrap().as_ref(), &[7]);
        if fails {
            assert!(body.frame().await.unwrap().is_err());
        }
        // A framing layer may stop polling as soon as the length matches.
        drop(body);
    }
    let text = metrics.render();
    assert!(
        text.contains("mount_rs_http_downloads_total{outcome=\"complete\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("mount_rs_http_downloads_total{outcome=\"body_error\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("method=\"GET\",status=\"2xx\"} 2\n"),
        "{text}"
    );
    assert!(text.contains("mount_rs_http_response_body_bytes_total 2\n"));
    server.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_cancels_and_drains_a_blocked_stream_producer() {
    let closed = Arc::new(AtomicUsize::new(0));
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new(
                "blocked-read",
                Arc::new(BlockingReadFs {
                    closed: Arc::clone(&closed),
                    close: ReadClose::Ready,
                }),
                MEMORY_TOKEN,
            )
            .expect("drive config"),
        )
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            drain_timeout: Duration::from_secs(1),
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    let response = loopback::client()
        .get(format!("{}/v1/drives/blocked-read/fs/file", server.url()))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("blocked stream response");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    drop(response);
    tokio::time::timeout(Duration::from_secs(2), server.close())
        .await
        .expect("blocked stream close timeout")
        .expect("blocked stream close");
    assert_eq!(closed.load(Ordering::Acquire), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timed_out_close_retains_state_for_a_repeat_attempt() {
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new(
                "blocked-close",
                Arc::new(BlockingReadFs {
                    closed: Arc::new(AtomicUsize::new(0)),
                    close: ReadClose::Wait(Arc::default()),
                }),
                MEMORY_TOKEN,
            )
            .expect("drive config"),
        )
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            drain_timeout: Duration::from_millis(50),
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");
    let response = loopback::client()
        .get(format!("{}/v1/drives/blocked-close/fs/file", server.url()))
        .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
        .send()
        .await
        .expect("blocked close response");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    drop(response);

    assert!(matches!(
        server.close().await,
        Err(HttpServerError::Timeout)
    ));
    assert!(matches!(
        server.close().await,
        Err(HttpServerError::Timeout)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_cleans_up_a_blocked_put_handle() {
    let write_started = Arc::new(Notify::new());
    let closed = Arc::new(AtomicUsize::new(0));
    let close_notified = Arc::new(Notify::new());
    let mut registry = DriveRegistry::new();
    registry
        .register(
            DriveConfig::new(
                "blocked-write",
                Arc::new(BlockingWriteFs {
                    write_started: Arc::clone(&write_started),
                    closed: Arc::clone(&closed),
                    close_notified: Arc::clone(&close_notified),
                }),
                MEMORY_TOKEN,
            )
            .expect("drive config"),
        )
        .expect("drive registration");
    let server = HttpServer::start(
        registry,
        HttpServerOptions {
            drain_timeout: Duration::from_secs(1),
            ..HttpServerOptions::default()
        },
    )
    .await
    .expect("HTTP server");

    let started = write_started.notified();
    tokio::pin!(started);
    started.as_mut().enable();
    let mut socket = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("blocked PUT socket");
    socket
        .write_all(
            format!(
                "PUT /v1/drives/blocked-write/fs/file HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {}\r\nContent-Length: 1\r\n\r\nx",
                bearer(MEMORY_TOKEN)
            )
            .as_bytes(),
        )
        .await
        .expect("blocked PUT request");
    tokio::time::timeout(Duration::from_secs(1), &mut started)
        .await
        .expect("blocked write did not start");

    let closed_wait = close_notified.notified();
    tokio::pin!(closed_wait);
    closed_wait.as_mut().enable();
    drop(socket);
    if closed.load(Ordering::Acquire) == 0 {
        tokio::time::timeout(Duration::from_secs(2), &mut closed_wait)
            .await
            .expect("blocked PUT cleanup timeout");
    }
    assert_eq!(closed.load(Ordering::Acquire), 1);
    server.close().await.expect("server close");
}

#[tokio::test]
async fn typed_metadata_reads_preserve_symlink_semantics_and_authentication() {
    let memory = Arc::new(MemoryFs::empty());
    let file = memory.open("/data", "w", 0o640).await.unwrap();
    file.write(b"contents", Some(0)).await.unwrap();
    file.close().await.unwrap();
    memory.symlink("/data", "/link").await.unwrap();
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("memory", memory, MEMORY_TOKEN).unwrap())
        .unwrap();
    let server = HttpServer::start(registry, HttpServerOptions::default())
        .await
        .unwrap();
    let client = loopback::client();
    for operation in ["stat", "lstat", "statfs", "readlink"] {
        let url = format!("{}/v1/drives/memory/{operation}/link", server.url());
        assert_eq!(client.get(&url).send().await.unwrap().status(), 401);
        let response = client
            .get(&url)
            .bearer_auth(MEMORY_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let value: serde_json::Value = response.json().await.unwrap();
        match operation {
            "stat" => {
                let stats: Stats = serde_json::from_value(value).unwrap();
                assert!(stats.is_file());
                assert_eq!(stats.size, 8);
            }
            "lstat" => {
                let stats: Stats = serde_json::from_value(value).unwrap();
                assert!(stats.is_symbolic_link());
            }
            "readlink" => assert_eq!(value, "/data"),
            "statfs" => {
                let _: mount_rs_core::StatsFs = serde_json::from_value(value).unwrap();
            }
            _ => unreachable!(),
        }
        let head = client
            .head(&url)
            .bearer_auth(MEMORY_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), 200);
        assert!(head.bytes().await.unwrap().is_empty());
        assert_eq!(
            client
                .post(&url)
                .bearer_auth(MEMORY_TOKEN)
                .send()
                .await
                .unwrap()
                .status(),
            405
        );
    }
    let missing = client
        .get(format!("{}/v1/drives/memory/stat/missing", server.url()))
        .bearer_auth(MEMORY_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    assert_eq!(
        missing.json::<serde_json::Value>().await.unwrap()["error"]["code"],
        "ENOENT"
    );
    server.close().await.unwrap();
}

struct ReplaceBeforeOpenFs {
    inner: MemoryFs,
    replaced: std::sync::atomic::AtomicBool,
}
#[async_trait]
impl FsDriver for ReplaceBeforeOpenFs {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    async fn stat(&self, path: &str) -> Result<Stats> {
        self.inner.stat(path).await
    }
    async fn stat_with_content_tag(&self, path: &str) -> Result<(Stats, Option<String>)> {
        let stats = self.inner.stat(path).await?;
        let tag = format!("size-{}", stats.size);
        Ok((stats, Some(tag)))
    }
    async fn content_tag(&self, path: &str) -> Result<Option<String>> {
        // A standalone second lookup observes a replacement.
        let handle = self.open(path, "r", 0).await?;
        let size = handle.stat().await?.size;
        handle.close().await?;
        Ok(Some(format!("size-{size}")))
    }
    async fn lstat(&self, path: &str) -> Result<Stats> {
        self.inner.lstat(path).await
    }
    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }
    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        if !self.replaced.swap(true, Ordering::SeqCst) {
            self.inner.rename(path, "/old").await?;
            let new = self.inner.open(path, "w", 0o600).await?;
            new.write(b"new", Some(0)).await?;
            new.close().await?;
        }
        self.inner.open(path, flags, mode).await
    }
}

#[tokio::test]
async fn head_uses_one_version_for_length_range_and_tag_without_opening_a_file() {
    let inner = MemoryFs::empty();
    inner.write_file("/file", b"older").await.unwrap();
    let driver = Arc::new(ReplaceBeforeOpenFs {
        inner,
        replaced: std::sync::atomic::AtomicBool::new(false),
    });
    let mut registry = DriveRegistry::new();
    registry
        .register(DriveConfig::new("download", driver.clone(), MEMORY_TOKEN).unwrap())
        .unwrap();
    let server = HttpServer::unbound(registry, HttpServerOptions::default());
    for range in [None, Some("bytes=2-4")] {
        let mut request = test_download("file", range);
        *request.method_mut() = hyper::Method::HEAD;
        let response = server.handle(request).await;
        assert_eq!(response.status(), if range.is_some() { 206 } else { 200 });
        assert_eq!(response.headers()["etag"], "\"size-5\"");
        assert_eq!(
            response.headers()[CONTENT_LENGTH],
            if range.is_some() { "3" } else { "5" }
        );
        if range.is_some() {
            assert_eq!(response.headers()[CONTENT_RANGE], "bytes 2-4/5");
        }
        assert!(!driver.replaced.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn get_headers_and_ranges_use_open_inode_after_path_replacement() {
    for ranged in [false, true] {
        let inner = MemoryFs::empty();
        let file = inner.open("/file", "w", 0o600).await.unwrap();
        file.write(b"old longer contents", Some(0)).await.unwrap();
        file.close().await.unwrap();
        let mut registry = DriveRegistry::new();
        registry
            .register(
                DriveConfig::new(
                    "race",
                    Arc::new(ReplaceBeforeOpenFs {
                        inner,
                        replaced: std::sync::atomic::AtomicBool::new(false),
                    }),
                    MEMORY_TOKEN,
                )
                .unwrap(),
            )
            .unwrap();
        let server = HttpServer::start(registry, HttpServerOptions::default())
            .await
            .unwrap();
        let mut request = loopback::client()
            .get(format!("{}/v1/drives/race/fs/file", server.url()))
            .bearer_auth(MEMORY_TOKEN)
            .timeout(Duration::from_secs(3));
        if ranged {
            request = request.header(RANGE, "bytes=0-4095");
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status().as_u16(), if ranged { 206 } else { 200 });
        assert_eq!(response.headers()[CONTENT_LENGTH], "3");
        if ranged {
            assert_eq!(response.headers()[CONTENT_RANGE], "bytes 0-2/3");
        }
        assert_eq!(response.bytes().await.unwrap().as_ref(), b"new");
        server.close().await.unwrap();
    }
}

#[tokio::test]
async fn rejected_range_closes_the_handle_opened_for_representation_metadata() {
    // Built outside the deadline: in a workspace-wide build feature
    // unification gives reqwest the native root store, and loading the
    // system keychain has been measured at 0.4-5.2 s on macOS.
    let client = loopback::client();
    tokio::time::timeout(Duration::from_secs(5), async {
        for range in ["bytes=2-3", "not-a-range"] {
            let closed = Arc::new(AtomicUsize::new(0));
            let mut registry = DriveRegistry::new();
            registry
                .register(
                    DriveConfig::new(
                        "range",
                        Arc::new(BlockingReadFs {
                            closed: closed.clone(),
                            close: ReadClose::Ready,
                        }),
                        MEMORY_TOKEN,
                    )
                    .unwrap(),
                )
                .unwrap();
            let server = HttpServer::start(registry, HttpServerOptions::default())
                .await
                .unwrap();
            let response = client
                .get(format!("{}/v1/drives/range/fs/file", server.url()))
                .bearer_auth(MEMORY_TOKEN)
                .header(RANGE, range)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 416);
            response.bytes().await.unwrap();
            server.close().await.unwrap();
            assert_eq!(closed.load(Ordering::SeqCst), 1);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn negotiated_listing_head_preserves_encoded_length_over_http() {
    use std::io::Read;
    let server = test_server().await;
    let client = loopback::client();
    let url = format!("{}/v1/drives/memory/entries", server.url());
    let get = client
        .get(&url)
        .bearer_auth(MEMORY_TOKEN)
        .header("Accept-Encoding", "gzip, identity;q=0")
        .send()
        .await
        .unwrap();
    assert_eq!(get.status(), reqwest::StatusCode::OK);
    assert_eq!(get.headers()["content-encoding"], "gzip");
    assert_eq!(get.headers()["vary"], "Accept-Encoding");
    let length = get.headers()[CONTENT_LENGTH].clone();
    let bytes = get.bytes().await.unwrap();
    assert_eq!(
        length.to_str().unwrap().parse::<usize>().unwrap(),
        bytes.len()
    );
    let mut decoded = Vec::new();
    flate2::read::GzDecoder::new(bytes.as_ref())
        .read_to_end(&mut decoded)
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&decoded).unwrap(),
        json!([])
    );
    let head = client
        .head(&url)
        .bearer_auth(MEMORY_TOKEN)
        .header("Accept-Encoding", "gzip, identity;q=0")
        .send()
        .await
        .unwrap();
    assert_eq!(head.headers()[CONTENT_LENGTH], length);
    assert_eq!(head.headers()["content-encoding"], "gzip");
    assert!(head.bytes().await.unwrap().is_empty());
    let rejected = client
        .get(&url)
        .bearer_auth(MEMORY_TOKEN)
        .header("Accept-Encoding", "*;q=0")
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::NOT_ACCEPTABLE);
    server.close().await.unwrap();
}

/// Both drivers support content tags, including same-size rewrites.
async fn tagged_server() -> (HttpServer, Arc<dyn FsDriver>, Arc<dyn FsDriver>) {
    let split: Arc<dyn FsDriver> = Arc::new(
        mount_rs_chunked::ChunkedFs::open(
            mount_rs_sqlite::SqliteMetadataStore::in_memory().expect("metadata store"),
            mount_rs_sqlite::SqliteBlockStore::in_memory().expect("block store"),
            mount_rs_chunked::ChunkedOptions::fixed("http-etag", 4096).expect("options"),
        )
        .await
        .expect("split store"),
    );
    let memory: Arc<dyn FsDriver> = Arc::new(MemoryFs::empty());
    let mut registry = DriveRegistry::new();
    for (id, driver) in [("split", &split), ("memory", &memory)] {
        registry
            .register(DriveConfig::new(id, driver.clone(), MEMORY_TOKEN).expect("drive config"))
            .expect("drive registration");
    }
    let server = HttpServer::start(registry, HttpServerOptions::default())
        .await
        .expect("HTTP server");
    (server, split, memory)
}

fn etag_of(response: &reqwest::Response) -> String {
    response
        .headers()
        .get(reqwest::header::ETAG)
        .expect("ETag header")
        .to_str()
        .expect("ASCII ETag")
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn etags_change_with_content_and_answer_conditional_requests() {
    let (server, _split, _memory) = tagged_server().await;
    let client = loopback::client();
    for drive in ["split", "memory"] {
        let url = format!("{}/v1/drives/{drive}/fs/file.txt", server.url());
        let put = |body: &'static str, condition: Option<(&'static str, String)>| {
            let mut request = client
                .put(&url)
                .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
                .body(body);
            if let Some((name, value)) = condition {
                request = request.header(name, value);
            }
            request.send()
        };
        let get = |condition: Option<(&'static str, String)>| {
            let mut request = client.get(&url).header(AUTHORIZATION, bearer(MEMORY_TOKEN));
            if let Some((name, value)) = condition {
                request = request.header(name, value);
            }
            request.send()
        };

        // Only create: the path is free.
        let created = put("first", Some(("if-none-match", "*".into())))
            .await
            .expect("create");
        assert_eq!(created.status(), reqwest::StatusCode::OK, "{drive}");
        let first = etag_of(&created);
        assert!(
            first.starts_with('"') && first.ends_with('"'),
            "{drive} {first}"
        );
        let refused = put("again", Some(("if-none-match", "*".into())))
            .await
            .expect("create again");
        assert_eq!(
            refused.status(),
            reqwest::StatusCode::PRECONDITION_FAILED,
            "{drive}"
        );

        let read = get(None).await.expect("GET");
        assert_eq!(etag_of(&read), first, "{drive}");
        assert_eq!(read.text().await.expect("body"), "first");
        let head = client
            .head(&url)
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .send()
            .await
            .expect("HEAD");
        assert_eq!(etag_of(&head), first, "{drive}");
        for tag in [
            first.clone(),
            format!("W/{first}"),
            format!("\"x\", {first}"),
        ] {
            let cached = get(Some(("if-none-match", tag))).await.expect("revalidate");
            assert_eq!(
                cached.status(),
                reqwest::StatusCode::NOT_MODIFIED,
                "{drive}"
            );
            assert_eq!(etag_of(&cached), first, "{drive}");
            assert!(cached.bytes().await.expect("304 body").is_empty());
        }

        // Neither rewrite needs to wait for the next clock tick.
        let second = put("other", None).await.expect("overwrite");
        let second = etag_of(&second);
        assert_ne!(second, first, "{drive}");
        assert_eq!(
            get(Some(("if-none-match", first.clone())))
                .await
                .expect("stale revalidation")
                .status(),
            reqwest::StatusCode::OK,
            "{drive}"
        );

        // A write based on a stale tag is refused and changes nothing.
        let stale = put("lost!", Some(("if-match", first.clone())))
            .await
            .expect("stale write");
        assert_eq!(
            stale.status(),
            reqwest::StatusCode::PRECONDITION_FAILED,
            "{drive}"
        );
        let weak = put("lost!", Some(("if-match", format!("W/{second}"))))
            .await
            .expect("weak write");
        assert_eq!(
            weak.status(),
            reqwest::StatusCode::PRECONDITION_FAILED,
            "{drive}"
        );
        assert_eq!(get(None).await.unwrap().text().await.unwrap(), "other");
        let current = put("third", Some(("if-match", second.clone())))
            .await
            .expect("current write");
        assert_eq!(current.status(), reqwest::StatusCode::OK, "{drive}");
        let third = etag_of(&current);
        assert_ne!(third, second, "{drive}");

        // A range is honoured only while If-Range names the current tag.
        let ranged = |tag: String| {
            client
                .get(&url)
                .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
                .header(RANGE, "bytes=0-1")
                .header("if-range", tag)
                .send()
        };
        let partial = ranged(third.clone()).await.expect("If-Range current");
        assert_eq!(
            partial.status(),
            reqwest::StatusCode::PARTIAL_CONTENT,
            "{drive}"
        );
        assert_eq!(partial.text().await.unwrap(), "th");
        let whole = ranged(second.clone()).await.expect("If-Range stale");
        assert_eq!(whole.status(), reqwest::StatusCode::OK, "{drive}");
        assert_eq!(whole.text().await.unwrap(), "third");
        assert_eq!(
            get(Some(("if-match", second.clone())))
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::PRECONDITION_FAILED,
            "{drive}"
        );

        // Deletes too.
        let delete = |tag: String| {
            client
                .delete(&url)
                .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
                .header("if-match", tag)
                .send()
        };
        assert_eq!(
            delete(second).await.unwrap().status(),
            reqwest::StatusCode::PRECONDITION_FAILED,
            "{drive}"
        );
        assert_eq!(
            delete(third.clone()).await.unwrap().status(),
            reqwest::StatusCode::NO_CONTENT,
            "{drive}"
        );
        assert_eq!(
            put("gone", Some(("if-match", "*".into())))
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::PRECONDITION_FAILED,
            "{drive}"
        );
    }
    server.close().await.expect("server close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_conditioned_on_one_tag_have_one_winner() {
    let (server, split, memory) = tagged_server().await;
    let client = loopback::client();
    for (drive, driver) in [("split", split), ("memory", memory)] {
        let url = format!("{}/v1/drives/{drive}/fs/race.txt", server.url());
        let base = client
            .put(&url)
            .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
            .body("writer --")
            .send()
            .await
            .expect("base write");
        let base = etag_of(&base);
        let writers = (0..16).map(|writer| {
            let request = client
                .put(&url)
                .header(AUTHORIZATION, bearer(MEMORY_TOKEN))
                .header("if-match", base.clone())
                .body(format!("writer {writer:02}"));
            async move { (writer, request.send().await.expect("racing write").status()) }
        });
        let results = spawn_all(writers).await;
        let winners: Vec<_> = results
            .iter()
            .filter(|(_, status)| *status == reqwest::StatusCode::OK)
            .map(|(writer, _)| *writer)
            .collect();
        assert_eq!(winners.len(), 1, "{drive}: {results:?}");
        assert!(
            results
                .iter()
                .all(|(_, status)| *status == reqwest::StatusCode::OK
                    || *status == reqwest::StatusCode::PRECONDITION_FAILED),
            "{results:?}"
        );
        assert_eq!(
            read_all(&driver, "/race.txt").await,
            format!("writer {:02}", winners[0]).into_bytes()
        );
    }
    server.close().await.expect("server close");
}

/// Run futures as tasks, all at once, and collect their outputs in order.
async fn spawn_all<F>(futures: impl Iterator<Item = F>) -> Vec<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let handles: Vec<_> = futures.map(tokio::spawn).collect();
    let mut out = Vec::with_capacity(handles.len());
    for handle in handles {
        out.push(handle.await.expect("task"));
    }
    out
}
