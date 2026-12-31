use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use std::time::Instant;

struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

static TEMP_ROOT_COUNTER: AtomicU64 = AtomicU64::new(0);

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _value)| key.eq_ignore_ascii_case(name))
            .map(|(_key, value)| value.as_str())
    }
}

struct HttpChild {
    child: Child,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
    readers: Vec<JoinHandle<()>>,
    root: PathBuf,
    remove_root: bool,
}

impl HttpChild {
    fn start(config: &Path, root: PathBuf) -> Self {
        Self::start_command(Command::new(env!("CARGO_BIN_EXE_mount-rs")), config, root)
    }

    fn start_command(mut command: Command, config: &Path, root: PathBuf) -> Self {
        let mut child = command
            .args(["serve-http", "--config"])
            .arg(config)
            .env("MOUNT_RS_HTTP_MEMORY_TOKEN", "memory-test-token")
            .env("MOUNT_RS_HTTP_SQLITE_TOKEN", "sqlite-test-token")
            .env(
                "MOUNT_RS_HTTP_SPLIT_TOKEN",
                "splitstore-test-token-for-sessions",
            )
            .env(
                "MOUNT_RS_HTTP_SESSION_TOKEN",
                "session-token-01234567890123456789",
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn mount-rs HTTP subprocess");

        let stdout = child.stdout.take().expect("capture HTTP stdout");
        let stderr = child.stderr.take().expect("capture HTTP stderr");
        let (stdout_sender, stdout_receiver) = mpsc::channel();
        let (stderr_sender, stderr_receiver) = mpsc::channel();
        let stdout_reader = thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = stdout_sender.send(line);
            }
        });
        let stderr_reader = thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                let _ = stderr_sender.send(line);
            }
        });
        Self {
            child,
            stdout: stdout_receiver,
            stderr: stderr_receiver,
            readers: vec![stdout_reader, stderr_reader],
            root,
            remove_root: true,
        }
    }

    fn cache_report(&self, drive: &str, deadline: std::time::Instant) -> serde_json::Value {
        loop {
            let line = self
                .stderr
                .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
                .unwrap_or_else(|e| panic!("missing cache report for {drive}: {e}"));
            if let Ok(report) = serde_json::from_str::<serde_json::Value>(&line)
                && report["event"] == "mount_cache_stats"
                && report["drive"] == drive
            {
                return report;
            }
        }
    }

    fn ready(&self) -> (SocketAddr, String) {
        // A freshly linked CLI can take longer to start on hosted macOS.
        // Keep the subprocess startup bound separate from request deadlines.
        self.ready_with_timeout(Duration::from_secs(30))
    }

    fn ready_with_timeout(&self, wait: Duration) -> (SocketAddr, String) {
        let line = self.stdout.recv_timeout(wait).unwrap_or_else(|error| {
            let stderr = self.stderr.try_iter().collect::<Vec<_>>();
            panic!("HTTP subprocess did not announce readiness: {error}; stderr={stderr:?}");
        });
        let url = line
            .split_whitespace()
            .find(|part| part.starts_with("http://"))
            .expect("HTTP readiness line did not contain a URL");
        let address = url
            .strip_prefix("http://")
            .expect("HTTP URL scheme")
            .parse()
            .expect("HTTP readiness URL address");
        (address, line)
    }

    fn kill_owned(&mut self) -> ExitStatus {
        // This is intentionally a forced termination. The portable test only
        // relies on wait proving that its owned child is gone; it makes no
        // graceful-shutdown claim on platforms without a portable SIGINT API.
        self.child.kill().expect("kill HTTP subprocess");
        self.child.wait().expect("wait for killed HTTP subprocess")
    }

    #[cfg(unix)]
    fn signal(&mut self, signal: libc::c_int) {
        // SAFETY: the child process was spawned by this test and its PID is
        // not reused while it is still running.
        let result = unsafe { libc::kill(self.child.id() as libc::pid_t, signal) };
        assert_eq!(result, 0, "signal HTTP subprocess");
    }

    #[cfg(unix)]
    #[track_caller]
    fn wait_for_exit(&mut self, timeout: Duration) -> ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll HTTP subprocess") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "HTTP subprocess did not shut down within {timeout:?}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn output(&mut self) -> (Vec<String>, Vec<String>) {
        for reader in self.readers.drain(..) {
            reader.join().expect("join HTTP output reader");
        }
        (
            self.stdout.try_iter().collect(),
            self.stderr.try_iter().collect(),
        )
    }
}

impl Drop for HttpChild {
    fn drop(&mut self) {
        if self
            .child
            .try_wait()
            .expect("poll HTTP subprocess in cleanup")
            .is_none()
        {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
        if self.remove_root {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn request(
    address: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: &[u8],
) -> HttpResponse {
    request_streaming(address, method, path, token, body, None, body.len().max(1))
}

fn request_with_range(
    address: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: &[u8],
    range: &str,
) -> HttpResponse {
    request_streaming(
        address,
        method,
        path,
        token,
        body,
        Some(range),
        body.len().max(1),
    )
}

fn request_streaming(
    address: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: &[u8],
    range: Option<&str>,
    write_chunk_bytes: usize,
) -> HttpResponse {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2))
        .expect("connect HTTP subprocess");
    stream
        // Generous: this bounds a hung server, not a slow disk.
        .set_read_timeout(Some(Duration::from_secs(15)))
        .expect("set HTTP response timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .expect("set HTTP request timeout");
    let range_header = range
        .map(|value| format!("Range: {value}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\nContent-Length: {}\r\n{range_header}\r\n",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .expect("write HTTP request headers");
    for chunk in body.chunks(write_chunk_bytes.max(1)) {
        stream
            .write_all(chunk)
            .expect("write HTTP request body chunk");
        thread::yield_now();
    }

    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).expect("read HTTP response");
    let header_end = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP response headers");
    let headers = std::str::from_utf8(&bytes[..header_end]).expect("HTTP response text");
    let status = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse().ok())
        .expect("HTTP response status");
    let headers = headers
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    HttpResponse {
        status,
        headers,
        body: bytes[header_end + 4..].to_vec(),
    }
}

fn temporary_root() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    let sequence = TEMP_ROOT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "mount-rs-cli-http-{}-{nanos}-{sequence}",
        std::process::id()
    ));
    fs::create_dir(&root).expect("create HTTP test directory");
    root
}

fn effective_identity() -> (u32, u32) {
    let uid = std::env::var("SUDO_UID")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(current_uid);
    let gid = std::env::var("SUDO_GID")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(current_gid);
    (uid, gid)
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // SAFETY: getuid has no pointer arguments or retained state.
    unsafe { libc::getuid() as u32 }
}

#[cfg(not(unix))]
const fn current_uid() -> u32 {
    0
}

#[cfg(unix)]
fn current_gid() -> u32 {
    // SAFETY: getgid has no pointer arguments or retained state.
    unsafe { libc::getgid() as u32 }
}

#[cfg(not(unix))]
const fn current_gid() -> u32 {
    0
}

#[test]
fn later_invalid_drive_token_fails_before_opening_earlier_database() {
    let root = temporary_root();
    let config = write_http_config(&root);
    for token in [None, Some("invalid token")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mount-rs"));
        command
            .args(["serve-http", "--config"])
            .arg(&config)
            .env("MOUNT_RS_HTTP_MEMORY_TOKEN", "memory-test-token")
            .env("MOUNT_RS_HTTP_SQLITE_TOKEN", "sqlite-test-token")
            .env_remove("MOUNT_RS_HTTP_SPLIT_TOKEN");
        if let Some(token) = token {
            command.env("MOUNT_RS_HTTP_SPLIT_TOKEN", token);
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains(if token.is_some() {
                "invalid HTTP drive 'splitstore'"
            } else {
                "missing environment variable MOUNT_RS_HTTP_SPLIT_TOKEN"
            }),
            "{stderr}"
        );
        assert!(!root.join("sqlite.db").exists());
    }
    fs::remove_dir_all(root).unwrap();
}

fn write_http_config(root: &Path) -> PathBuf {
    let config_path = root.join("http.json");
    let database_path = root.join("sqlite.db");
    let (uid, gid) = effective_identity();
    let config = serde_json::json!({
        "version": 1,
        "http": {
            "host": "127.0.0.1",
            "port": 0,
            "max_request_bytes": 1024,
            "read_chunk_bytes": 128,
            "drain_timeout_ms": 1000,
            "drives": [
                {
                    "id": "memory",
                    "token": {"env": "MOUNT_RS_HTTP_MEMORY_TOKEN"},
                    "driver": {"kind": "memory"}
                },
                {
                    "id": "sqlite",
                    "token": {"env": "MOUNT_RS_HTTP_SQLITE_TOKEN"},
                    "driver": {
                        "kind": "sqlite",
                        "database": database_path,
                        "uid": uid,
                        "gid": gid
                    }
                },
                {
                    "id": "splitstore",
                    "token": {"env": "MOUNT_RS_HTTP_SPLIT_TOKEN"},
                    "driver": {
                        "kind": "splitstore",
                        "storage": {
                            "metadata": {
                                "kind": "memory"
                            },
                            "blocks": {
                                "kind": "memory"
                            },
                            "chunk_size_bytes": 128,
                            "owner": "http-subprocess-test"
                        }
                    }
                }
            ]
        }
    });
    fs::write(
        &config_path,
        serde_json::to_vec_pretty(&config).expect("serialize HTTP config"),
    )
    .expect("write HTTP config");
    config_path
}

fn abort_streaming_write(address: SocketAddr, path: &str, token: &str) {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2))
        .expect("connect HTTP subprocess for aborted write");
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .expect("set aborted-write timeout");
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\nContent-Length: 512\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .expect("write aborted HTTP request headers");
    stream
        .write_all(b"incomplete body")
        .expect("write aborted HTTP request body");
    // Dropping before Content-Length bytes arrive forces the server down its
    // request-error path, which must still close the splitstore handle.
}

fn assert_listener_closed(address: SocketAddr) {
    for _ in 0..20 {
        if TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_err() {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("HTTP listener remained reachable after its child exited: {address}");
}

#[test]
fn config_driven_http_subprocess_isolates_drives_and_reopens_sqlite() {
    let root = temporary_root();
    let config_path = write_http_config(&root);
    let mut child = HttpChild::start(&config_path, root.clone());
    let (address, ready_line) = child.ready();
    assert!(ready_line.contains("drives: memory, sqlite, splitstore"));

    let memory_discovery = request(address, "GET", "/v1/drives", "memory-test-token", &[]);
    assert_eq!(memory_discovery.status, 200);
    let memory_discovery = String::from_utf8(memory_discovery.body).expect("memory discovery");
    assert!(memory_discovery.contains("\"id\":\"memory\""));
    assert!(!memory_discovery.contains("sqlite"));

    let sqlite_discovery = request(address, "GET", "/v1/drives", "sqlite-test-token", &[]);
    assert_eq!(sqlite_discovery.status, 200);
    let sqlite_discovery = String::from_utf8(sqlite_discovery.body).expect("SQLite discovery");
    assert!(sqlite_discovery.contains("\"id\":\"sqlite\""));
    assert!(!sqlite_discovery.contains("memory"));

    let memory_payload: Vec<u8> = (0..777)
        .map(|index| ((index * 37 + 11) % 251) as u8)
        .collect();
    let memory_write = request_streaming(
        address,
        "PUT",
        "/v1/drives/memory/fs/memory-only",
        "memory-test-token",
        &memory_payload,
        None,
        17,
    );
    assert!((200..300).contains(&memory_write.status));
    let memory_write_payload: serde_json::Value =
        serde_json::from_slice(&memory_write.body).expect("memory PUT JSON");
    assert_eq!(memory_write_payload["bytes"].as_u64(), Some(777));
    let sqlite_write = request(
        address,
        "PUT",
        "/v1/drives/sqlite/fs/sqlite-only",
        "sqlite-test-token",
        b"sqlite bytes",
    );
    assert!((200..300).contains(&sqlite_write.status));

    let memory_read = request(
        address,
        "GET",
        "/v1/drives/memory/fs/memory-only",
        "memory-test-token",
        &[],
    );
    assert_eq!(memory_read.status, 200);
    assert_eq!(memory_read.body, memory_payload);
    let ranged_memory = request_with_range(
        address,
        "GET",
        "/v1/drives/memory/fs/memory-only",
        "memory-test-token",
        &[],
        "bytes=123-456",
    );
    assert_eq!(ranged_memory.status, 206);
    assert_eq!(
        ranged_memory.header("content-range"),
        Some("bytes 123-456/777")
    );
    assert_eq!(ranged_memory.header("content-length"), Some("334"));
    assert_eq!(ranged_memory.body, memory_payload[123..=456]);

    let truncate_body = serde_json::to_vec(&serde_json::json!({
        "path": "/memory-only",
        "length": 321,
    }))
    .expect("serialize truncate request");
    let truncated = request(
        address,
        "POST",
        "/v1/drives/memory/ops/truncate",
        "memory-test-token",
        &truncate_body,
    );
    assert_eq!(truncated.status, 200);
    let truncated_read = request(
        address,
        "GET",
        "/v1/drives/memory/fs/memory-only",
        "memory-test-token",
        &[],
    );
    assert_eq!(truncated_read.status, 200);
    assert_eq!(truncated_read.body, memory_payload[..321]);

    let concurrent_a = std::thread::spawn(move || {
        request(
            address,
            "PUT",
            "/v1/drives/memory/fs/concurrent-a",
            "memory-test-token",
            b"concurrent A",
        )
    });
    let concurrent_b = std::thread::spawn(move || {
        request(
            address,
            "PUT",
            "/v1/drives/memory/fs/concurrent-b",
            "memory-test-token",
            b"concurrent B",
        )
    });
    assert_eq!(concurrent_a.join().expect("concurrent PUT A").status, 200);
    assert_eq!(concurrent_b.join().expect("concurrent PUT B").status, 200);
    for (path, expected) in [
        (
            "/v1/drives/memory/fs/concurrent-a",
            b"concurrent A".as_slice(),
        ),
        (
            "/v1/drives/memory/fs/concurrent-b",
            b"concurrent B".as_slice(),
        ),
    ] {
        let response = request(address, "GET", path, "memory-test-token", &[]);
        assert_eq!(response.status, 200);
        assert_eq!(response.body, expected);
    }
    let sqlite_read = request(
        address,
        "GET",
        "/v1/drives/sqlite/fs/sqlite-only",
        "sqlite-test-token",
        &[],
    );
    assert_eq!(sqlite_read.status, 200);
    assert_eq!(sqlite_read.body, b"sqlite bytes");

    let split_write = request(
        address,
        "PUT",
        "/v1/drives/splitstore/fs/split-only",
        "splitstore-test-token-for-sessions",
        b"splitstore bytes",
    );
    assert!((200..300).contains(&split_write.status));
    let split_read = request(
        address,
        "GET",
        "/v1/drives/splitstore/fs/split-only",
        "splitstore-test-token-for-sessions",
        &[],
    );
    assert_eq!(split_read.status, 200);
    assert_eq!(split_read.body, b"splitstore bytes");

    let cross_drive = request(
        address,
        "GET",
        "/v1/drives/sqlite/fs/memory-only",
        "sqlite-test-token",
        &[],
    );
    assert_eq!(cross_drive.status, 404);
    let cross_token = request(
        address,
        "GET",
        "/v1/drives/sqlite/fs/sqlite-only",
        "memory-test-token",
        &[],
    );
    assert_eq!(cross_token.status, 401);

    abort_streaming_write(
        address,
        "/v1/drives/splitstore/fs/aborted-write",
        "splitstore-test-token-for-sessions",
    );
    let recovered_write = (0..20).find_map(|_| {
        let response = request(
            address,
            "PUT",
            "/v1/drives/splitstore/fs/aborted-write",
            "splitstore-test-token-for-sessions",
            b"recovered after aborted write",
        );
        if response.status == 200 {
            Some(response)
        } else {
            thread::sleep(Duration::from_millis(10));
            None
        }
    });
    assert!(
        recovered_write.is_some(),
        "splitstore handle was not cleaned up"
    );

    let _forced_status = child.kill_owned();
    assert_listener_closed(address);
    let mut reopened = HttpChild::start(&config_path, root.clone());
    let (reopened_address, reopened_line) = reopened.ready();
    assert!(reopened_line.contains("drives: memory, sqlite, splitstore"));

    let persisted_sqlite = request(
        reopened_address,
        "GET",
        "/v1/drives/sqlite/fs/sqlite-only",
        "sqlite-test-token",
        &[],
    );
    assert_eq!(persisted_sqlite.status, 200);
    assert_eq!(persisted_sqlite.body, b"sqlite bytes");
    let missing_memory = request(
        reopened_address,
        "GET",
        "/v1/drives/memory/fs/memory-only",
        "memory-test-token",
        &[],
    );
    assert_eq!(missing_memory.status, 404);
    let missing_splitstore = request(
        reopened_address,
        "GET",
        "/v1/drives/splitstore/fs/split-only",
        "splitstore-test-token-for-sessions",
        &[],
    );
    assert_eq!(missing_splitstore.status, 404);
    let _forced_reopened_status = reopened.kill_owned();
}

#[cfg(unix)]
#[test]
fn distinct_sqlite_files_reject_aliases_before_any_database_is_opened() {
    use std::os::unix::fs::symlink;
    for alias in ["hard link", "missing target", "parent link", "sidecar link"] {
        let root = temporary_root();
        let config = write_http_config(&root);
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
        let http = &mut value["http"];
        http["require_distinct_sqlite_files"] = true.into();
        http["require_distinct_tokens"] = true.into();
        http["sqlite_wal"] = true.into();
        let snapshot = root.join("sqlite.db");
        let mut blocks = root.join("blocks.db");
        match alias {
            "hard link" => {
                fs::write(&snapshot, b"unchanged").unwrap();
                fs::hard_link(&snapshot, &blocks).unwrap();
            }
            "missing target" => symlink("sqlite.db", &blocks).unwrap(),
            "parent link" => {
                symlink(".", root.join("other")).unwrap();
                blocks = root.join("other/sqlite.db-wal");
            }
            "sidecar link" => symlink("blocks.db", root.join("sqlite.db-shm")).unwrap(),
            _ => unreachable!(),
        }
        let storage = &mut http["drives"][2]["driver"]["storage"];
        storage["metadata"] = serde_json::json!({"kind":"sqlite","path":"meta.db"});
        storage["blocks"] = serde_json::json!({"kind":"sqlite","path":blocks});
        fs::write(&config, value.to_string()).unwrap();
        let mut child = HttpChild::start(&config, root.clone());
        assert_eq!(child.wait_for_exit(Duration::from_secs(10)).code(), Some(2));
        let (stdout, stderr) = child.output();
        assert!(stdout.is_empty());
        let message = stderr.join("\n");
        assert!(
            message.contains("require_distinct_sqlite_files"),
            "{alias} {message}"
        );
        assert!(
            message.contains("sqlite") && message.contains("splitstore"),
            "{alias} {message}"
        );
        assert!(!root.join("meta.db").exists());
        if alias == "hard link" {
            assert_eq!(fs::read(snapshot).unwrap(), b"unchanged");
        } else {
            assert!(!snapshot.exists());
        }
    }
}

#[cfg(unix)]
#[test]
fn distinct_sqlite_files_reject_token_aliases_before_reading_credentials_or_opening_storage() {
    use std::os::unix::fs::symlink;
    for suffix in ["", "-wal", "-journal", "-shm"] {
        let root = temporary_root();
        let config = write_http_config(&root);
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
        let http = &mut value["http"];
        http["require_distinct_sqlite_files"] = true.into();
        http["drives"][0]["token"] = serde_json::json!({"file":"private.token"});
        fs::write(&config, value.to_string()).unwrap();
        let target = root.join(format!("sqlite.db{suffix}"));
        let token = root.join("private.token");
        if suffix == "-wal" {
            // Detect a dangling link without trying to load it first.
            symlink(&target, &token).unwrap();
        } else {
            fs::write(&token, "private-test-credential").unwrap();
            fs::hard_link(&token, &target).unwrap();
        }
        let mut child = HttpChild::start(&config, root.clone());
        assert_eq!(child.wait_for_exit(Duration::from_secs(10)).code(), Some(2));
        let (stdout, stderr) = child.output();
        assert!(stdout.is_empty());
        let message = stderr.join(" ");
        assert!(
            message.contains("require_distinct_sqlite_files"),
            "{message}"
        );
        assert!(
            message.contains("memory") && message.contains("sqlite"),
            "{message}"
        );
        assert!(!message.contains("private-test-credential"));
        if suffix == "-wal" {
            assert!(!target.exists());
        } else {
            assert_eq!(
                fs::read_to_string(target).unwrap(),
                "private-test-credential"
            );
        }
        if !suffix.is_empty() {
            assert!(!root.join("sqlite.db").exists());
        }
    }
}

#[cfg(unix)]
fn parallel_sqlite_config(root: &Path) -> PathBuf {
    let drives: Vec<_> = (0..6)
        .map(|i| {
            let token = format!("token-{i}");
            fs::write(root.join(&token), format!("private-drive-token-{i}\n")).unwrap();
            serde_json::json!({
                "id":format!("d{i}"), "token":{"file":token},
                "driver":{"kind":"splitstore", "storage":{
                    "metadata":{"kind":"sqlite", "path":format!("meta-{i}.db")},
                    "blocks":{"kind":"sqlite", "path":format!("blocks-{i}.db")}
                }}
            })
        })
        .collect();
    let spec = serde_json::json!({"version":1, "http":{
        "port":0, "require_distinct_tokens":true, "require_distinct_sqlite_files":true,
        "sqlite_wal":true, "sqlite_open_parallelism":4, "sqlite_workers":4, "drives":drives
    }});
    let path = root.join("http.json");
    fs::write(&path, spec.to_string()).unwrap();
    path
}

#[cfg(unix)]
fn sqlite_lease(root: &Path, i: usize) -> rusqlite::Result<(bool, i64)> {
    // Read only, without creating any missing database during startup.
    let db = rusqlite::Connection::open_with_flags(
        root.join(format!("meta-{i}.db")),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.query_row(
        "SELECT owner IS NULL AND expires=0, fence FROM mount_rs_metadata WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
}

#[cfg(unix)]
#[test]
fn local_journal_limits_do_not_publish_a_partial_file_or_stop_neighbours() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let http = &mut spec["http"];
    http["sqlite_open_parallelism"] = 1.into();
    // Leave the remaining drives on SQLite WAL. On d0 the header, the old
    // file and only one block of the replacement will fit.
    for i in 0..2 {
        http["drives"][i]["driver"]["storage"] = serde_json::json!({
            "local_journal":{"directory":format!("volume-{i}")},
            "chunk_size_bytes":4096, "verify_backing_blocks":true,
            "block_cache":{"max_bytes":32768,"max_entries":8}
        });
    }
    let journal = &mut http["drives"][0]["driver"]["storage"]["local_journal"];
    journal["block_max_bytes"] = 12288.into();
    fs::write(&config, spec.to_string()).unwrap();
    let payload = vec![73; 8192];
    let file = "/v1/drives/d0/fs/shared";
    let token = "private-drive-token-0";
    let timeout = Duration::from_secs(12);
    for reopen in [false, true] {
        // Only the final child should clean up the persistent test drive.
        let mut child = HttpChild::start(&config, temporary_root());
        let (addr, _) = child.ready();
        if !reopen {
            assert_eq!(request(addr, "PUT", file, token, b"saved").status, 200);
        }
        let failed = request(addr, "PUT", file, token, &payload);
        assert_eq!(failed.status, 507);
        assert!(failed.header("retry-after").is_none());
        assert_eq!(request(addr, "GET", file, token, &[]).body, b"saved");
        for i in 1..=2 {
            let other = format!("/v1/drives/d{i}/fs/shared");
            let owner = format!("private-drive-token-{i}");
            let data = vec![i as u8; 8192];
            for method in ["GET", "PUT", "DELETE"] {
                assert_eq!(request(addr, method, &other, token, &[]).status, 401);
            }
            if !reopen {
                assert_eq!(request(addr, "PUT", &other, &owner, &data).status, 200);
            }
            assert_eq!(request(addr, "GET", &other, &owner, &[]).body, data);
        }
        child.signal(libc::SIGTERM);
        assert!(child.wait_for_exit(timeout).success());
        let pack = root.join("volume-0/blocks.pack");
        assert!(fs::metadata(pack).unwrap().len() <= 12288);
    }
    spec["http"]["drives"][0]["driver"]["storage"]["local_journal"]["block_max_bytes"] =
        32768.into();
    fs::write(&config, spec.to_string()).unwrap();
    let mut child = HttpChild::start(&config, root);
    let (addr, _) = child.ready();
    assert_eq!(request(addr, "PUT", file, token, &payload).status, 200);
    assert_eq!(request(addr, "GET", file, token, &[]).body, payload);
    child.signal(libc::SIGTERM);
    assert!(child.wait_for_exit(timeout).success());
}

#[cfg(unix)]
#[test]
fn local_journal_reuses_a_full_pack_without_losing_live_files_across_mode_changes() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    spec["http"]["sqlite_open_parallelism"] = 1.into();
    let file = "/v1/drives/d0/fs/current";
    let keep = "/v1/drives/d0/fs/keep";
    let token = "private-drive-token-0";
    let pack = root.join("volume/blocks.pack");
    for pass in 0..3 {
        let storage = &mut spec["http"]["drives"][0]["driver"]["storage"];
        *storage = serde_json::json!({
            "local_journal":{"directory":"volume","block_max_bytes":36864},
            "chunk_size_bytes":4096,"verify_backing_blocks":true,
            "block_cache":{"max_bytes":65536,"max_entries":16}
        });
        if pass == 1 {
            storage["local_journal"]["reuse_after_bytes"] = 4096.into();
        }
        fs::write(&config, spec.to_string()).unwrap();
        let mut child = HttpChild::start(
            &config,
            if pass == 2 {
                root.clone()
            } else {
                temporary_root()
            },
        );
        let (addr, _) = child.ready();
        if pass == 0 {
            assert_eq!(request(addr, "PUT", keep, token, &[1; 4096]).status, 200);
            for byte in 2..=8 {
                assert_eq!(request(addr, "PUT", file, token, &[byte; 4096]).status, 200);
            }
            assert_eq!(request(addr, "DELETE", file, token, &[]).status, 204);
            assert_eq!(request(addr, "PUT", file, token, &[9; 4096]).status, 507);
            assert_eq!(request(addr, "GET", file, token, &[]).status, 404);
        } else if pass == 1 {
            for byte in 9..=49 {
                assert_eq!(request(addr, "PUT", file, token, &[byte; 4096]).status, 200);
                assert_eq!(
                    request(addr, "GET", file, token, &[]).body,
                    vec![byte; 4096]
                );
                if byte < 49 {
                    assert_eq!(request(addr, "DELETE", file, token, &[]).status, 204);
                }
            }
        } else {
            assert_eq!(request(addr, "GET", file, token, &[]).body, vec![49; 4096]);
            assert_eq!(request(addr, "PUT", file, token, &[50; 4096]).status, 507);
            assert_eq!(request(addr, "GET", file, token, &[]).body, vec![49; 4096]);
        }
        assert_eq!(request(addr, "GET", keep, token, &[]).body, vec![1; 4096]);
        assert_eq!(fs::metadata(&pack).unwrap().len(), 36864);
        child.signal(libc::SIGTERM);
        assert!(child.wait_for_exit(Duration::from_secs(12)).success());
    }
}

#[cfg(unix)]
#[test]
fn local_journal_heartbeat_reports_detached_storage_on_idle_drives() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let http = &mut spec["http"];
    http["sqlite_open_parallelism"] = 1.into();
    for i in 0..3 {
        http["drives"][i]["driver"]["storage"] = serde_json::json!({
            "local_journal":{"directory":format!("volume-{i}")},
            "read_lease_cache_window_ms":400,
            "block_cache":{"max_bytes":32768,"max_entries":8}
        });
    }
    fs::write(&config, spec.to_string()).unwrap();
    let mut child = HttpChild::start(&config, root.clone());
    let (addr, _) = child.ready();
    let file = |i| format!("/v1/drives/d{i}/fs/shared");
    let token = |i| format!("private-drive-token-{i}");
    for i in 0..3 {
        assert_eq!(request(addr, "PUT", &file(i), &token(i), &[i]).status, 200);
    }
    assert_eq!(request(addr, "GET", "/readyz", "", &[]).status, 200);
    fs::rename(root.join("volume-0/blocks.pack"), root.join("old-pack")).unwrap();
    fs::rename(root.join("volume-1"), root.join("old-directory")).unwrap();
    // Only a readiness probe runs while the heartbeat checks the stores.
    let failed = serde_json::json!({"status":"not_ready","drives":6,"failed":2});
    assert_eq!(readiness_becomes(addr, &failed), 503);
    for i in 0..2 {
        let get = request(addr, "GET", &file(i), &token(i), &[]);
        assert!(matches!(get.status, 500 | 503));
    }
    assert_eq!(request(addr, "GET", &file(2), &token(2), &[]).body, [2]);
    assert_eq!(request(addr, "PUT", &file(2), &token(2), b"ok").status, 200);
    child.signal(libc::SIGTERM);
    child.wait_for_exit(Duration::from_secs(12));
}

#[cfg(unix)]
#[test]
fn local_journal_pins_reject_missing_or_swapped_private_drives() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let http = &mut spec["http"];
    // This case has only journals. Drop the SQLite fixture overrides.
    for name in ["sqlite_wal", "sqlite_workers", "sqlite_open_parallelism"] {
        http.as_object_mut().unwrap().remove(name);
    }
    http["drives"].as_array_mut().unwrap().truncate(2);
    for i in 0..2 {
        http["drives"][i]["driver"]["storage"] =
            serde_json::json!({"local_journal":{"directory":format!("volume-{i}")}});
    }
    let timeout = Duration::from_secs(12);
    let file = |i| format!("/v1/drives/d{i}/fs/private");
    let token = |i| format!("private-drive-token-{i}");
    fs::write(&config, spec.to_string()).unwrap();
    let mut first = HttpChild::start(&config, temporary_root());
    let (addr, _) = first.ready();
    for i in 0..2 {
        assert_eq!(
            request(addr, "PUT", &file(i), &token(i), &[i + 1]).status,
            200
        );
    }
    first.signal(libc::SIGTERM);
    assert!(first.wait_for_exit(timeout).success());
    for i in 0..2 {
        let pack = fs::read(root.join(format!("volume-{i}/blocks.pack"))).unwrap();
        let id = u128::from_be_bytes(pack[8..24].try_into().unwrap());
        spec["http"]["drives"][i]["driver"]["storage"]["local_journal"]["expected_volume_id"] =
            format!("{id:032x}").into();
    }
    let other = root.join("volume-1/metadata.log");
    let before = fs::read(&other).unwrap();
    for path in ["absent", "volume-1"] {
        let mut wrong = spec.clone();
        let drives = &mut wrong["http"]["drives"];
        drives[0]["driver"]["storage"]["local_journal"]["directory"] = path.into();
        drives[1]["driver"]["storage"]["local_journal"]["directory"] = "volume-0".into();
        fs::write(&config, wrong.to_string()).unwrap();
        let mut failed = HttpChild::start(&config, temporary_root());
        assert!(!failed.wait_for_exit(timeout).success());
        let (stdout, stderr) = failed.output();
        assert!(stdout.is_empty());
        if path == "volume-1" {
            assert!(stderr.join(" ").contains("volume ID"), "{stderr:?}");
        }
        assert!(!root.join("absent").exists());
        assert_eq!(fs::read(&other).unwrap(), before);
    }
    fs::write(&config, spec.to_string()).unwrap();
    let mut checked = HttpChild::start(&config, root);
    let (addr, _) = checked.ready();
    for i in 0..2 {
        assert_eq!(request(addr, "GET", &file(i), &token(i), &[]).body, [i + 1]);
    }
    checked.signal(libc::SIGTERM);
    assert!(checked.wait_for_exit(timeout).success());
}

#[cfg(unix)]
#[test]
fn local_journal_failed_open_drains_siblings_and_releases_every_lease() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let http = &mut spec["http"];
    for key in ["sqlite_wal", "sqlite_workers", "sqlite_open_parallelism"] {
        http.as_object_mut().unwrap().remove(key);
    }
    let drives = http["drives"].as_array_mut().unwrap();
    drives.truncate(4);
    for (i, drive) in drives.iter_mut().enumerate() {
        drive["driver"]["storage"] = serde_json::json!({
            "local_journal":{"directory":format!("volume-{i}"), "reuse_after_bytes":4096},
            "lease_ttl_ms": 60_000
        });
    }
    // Require an existing volume on the third drive. Others on both
    // sides of the failure should finish opening and shut down cleanly.
    let mut wrong = spec.clone();
    wrong["http"]["drives"][2]["driver"]["storage"]["local_journal"]["expected_volume_id"] =
        "123456789abcdef0123456789abcdef0".into();
    fs::write(&config, wrong.to_string()).unwrap();
    let timeout = Duration::from_secs(15);
    let mut failed = HttpChild::start(&config, temporary_root());
    assert!(!failed.wait_for_exit(timeout).success());
    let (stdout, stderr) = failed.output();
    assert!(stdout.is_empty(), "{stdout:?} {stderr:?}");
    assert!(!root.join("volume-2").exists());
    for i in [0, 1, 3] {
        assert!(root.join(format!("volume-{i}/metadata.log")).is_file());
    }

    // A leaked lease here would prevent immediate recovery.
    fs::write(&config, spec.to_string()).unwrap();
    let mut child = HttpChild::start(&config, root);
    let (addr, _) = child.ready_with_timeout(timeout);
    for i in 0..4 {
        let file = format!("/v1/drives/d{i}/fs/same");
        let token = format!("private-drive-token-{i}");
        assert_eq!(request(addr, "PUT", &file, &token, &[i + 1]).status, 200);
    }
    for i in 0..4 {
        let file = format!("/v1/drives/d{i}/fs/same");
        let token = format!("private-drive-token-{i}");
        assert_eq!(request(addr, "GET", &file, &token, &[]).body, [i + 1]);
    }
    child.signal(libc::SIGTERM);
    assert!(child.wait_for_exit(timeout).success());
}

#[cfg(unix)]
#[test]
fn local_journal_alias_fails_before_listening_and_releases_the_first_lease() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let http = &mut spec["http"];
    http["sqlite_open_parallelism"] = 1.into();
    std::os::unix::fs::symlink(".", root.join("alias")).unwrap();
    for (i, name) in ["volume", "alias/volume"].iter().enumerate() {
        http["drives"][i]["driver"]["storage"] =
            serde_json::json!({"local_journal":{"directory":name}});
    }
    fs::write(&config, spec.to_string()).unwrap();
    let timeout = Duration::from_secs(12);
    let mut failed = HttpChild::start(&config, temporary_root());
    assert!(!failed.wait_for_exit(timeout).success());
    let (stdout, stderr) = failed.output();
    assert!(stdout.is_empty());
    assert!(
        stderr.join(" ").contains("local journal directory"),
        "{stderr:?}"
    );
    assert!(!root.join("volume").exists());
    assert!(!root.join("meta-2.db").exists());

    // Exercise cleanup after a successful first open, too. An existing
    // but incomplete volume must not be initialized as an empty drive.
    fs::create_dir(root.join("partial")).unwrap();
    spec["http"]["drives"][1]["driver"]["storage"]["local_journal"]["directory"] = "partial".into();
    fs::write(&config, spec.to_string()).unwrap();
    let mut failed = HttpChild::start(&config, temporary_root());
    assert!(!failed.wait_for_exit(timeout).success());
    assert!(failed.output().0.is_empty());
    assert!(root.join("volume/metadata.log").is_file());
    assert!(!root.join("meta-2.db").exists());

    // The next startup must not wait for lease expiry.
    spec["http"]["drives"][1]["driver"]["storage"]["local_journal"]["directory"] = "other".into();
    fs::write(&config, spec.to_string()).unwrap();
    let mut child = HttpChild::start(&config, root);
    let (addr, _) = child.ready();
    for i in 0..2 {
        let file = format!("/v1/drives/d{i}/fs/same");
        let token = format!("private-drive-token-{i}");
        assert_eq!(request(addr, "PUT", &file, &token, &[i + 1]).status, 200);
    }
    child.signal(libc::SIGTERM);
    assert!(child.wait_for_exit(timeout).success());
}

#[cfg(unix)]
#[test]
fn sqlite_block_max_bytes_keeps_full_drive_isolated_across_restart() {
    for wal in [false, true] {
        let root = temporary_root();
        let config = parallel_sqlite_config(&root);
        let mut spec: serde_json::Value =
            serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
        let http = &mut spec["http"];
        http["sqlite_wal"] = wal.into();
        if wal {
            http["drives"][0]["sqlite_block_page_bytes"] = 16384.into();
        } else {
            // Exercise a deployment small enough for dedicated connections.
            http["sqlite_workers"] = 16.into();
            http["sqlite_open_parallelism"] = 1.into();
        }
        for drive in http["drives"].as_array_mut().unwrap() {
            drive["driver"]["storage"]["chunk_size_bytes"] = 131072.into();
        }
        http["drives"][0]["sqlite_block_max_bytes"] = 131072.into();
        fs::write(&config, spec.to_string()).unwrap();
        let payload = vec![37; 131072];
        let file = "/v1/drives/d0/fs/shared";
        let other = "/v1/drives/d1/fs/shared";
        let token = "private-drive-token-0";
        let neighbor = "private-drive-token-1";
        let mut child = HttpChild::start(&config, root.clone());
        let (addr, _) = child.ready();
        assert_eq!(request(addr, "PUT", file, token, b"saved").status, 200);
        let failed = request(addr, "PUT", file, token, &payload);
        assert_eq!(failed.status, 507);
        assert!(failed.header("retry-after").is_none());
        assert_eq!(request(addr, "GET", file, token, &[]).body, b"saved");
        assert_eq!(request(addr, "PUT", other, neighbor, &payload).status, 200);
        child.signal(libc::SIGTERM);
        assert!(child.wait_for_exit(Duration::from_secs(10)).success());
        assert!(fs::metadata(root.join("blocks-0.db")).unwrap().len() <= 131072);
        let mut reopened = HttpChild::start(&config, root.clone());
        let (addr, _) = reopened.ready();
        assert_eq!(request(addr, "PUT", file, token, &payload).status, 507);
        assert_eq!(request(addr, "GET", file, token, &[]).body, b"saved");
        assert_eq!(request(addr, "GET", other, neighbor, &[]).body, payload);
        reopened.signal(libc::SIGTERM);
        assert!(reopened.wait_for_exit(Duration::from_secs(10)).success());
        spec["http"]["drives"][0]["sqlite_block_max_bytes"] = 524288.into();
        fs::write(&config, spec.to_string()).unwrap();
        let mut raised = HttpChild::start(&config, root);
        let (addr, _) = raised.ready();
        assert_eq!(request(addr, "PUT", file, token, &payload).status, 200);
        assert_eq!(request(addr, "GET", file, token, &[]).body, payload);
        raised.signal(libc::SIGTERM);
        assert!(raised.wait_for_exit(Duration::from_secs(10)).success());
    }
}

#[cfg(unix)]
#[test]
fn parallel_sqlite_open_releases_successful_drives_on_both_sides_of_a_failure() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let original = value.to_string();
    let blocks = root.join("blocks-1.db");
    rusqlite::Connection::open(&blocks).unwrap().execute_batch(
        "PRAGMA page_size=8192; CREATE TABLE original(id INTEGER); INSERT INTO original VALUES(123)"
    ).unwrap();
    let before = fs::read(&blocks).unwrap();
    value["http"]["drives"][1]["sqlite_block_page_bytes"] = 16384.into();
    fs::write(&config, value.to_string()).unwrap();
    let mut failed = HttpChild::start(&config, root.clone());
    let timeout = Duration::from_secs(15);
    assert_eq!(failed.wait_for_exit(timeout).code(), Some(1));
    let (stdout, stderr) = failed.output();
    assert!(stdout.is_empty());
    assert!(stderr.join(" ").contains("8192-byte pages"), "{stderr:?}");
    assert_eq!(fs::read(blocks).unwrap(), before);
    for i in [0, 2, 3] {
        assert_eq!(sqlite_lease(&root, i).unwrap(), (true, 1), "d{i}");
    }
    assert!(!root.join("meta-4.db").exists());
    assert!(!root.join("blocks-4.db").exists());

    // No wait for lease expiry. Include a partial second batch and prove
    // registration still pairs each drive with its credentials and store.
    fs::write(&config, original).unwrap();
    for reopen in [false, true] {
        let mut child = HttpChild::start(&config, temporary_root());
        let (address, _) = child.ready();
        for i in 0..6 {
            let path = format!("/v1/drives/d{i}/fs/same");
            let token = format!("private-drive-token-{i}");
            let other = format!("private-drive-token-{}", (i + 1) % 6);
            let contents = format!("hello from {i}");
            if !reopen {
                assert_eq!(
                    request(address, "PUT", &path, &token, contents.as_bytes()).status,
                    200
                );
            }
            assert_eq!(request(address, "GET", &path, &other, &[]).status, 401);
            assert_eq!(
                request(address, "GET", &path, &token, &[]).body,
                contents.as_bytes()
            );
        }
        child.signal(libc::SIGTERM);
        assert!(child.wait_for_exit(timeout).success());
    }
    for i in 0..6 {
        assert!(sqlite_lease(&root, i).unwrap().0, "d{i}");
    }
}

#[cfg(unix)]
#[test]
fn parallel_sqlite_open_does_not_disturb_another_servers_lease() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    // Drive 4 is in the second batch. It is the only one already served.
    let drive = spec["http"]["drives"][4].clone();
    spec["http"]["drives"] = serde_json::json!([drive]);
    let path = root.join("owner.json");
    fs::write(&path, spec.to_string()).unwrap();
    let mut owner = HttpChild::start(&path, root.clone());
    let (address, _) = owner.ready();
    let file = "/v1/drives/d4/fs/owned";
    let token = "private-drive-token-4";
    assert_eq!(
        request(address, "PUT", file, token, b"original").status,
        200
    );
    let timeout = Duration::from_secs(15);
    let mut contender = HttpChild::start(&config, temporary_root());
    assert_eq!(contender.wait_for_exit(timeout).code(), Some(1));
    let (stdout, stderr) = contender.output();
    assert!(stdout.is_empty());
    assert!(stderr.join(" ").contains("EAGAIN"), "{stderr:?}");
    for i in 0..6 {
        assert_eq!(sqlite_lease(&root, i).unwrap(), (i != 4, 1), "d{i}");
    }
    assert_eq!(request(address, "GET", file, token, &[]).body, b"original");
    assert_eq!(request(address, "PUT", file, token, b"updated").status, 200);
    owner.signal(libc::SIGTERM);
    assert!(owner.wait_for_exit(timeout).success());
    let mut successor = HttpChild::start(&config, temporary_root());
    let (address, _) = successor.ready();
    assert_eq!(request(address, "GET", file, token, &[]).body, b"updated");
    successor.signal(libc::SIGTERM);
    assert!(successor.wait_for_exit(timeout).success());
    for i in 0..6 {
        assert_eq!(sqlite_lease(&root, i).unwrap(), (true, 2), "d{i}");
    }
}

#[cfg(unix)]
#[test]
fn parallel_sqlite_open_drains_the_batch_if_signalled_during_startup() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut child;
    {
        // Keep one sibling in the schema transaction until SIGTERM.
        let hold = rusqlite::Connection::open(root.join("blocks-1.db")).unwrap();
        hold.execute_batch("PRAGMA journal_mode=WAL; BEGIN IMMEDIATE")
            .unwrap();
        child = HttpChild::start(&config, root.clone());
        let deadline = Instant::now() + Duration::from_secs(10);
        while !matches!(sqlite_lease(&root, 2), Ok((false, 1))) {
            assert!(
                Instant::now() < deadline && child.child.try_wait().unwrap().is_none(),
                "drive 2 did not acquire its lease while drive 1 was blocked"
            );
            thread::sleep(Duration::from_millis(5));
        }
        child.signal(libc::SIGTERM);
        hold.execute_batch("ROLLBACK").unwrap();
    }
    assert_eq!(child.wait_for_exit(Duration::from_secs(15)).code(), Some(1));
    let (stdout, stderr) = child.output();
    assert!(stdout.is_empty());
    assert!(
        stderr
            .join(" ")
            .contains("shutdown signal during HTTP startup"),
        "{stderr:?}"
    );
    for i in 0..4 {
        assert_eq!(sqlite_lease(&root, i).unwrap(), (true, 1), "d{i}");
    }
    assert!(!root.join("meta-4.db").exists());
}

#[cfg(unix)]
#[test]
fn one_sqlite_worker_keeps_snapshot_and_split_drives_isolated_across_restart() {
    let root = temporary_root();
    let config = write_http_config(&root);
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let http = &mut value["http"];
    http["sqlite_workers"] = 1.into();
    http["require_distinct_sqlite_files"] = true.into();
    http["sqlite_wal"] = true.into();
    http["drives"][2]["sqlite_block_page_bytes"] = 16384.into();
    let storage = &mut http["drives"][2]["driver"]["storage"];
    for name in ["metadata", "blocks"] {
        storage[name] =
            serde_json::json!({"kind":"sqlite", "path":root.join(format!("{name}.db"))});
    }
    fs::write(&config, serde_json::to_vec(&value).unwrap()).unwrap();
    let drives = [
        ("sqlite", "sqlite-test-token"),
        ("splitstore", "splitstore-test-token-for-sessions"),
    ];
    let mut child = HttpChild::start(&config, root.clone());
    let (address, _) = child.ready();
    thread::scope(|scope| {
        for (id, token) in drives {
            scope.spawn(move || {
                let path = format!("/v1/drives/{id}/fs/same");
                let bytes = id.as_bytes();
                assert_eq!(request(address, "PUT", &path, token, bytes).status, 200);
                assert_eq!(request(address, "GET", &path, token, &[]).body, bytes);
            });
        }
    });
    child.signal(libc::SIGTERM);
    assert!(child.wait_for_exit(Duration::from_secs(10)).success());

    // The default policy leaves the existing WAL and block page size alone.
    value["http"].as_object_mut().unwrap().remove("sqlite_wal");
    value["http"]["drives"][2]
        .as_object_mut()
        .unwrap()
        .remove("sqlite_block_page_bytes");
    fs::write(&config, serde_json::to_vec(&value).unwrap()).unwrap();
    let mut reopened = HttpChild::start(&config, root.clone());
    let (address, _) = reopened.ready();
    for (i, (id, token)) in drives.iter().enumerate() {
        let path = format!("/v1/drives/{id}/fs/same");
        let other = drives[1 - i].1;
        for method in ["GET", "PUT", "DELETE"] {
            assert_eq!(request(address, method, &path, other, &[]).status, 401);
        }
        assert_eq!(
            request(address, "GET", &path, token, &[]).body,
            id.as_bytes()
        );
        assert_eq!(request(address, "DELETE", &path, token, &[]).status, 204);
        assert_eq!(request(address, "GET", &path, token, &[]).status, 404);
    }
    reopened.signal(libc::SIGTERM);
    assert!(reopened.wait_for_exit(Duration::from_secs(10)).success());
    for name in ["sqlite.db", "metadata.db", "blocks.db"] {
        let db = rusqlite::Connection::open(root.join(name)).unwrap();
        let mode: String = db
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal", "{name}");
        let bytes: usize = db
            .query_row("PRAGMA page_size", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            bytes,
            if name == "blocks.db" { 16384 } else { 4096 },
            "{name}"
        );
    }
}

#[test]
fn the_cli_reports_connection_rejections_separately_from_accept_errors() {
    let root = temporary_root();
    let config = write_http_config(&root);
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    value["http"]["max_connections"] = 1.into();
    fs::write(&config, serde_json::to_vec(&value).unwrap()).unwrap();
    let mut child = HttpChild::start(&config, root);
    let (address, _) = child.ready();
    let mut first = TcpStream::connect(address).unwrap();
    first
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    first
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    first.read_exact(&mut [0; 1]).unwrap();
    let _second = TcpStream::connect(address).unwrap();
    let line = child.stderr.recv_timeout(Duration::from_secs(5)).unwrap();
    let record: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(
        record,
        serde_json::json!({"event":"http_connection_limit","limit":1,"total":1})
    );
    #[cfg(unix)]
    {
        // A final rejection can fall between the regular report and
        // SIGTERM. Wait for the socket close, not another polling period.
        let mut third = TcpStream::connect(address).unwrap();
        third
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        match third.read(&mut [0]) {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            result => panic!("expected a rejected connection, got {result:?}"),
        }
        child.signal(libc::SIGTERM);
        assert!(child.wait_for_exit(Duration::from_secs(10)).success());
        let (_, lines) = child.output();
        assert_eq!(lines.len(), 1, "expected only the final report: {lines:?}");
        let record: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        assert_eq!(
            record,
            serde_json::json!({"event":"http_connection_limit","limit":1,"total":2})
        );
    }
    #[cfg(not(unix))]
    child.kill_owned();
}

#[cfg(unix)]
#[test]
fn unix_http_subprocess_stops_gracefully_and_boundedly() {
    let root = temporary_root();
    let config_path = write_http_config(&root);
    let mut child = HttpChild::start(&config_path, root);
    let (address, ready_line) = child.ready();
    assert!(ready_line.contains("drives: memory, sqlite, splitstore"));

    let memory_discovery = request(address, "GET", "/v1/drives", "memory-test-token", &[]);
    assert_eq!(memory_discovery.status, 200);
    let memory_discovery = String::from_utf8(memory_discovery.body).expect("memory discovery");
    assert!(memory_discovery.contains("\"id\":\"memory\""));
    assert!(!memory_discovery.contains("sqlite"));

    let shutdown_started = Instant::now();
    child.signal(libc::SIGINT);
    let status = child.wait_for_exit(Duration::from_secs(3));
    assert!(
        status.success(),
        "HTTP subprocess exited unsuccessfully: {status}"
    );
    assert!(shutdown_started.elapsed() < Duration::from_secs(3));
    let (stdout, stderr) = child.output();
    assert!(
        stdout.iter().any(|line| line == "http stopped"),
        "HTTP subprocess did not report bounded shutdown: stdout={stdout:?}, stderr={stderr:?}"
    );
    // The access log is off unless the config asks for it.
    assert!(
        !stderr.iter().any(|line| line.contains("http_request")),
        "stderr={stderr:?}"
    );
}

/// Poll `/readyz` until its body is `expected`, and return the status.
#[cfg(unix)]
fn readiness_becomes(address: SocketAddr, expected: &serde_json::Value) -> u16 {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ready = request(address, "GET", "/readyz", "", &[]);
        let body: serde_json::Value = serde_json::from_slice(&ready.body).expect("readiness body");
        if &body == expected {
            return ready.status;
        }
        assert!(
            Instant::now() < deadline,
            "/readyz stayed at {body} instead of becoming {expected}"
        );
        thread::sleep(Duration::from_millis(100));
    }
}

/// `/readyz` follows the storage of a `host` and a `sqlite` drive, not only
/// a split-store drive's lease: it turns 503 while the directory or the
/// database file is gone, without a request having to find out, and 200
/// again once it is back.
#[cfg(unix)]
#[test]
fn readiness_follows_the_storage_of_host_and_sqlite_drives() {
    let root = temporary_root();
    let host_root = root.join("host-root");
    let database = root.join("drive.db");
    fs::create_dir(&host_root).expect("host root");
    let (uid, gid) = effective_identity();
    let config_path = root.join("http.json");
    let config = serde_json::json!({
        "version": 1,
        "http": {
            "host": "127.0.0.1",
            "port": 0,
            "drives": [
                {
                    "id": "memory",
                    "token": {"env": "MOUNT_RS_HTTP_MEMORY_TOKEN"},
                    "driver": {"kind": "memory"}
                },
                {
                    "id": "host",
                    "token": {"env": "MOUNT_RS_HTTP_SPLIT_TOKEN"},
                    "driver": {"kind": "host", "root": host_root}
                },
                {
                    "id": "sqlite",
                    "token": {"env": "MOUNT_RS_HTTP_SQLITE_TOKEN"},
                    "driver": {"kind": "sqlite", "database": database, "uid": uid, "gid": gid}
                }
            ]
        }
    });
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).expect("write HTTP config");
    let mut child = HttpChild::start(&config_path, root.clone());
    let (address, _ready) = child.ready();
    let ready = serde_json::json!({"status": "ready", "drives": 3});
    let failed =
        |count: u64| serde_json::json!({"status": "not_ready", "drives": 3, "failed": count});
    assert_eq!(readiness_becomes(address, &ready), 200);

    // Nothing asks the host drive for anything: the server notices itself.
    let moved_root = root.join("host-root.moved");
    fs::rename(&host_root, &moved_root).expect("move the host root away");
    assert_eq!(readiness_becomes(address, &failed(1)), 503);
    // The other drives still serve.
    let memory = request(
        address,
        "GET",
        "/v1/drives/memory/stat",
        "memory-test-token",
        &[],
    );
    assert_eq!(memory.status, 200);

    let moved_database = root.join("drive.db.moved");
    fs::rename(&database, &moved_database).expect("move the database away");
    assert_eq!(readiness_becomes(address, &failed(2)), 503);

    // Neither drive failed closed: each is ready again once its storage is.
    fs::rename(&moved_root, &host_root).expect("move the host root back");
    assert_eq!(readiness_becomes(address, &failed(1)), 503);
    fs::rename(&moved_database, &database).expect("move the database back");
    assert_eq!(readiness_becomes(address, &ready), 200);
    let host = request(
        address,
        "GET",
        "/v1/drives/host/stat",
        "splitstore-test-token-for-sessions",
        &[],
    );
    assert_eq!(host.status, 200);

    child.signal(libc::SIGINT);
    let status = child.wait_for_exit(Duration::from_secs(10));
    assert!(status.success(), "{status}");
    let (_stdout, stderr) = child.output();
    let changes: Vec<(String, bool)> = stderr
        .iter()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|record| record["event"] == "http_drive_storage")
        .map(|record| {
            (
                record["drive"].as_str().expect("drive").to_owned(),
                record["reachable"].as_bool().expect("reachable"),
            )
        })
        .collect();
    assert_eq!(
        changes,
        [
            ("host".to_owned(), false),
            ("sqlite".to_owned(), false),
            ("host".to_owned(), true),
            ("sqlite".to_owned(), true),
        ],
        "one line per change, and none for the memory drive: {stderr:?}"
    );
}

/// Replace a token file the way an operator should: written beside it and
/// renamed over it, so the server never reads half a file.
#[cfg(unix)]
fn replace_token_file(path: &Path, contents: &str) {
    let staged = path.with_extension("staged");
    fs::write(&staged, contents).expect("write staged token file");
    fs::rename(&staged, path).expect("rename token file into place");
}

/// Wait for the next `http_token_reload` line on stderr and return it with
/// every stderr line read on the way.
#[cfg(unix)]
fn next_token_reload(child: &HttpChild, seen: &mut Vec<String>) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let wait = deadline.saturating_duration_since(Instant::now());
        let line = child
            .stderr
            .recv_timeout(wait)
            .unwrap_or_else(|error| panic!("no token reload line: {error}; stderr={seen:?}"));
        seen.push(line.clone());
        if let Ok(record) = serde_json::from_str::<serde_json::Value>(&line)
            && record["event"] == "http_token_reload"
        {
            return record;
        }
    }
}

#[cfg(unix)]
#[test]
fn local_journal_checks_other_roots_and_credentials_before_any_open() {
    let root = temporary_root();
    let config = parallel_sqlite_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    fs::create_dir(root.join("data")).unwrap();
    std::os::unix::fs::symlink("data", root.join("alias")).unwrap();
    let http = &mut spec["http"];
    http["sqlite_open_parallelism"] = 1.into();
    http["drives"][0]["driver"]["storage"] =
        serde_json::json!({"local_journal":{"directory":"data/volume"}});
    let timeout = Duration::from_secs(12);
    for driver in [
        serde_json::json!({"kind":"host","root":"alias"}),
        serde_json::json!({"kind":"host","root":"alias/volume/subdir"}),
        serde_json::json!({"kind":"splitstore","storage":{"local_journal":{"directory":"alias/volume/second"}}}),
        serde_json::json!({"kind":"splitstore","storage":{"metadata":{"kind":"sqlite","path":"metadata.db"},"blocks":{"kind":"local","path":"alias/volume"}}}),
        serde_json::json!({"kind":"splitstore","storage":{"local_journal":{"directory":"second"},"disk_cache":{"root":"alias","scope":"private","max_bytes":8192,"max_entries":2}}}),
        serde_json::json!({"kind":"sqlite","database":"alias/volume/metadata.log"}),
    ] {
        for distinct in [false, true] {
            let mut invalid = spec.clone();
            invalid["http"]["require_distinct_sqlite_files"] = distinct.into();
            invalid["http"]["drives"][1]["driver"] = driver.clone();
            fs::write(&config, invalid.to_string()).unwrap();
            let mut child = HttpChild::start(&config, temporary_root());
            assert_eq!(child.wait_for_exit(timeout).code(), Some(2), "{driver}");
            let (stdout, stderr) = child.output();
            assert!(stdout.is_empty());
            assert!(
                stderr.join(" ").contains("local journal directory"),
                "{driver}: {stderr:?}"
            );
            assert!(!root.join("data/volume").exists());
        }
    }
    spec["http"]["drives"][1]["token"] = serde_json::json!({"file":"alias/volume/token"});
    fs::write(&config, spec.to_string()).unwrap();
    let mut child = HttpChild::start(&config, root.clone());
    assert_eq!(child.wait_for_exit(timeout).code(), Some(2));
    assert!(
        child
            .output()
            .1
            .join(" ")
            .contains("local journal directory")
    );
    assert!(!root.join("data/volume").exists());
}

#[cfg(unix)]
#[test]
fn local_journal_keeps_rotated_credentials_outside_the_volume() {
    let root = temporary_root();
    let config = root.join("http.json");
    let token = root.join("access");
    // A common name prefix alone must not reject a sibling directory.
    fs::create_dir(root.join("volume-public")).unwrap();
    fs::write(root.join("volume-public/file"), "from-the-host").unwrap();
    let mut spec = serde_json::json!({"version":1,"http":{
        "port":0,"token_reload_seconds":0,"require_distinct_tokens":true,
        "drives":[
            {"id":"one","token":{"file":"access"},"driver":{"kind":"splitstore",
             "storage":{"local_journal":{"directory":"volume"}}}},
            {"id":"two","token":{"env":"MOUNT_RS_HTTP_MEMORY_TOKEN"},"driver":{"kind":"host","root":"volume-public"}}
        ]
    }});
    replace_token_file(&token, "old-private-token");
    let timeout = Duration::from_secs(10);
    std::os::unix::fs::symlink("../access", root.join("volume-public/link")).unwrap();
    for name in ["volume-public/file", "volume-public/link"] {
        spec["http"]["drives"][0]["token"]["file"] = name.into();
        fs::write(&config, spec.to_string()).unwrap();
        let mut child = HttpChild::start(&config, temporary_root());
        assert_eq!(child.wait_for_exit(timeout).code(), Some(2));
        assert!(child.output().1.join(" ").contains("host root"));
        assert!(!root.join("volume").exists());
    }
    spec["http"]["drives"][0]["token"]["file"] = "access".into();
    fs::write(&config, spec.to_string()).unwrap();
    let mut child = HttpChild::start(&config, root.clone());
    let (addr, _) = child.ready();
    let file = "/v1/drives/one/fs/data";
    assert_eq!(
        request(addr, "PUT", file, "old-private-token", b"ok").status,
        200
    );
    let mut seen = Vec::new();
    for name in [
        "volume/blocks.pack",
        "volume/metadata.log",
        "volume-public/file",
    ] {
        let pending = root.join("pending");
        std::os::unix::fs::symlink(root.join(name), &pending).unwrap();
        fs::rename(pending, &token).unwrap();
        child.signal(libc::SIGHUP);
        let record = next_token_reload(&child, &mut seen);
        assert_eq!(record["outcome"], "refused");
        assert!(record["error"].as_str().unwrap().contains("local journal"));
        assert_eq!(
            request(addr, "GET", file, "old-private-token", &[]).body,
            b"ok"
        );
    }
    replace_token_file(&token, "new-private-token");
    child.signal(libc::SIGHUP);
    assert_eq!(next_token_reload(&child, &mut seen)["outcome"], "reloaded");
    assert_eq!(
        request(addr, "GET", file, "old-private-token", &[]).status,
        401
    );
    assert_eq!(
        request(addr, "GET", file, "new-private-token", &[]).body,
        b"ok"
    );
    child.signal(libc::SIGTERM);
    assert!(child.wait_for_exit(Duration::from_secs(10)).success());
    assert!(!seen.join(" ").contains("private-token"));
}

#[cfg(unix)]
#[test]
fn distinct_sqlite_files_keeps_rotated_tokens_separate_from_live_storage() {
    use std::os::unix::fs::symlink;
    let root = temporary_root();
    let config = write_http_config(&root);
    let mut spec: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let http = &mut spec["http"];
    http["require_distinct_sqlite_files"] = true.into();
    http["sqlite_wal"] = true.into();
    http["token_reload_seconds"] = 0.into();
    http["drives"][0]["token"] = serde_json::json!({"file":"memory.token"});
    fs::write(&config, serde_json::to_vec(&spec).unwrap()).unwrap();
    let token = root.join("memory.token");
    replace_token_file(&token, "old-private-token");
    let mut child = HttpChild::start(&config, root.clone());
    let (address, _) = child.ready();
    let mut seen = Vec::new();
    let file = "/v1/drives/memory/fs/test";
    assert_eq!(
        request(address, "PUT", file, "old-private-token", b"data").status,
        200
    );
    for name in ["sqlite.db", "sqlite.db-shm", "sqlite.db-wal"] {
        let target = root.join(name);
        assert!(target.is_file(), "{name}");
        let staged = root.join("staged");
        symlink(&target, &staged).unwrap();
        fs::rename(staged, &token).unwrap();
        child.signal(libc::SIGHUP);
        let record = next_token_reload(&child, &mut seen);
        assert_eq!(record["outcome"], "refused", "{record}");
        assert!(
            record["error"]
                .as_str()
                .unwrap()
                .contains("require_distinct_sqlite_files"),
            "{record}"
        );
        assert_eq!(
            request(address, "GET", file, "old-private-token", &[]).body,
            b"data"
        );
    }
    // A valid replacement can itself be a symlink to a hard-linked
    // file. It may have the same filename in a different directory.
    let secrets = root.join("tokens");
    fs::create_dir(&secrets).unwrap();
    let source = secrets.join("sqlite.db");
    fs::write(&source, "next-private-token").unwrap();
    fs::hard_link(&source, secrets.join("current")).unwrap();
    symlink(&source, root.join("staged")).unwrap();
    fs::rename(root.join("staged"), &token).unwrap();
    child.signal(libc::SIGHUP);
    let record = next_token_reload(&child, &mut seen);
    assert_eq!(record["outcome"], "reloaded", "{record}");
    assert_eq!(
        request(address, "GET", file, "old-private-token", &[]).status,
        401
    );
    assert_eq!(
        request(address, "GET", file, "next-private-token", &[]).body,
        b"data"
    );
    child.signal(libc::SIGTERM);
    assert!(child.wait_for_exit(Duration::from_secs(10)).success());
    assert!(!seen.join(" ").contains("private-token"));
}

/// A drive whose token is a file is rotated without a restart: the new
/// token is accepted beside the old one, then the old one is dropped and
/// gets what a token that was never valid gets. A file that is not valid
/// changes nothing, and SIGHUP reloads instead of ending the process.
#[cfg(unix)]
#[test]
fn a_token_file_is_rotated_without_a_restart() {
    const OLD: &str = "rotation-old-token";
    const NEW: &str = "rotation-new-token";
    let root = temporary_root();
    let token_file = root.join("files.token");
    fs::write(&token_file, format!("{OLD}\n")).expect("write token file");
    let config_path = root.join("http.json");
    let config = serde_json::json!({
        "version": 1,
        "http": {
            "host": "127.0.0.1",
            "port": 0,
            "token_reload_seconds": 1,
            "drives": [
                {
                    "id": "files",
                    // Relative to the config file.
                    "token": {"file": "files.token"},
                    "driver": {"kind": "memory"}
                },
                {
                    "id": "memory",
                    "token": {"env": "MOUNT_RS_HTTP_MEMORY_TOKEN"},
                    "driver": {"kind": "memory"}
                }
            ]
        }
    });
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).expect("write HTTP config");
    let mut child = HttpChild::start(&config_path, root.clone());
    let (address, _ready) = child.ready();
    let stat = |token: &str| request(address, "GET", "/v1/drives/files/stat", token, &[]);
    let status = |token: &str| stat(token).status;
    let mut stderr = Vec::new();

    assert_eq!((status(OLD), status(NEW)), (200, 401));
    let never_valid = stat("never-a-token");
    assert_eq!(never_valid.status, 401);

    // The overlap, picked up by the timer with no signal sent.
    replace_token_file(&token_file, &format!("{NEW}\n{OLD}\n"));
    let reloaded = next_token_reload(&child, &mut stderr);
    assert_eq!(
        reloaded,
        serde_json::json!({
            "event": "http_token_reload", "drive": "files",
            "outcome": "reloaded", "tokens": 2, "error": null
        })
    );
    assert_eq!((status(OLD), status(NEW)), (200, 200));
    let drives = request(address, "GET", "/v1/drives", NEW, &[]);
    assert_eq!(drives.body, br#"[{"id":"files"}]"#);

    // SIGHUP with nothing changed: an answer, and the process goes on.
    child.signal(libc::SIGHUP);
    let unchanged = next_token_reload(&child, &mut stderr);
    assert_eq!(
        (&unchanged["outcome"], &unchanged["tokens"]),
        (&"unchanged".into(), &2.into())
    );
    assert_eq!((status(OLD), status(NEW)), (200, 200));

    // The old token is dropped.
    replace_token_file(&token_file, &format!("{NEW}\n"));
    let dropped = next_token_reload(&child, &mut stderr);
    assert_eq!(
        (&dropped["outcome"], &dropped["tokens"]),
        (&"reloaded".into(), &1.into())
    );
    assert_eq!(status(NEW), 200);
    let old = stat(OLD);
    assert_eq!(old.status, 401);
    assert_eq!(old.body, never_valid.body);
    assert_eq!(
        old.header("www-authenticate"),
        never_valid.header("www-authenticate")
    );
    assert_eq!(request(address, "GET", "/v1/drives", OLD, &[]).status, 401);

    // Files that are not valid: each is refused and the token stays.
    for (bad, reason) in [
        (
            format!("{OLD}\nrotation-third-token\nrotation-fourth-token\n"),
            "more than 2",
        ),
        (format!("{OLD} with a space\n"), "line 1 is not a token"),
        (String::new(), "lists no token"),
    ] {
        replace_token_file(&token_file, &bad);
        let refused = next_token_reload(&child, &mut stderr);
        assert_eq!(refused["outcome"], "refused", "{refused}");
        assert_eq!(refused["tokens"], 1, "{refused}");
        let error = refused["error"].as_str().expect("error");
        assert!(error.contains(reason), "{error}");
        assert_eq!((status(OLD), status(NEW)), (401, 200));
    }
    fs::remove_file(&token_file).expect("remove token file");
    let missing = next_token_reload(&child, &mut stderr);
    assert_eq!(missing["outcome"], "refused", "{missing}");
    assert!(missing["error"].as_str().unwrap().contains("cannot read"));
    assert_eq!((status(OLD), status(NEW)), (401, 200));

    // The other drive's token, from the environment, was never touched.
    let memory = request(
        address,
        "GET",
        "/v1/drives/memory/stat",
        "memory-test-token",
        &[],
    );
    assert_eq!(memory.status, 200);

    child.signal(libc::SIGINT);
    let exit = child.wait_for_exit(Duration::from_secs(10));
    assert!(exit.success(), "{exit}");
    let (_stdout, rest) = child.output();
    stderr.extend(rest);
    let reloads = stderr
        .iter()
        .filter(|line| line.contains("http_token_reload"))
        .count();
    assert_eq!(reloads, 7, "a bad file is reported once: {stderr:?}");
    assert!(
        !stderr.iter().any(|line| line.contains("rotation-")),
        "no token is written to stderr: {stderr:?}"
    );
}

/// With `http.metrics` the process serves Prometheus text on a listener
/// of its own, counting what the API listener did.
#[cfg(unix)]
#[test]
fn the_metrics_listener_counts_requests_and_follows_drive_readiness() {
    let root = temporary_root();
    let host_root = root.join("host-root");
    fs::create_dir(&host_root).expect("host root");
    let config_path = root.join("http.json");
    let config = serde_json::json!({
        "version": 1,
        "http": {
            "host": "127.0.0.1",
            "port": 0,
            "access_log": true,
            "metrics": {"listen": "127.0.0.1:0"},
            "drives": [
                {
                    "id": "memory",
                    "token": {"env": "MOUNT_RS_HTTP_MEMORY_TOKEN"},
                    "driver": {"kind": "memory"}
                },
                {
                    "id": "host",
                    "token": {"env": "MOUNT_RS_HTTP_SPLIT_TOKEN"},
                    "driver": {"kind": "host", "root": host_root}
                }
            ]
        }
    });
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).expect("write HTTP config");
    let mut child = HttpChild::start(&config_path, root.clone());
    let (address, _ready) = child.ready();
    // The listener announces itself on stderr before the drives open.
    let metrics_address: SocketAddr = loop {
        let line = child
            .stderr
            .recv_timeout(Duration::from_secs(30))
            .expect("metrics listener line");
        if let Ok(record) = serde_json::from_str::<serde_json::Value>(&line)
            && record["event"] == "http_metrics_listening"
        {
            break record["address"].as_str().unwrap().parse().unwrap();
        }
    };
    assert!(metrics_address.ip().is_loopback());
    assert_ne!(metrics_address, address);
    let sample = |text: &str, series: &str| -> Option<f64> {
        text.lines()
            .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
            .map(|value| value.parse().expect("a number"))
    };
    // No token is asked for.
    let scrape = || {
        let response = request(metrics_address, "GET", "/metrics", "", &[]);
        assert_eq!(response.status, 200);
        assert_eq!(
            response.header("content-type"),
            Some("text/plain; version=0.0.4; charset=utf-8")
        );
        String::from_utf8(response.body).expect("metrics text")
    };

    let put = request(
        address,
        "PUT",
        "/v1/drives/memory/fs/a-private-name.bin",
        "memory-test-token",
        &[1_u8; 500],
    );
    assert!((200..300).contains(&put.status), "{}", put.status);
    for _ in 0..2 {
        let got = request(
            address,
            "GET",
            "/v1/drives/memory/fs/a-private-name.bin",
            "memory-test-token",
            &[],
        );
        assert_eq!(got.status, 200);
    }
    let denied = request(
        address,
        "GET",
        "/v1/drives/memory/stat",
        "not-the-token",
        &[],
    );
    assert_eq!(denied.status, 401);

    let fs_route = "/v1/drives/{id}/fs/{path}";
    let deadline = Instant::now() + Duration::from_secs(30);
    let text = loop {
        let text = scrape();
        let denied = sample(
            &text,
            "mount_rs_http_requests_total{route=\"/v1/drives/{id}/stat/{path}\",method=\"GET\",status=\"4xx\"}",
        );
        if denied == Some(1.0) {
            break text;
        }
        assert!(Instant::now() < deadline, "{text}");
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        sample(
            &text,
            &format!(
                "mount_rs_http_requests_total{{route=\"{fs_route}\",method=\"PUT\",status=\"2xx\"}}"
            )
        ),
        Some(1.0),
        "{text}"
    );
    assert_eq!(
        sample(
            &text,
            &format!(
                "mount_rs_http_requests_total{{route=\"{fs_route}\",method=\"GET\",status=\"2xx\"}}"
            )
        ),
        Some(2.0),
        "{text}"
    );
    assert_eq!(
        sample(
            &text,
            &format!("mount_rs_http_request_duration_seconds_count{{route=\"{fs_route}\"}}")
        ),
        Some(3.0)
    );
    assert_eq!(
        sample(&text, "mount_rs_http_request_body_bytes_total"),
        Some(500.0)
    );
    assert!(sample(&text, "mount_rs_http_response_body_bytes_total").unwrap() >= 1000.0);
    assert_eq!(
        sample(&text, "mount_rs_http_downloads_total{outcome=\"complete\"}"),
        Some(2.0)
    );
    assert_eq!(
        sample(&text, "mount_rs_http_drive_ready{drive=\"memory\"}"),
        Some(1.0)
    );
    assert_eq!(
        sample(&text, "mount_rs_http_drive_ready{drive=\"host\"}"),
        Some(1.0)
    );
    assert_eq!(
        sample(&text, "mount_rs_http_access_log_dropped_lines_total"),
        Some(0.0)
    );
    assert_eq!(
        sample(
            &text,
            &format!(
                "mount_rs_build_info{{version=\"{}\"}}",
                env!("CARGO_PKG_VERSION")
            )
        ),
        Some(1.0),
        "{text}"
    );
    assert!(sample(&text, "process_start_time_seconds").unwrap() > 1.6e9);
    for private in ["a-private-name", "memory-test-token", "not-the-token"] {
        assert!(!text.contains(private), "{private} in {text}");
    }

    // A drive that loses its storage shows as not ready, by its id.
    fs::rename(&host_root, root.join("host-root.moved")).expect("move the host root away");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let text = scrape();
        if sample(&text, "mount_rs_http_drive_ready{drive=\"host\"}") == Some(0.0) {
            assert_eq!(
                sample(&text, "mount_rs_http_drive_ready{drive=\"memory\"}"),
                Some(1.0)
            );
            break;
        }
        assert!(Instant::now() < deadline, "{text}");
        thread::sleep(Duration::from_millis(100));
    }

    // The two listeners are apart: neither serves the other's routes.
    assert_eq!(request(address, "GET", "/metrics", "", &[]).status, 404);
    assert_eq!(
        request(metrics_address, "GET", "/healthz", "", &[]).status,
        404
    );
    assert_eq!(
        request(
            metrics_address,
            "GET",
            "/v1/drives",
            "memory-test-token",
            &[]
        )
        .status,
        404
    );

    child.signal(libc::SIGINT);
    let exit = child.wait_for_exit(Duration::from_secs(10));
    assert!(exit.success(), "{exit}");
    // The access log was written as well as counted.
    let (_stdout, stderr) = child.output();
    assert!(
        stderr
            .iter()
            .any(|line| line.contains("\"event\":\"http_request\"")),
        "{stderr:?}"
    );
}

/// The metrics are off unless asked for, and a metrics address that is in
/// use stops the server before it opens a drive.
#[test]
fn the_metrics_listener_is_off_by_default_and_a_taken_address_fails_startup() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let root = temporary_root();
    let config_path = root.join("http.json");
    let config = serde_json::json!({
        "version": 1,
        "http": {
            "host": "127.0.0.1", "port": 0,
            "metrics": {"listen": taken.local_addr().unwrap().to_string()},
            "drives": [{
                "id": "memory",
                "token": {"env": "MOUNT_RS_HTTP_MEMORY_TOKEN"},
                "driver": {"kind": "memory"}
            }]
        }
    });
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).expect("write HTTP config");
    let output = Command::new(env!("CARGO_BIN_EXE_mount-rs"))
        .args(["serve-http", "--config"])
        .arg(&config_path)
        .env("MOUNT_RS_HTTP_MEMORY_TOKEN", "memory-test-token")
        .output()
        .expect("run mount-rs");
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("metrics listener"), "{stderr}");
    let _ = fs::remove_dir_all(&root);

    // Without the key: no listener, and the API listener has no such route.
    let root = temporary_root();
    let config_path = write_http_config(&root);
    let mut child = HttpChild::start(&config_path, root);
    let (address, _ready) = child.ready();
    assert_eq!(request(address, "GET", "/metrics", "", &[]).status, 404);
    let _ = child.kill_owned();
    let (_stdout, stderr) = child.output();
    assert!(
        !stderr
            .iter()
            .any(|line| line.contains("http_metrics_listening")),
        "{stderr:?}"
    );
}

/// A server with no token file leaves SIGHUP alone: it ends the process,
/// as it did before tokens could be reloaded.
#[cfg(unix)]
#[test]
fn sighup_still_ends_a_server_that_has_no_token_file() {
    use std::os::unix::process::ExitStatusExt;

    let root = temporary_root();
    let config_path = write_http_config(&root);
    let mut child = HttpChild::start(&config_path, root);
    let (address, _ready) = child.ready();
    assert_eq!(request(address, "GET", "/healthz", "", &[]).status, 200);
    child.signal(libc::SIGHUP);
    let exit = child.wait_for_exit(Duration::from_secs(10));
    assert_eq!(exit.signal(), Some(libc::SIGHUP), "{exit}");
}

#[cfg(unix)]
#[test]
fn distinct_tokens_refuse_cross_drive_credentials_before_startup_and_during_rotation() {
    let config = |distinct: bool| {
        serde_json::json!({
            "version": 1, "http": {
                "host": "127.0.0.1", "port": 0, "token_reload_seconds": 0,
                "require_distinct_tokens": distinct,
                "drives": [
                    {"id":"env", "token":{"env":"MOUNT_RS_HTTP_MEMORY_TOKEN"}, "driver":{"kind":"memory"}},
                    {"id":"files", "token":{"file":"files.token"}, "driver":{"kind":"memory"}}
                ]
            }
        })
    };
    const SHARED: &str = "memory-test-token";
    const ORIGINAL: &str = "file-test-token";
    for reverse in [false, true] {
        let root = temporary_root();
        let path = root.join("http.json");
        let mut spec = config(true);
        if reverse {
            spec["http"]["drives"].as_array_mut().unwrap().reverse();
        }
        fs::write(&path, spec.to_string()).unwrap();
        fs::write(root.join("files.token"), format!("{ORIGINAL}\n {SHARED}\n")).unwrap();
        let mut child = HttpChild::start(&path, root);
        assert_eq!(child.wait_for_exit(Duration::from_secs(10)).code(), Some(2));
        let (stdout, stderr) = child.output();
        assert!(stdout.is_empty());
        let stderr = stderr.join("\n");
        assert!(stderr.contains("token already in use by another drive"));
        assert!(!stderr.contains(SHARED) && !stderr.contains(ORIGINAL));
    }
    for distinct in [false, true] {
        let root = temporary_root();
        let path = root.join("http.json");
        fs::write(&path, config(distinct).to_string()).unwrap();
        let file = root.join("files.token");
        fs::write(&file, ORIGINAL).unwrap();
        let mut child = HttpChild::start(&path, root);
        let (address, _) = child.ready();
        let status = |drive: &str, token: &str| {
            request(
                address,
                "GET",
                &format!("/v1/drives/{drive}/stat"),
                token,
                &[],
            )
            .status
        };
        let mut seen = Vec::new();
        replace_token_file(&file, &format!("new-file-token\n{SHARED}\n"));
        child.signal(libc::SIGHUP);
        let reload = next_token_reload(&child, &mut seen);
        assert_eq!(
            reload["outcome"],
            if distinct { "refused" } else { "reloaded" }
        );
        assert_eq!(status("env", SHARED), 200);
        assert_eq!(status("files", SHARED), if distinct { 401 } else { 200 });
        assert_eq!(
            status("files", "new-file-token"),
            if distinct { 401 } else { 200 }
        );
        assert_eq!(status("files", ORIGINAL), if distinct { 200 } else { 401 });
        replace_token_file(&file, "new-file-token\n");
        child.signal(libc::SIGHUP);
        assert_eq!(next_token_reload(&child, &mut seen)["outcome"], "reloaded");
        assert_eq!(status("files", SHARED), 401);
        assert_eq!(status("files", "new-file-token"), 200);
        child.signal(libc::SIGINT);
        assert!(child.wait_for_exit(Duration::from_secs(10)).success());
        let (_, rest) = child.output();
        seen.extend(rest);
        assert!(
            !seen.iter().any(|s| s.contains(SHARED)
                || s.contains(ORIGINAL)
                || s.contains("new-file-token"))
        );
    }
}

/// A token file that is missing or not valid stops the server from
/// starting, and the message does not quote the file.
#[test]
fn a_token_file_that_is_not_valid_fails_startup() {
    let root = temporary_root();
    let token_file = root.join("files.token");
    let config_path = root.join("http.json");
    let config = serde_json::json!({
        "version": 1,
        "http": {"host": "127.0.0.1", "port": 0, "drives": [{
            "id": "files", "token": {"file": token_file}, "driver": {"kind": "memory"}
        }]}
    });
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).expect("write HTTP config");
    for (contents, reason) in [
        (None, "cannot read"),
        (
            Some("startup-secret-a\nstartup-secret-b\nstartup-secret-c\n"),
            "more than 2",
        ),
        (Some("\n"), "lists no token"),
    ] {
        if let Some(contents) = contents {
            fs::write(&token_file, contents).expect("write token file");
        }
        let output = Command::new(env!("CARGO_BIN_EXE_mount-rs"))
            .args(["serve-http", "--config"])
            .arg(&config_path)
            .output()
            .expect("run mount-rs");
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("invalid HTTP drive 'files'"), "{stderr}");
        assert!(stderr.contains(reason), "{stderr}");
        assert!(!stderr.contains("startup-secret"), "{stderr}");
    }
    let _ = fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn the_access_log_writes_one_line_per_request_and_no_path_or_token() {
    let root = temporary_root();
    let path = write_http_config(&root);
    let mut config: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["http"]["access_log"] = true.into();
    fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let mut child = HttpChild::start(&path, root);
    let (address, _ready) = child.ready();

    let token = "memory-test-token";
    let put = request(
        address,
        "PUT",
        "/v1/drives/memory/fs/private-report.txt?note=confidential",
        token,
        b"nineteen bytes here",
    );
    assert_eq!(put.status, 200);
    let get = request(
        address,
        "GET",
        "/v1/drives/memory/fs/private-report.txt",
        token,
        &[],
    );
    assert_eq!(get.body, b"nineteen bytes here");
    let refused = request(
        address,
        "GET",
        "/v1/drives/memory/fs/private-report.txt",
        "not-the-memory-token",
        &[],
    );
    assert_eq!(refused.status, 401);
    let probe = request(address, "GET", "/readyz", "", &[]);
    assert_eq!(probe.status, 200);
    let ids: Vec<String> = [&put, &get, &refused, &probe]
        .iter()
        .map(|response| {
            response
                .header("x-request-id")
                .expect("request id")
                .to_owned()
        })
        .collect();

    child.signal(libc::SIGTERM);
    let status = child.wait_for_exit(Duration::from_secs(10));
    assert!(status.success(), "exit status: {status}");
    let (_stdout, stderr) = child.output();
    let lines: Vec<serde_json::Value> = stderr
        .iter()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|line| line["event"] == "http_request")
        .collect();
    // Every request, in the order they finished, flushed before the exit.
    let logged: Vec<_> = lines
        .iter()
        .map(|line| line["request_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(logged, ids, "stderr={stderr:?}");
    let fs_route = "/v1/drives/{id}/fs/{path}";
    for (line, (method, route, drive, status, bytes_in, bytes_out)) in lines.iter().zip([
        ("PUT", fs_route, Some("memory"), 200, 19, put.body.len()),
        ("GET", fs_route, Some("memory"), 200, 0, 19),
        ("GET", fs_route, Some("memory"), 401, 0, refused.body.len()),
        ("GET", "/readyz", None, 200, 0, probe.body.len()),
    ]) {
        assert_eq!(line["method"], method, "{line}");
        assert_eq!(line["route"], route, "{line}");
        assert_eq!(line["drive"].as_str(), drive, "{line}");
        assert_eq!(line["status"], status, "{line}");
        assert_eq!(line["bytes_in"], bytes_in, "{line}");
        assert_eq!(line["bytes_out"], bytes_out, "{line}");
        let download = method == "GET" && route == fs_route && status == 200;
        if download {
            assert_eq!(line["expected_bytes"], 19);
            assert_eq!(line["download"], "complete");
        } else {
            assert!(line.get("download").is_none() && line.get("expected_bytes").is_none());
        }
        assert!(line["duration_ms"].as_f64().unwrap() >= 0.0, "{line}");
        assert!(
            line["unix_ms"].as_u64().unwrap() > 1_600_000_000_000,
            "{line}"
        );
        assert_eq!(
            line.as_object().unwrap().len(),
            9 + usize::from(drive.is_some()) + 2 * usize::from(download)
        );
    }
    let everything = stderr.join("\n");
    for private in [
        "private-report",
        "confidential",
        "memory-test-token",
        "not-the-memory-token",
        "Bearer",
    ] {
        assert!(!everything.contains(private), "{private} reached stderr");
    }
}

/// A config serving one SQLite-backed split-store drive, `durable`.
fn write_sqlite_split_config(
    root: &Path,
    name: &str,
    owner: &str,
    lease_ttl_ms: u64,
    http: serde_json::Value,
) -> PathBuf {
    let config_path = root.join(name);
    let mut http = http;
    http["host"] = "127.0.0.1".into();
    http["port"] = 0.into();
    http["drives"] = serde_json::json!([{
        "id": "durable",
        "token": {"env": "MOUNT_RS_HTTP_SPLIT_TOKEN"},
        "driver": {
            "kind": "splitstore",
            "storage": {
                "metadata": {"kind": "sqlite", "path": root.join("metadata.db")},
                "blocks": {"kind": "sqlite", "path": root.join("blocks.db")},
                "chunk_size_bytes": 128,
                "owner": owner,
                "lease_ttl_ms": lease_ttl_ms
            }
        }
    }]);
    let config = serde_json::json!({"version": 1, "http": http});
    fs::write(
        &config_path,
        serde_json::to_vec_pretty(&config).expect("serialize HTTP config"),
    )
    .expect("write HTTP config");
    config_path
}

/// Send a `PUT` declaring `declared` bytes and deliver only the first
/// `sent`; the caller keeps the connection, and with it the request, open.
fn stalled_put(address: SocketAddr, path: &str, declared: usize, sent: usize) -> TcpStream {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2))
        .expect("connect HTTP subprocess for a stalled write");
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .expect("set stalled-write timeout");
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer splitstore-test-token-for-sessions\r\nConnection: close\r\nContent-Length: {declared}\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .expect("write stalled HTTP request headers");
    stream
        .write_all(&vec![b'p'; sent])
        .expect("write stalled HTTP request body");
    stream.flush().expect("flush stalled HTTP request");
    stream
}

/// Send a request the way the API contract tells a client to: a 503 that
/// carries `Retry-After` means the drive is briefly busy, so send it again.
/// The short lease this test uses makes that likely on a slow machine.
/// Any other answer, including a 503 without `Retry-After`, is returned.
fn request_when_not_busy(
    address: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: &[u8],
) -> HttpResponse {
    for _ in 0..20 {
        let response = request(address, method, path, token, body);
        if response.status != 503 || response.header("retry-after").is_none() {
            return response;
        }
        thread::sleep(Duration::from_millis(250));
    }
    request(address, method, path, token, body)
}

/// Every line a reader thread sends before it stops, waiting at most
/// `limit` in all for the sender to go away.
fn drain_until_closed(lines: &Receiver<String>, limit: Duration) -> Vec<String> {
    let deadline = std::time::Instant::now() + limit;
    let mut collected = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match lines.recv_timeout(left) {
            Ok(line) => collected.push(line),
            Err(_) => return collected,
        }
    }
}

#[test]
fn an_acknowledged_upload_survives_the_process_being_killed() {
    let root = temporary_root();
    // A short lease: the killed process cannot release it, and the next
    // one has to wait it out. Not shorter than this: at two seconds a slow
    // machine misses renewals, and requests then stall or are answered 503
    // while the process waits out its own lease.
    let config_path = write_sqlite_split_config(
        &root,
        "http.json",
        "http-kill-test",
        8_000,
        serde_json::json!({"max_request_bytes": 4096}),
    );
    let mut child = HttpChild::start(&config_path, root.clone());
    let (address, _ready) = child.ready();

    let token = "splitstore-test-token-for-sessions";
    // Several chunks each, so a prefix would be recognisable.
    let first: Vec<u8> = (0..1500).map(|index| (index % 251) as u8).collect();
    let second: Vec<u8> = (0..3000).map(|index| (index % 239) as u8).collect();
    for (path, body) in [
        ("/v1/drives/durable/fs/replaced", &first),
        ("/v1/drives/durable/fs/replaced", &second),
        ("/v1/drives/durable/fs/created", &first),
        ("/v1/drives/durable/fs/interrupted", &first),
    ] {
        let response = request_when_not_busy(address, "PUT", path, token, body);
        assert_eq!(
            response.status,
            200,
            "{path}: {}",
            String::from_utf8_lossy(&response.body)
        );
    }
    // One more upload is part-way through when the process dies.
    let interrupted = stalled_put(address, "/v1/drives/durable/fs/interrupted", 4000, 2000);
    let never_created = stalled_put(address, "/v1/drives/durable/fs/never-created", 4000, 2000);
    thread::sleep(Duration::from_millis(200));

    // SIGKILL: nothing is flushed, drained or released on the way out.
    let _status = child.kill_owned();
    drop((interrupted, never_created));
    assert_listener_closed(address);

    // The killed process still holds the writer lease, and until that runs
    // out a replacement is refused at startup (EAGAIN) rather than made to
    // wait: restart it, as a supervisor would.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let (_reopened, address) = loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(!left.is_zero(), "the killed process's lease never expired");
        let mut candidate = HttpChild::start(&config_path, root.clone());
        // The original guard owns the on-disk volume through all attempts.
        // Each rejected child must still close its pipes and process handle.
        candidate.remove_root = false;
        match candidate.stdout.recv_timeout(left) {
            Ok(line) => {
                let address = line
                    .split_whitespace()
                    .find_map(|part| part.strip_prefix("http://"))
                    .expect("readiness URL")
                    .parse::<SocketAddr>()
                    .expect("readiness address");
                break (candidate, address);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("restart timed out before readiness"),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                // The child has exited, but its stderr lines reach this
                // channel through a reader thread that may not have sent
                // them yet. Read until that thread sees the pipe close,
                // rather than taking whatever happens to have arrived.
                let stderr = drain_until_closed(&candidate.stderr, Duration::from_secs(10));
                assert!(
                    stderr.iter().any(|line| line.contains("EAGAIN")),
                    "restart failed for another reason: {stderr:?}"
                );
                assert!(
                    std::time::Instant::now() < deadline,
                    "the killed process's lease never expired: {stderr:?}"
                );
                drop(candidate);
                thread::sleep(Duration::from_millis(250));
            }
        }
    };
    for (path, body) in [
        // Every write that was answered 200 is there, whole.
        ("/v1/drives/durable/fs/replaced", &second),
        ("/v1/drives/durable/fs/created", &first),
        // The write that was not answered left the previous content alone.
        ("/v1/drives/durable/fs/interrupted", &first),
    ] {
        let response = request_when_not_busy(address, "GET", path, token, &[]);
        assert_eq!(
            response.status,
            200,
            "{path}: {}",
            String::from_utf8_lossy(&response.body)
        );
        assert!(
            response.body == **body,
            "{path}: {} bytes",
            response.body.len()
        );
    }
    let absent = request(
        address,
        "GET",
        "/v1/drives/durable/fs/never-created",
        token,
        &[],
    );
    assert_eq!(absent.status, 404);
    let listing = request(address, "GET", "/v1/drives/durable/entries/", token, &[]);
    assert_eq!(listing.status, 200);
    let listing: serde_json::Value = serde_json::from_slice(&listing.body).expect("listing");
    let mut names: Vec<_> = listing
        .as_array()
        .expect("entries")
        .iter()
        .map(|entry| entry["name"].as_str().expect("name").to_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["created", "interrupted", "replaced"]);
}

#[cfg(unix)]
#[test]
fn a_stop_that_runs_out_of_drain_time_still_releases_the_writer_lease() {
    stop_out_of_drain_time_releases_the_writer_lease(false);
}

#[cfg(unix)]
#[test]
fn a_stop_with_sessions_that_runs_out_of_drain_time_still_releases_the_writer_lease() {
    stop_out_of_drain_time_releases_the_writer_lease(true);
}

#[cfg(unix)]
fn stop_out_of_drain_time_releases_the_writer_lease(remote_sessions: bool) {
    let root = temporary_root();
    // A lease long enough that a process which exits without releasing it
    // keeps every other owner out for the rest of this test.
    let lease_ttl_ms = 120_000;
    let http = serde_json::json!({
        "max_request_bytes": 4096,
        "drain_timeout_ms": 300,
        "request_timeout_ms": 60_000,
        "remote_sessions": remote_sessions
    });
    let first_config = write_sqlite_split_config(
        &root,
        "first.json",
        "http-first-owner",
        lease_ttl_ms,
        http.clone(),
    );
    let second_config = write_sqlite_split_config(
        &root,
        "second.json",
        "http-second-owner",
        lease_ttl_ms,
        http,
    );

    let mut first = HttpChild::start(&first_config, root.clone());
    let (address, _ready) = first.ready();
    let token = "splitstore-test-token-for-sessions";
    let kept = request(
        address,
        "PUT",
        "/v1/drives/durable/fs/kept",
        token,
        b"kept bytes",
    );
    assert_eq!(kept.status, 200);
    // An upload in progress, which a stop answers at once, and a request
    // whose head never completes, which a graceful stop has to wait for:
    // that one outlasts the drain timeout.
    let stalled = stalled_put(address, "/v1/drives/durable/fs/kept", 4000, 100);
    let mut unfinished = TcpStream::connect_timeout(&address, Duration::from_secs(2))
        .expect("connect HTTP subprocess for an unfinished request");
    unfinished
        .write_all(b"GET /v1/drives/durable/fs/kept HTTP/1.1\r\nHost: unfinished\r\n")
        .expect("write an unfinished request head");
    // Long enough for the server to have started reading that head; a
    // connection it has read nothing from is simply closed by a stop.
    thread::sleep(Duration::from_millis(500));

    let stopping = Instant::now();
    first.signal(libc::SIGTERM);
    let status = first.wait_for_exit(Duration::from_secs(10));
    assert!(
        stopping.elapsed() < Duration::from_secs(10),
        "the stop was not bounded by the drain timeout"
    );
    // The drain failed, and the exit status says so.
    assert_eq!(status.code(), Some(1), "exit status: {status}");
    let (stdout, stderr) = first.output();
    assert!(
        !stdout.iter().any(|line| line == "http stopped"),
        "stdout={stdout:?}"
    );
    assert!(
        stderr.iter().any(|line| line.contains("timed out")),
        "stderr={stderr:?}"
    );
    drop((stalled, unfinished));

    // Another owner gets the volume at once, not after the lease expires.
    let waiting = Instant::now();
    let second = HttpChild::start(&second_config, root.clone());
    let (address, _ready) = second.ready_with_timeout(Duration::from_secs(30));
    assert!(
        waiting.elapsed() < Duration::from_millis(lease_ttl_ms / 2),
        "the second owner waited {:?} for the volume",
        waiting.elapsed()
    );
    // And finds the interrupted upload's target as it was.
    let read = request(address, "GET", "/v1/drives/durable/fs/kept", token, &[]);
    assert_eq!(read.status, 200);
    assert_eq!(read.body, b"kept bytes");
    let written = request(
        address,
        "PUT",
        "/v1/drives/durable/fs/kept",
        token,
        b"second owner",
    );
    assert_eq!(written.status, 200);
}

#[cfg(unix)]
async fn run_configured_session_case(tidb: bool, rustfs: bool, crash: bool) {
    use mount_rs_core::FsDriver;
    let root = temporary_root();
    let config = root.join("sessions.json");
    let key = format!(
        "cli-sessions-{}",
        root.file_name().unwrap().to_string_lossy()
    );
    let pool = if tidb {
        use mysql_async::prelude::Queryable;
        let url = std::env::var("MOUNT_RS_TIDB_URL").expect("isolated TiDB fixture required");
        let pool = mysql_async::Pool::from_url(&url).expect("TiDB fixture URL");
        let mut connection = pool.get_conn().await.expect("TiDB fixture connection");
        let identity: Option<(String, String)> = connection
            .query_first("SELECT tidb_version(), VERSION()")
            .await
            .expect("real TiDB identity");
        assert!(identity.is_some_and(|(a, b)| format!("{a} {b}").to_lowercase().contains("tidb")));
        drop(connection);
        Some(pool)
    } else {
        None
    };
    let metadata = if tidb {
        serde_json::json!({"kind":"tidb", "connection":{"env":"MOUNT_RS_TIDB_URL"}, "volume_key":key, "durable":false})
    } else {
        serde_json::json!({"kind":"memory"})
    };
    let blocks = if rustfs {
        assert!(tidb, "RustFS restart coverage requires persistent metadata");
        let required = |name: &str| std::env::var(name).expect("isolated RustFS fixture required");
        assert!(std::path::Path::new(&required("RUSTFS_RUN_DIR")).is_dir());
        let endpoint = required("R2_ENDPOINT");
        assert!(endpoint.starts_with("http://127.0.0.1:"));
        serde_json::json!({
            "kind":"r2", "endpoint":endpoint, "bucket":required("R2_BUCKET"),
            "prefix":format!("{}/{}", required("RUSTFS_COMBO_PREFIX"), key),
            "access_key_id":{"env":"R2_ACCESS_KEY_ID"},
            "secret_access_key":{"env":"R2_SECRET_ACCESS_KEY"}, "durable":false
        })
    } else if tidb {
        fs::create_dir(root.join("blocks")).expect("create isolated local block directory");
        serde_json::json!({"kind":"local", "path":root.join("blocks")})
    } else {
        serde_json::json!({"kind":"memory"})
    };
    let timeout = Duration::from_secs(if tidb { 30 } else { 2 });
    fs::write(
        &config,
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "http": {
                "remote_sessions": true,
            "max_request_bytes": 512,
                "drives": [{
                    "id": "volume", "token": {"env": "MOUNT_RS_HTTP_SESSION_TOKEN"},
                    "driver": {"kind": "splitstore", "storage": {
                        "metadata": metadata, "blocks": blocks,
                        "verify_backing_blocks": tidb,
                        "chunk_size_bytes": 4096,
                        "lease_ttl_ms": if crash { 10000 } else { 240000 },
                        "read_lease_cache_window_ms": if crash { 0 } else { 60000 }
                    }}
                }]
            }
        }))
        .unwrap(),
    )
    .unwrap();
    if let Some(pool) = pool.as_ref().filter(|_| !crash) {
        use mysql_async::prelude::Queryable;
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
        let mut occupied_port = base.clone();
        occupied_port["http"]["host"] = "127.0.0.1".into();
        occupied_port["http"]["port"] = occupied.local_addr().unwrap().port().into();
        let mut two_drives = base;
        let mut missing = two_drives["http"]["drives"][0].clone();
        missing["id"] = "missing-block-store".into();
        missing["driver"]["storage"]["metadata"] = serde_json::json!({"kind":"memory"});
        missing["driver"]["storage"]["blocks"] = serde_json::json!({
            "kind":"local", "path":root.join("unprovisioned")
        });
        two_drives["http"]["drives"]
            .as_array_mut()
            .unwrap()
            .push(missing);
        let mut previous_fence = 0;
        for (scenario, unavailable) in [
            ("later-volume", two_drives),
            ("occupied-port", occupied_port),
        ] {
            let path = root.join(format!("{scenario}.json"));
            fs::write(&path, serde_json::to_vec(&unavailable).unwrap()).unwrap();
            let mut failed = HttpChild::start(&path, temporary_root());
            assert!(!failed.wait_for_exit(timeout).success());
            let (stdout, stderr) = failed.output();
            assert!(!stdout.iter().any(|line| line.contains("http listening")));
            if scenario == "later-volume" {
                assert!(stderr.join(" ").contains("open local blocks"), "{stderr:?}");
            }
            let (released, fence): (i64, i64) = pool
                .get_conn()
                .await
                .unwrap()
                .exec_first(
                    "SELECT owner IS NULL, fence FROM mount_rs_tidb_metadata WHERE volume_key=?",
                    (&key,),
                )
                .await
                .unwrap()
                .expect("first drive was initialized");
            assert_eq!(released, 1, "{scenario} retained writer lease");
            assert!(
                fence > previous_fence,
                "{scenario} never acquired a new lease"
            );
            previous_fence = fence;
        }
        // Hold the second volume's row so the signal arrives after the first lease
        // is visible but before startup can finish opening both volumes.
        let mut blocked: serde_json::Value =
            serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
        let first_key = format!("{key}-startup");
        let mut first_drive = blocked["http"]["drives"][0].clone();
        first_drive["id"] = "first".into();
        first_drive["driver"]["storage"]["metadata"]["volume_key"] = first_key.clone().into();
        first_drive["driver"]["storage"]["blocks"] = serde_json::json!({"kind":"memory"});
        blocked["http"]["drives"]
            .as_array_mut()
            .unwrap()
            .insert(0, first_drive);
        let path = root.join("interrupted-startup.json");
        fs::write(&path, serde_json::to_vec(&blocked).unwrap()).unwrap();
        let mut lock = pool.get_conn().await.unwrap();
        lock.query_drop("BEGIN PESSIMISTIC").await.unwrap();
        lock.exec_drop(
            "SELECT fence FROM mount_rs_tidb_metadata WHERE volume_key=? FOR UPDATE",
            (&key,),
        )
        .await
        .unwrap();
        let mut starting = HttpChild::start(&path, temporary_root());
        let mut observer = pool.get_conn().await.unwrap();
        let deadline = Instant::now() + timeout;
        loop {
            let owned: Option<i64> = observer
                .exec_first(
                    "SELECT owner IS NOT NULL FROM mount_rs_tidb_metadata WHERE volume_key=?",
                    (&first_key,),
                )
                .await
                .unwrap();
            if owned == Some(1) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "first startup lease was never acquired"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        starting.signal(libc::SIGTERM);
        lock.query_drop("ROLLBACK").await.unwrap();
        assert!(!starting.wait_for_exit(timeout).success());
        let (stdout, stderr) = starting.output();
        assert!(!stdout.iter().any(|line| line.contains("http listening")));
        assert!(
            stderr
                .iter()
                .any(|line| line.contains("shutdown signal during HTTP startup")),
            "{stderr:?}"
        );
        let released: Option<i64> = observer.exec_first("SELECT COUNT(*) FROM mount_rs_tidb_metadata WHERE volume_key IN (?,?) AND owner IS NULL", (&first_key, &key)).await.unwrap();
        assert_eq!(released, Some(2));
        observer
            .exec_drop(
                "DELETE FROM mount_rs_tidb_metadata WHERE volume_key=?",
                (&first_key,),
            )
            .await
            .unwrap();
        // Restrict only the new server process. The parent keeps its normal socket budget.
        let mut limited = Command::new("sh");
        limited.args([
            "-c",
            r#"ulimit -n 64 && exec "$@""#,
            "limited-mount",
            env!("CARGO_BIN_EXE_mount-rs"),
        ]);
        let mut exhausted = HttpChild::start_command(limited, &config, temporary_root());
        let (address, _) = exhausted.ready_with_timeout(timeout);
        let mut sockets = Vec::new();
        for _ in 0..80 {
            match std::net::TcpStream::connect_timeout(&address, Duration::from_millis(100)) {
                Ok(socket) => sockets.push(socket),
                Err(_) => break,
            }
        }
        // A full listen backlog is not evidence of a failed accept. Wait for
        // the listener to report the descriptor limit before freeing sockets.
        let deadline = Instant::now() + timeout;
        loop {
            let line = exhausted
                .stderr
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("limited listener did not report an accept failure");
            if let Ok(record) = serde_json::from_str::<serde_json::Value>(&line)
                && record["event"] == "http_accept_failed"
            {
                assert!(record["total"].as_u64().unwrap() > 0);
                break;
            }
        }
        drop(sockets);
        // The listener retries transient failures without dropping the drive.
        assert_eq!(request(address, "GET", "/healthz", "", &[]).status, 200);
        exhausted.signal(libc::SIGTERM);
        assert!(exhausted.wait_for_exit(timeout).success());
        let (released, fence): (i64, i64) = pool
            .get_conn()
            .await
            .unwrap()
            .exec_first(
                "SELECT owner IS NULL, fence FROM mount_rs_tidb_metadata WHERE volume_key=?",
                (&key,),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            released, 1,
            "shutdown after accept recovery retained writer lease"
        );
        assert!(fence > previous_fence);
    }
    let check_failed_put = tidb && !rustfs && !crash;
    if check_failed_put {
        fs::create_dir(root.join("cache")).unwrap();
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
        let storage = &mut value["http"]["drives"][0]["driver"]["storage"];
        storage["block_cache"] = serde_json::json!({"max_bytes": 65536, "max_entries": 128});
        storage["disk_cache"] = serde_json::json!({
            "root": root.join("cache"), "scope": key, "max_bytes": 65536, "max_entries": 128
        });
        fs::write(&config, serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let mut child = HttpChild::start(&config, root);
    let (address, _) = child.ready_with_timeout(Duration::from_secs(if tidb { 30 } else { 5 }));
    let endpoint = format!("http://{address}");
    let token = "session-token-01234567890123456789";
    assert!(
        mount_rs_remote::RemoteFs::connect(&endpoint, "volume", &"x".repeat(32), timeout)
            .await
            .is_err()
    );
    let first = mount_rs_remote::RemoteFs::connect(&endpoint, "volume", token, timeout)
        .await
        .unwrap();
    let second = mount_rs_remote::RemoteFs::connect(&endpoint, "volume", token, timeout)
        .await
        .unwrap();
    let writer = first.open("/shared", "w+", 0o600).await.unwrap();
    writer.write(b"shared bytes", Some(0)).await.unwrap();
    let reader = second.open("/shared", "r", 0).await.unwrap();
    let mut bytes = [0; 12];
    assert_eq!(reader.read(&mut bytes, Some(0)).await.unwrap(), 12);
    assert_eq!(&bytes, b"shared bytes");
    let second_writer = second.open("/shared", "r+", 0).await.unwrap();
    second_writer.write(b"files", Some(7)).await.unwrap();
    assert_eq!(writer.read(&mut bytes, Some(0)).await.unwrap(), 12);
    assert_eq!(&bytes, b"shared files");
    // Both writes modify different bytes of one immutable backing chunk.
    // Losing either read-modify-write must be visible to both open sessions.
    let (left, right) = tokio::join!(
        writer.write(b"A", Some(1)),
        second_writer.write(b"B", Some(2))
    );
    assert_eq!(left.unwrap(), 1);
    assert_eq!(right.unwrap(), 1);
    for handle in [&reader, &writer] {
        assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), 12);
        assert_eq!(&bytes, b"sABred files");
    }
    let bounded = first.open("/bounded", "w+", 0o600).await.unwrap();
    let payload = vec![42; 1024];
    assert_eq!(bounded.write(&payload, Some(0)).await.unwrap(), 512);
    assert_eq!(
        bounded.write(&payload[512..], Some(512)).await.unwrap(),
        512
    );
    let mut received = vec![0; 1024];
    assert_eq!(bounded.read(&mut received, Some(0)).await.unwrap(), 512);
    assert_eq!(&received[..512], &payload[..512]);
    assert_eq!(bounded.stat().await.unwrap().size, 1024);
    if check_failed_put {
        use mysql_async::prelude::Queryable;
        let mut observer = pool.as_ref().unwrap().get_conn().await.unwrap();
        let revision_sql = "SELECT revision FROM mount_rs_tidb_metadata WHERE volume_key=?";
        let before: u64 = observer
            .exec_first(revision_sql, (&key,))
            .await
            .unwrap()
            .unwrap();
        let blocks = child.root.join("blocks");
        let offline = child.root.join("offline-blocks");
        fs::rename(&blocks, &offline).unwrap();
        // Append beyond EOF: the attempted write changes length as well as data.
        let rejected = second_writer.write(b"uncommitted", Some(4096)).await;
        fs::rename(&offline, &blocks).unwrap();
        assert!(rejected.is_err());
        let after: u64 = observer
            .exec_first(revision_sql, (&key,))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after, before, "failed authoritative put published metadata");
        assert_eq!(writer.stat().await.unwrap().size, 12);
        assert_eq!(writer.read(&mut bytes, Some(0)).await.unwrap(), 12);
        assert_eq!(&bytes, b"sABred files");
        assert_eq!(writer.read(&mut bytes, Some(4096)).await.unwrap(), 0);
    }
    // Leave sessions and handles open in both shutdown modes.
    let mut crashed_fence = None;
    if crash {
        use mysql_async::prelude::Queryable;
        assert!(tidb);
        assert!(!child.kill_owned().success());
        assert_listener_closed(address);
        let mut connection = pool.as_ref().unwrap().get_conn().await.unwrap();
        let sql = "SELECT owner, fence, expires, CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS SIGNED) FROM mount_rs_tidb_metadata WHERE volume_key=?";
        let (owner, fence, expires, now): (Option<String>, i64, i64, i64) =
            connection.exec_first(sql, (&key,)).await.unwrap().unwrap();
        assert!(
            owner.is_some() && expires > now,
            "crash must retain a live lease"
        );
        crashed_fence = Some(fence);
        // This child's cleanup root is separate: its rejected startup must not
        // remove the crashed owner's configuration or local blocks.
        let mut rejected = HttpChild::start(&config, temporary_root());
        assert!(!rejected.wait_for_exit(Duration::from_secs(5)).success());
        let (_, stderr) = rejected.output();
        assert!(
            stderr
                .iter()
                .any(|line| line.contains("EAGAIN") && line.contains("TiDB acquire writer")),
            "expected owner admission rejection: {stderr:?}"
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let (_, current_fence, expires, now): (Option<String>, i64, i64, i64) =
                connection.exec_first(sql, (&key,)).await.unwrap().unwrap();
            assert_eq!(current_fence, fence);
            if expires <= now {
                break;
            }
            assert!(Instant::now() < deadline, "crashed lease did not expire");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    } else {
        child.signal(libc::SIGTERM);
        assert!(child.wait_for_exit(Duration::from_secs(30)).success());
        let (stdout, stderr) = child.output();
        assert!(
            stdout.iter().any(|line| line == "http stopped"),
            "{stdout:?} {stderr:?}"
        );
    }
    if let Some(pool) = pool {
        use mysql_async::prelude::Queryable;
        if !rustfs && !crash {
            // Replace each nonempty block in this isolated store so the test does
            // not depend on extent layout or on which old chunks await GC.
            let mut originals = Vec::new();
            for entry in fs::read_dir(child.root.join("blocks")).unwrap() {
                let path = entry.unwrap().path();
                let bytes = fs::read(&path).unwrap();
                if !bytes.is_empty() {
                    let mut damaged = bytes.clone();
                    damaged[0] ^= 1;
                    fs::write(&path, damaged).unwrap();
                    originals.push((path, bytes));
                }
            }
            assert!(!originals.is_empty());
            let mut rejected = HttpChild::start(&config, temporary_root());
            assert!(!rejected.wait_for_exit(timeout).success());
            let (stdout, stderr) = rejected.output();
            assert!(!stdout.iter().any(|line| line.contains("http listening")));
            assert!(
                stderr
                    .join(" ")
                    .contains("local block content hash mismatch"),
                "{stderr:?}"
            );
            for (path, bytes) in originals {
                fs::write(path, bytes).unwrap();
            }
        }
        let mut reopened = HttpChild::start(&config, child.root.clone());
        let (address, _) = reopened.ready_with_timeout(Duration::from_secs(30));
        if let Some(old_fence) = crashed_fence {
            let mut connection = pool.get_conn().await.unwrap();
            let new_fence: i64 = connection
                .exec_first(
                    "SELECT fence FROM mount_rs_tidb_metadata WHERE volume_key=?",
                    (&key,),
                )
                .await
                .unwrap()
                .unwrap();
            assert!(new_fence > old_fence);
        }
        let remote = mount_rs_remote::RemoteFs::connect(
            &format!("http://{address}"),
            "volume",
            token,
            timeout,
        )
        .await
        .unwrap();
        let file = remote.open("/shared", "r", 0).await.unwrap();
        assert_eq!(file.stat().await.unwrap().size, 12);
        let mut bytes = [0; 12];
        assert_eq!(file.read(&mut bytes, Some(0)).await.unwrap(), 12);
        assert_eq!(&bytes, b"sABred files");
        file.close().await.unwrap();
        remote.shutdown().await.unwrap();
        reopened.signal(libc::SIGINT);
        assert!(reopened.wait_for_exit(Duration::from_secs(30)).success());
        let mut connection = pool.get_conn().await.unwrap();
        connection
            .exec_drop(
                "DELETE FROM mount_rs_tidb_metadata WHERE volume_key=?",
                (&key,),
            )
            .await
            .unwrap();
        drop(connection);
        pool.disconnect().await.unwrap();
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_clients_use_configured_sessions_and_shutdown_drains_open_handles() {
    run_configured_session_case(false, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated MOUNT_RS_TIDB_URL with actual TiDB"]
async fn tidb_remote_sessions_reopen_local_blocks_after_server_shutdown() {
    run_configured_session_case(true, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated actual TiDB and RustFS fixtures"]
async fn tidb_remote_sessions_reopen_rustfs_blocks_after_server_shutdown() {
    run_configured_session_case(true, true, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated actual TiDB; waits for crashed owner lease expiry"]
async fn tidb_remote_sessions_recover_after_process_kill_and_lease_expiry() {
    run_configured_session_case(true, false, true).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated actual TiDB and RustFS; waits for crashed owner lease expiry"]
async fn tidb_remote_sessions_recover_rustfs_after_process_kill_and_lease_expiry() {
    run_configured_session_case(true, true, true).await;
}

/// A drive whose storage has stopped answering: the test holds SQLite's
/// write lock on the metadata database, so the lease release at shutdown
/// waits (for SQLite's five-second busy timeout, far beyond the bound set
/// here).
#[cfg(unix)]
#[test]
fn a_drive_that_cannot_shut_down_in_time_ends_the_process_with_a_failure() {
    let root = temporary_root();
    let lease_ttl_ms = 120_000;
    let http = serde_json::json!({
        "drain_timeout_ms": 1000,
        "drive_shutdown_timeout_ms": 300
    });
    let config = write_sqlite_split_config(
        &root,
        "stuck.json",
        "http-stuck-owner",
        lease_ttl_ms,
        http.clone(),
    );
    let successor_config = write_sqlite_split_config(
        &root,
        "successor.json",
        "http-successor-owner",
        lease_ttl_ms,
        http,
    );
    let mut child = HttpChild::start(&config, root.clone());
    let (address, _ready) = child.ready();
    let token = "splitstore-test-token-for-sessions";
    let kept = request(
        address,
        "PUT",
        "/v1/drives/durable/fs/kept",
        token,
        b"acknowledged before the stop",
    );
    assert_eq!(kept.status, 200);

    let blocker = rusqlite::Connection::open(root.join("metadata.db")).expect("open metadata");
    blocker
        .execute_batch("BEGIN IMMEDIATE")
        .expect("take the metadata write lock");

    let stopping = Instant::now();
    child.signal(libc::SIGTERM);
    let status = child.wait_for_exit(Duration::from_secs(10));
    let took = stopping.elapsed();
    // Bounded by the configured limit, not by how long the storage takes
    // to give up: the blocked release alone would have waited five seconds.
    assert!(took < Duration::from_secs(4), "the stop took {took:?}");
    assert_eq!(status.code(), Some(1), "exit status: {status}");
    let (stdout, stderr) = child.output();
    assert!(
        !stdout.iter().any(|line| line == "http stopped"),
        "a shutdown that did not finish was reported as clean: stdout={stdout:?}"
    );
    assert!(
        stderr.iter().any(|line| line
            .contains("drive shutdown timed out after 300 ms: drive 'durable' did not finish")),
        "stderr={stderr:?}"
    );
    blocker.execute_batch("ROLLBACK").expect("release the lock");
    drop(blocker);

    // Nothing was claimed that did not happen: the lease was not released,
    // so a successor is kept out until it expires...
    let mut successor = HttpChild::start(&successor_config, root.clone());
    let status = successor.wait_for_exit(Duration::from_secs(30));
    assert_eq!(status.code(), Some(1), "exit status: {status}");
    let (_stdout, stderr) = successor.output();
    assert!(
        stderr.iter().any(|line| line.contains("EAGAIN")),
        "stderr={stderr:?}"
    );
    // ...and the acknowledged upload is in the store, untouched.
    let metadata = rusqlite::Connection::open(root.join("metadata.db")).expect("open metadata");
    let integrity: String = metadata
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity check");
    assert_eq!(integrity, "ok");
}

#[test]
fn idle_ram_cache_releases_blocks_and_the_next_read_refills_it() {
    let root = temporary_root();
    let path = write_http_config(&root);
    let mut config: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let drive = config["http"]["drives"][2].take();
    config["http"]["drives"] = serde_json::json!([drive]);
    config["http"]["cache_report_interval_seconds"] = 1.into();
    config["http"]["block_cache_idle_seconds"] = 1.into();
    config["http"]["drives"][0]["driver"]["storage"]["block_cache"] =
        serde_json::json!({"max_bytes":4096,"max_entries":8});
    fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let child = HttpChild::start(&path, root);
    let (address, _) = child.ready();
    let path = "/v1/drives/splitstore/fs/idle";
    let token = "splitstore-test-token-for-sessions";
    let put = request(address, "PUT", path, token, b"keep me");
    assert!((200..300).contains(&put.status));
    let read = || assert_eq!(request(address, "GET", path, token, &[]).body, b"keep me");
    read();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let r = child.cache_report("splitstore", deadline);
        if r["ram"]["hits"].as_u64().unwrap() > 0 && r["ram"]["resident_entries"] == 0 {
            assert_eq!(r["ram"]["resident_bytes"], 0);
            assert_eq!(r["ram"]["backing_gets_completed"], 0);
            break;
        }
    }
    read();
    read();
    loop {
        let r = child.cache_report("splitstore", deadline);
        if r["ram"]["backing_gets_completed"] == 1 {
            assert_eq!(r["ram"]["backing_read_bytes"], 7);
            assert!(r["ram"]["hits"].as_u64().unwrap() >= 2);
            break;
        }
    }
}

#[test]
// The disk cache needs directory synchronization, which it only has on Unix;
// elsewhere it refuses to open and the CLI exits before it is ready.
#[cfg_attr(
    not(unix),
    ignore = "the disk cache is supported on Unix only (ENOTSUP elsewhere)"
)]
fn cache_report_exposes_per_drive_read_tiers() {
    let root = temporary_root();
    let path = write_http_config(&root);
    let mut config: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    fs::create_dir(root.join("cache")).unwrap();
    let drive = config["http"]["drives"][2].take();
    config["http"]["drives"] = serde_json::json!([drive]);
    config["http"]["cache_report_interval_seconds"] = 1.into();
    let storage = &mut config["http"]["drives"][0]["driver"]["storage"];
    storage["block_cache"] = serde_json::json!({"max_bytes": 4096, "max_entries": 8});
    storage["disk_cache"] = serde_json::json!({
        "root":"cache", "scope":"cache-report-test", "max_bytes":4096, "max_entries":8
    });
    fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let child = HttpChild::start(&path, root);
    let (address, _) = child.ready();
    let target = "/v1/drives/splitstore/fs/report";
    let token = "splitstore-test-token-for-sessions";
    let put = request(address, "PUT", target, token, b"cache report");
    assert!((200..300).contains(&put.status));
    assert_eq!(
        request(address, "GET", target, token, &[]).body,
        b"cache report"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let report = child.cache_report("splitstore", deadline);
        if report["ram"]["hits"].as_u64().unwrap_or(0) == 0 {
            continue;
        }
        for counter in [
            "backing_gets_completed",
            "backing_gets_failed",
            "backing_read_bytes",
            "backing_get_nanoseconds",
        ] {
            assert_eq!(report["ram"][counter], 0, "{counter}");
        }
        assert_eq!(report["disk"]["hybrid"], true);
        assert_eq!(report["disk"]["misses"], 0);
        assert_eq!(report["disk"]["disabled"], false);
        assert!(report["disk"]["resident_entries"].as_u64().unwrap() > 0);
        break;
    }
}

#[cfg(unix)]
#[test]
fn hybrid_disk_hit_after_http_restart_populates_the_hot_tier() {
    let root = temporary_root();
    fs::create_dir(root.join("cache")).unwrap();
    let path = write_sqlite_split_config(
        &root,
        "hybrid.json",
        "hybrid-restart",
        30_000,
        serde_json::json!({
            "cache_report_interval_seconds": 1,
            "disk_cache_budget": {"workers": 4, "fill_copies": 4, "hot_bytes": 8192}
        }),
    );
    let mut config: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let storage = &mut config["http"]["drives"][0]["driver"]["storage"];
    storage["chunk_size_bytes"] = 4096.into();
    storage["disk_cache"] = serde_json::json!({
        "root": "cache", "scope": "private", "max_bytes": 65536, "max_entries": 8
    });
    fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();

    let target = "/v1/drives/durable/fs/block";
    let token = "splitstore-test-token-for-sessions";
    let data = [0x5a; 4096];
    let mut writer = HttpChild::start(&path, root.clone());
    let (address, _) = writer.ready();
    let put = request_when_not_busy(address, "PUT", target, token, &data);
    assert_eq!(put.status, 200);
    writer.signal(libc::SIGTERM);
    assert!(writer.wait_for_exit(Duration::from_secs(30)).success());
    assert!(
        fs::read_dir(root.join("cache")).unwrap().any(|entry| entry
            .unwrap()
            .path()
            .join("blocks.sqlite")
            .is_file())
    );

    // A new process has no hot entries. A backing read here would hide a
    // lost cache fill, so check the counters as well as the response bytes.
    let mut reader = HttpChild::start(&path, root);
    let (address, _) = reader.ready();
    for _ in 0..2 {
        let get = request_when_not_busy(address, "GET", target, token, &[]);
        assert_eq!(get.status, 200);
        assert_eq!(get.body, data);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let report = reader.cache_report("durable", deadline);
        let disk = &report["disk"];
        assert_eq!(disk["hybrid"], true);
        assert_eq!(disk["disabled"], false);
        assert_eq!(disk["io_failures"], 0);
        assert_eq!(disk["corruptions"], 0);
        assert_eq!(disk["misses"], 0);
        let hits = disk["hits"].as_u64().unwrap();
        if hits >= 2 {
            let hot = disk["hot_hits"].as_u64().unwrap();
            assert!(hot > 0 && hot < hits, "expected disk and hot hits: {disk}");
            break;
        }
    }
    reader.signal(libc::SIGTERM);
    assert!(reader.wait_for_exit(Duration::from_secs(30)).success());
}
