//! Versioned, side-effect-free CLI configuration.
//!
//! The config parser deliberately uses serde_json::Value instead of derive
//! support. That keeps the CLI's direct dependency surface small while still
//! allowing every object in the public schema to reject unknown fields.

use std::collections::BTreeSet;
use std::fmt::{self, Display, Formatter};
use std::fs;
use std::hash::{BuildHasher, RandomState};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use mount_rs_sdk::{AtimePolicy, BlockCacheOptions, DiskCacheOptions, SplitRuntimeOptions};
use serde_json::{Map, Value};

use crate::parser::{CliOptions, CliOverrides, DriverChoice, TransportChoice};

pub const CONFIG_VERSION: u64 = 1;
pub const DEFAULT_CHUNK_SIZE_BYTES: usize = 64 * 1024;
const DEFAULT_HTTP_HOST: &str = "127.0.0.1";
const DEFAULT_HTTP_PORT: u16 = 0;
const DEFAULT_HTTP_MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_HTTP_MAX_UPLOAD_BYTES: u64 = 5 * 1024 * 1024 * 1024;
const DEFAULT_HTTP_MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_HTTP_MAX_DIRECTORY_ENTRIES: usize = 100_000;
const DEFAULT_HTTP_READ_CHUNK_BYTES: usize = 64 * 1024;
// Longer than the request timeout: a graceful stop lets every accepted
// request finish or time out by itself before anything is aborted.
const DEFAULT_HTTP_DRAIN_TIMEOUT_MS: u64 = 35_000;
/// Long enough for a healthy drive to flush and release its lease many
/// times over; short enough that a stuck one does not outlast a supervisor's
/// stop timeout by much.
const DEFAULT_HTTP_DRIVE_SHUTDOWN_TIMEOUT_MS: u64 = 30_000;
// Upload memory budget, as a multiple of `max_request_bytes`.
const DEFAULT_HTTP_BUFFERED_UPLOAD_REQUESTS: usize = 4;
const DEFAULT_HTTP_MAX_CONNECTIONS: usize = 256;
pub(crate) const DEFAULT_SQLITE_WORKERS: usize = 8;
// On the Linux HTTP load test eight concurrent database jobs left most
// drives waiting for unrelated syncs. With 64 the tested WAL workload
// peaked at both 256 and 1,000 drives. Keep the smaller pool elsewhere.
// The runtime caps this at the number of configured databases.
const DEFAULT_HTTP_SQLITE_WORKERS: usize = if cfg!(target_os = "linux") {
    64
} else {
    DEFAULT_SQLITE_WORKERS
};
const DEFAULT_HTTP_REQUEST_TIMEOUT_MS: u64 = 30_000;

/// Generate a process-and-instance-specific owner for writer fencing. A
/// constant or PID-only default would let a restarted process, or a later
/// process after PID reuse, impersonate an older writer. `RandomState` is the
/// standard library's OS-seeded hash-key source; two independent 64-bit
/// outputs provide a compact process nonce without another dependency.
pub fn unique_default_owner() -> String {
    static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
    static PROCESS_NONCE: OnceLock<String> = OnceLock::new();
    let instance = NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed);
    let nonce = PROCESS_NONCE.get_or_init(process_nonce);
    format!("mount-rs-cli-{nonce}-{instance}")
}

fn process_nonce() -> String {
    let first = RandomState::new();
    let second = RandomState::new();
    let first_hash = first.hash_one("mount-rs-cli-process");
    let second_hash = second.hash_one("mount-rs-cli-process");
    // Hashing a fixed marker is intentional: the entropy comes from the
    // independent OS-seeded RandomState keys, not from a predictable PID or
    // wall-clock value.
    format!("{:016x}{:016x}", first_hash, second_hash)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvReference {
    pub name: String,
}

#[derive(Clone, PartialEq, Eq)]
pub enum StorageProvider {
    Memory,
    Local {
        path: PathBuf,
    },
    LocalJournal {
        directory: PathBuf,
        block_max_bytes: Option<u64>,
        reuse_after_bytes: Option<u64>,
        paired_checkpoints: bool,
        expected_volume_id: Option<[u8; 16]>,
    },
    Sqlite {
        path: PathBuf,
    },
    Pglite {
        connection: EnvReference,
        volume_key: String,
        durable: bool,
    },
    Tidb {
        connection: EnvReference,
        volume_key: String,
        durable: bool,
    },
    FoundationDb {
        cluster_file: PathBuf,
        volume_key: String,
        durable: bool,
        lease_authority: mount_rs_sdk::FoundationDbLeaseAuthority,
    },
    R2 {
        endpoint: String,
        bucket: String,
        prefix: String,
        access_key_id: EnvReference,
        secret_access_key: EnvReference,
        durable: bool,
    },
    RustFs {
        endpoint: String,
        bucket: String,
        region: String,
        prefix: String,
        access_key_id: EnvReference,
        secret_access_key: EnvReference,
        durable: bool,
    },
    AwsS3 {
        bucket: String,
        region: String,
        prefix: String,
        durable: bool,
    },
}

impl fmt::Debug for StorageProvider {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Memory => formatter.write_str("Memory"),
            Self::Local { path } => formatter.debug_struct("Local").field("path", path).finish(),
            Self::LocalJournal {
                directory,
                block_max_bytes,
                reuse_after_bytes,
                paired_checkpoints,
                expected_volume_id,
            } => formatter
                .debug_struct("LocalJournal")
                .field("directory", directory)
                .field("block_max_bytes", block_max_bytes)
                .field("reuse_after_bytes", reuse_after_bytes)
                .field("paired_checkpoints", paired_checkpoints)
                .field("identity_required", &expected_volume_id.is_some())
                .finish(),
            Self::Sqlite { path } => formatter
                .debug_struct("Sqlite")
                .field("path", path)
                .finish(),
            Self::Pglite {
                connection,
                volume_key,
                durable,
            } => formatter
                .debug_struct("Pglite")
                .field("connection", connection)
                .field("volume_key", volume_key)
                .field("durable", durable)
                .finish(),
            Self::Tidb {
                connection,
                volume_key,
                durable,
            } => formatter
                .debug_struct("Tidb")
                .field("connection", connection)
                .field("volume_key", volume_key)
                .field("durable", durable)
                .finish(),
            Self::FoundationDb {
                cluster_file,
                volume_key,
                durable,
                lease_authority,
            } => formatter
                .debug_struct("FoundationDb")
                .field("cluster_file", cluster_file)
                .field("volume_key", volume_key)
                .field("durable", durable)
                .field("lease_authority", lease_authority)
                .finish(),
            Self::R2 {
                endpoint,
                bucket,
                prefix,
                access_key_id,
                secret_access_key,
                durable,
            } => formatter
                .debug_struct("R2")
                .field("endpoint", endpoint)
                .field("bucket", bucket)
                .field("prefix", prefix)
                .field("access_key_id", access_key_id)
                .field("secret_access_key", secret_access_key)
                .field("durable", durable)
                .finish(),
            Self::RustFs {
                endpoint,
                bucket,
                region,
                prefix,
                access_key_id,
                secret_access_key,
                durable,
            } => formatter
                .debug_struct("RustFs")
                .field("endpoint", &rustfs_debug_endpoint_authority(endpoint))
                .field("bucket", bucket)
                .field("region", region)
                .field("prefix", prefix)
                .field("access_key_id", access_key_id)
                .field("secret_access_key", secret_access_key)
                .field("durable", durable)
                .finish(),
            Self::AwsS3 {
                bucket,
                region,
                prefix,
                durable,
            } => formatter
                .debug_struct("AwsS3")
                .field("bucket", bucket)
                .field("region", region)
                .field("prefix", prefix)
                .field("durable", durable)
                .finish(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitStorageConfig {
    pub verify_backing_blocks: bool,
    pub disk_cache: Option<DiskCacheOptions>,
    /// Auto inherits any shared HTTP layout, then detects the directory.
    pub disk_cache_layout: mount_rs_sdk::DiskCacheLayout,
    /// Owner-serving policies; present only for exclusive ownership.
    pub runtime: Option<SplitRuntimeOptions>,
    pub metadata: StorageProvider,
    pub blocks: StorageProvider,
    pub chunk_size_bytes: usize,
    pub lease_ttl_ms: Option<u64>,
    pub concurrent_writes: bool,
    pub inode_updates: bool,
    pub writeback: bool,
    pub delegated: bool,
    pub checkout_path: Option<String>,
    pub owner: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteConfig {
    pub server: String,
    pub volume: String,
    pub token: EnvReference,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfigSpec {
    pub mountpoint: Option<PathBuf>,
    pub transport: Option<TransportChoice>,
    pub quiet: Option<bool>,
    pub verbose: Option<bool>,
    pub read_only: Option<bool>,
    pub empty: Option<bool>,
    pub allow_other: Option<bool>,
    pub fuse_uncached: Option<bool>,
    pub sqlite_single_host: Option<bool>,
    pub driver: Option<DriverChoice>,
    pub root: Option<PathBuf>,
    pub database: Option<PathBuf>,
    pub blocks: Option<PathBuf>,
    /// Desired ownership of the virtual SQLite filesystem root. The JSON
    /// spelling is driver.uid/driver.gid; the internal names avoid
    /// confusing this metadata with the host process identity.
    pub root_uid: Option<u32>,
    pub root_gid: Option<u32>,
    pub storage: Option<SplitStorageConfig>,
    pub remote: Option<RemoteConfig>,
    pub(crate) http: Option<HttpServiceConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HttpServiceConfig {
    pub remote_sessions: bool,
    pub sessions: SessionLimitsConfig,
    pub forwarding: Option<ForwardingConfig>,
    pub host: String,
    /// Whether `host` may be other than loopback.
    pub allow_non_loopback: bool,
    pub port: u16,
    pub max_request_bytes: usize,
    /// Memory that uploads being received may hold in total.
    pub max_buffered_upload_bytes: usize,
    pub max_upload_bytes: u64,
    pub max_response_bytes: usize,
    pub max_directory_entries: usize,
    pub read_chunk_bytes: usize,
    pub tcp_nodelay: bool,
    pub http2_prior_knowledge: bool,
    pub drain_timeout_ms: u64,
    /// Longest the drives may take to shut down, all together.
    pub drive_shutdown_timeout_ms: u64,
    pub max_connections: usize,
    pub request_timeout_ms: u64,
    /// Write one JSON line per request to stderr.
    pub access_log: bool,
    /// How often token files are looked at for a change, in seconds; zero
    /// reloads them on SIGHUP only.
    pub token_reload_seconds: u64,
    /// Refuse a bearer token already in use by another local drive.
    pub require_distinct_tokens: bool,
    /// Reserve separate SQLite database and sidecar paths for each store.
    pub require_distinct_sqlite_files: bool,
    /// The metrics listener; none unless configured.
    pub metrics: Option<MetricsConfig>,
    pub drives: Vec<HttpDriveConfig>,
    pub sqlite_workers: usize,
    /// Maximum independent SQLite drives opened in a startup batch.
    pub sqlite_open_parallelism: usize,
    pub sqlite_wal: bool,
    pub disk_cache_budget: Option<DiskCacheBudgetConfig>,
    pub tidb_metadata_pool_limit: Option<usize>,
    pub tidb_block_pool_limit: Option<usize>,
    pub cache_report_interval_seconds: Option<u64>,
    pub block_cache_idle_seconds: Option<u64>,
}

/// Remote session limits (`http.sessions`). The defaults are the values that
/// were fixed before the limits became configurable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SessionLimitsConfig {
    /// Sessions the whole process admits, across every drive.
    pub max_sessions: usize,
    /// Sessions one drive admits.
    pub max_sessions_per_drive: usize,
    /// Open handles one session may hold.
    pub max_handles_per_session: usize,
    /// A session unused for this long is expired.
    pub idle_timeout_seconds: u64,
}

impl Default for SessionLimitsConfig {
    fn default() -> Self {
        Self {
            max_sessions: 4096,
            max_sessions_per_drive: 128,
            max_handles_per_session: 128,
            idle_timeout_seconds: 60,
        }
    }
}

/// `host:port` of one sentinel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SentinelAddress {
    /// A name or an IP address, without the brackets of an IPv6 literal.
    pub host: String,
    pub port: u16,
}

/// `http.forwarding.redis_sentinel`: a Redis primary and its replicas,
/// found through the sentinels that monitor them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RedisSentinelConfig {
    pub sentinels: Vec<SentinelAddress>,
    /// The name the sentinels monitor the primary under.
    pub service: String,
    /// TLS to the sentinels and to the Redis servers alike.
    pub tls: bool,
    /// Credentials for the Redis servers.
    pub username: Option<String>,
    pub password: Option<EnvReference>,
    /// Credentials for the sentinels, which are configured separately.
    pub sentinel_username: Option<String>,
    pub sentinel_password: Option<EnvReference>,
    pub database: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForwardingConfig {
    pub peers: PathBuf,
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    pub ca: PathBuf,
    /// The single Redis server of the registry. Exactly one of this and
    /// `redis_sentinel` is set.
    pub redis_url: Option<EnvReference>,
    /// The Redis Sentinel deployment of the registry.
    pub redis_sentinel: Option<RedisSentinelConfig>,
    /// PEM bundle that replaces the system roots for a TLS Redis server,
    /// and with Sentinel for the sentinels too.
    pub redis_ca: Option<PathBuf>,
    /// Permit an unencrypted Redis connection to another host.
    pub allow_plaintext_redis: bool,
    pub namespace: String,
    pub bind: std::net::SocketAddr,
    pub owner: bool,
    pub refresh_active_routes: bool,
    pub route_refresh_idle_ttls: u32,
    /// QUIC connections this server keeps to each peer for forwarding.
    pub peer_connections: usize,
    /// How often to look for a changed membership file; 0 turns polling off.
    pub membership_reload_seconds: u64,
    /// Most members a reload may install. `None` is the larger of 64 and
    /// the number in the file at startup.
    pub max_members: Option<usize>,
    /// Present on an owner that is a failover candidate for its drives.
    pub failover: Option<FailoverConfig>,
}

/// `http.forwarding.failover`. See `docs/serve-http-failover.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FailoverConfig {
    /// How often a standby reads the route and an owner checks its lease.
    pub poll_interval_ms: u64,
    /// Extra wait per rank before a standby tries to take a drive.
    pub takeover_stagger_ms: u64,
    /// Hand a drive back to a better-ranked candidate that has returned.
    pub fail_back: bool,
    /// How long that candidate must have ranked first without interruption.
    pub fail_back_after_seconds: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiskCacheBudgetConfig {
    pub workers: usize,
    pub fill_copies: usize,
    pub open_files: Option<usize>,
    pub segment_bytes: u64,
    pub layout: mount_rs_sdk::DiskCacheLayout,
    pub hot_bytes: usize,
    pub background_read_fills: bool,
    pub io_uring: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HttpDriveConfig {
    pub id: String,
    pub token: TokenSource,
    pub driver: ConfigSpec,
    pub sqlite_block_page_bytes: Option<usize>,
    pub sqlite_block_max_bytes: Option<u64>,
}

/// The listener that serves `GET /metrics` (`http.metrics`). It is apart
/// from the API listener and asks for no token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetricsConfig {
    pub listen: std::net::SocketAddr,
    /// Whether `listen` may be other than loopback.
    pub allow_non_loopback: bool,
}

/// Where a drive's bearer token comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TokenSource {
    /// An environment variable, read once when the server starts.
    Env(EnvReference),
    /// A file listing the current token and optionally the one before,
    /// read again while the server runs.
    File(PathBuf),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: redact_diagnostic(&message.into()),
        }
    }

    fn at(path: &str, message: impl Into<String>) -> Self {
        Self::new(format!("{path}: {}", message.into()))
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl Display for ConfigError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Parse and statically validate a config file. This function reads only the
/// JSON file; it never opens a database, resolves a credential, or probes a
/// network provider.
pub fn load_config(path: &Path) -> Result<ConfigSpec, ConfigError> {
    let source = fs::read_to_string(path).map_err(|error| {
        ConfigError::new(format!("cannot read config {}: {error}", path.display()))
    })?;
    let base = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    parse_config_str(&source, base.unwrap_or_else(|| Path::new(".")))
}

/// Parse and statically validate JSON using base_dir for relative storage
/// paths. This is public so tests can prove validation is mount-free without
/// creating temporary providers.
pub fn parse_config_str(source: &str, base_dir: &Path) -> Result<ConfigSpec, ConfigError> {
    let value: Value = serde_json::from_str(source)
        .map_err(|error| ConfigError::new(format!("invalid JSON configuration: {error}")))?;
    parse_config_value(&value, base_dir)
}

/// Resolve a parsed CLI command. Only flags that were explicitly supplied on
/// the command line override config values; parser defaults do not.
pub fn resolve_cli_options(raw: CliOptions) -> Result<CliOptions, ConfigError> {
    let Some(config_path) = raw.config.clone() else {
        validate_resolved_options(&raw)?;
        return Ok(raw);
    };

    let spec = load_config(&config_path)?;
    if spec.http.is_some() {
        return Err(ConfigError::at(
            "config.http",
            "is only valid with 'serve-http --config <path>'",
        ));
    }
    let mut resolved = spec.to_options();
    resolved.config = Some(config_path);
    apply_explicit_overrides(&mut resolved, &raw);
    resolved.overrides = raw.overrides;
    validate_resolved_options(&resolved)?;
    Ok(resolved)
}

/// The validate-config command intentionally stops at this static boundary.
pub fn validate_config_file(path: &Path) -> Result<(), ConfigError> {
    let spec = load_config(path)?;
    let options = spec.to_options();
    validate_resolved_options(&options)
}

fn parse_config_value(value: &Value, base_dir: &Path) -> Result<ConfigSpec, ConfigError> {
    let object = object(value, "config")?;
    reject_unknown(
        object,
        &[
            "version",
            "mountpoint",
            "transport",
            "quiet",
            "verbose",
            "read_only",
            "empty",
            "allow_other",
            "fuse_uncached",
            "sqlite_single_host",
            "driver",
            "http",
        ],
        "config",
    )?;

    let version = required_u64(object, "version", "config")?;
    if version != CONFIG_VERSION {
        return Err(ConfigError::at(
            "config.version",
            format!("unsupported version {version}; expected {CONFIG_VERSION}"),
        ));
    }

    let mut spec = ConfigSpec {
        mountpoint: optional_path(object, "mountpoint", "config", base_dir)?,
        transport: optional_transport(object, "transport")?,
        quiet: optional_bool(object, "quiet", "config")?,
        verbose: optional_bool(object, "verbose", "config")?,
        read_only: optional_bool(object, "read_only", "config")?,
        empty: optional_bool(object, "empty", "config")?,
        allow_other: optional_bool(object, "allow_other", "config")?,
        fuse_uncached: optional_bool(object, "fuse_uncached", "config")?,
        sqlite_single_host: optional_bool(object, "sqlite_single_host", "config")?,
        ..ConfigSpec::default()
    };

    if let Some(driver) = object.get("driver") {
        parse_driver(driver, base_dir, &mut spec, "config.driver")?;
    }
    if let Some(http) = object.get("http") {
        spec.http = Some(parse_http(http, base_dir)?);
        if has_native_fields(&spec) {
            return Err(ConfigError::at(
                "config.http",
                "cannot be combined with native mount fields",
            ));
        }
    }
    validate_spec(&spec)
}

fn parse_driver(
    value: &Value,
    base_dir: &Path,
    spec: &mut ConfigSpec,
    path: &str,
) -> Result<(), ConfigError> {
    let object = object(value, path)?;
    let kind = required_string(object, "kind", path)?;
    match kind {
        "remote" => {
            reject_unknown(
                object,
                &["kind", "server", "volume", "token", "timeout_ms"],
                path,
            )?;
            let server = required_string(object, "server", path)?.to_owned();
            let volume = required_string(object, "volume", path)?.to_owned();
            mount_rs_remote::RemoteSession::validate_endpoint(&server, &volume)
                .map_err(|_| ConfigError::at(path, "invalid remote server origin or volume"))?;
            let timeout_ms = match object.get("timeout_ms") {
                None => 30_000,
                Some(value) => value
                    .as_u64()
                    .filter(|n| (1..=300_000).contains(n))
                    .ok_or_else(|| ConfigError::at(path, "timeout_ms must be 1..300000"))?,
            };
            spec.remote = Some(RemoteConfig {
                server,
                volume,
                timeout_ms,
                token: required_env_reference(object, "token", &format!("{path}.token"))?,
            });
            spec.driver = Some(DriverChoice::Remote);
        }
        "memory" => {
            reject_unknown(object, &["kind"], path)?;
            spec.driver = Some(DriverChoice::Memory);
        }
        "host" => {
            reject_unknown(object, &["kind", "root"], path)?;
            spec.driver = Some(DriverChoice::Host);
            spec.root = Some(required_path(object, "root", path, base_dir)?);
        }
        "sqlite" => {
            reject_unknown(object, &["kind", "database", "uid", "gid"], path)?;
            spec.driver = Some(DriverChoice::Sqlite);
            spec.database = Some(required_path(object, "database", path, base_dir)?);
            spec.root_uid = optional_u32(object, "uid", path)?;
            spec.root_gid = optional_u32(object, "gid", path)?;
            if spec.root_uid.is_some() != spec.root_gid.is_some() {
                return Err(ConfigError::at(
                    path,
                    "uid and gid must be supplied together",
                ));
            }
        }
        "splitstore" => {
            spec.driver = Some(DriverChoice::SplitStore);
            if object.contains_key("storage") {
                // The structured form cannot be mixed with legacy SQLite
                // path fields or irrelevant host-driver fields.
                reject_unknown(object, &["kind", "storage"], path)?;
                spec.storage = Some(parse_storage(
                    object
                        .get("storage")
                        .ok_or_else(|| ConfigError::at(&format!("{path}.storage"), "is missing"))?,
                    base_dir,
                )?);
            } else {
                reject_unknown(object, &["kind", "database", "blocks"], path)?;
                spec.database = optional_path(object, "database", path, base_dir)?;
                spec.blocks = optional_path(object, "blocks", path, base_dir)?;
                if spec.database.is_some() != spec.blocks.is_some() {
                    return Err(ConfigError::at(
                        path,
                        "legacy splitstore database and blocks must be supplied together",
                    ));
                }
            }
        }
        _ => {
            return Err(ConfigError::at(
                &format!("{path}.kind"),
                format!("unknown driver '{kind}'"),
            ));
        }
    }
    Ok(())
}

fn parse_disk_budget(value: &Value) -> Result<DiskCacheBudgetConfig, ConfigError> {
    let path = "config.http.disk_cache_budget";
    let fields = object(value, path)?;
    reject_unknown(
        fields,
        &[
            "workers",
            "fill_copies",
            "background_read_fills",
            "open_files",
            "segment_bytes",
            "hybrid",
            "hot_bytes",
            "io_uring",
        ],
        path,
    )?;
    let limit = |name: &str| -> Result<usize, ConfigError> {
        let field = format!("{path}.{name}");
        let value = fields
            .get(name)
            .ok_or_else(|| ConfigError::at(&field, "is required"))?;
        let value = positive_usize(value, &field)?;
        if value > 512 {
            return Err(ConfigError::at(&field, "must be 1..512"));
        }
        Ok(value)
    };
    let layout = mount_rs_sdk::DiskCacheLayout::from_hybrid(optional_bool(fields, "hybrid", path)?);
    let hot_bytes = fields
        .get("hot_bytes")
        .map(|v| positive_usize(v, &format!("{path}.hot_bytes")))
        .transpose()?
        .unwrap_or(0);
    if hot_bytes > 0 && layout == mount_rs_sdk::DiskCacheLayout::Files {
        return Err(ConfigError::at(
            &format!("{path}.hot_bytes"),
            "requires hybrid mode",
        ));
    }
    Ok(DiskCacheBudgetConfig {
        layout,
        hot_bytes,
        workers: limit("workers")?,
        fill_copies: limit("fill_copies")?,
        open_files: fields
            .get("open_files")
            .map(|v| {
                v.as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| {
                        ConfigError::at(
                            &format!("{path}.open_files"),
                            "must be a non-negative integer that fits this platform",
                        )
                    })
            })
            .transpose()?,
        segment_bytes: fields
            .get("segment_bytes")
            .map(|v| positive_u64(v, &format!("{path}.segment_bytes")))
            .transpose()?
            .unwrap_or(0),
        background_read_fills: optional_bool(fields, "background_read_fills", path)?
            .unwrap_or(false),
        io_uring: optional_bool(fields, "io_uring", path)?.unwrap_or(false),
    })
}

fn validate_cache_capacity(
    value: &Value,
    drives: &[HttpDriveConfig],
    budget: Option<DiskCacheBudgetConfig>,
) -> Result<(), ConfigError> {
    let path = "config.http.cache_capacity";
    let fields = object(value, path)?;
    reject_unknown(fields, &["ram_bytes", "disk_bytes"], path)?;
    let limit = |name: &str| -> Result<u64, ConfigError> {
        fields.get(name).and_then(Value::as_u64).ok_or_else(|| {
            ConfigError::at(&format!("{path}.{name}"), "must be a non-negative integer")
        })
    };
    let ram_limit = limit("ram_bytes")?;
    let disk_limit = limit("disk_bytes")?;
    // Hot bytes are shared. Each hybrid drive has its own SQLite pager.
    let mut ram = budget.map_or(0, |config| config.hot_bytes as u64);
    let mut disk = 0u64;
    for drive in drives {
        if let Some(storage) = &drive.driver.storage {
            // Auto may open a fresh SQLite catalog. Reserve its pager even
            // when no shared budget was supplied, before touching the disk.
            let layout = match storage.disk_cache_layout {
                mount_rs_sdk::DiskCacheLayout::Auto => budget.map(|b| b.layout).unwrap_or_default(),
                explicit => explicit,
            };
            if storage.disk_cache.is_some() && layout != mount_rs_sdk::DiskCacheLayout::Files {
                ram = ram
                    .checked_add(mount_rs_sdk::DiskCacheBudget::HYBRID_PAGER_BYTES)
                    .ok_or_else(|| ConfigError::at(path, "RAM capacity overflow"))?;
            }
            let ram_bytes = storage
                .runtime
                .and_then(|runtime| runtime.block_cache)
                .map_or(0, |cache| cache.max_bytes);
            let ram_bytes = u64::try_from(ram_bytes)
                .map_err(|_| ConfigError::at(path, "RAM capacity overflow"))?;
            ram = ram
                .checked_add(ram_bytes)
                .ok_or_else(|| ConfigError::at(path, "RAM capacity overflow"))?;
            disk = disk
                .checked_add(
                    storage
                        .disk_cache
                        .as_ref()
                        .map_or(0, |cache| cache.max_bytes),
                )
                .ok_or_else(|| ConfigError::at(path, "disk capacity overflow"))?;
        }
    }
    if ram > ram_limit || disk > disk_limit {
        return Err(ConfigError::at(
            path,
            format!(
                "configured cache reservations exceed capacity: RAM {ram}/{ram_limit} bytes, disk {disk}/{disk_limit} bytes"
            ),
        ));
    }
    Ok(())
}

fn parse_http(value: &Value, base_dir: &Path) -> Result<HttpServiceConfig, ConfigError> {
    let object = object(value, "config.http")?;
    reject_unknown(
        object,
        &[
            "host",
            "allow_non_loopback",
            "port",
            "max_request_bytes",
            "max_buffered_upload_bytes",
            "max_upload_bytes",
            "max_response_bytes",
            "max_directory_entries",
            "read_chunk_bytes",
            "tcp_nodelay",
            "http2_prior_knowledge",
            "drain_timeout_ms",
            "drive_shutdown_timeout_ms",
            "max_connections",
            "request_timeout_ms",
            "access_log",
            "token_reload_seconds",
            "require_distinct_tokens",
            "require_distinct_sqlite_files",
            "require_distinct_tidb_keys",
            "metrics",
            "disk_cache_budget",
            "sqlite_workers",
            "sqlite_open_parallelism",
            "sqlite_wal",
            "tidb_metadata_pool_limit",
            "tidb_block_pool_limit",
            "cache_report_interval_seconds",
            "block_cache_idle_seconds",
            "remote_sessions",
            "sessions",
            "forwarding",
            "cache_capacity",
            "drives",
        ],
        "config.http",
    )?;
    let host = object
        .get("host")
        .map(|value| required_value_string(value, "config.http.host"))
        .transpose()?
        .unwrap_or_else(|| DEFAULT_HTTP_HOST.to_owned());
    if host.is_empty() || host.chars().any(char::is_whitespace) {
        return Err(ConfigError::at(
            "config.http.host",
            "must be non-empty and contain no whitespace",
        ));
    }
    let allow_non_loopback =
        optional_bool(object, "allow_non_loopback", "config.http")?.unwrap_or(false);
    if !allow_non_loopback && !is_loopback_http_host(&host) {
        return Err(ConfigError::at(
            "config.http.host",
            "must be a loopback host; use a TLS reverse proxy for remote clients, or set allow_non_loopback where the network to this listener is private",
        ));
    }
    let port = optional_u16(object, "port", "config.http")?.unwrap_or(DEFAULT_HTTP_PORT);
    let max_request_bytes = object
        .get("max_request_bytes")
        .map(|value| positive_usize(value, "config.http.max_request_bytes"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_MAX_REQUEST_BYTES);
    let max_buffered_upload_bytes = match object.get("max_buffered_upload_bytes") {
        Some(value) => {
            let budget = positive_usize(value, "config.http.max_buffered_upload_bytes")?;
            if budget < max_request_bytes {
                return Err(ConfigError::at(
                    "config.http.max_buffered_upload_bytes",
                    "must be at least max_request_bytes, or no upload of that size could start",
                ));
            }
            budget
        }
        None => max_request_bytes.saturating_mul(DEFAULT_HTTP_BUFFERED_UPLOAD_REQUESTS),
    };
    let max_upload_bytes = match object.get("max_upload_bytes") {
        Some(value) => {
            let limit = positive_u64(value, "config.http.max_upload_bytes")?;
            if limit < max_request_bytes as u64 {
                return Err(ConfigError::at(
                    "config.http.max_upload_bytes",
                    "must be at least max_request_bytes",
                ));
            }
            limit
        }
        None => DEFAULT_HTTP_MAX_UPLOAD_BYTES.max(max_request_bytes as u64),
    };
    let max_response_bytes = object
        .get("max_response_bytes")
        .map(|value| positive_usize(value, "config.http.max_response_bytes"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_MAX_RESPONSE_BYTES);
    let max_directory_entries = object
        .get("max_directory_entries")
        .map(|value| positive_usize(value, "config.http.max_directory_entries"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_MAX_DIRECTORY_ENTRIES);
    let read_chunk_bytes = object
        .get("read_chunk_bytes")
        .map(|value| positive_usize(value, "config.http.read_chunk_bytes"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_READ_CHUNK_BYTES);
    let drain_timeout_ms = object
        .get("drain_timeout_ms")
        .map(|value| positive_u64(value, "config.http.drain_timeout_ms"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_DRAIN_TIMEOUT_MS);
    let drive_shutdown_timeout_ms = object
        .get("drive_shutdown_timeout_ms")
        .map(|value| positive_u64(value, "config.http.drive_shutdown_timeout_ms"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_DRIVE_SHUTDOWN_TIMEOUT_MS);
    let max_connections = object
        .get("max_connections")
        .map(|value| positive_usize(value, "config.http.max_connections"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_MAX_CONNECTIONS);
    let request_timeout_ms = object
        .get("request_timeout_ms")
        .map(|value| positive_u64(value, "config.http.request_timeout_ms"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_REQUEST_TIMEOUT_MS);
    let tcp_nodelay = optional_bool(object, "tcp_nodelay", "config.http")?.unwrap_or(true);
    let access_log = optional_bool(object, "access_log", "config.http")?.unwrap_or(false);
    let drives = object
        .get("drives")
        .ok_or_else(|| ConfigError::at("config.http.drives", "is required"))?
        .as_array()
        .ok_or_else(|| ConfigError::at("config.http.drives", "must be an array"))?;
    let forwarding = object
        .get("forwarding")
        .map(|value| parse_forwarding(value, base_dir))
        .transpose()?;
    if drives.is_empty() && forwarding.is_none() {
        return Err(ConfigError::at(
            "config.http.drives",
            "must contain at least one drive",
        ));
    }
    let mut ids = BTreeSet::new();
    let require_distinct_sqlite_files =
        optional_bool(object, "require_distinct_sqlite_files", "config.http")?.unwrap_or(false);
    let mut sqlite_files = BTreeSet::new();
    let mut journal_dirs = BTreeSet::new();
    let mut journal_ids = BTreeSet::new();
    let sqlite_wal = optional_bool(object, "sqlite_wal", "config.http")?.unwrap_or(false);
    let mut parsed_drives = Vec::with_capacity(drives.len());
    for (index, drive) in drives.iter().enumerate() {
        let path = format!("config.http.drives[{index}]");
        let parsed = parse_http_drive(drive, base_dir, &path)?;
        if let Some(StorageProvider::LocalJournal {
            directory,
            expected_volume_id,
            ..
        }) = parsed.driver.storage.as_ref().map(|s| &s.metadata)
        {
            if !journal_dirs.insert(directory.clone()) {
                return Err(ConfigError::at(
                    &path,
                    "each drive needs its own local journal directory",
                ));
            }
            if expected_volume_id.is_some_and(|id| !journal_ids.insert(id)) {
                return Err(ConfigError::at(
                    &path,
                    "each drive needs its own local journal volume ID",
                ));
            }
        }
        if parsed.sqlite_block_page_bytes.is_some() && !sqlite_wal {
            return Err(ConfigError::at(
                &format!("{path}.sqlite_block_page_bytes"),
                "requires config.http.sqlite_wal",
            ));
        }
        if !ids.insert(parsed.id.clone()) {
            return Err(ConfigError::at(
                &format!("{path}.id"),
                "duplicates another configured drive id",
            ));
        }
        // validate-config never probes storage. Startup also checks the
        // resolved names and (on Unix) file identities.
        if require_distinct_sqlite_files
            && parsed
                .driver
                .sqlite_paths()
                .flat_map(sqlite_file_names)
                .any(|name| !sqlite_files.insert(name))
        {
            return Err(ConfigError::at(
                &format!("{path}.driver"),
                "require_distinct_sqlite_files forbids reusing a SQLite database or sidecar path",
            ));
        }
        parsed_drives.push(parsed);
    }
    if optional_bool(object, "require_distinct_tidb_keys", "config.http")?.unwrap_or(false) {
        // Compare the exact binary keys in each table. Two different
        // environment variables may still point at the same database.
        // The metadata and block tables can share a key for one drive.
        let mut metadata = BTreeSet::new();
        let mut blocks = BTreeSet::new();
        for (index, drive) in parsed_drives.iter().enumerate() {
            if let Some(storage) = &drive.driver.storage {
                for (role, store, seen) in [
                    ("metadata", &storage.metadata, &mut metadata),
                    ("blocks", &storage.blocks, &mut blocks),
                ] {
                    if let StorageProvider::Tidb { volume_key, .. } = store
                        && !seen.insert(volume_key)
                    {
                        return Err(ConfigError::at(
                            &format!(
                                "config.http.drives[{index}].driver.storage.{role}.volume_key"
                            ),
                            "require_distinct_tidb_keys forbids sharing a TiDB volume key across drives in the same role",
                        ));
                    }
                }
            }
        }
    }
    // Check after collecting every store. A token may belong to an
    // earlier drive, or to a drive that doesn't use SQLite at all.
    if !sqlite_files.is_empty() {
        for (index, drive) in parsed_drives.iter().enumerate() {
            if let TokenSource::File(path) = &drive.token
                && sqlite_files.contains(path)
            {
                return Err(ConfigError::at(
                    &format!("config.http.drives[{index}].token.file"),
                    "require_distinct_sqlite_files forbids using a SQLite database or sidecar for a token file",
                ));
            }
        }
    }
    let disk_cache_budget = object
        .get("disk_cache_budget")
        .map(parse_disk_budget)
        .transpose()?;
    if let Some(capacity) = object.get("cache_capacity") {
        validate_cache_capacity(capacity, &parsed_drives, disk_cache_budget)?;
    }
    let sqlite_workers = object
        .get("sqlite_workers")
        .map(|value| positive_usize(value, "config.http.sqlite_workers"))
        .transpose()?
        .unwrap_or(DEFAULT_HTTP_SQLITE_WORKERS);
    let width_key = "config.http.sqlite_open_parallelism";
    let sqlite_open_parallelism = object
        .get("sqlite_open_parallelism")
        .map(|value| positive_usize(value, width_key))
        .transpose()?
        .unwrap_or(1);
    if sqlite_open_parallelism > 1 {
        // Opens use the blocking task pool until lease acquisition finishes.
        // Bound startup even when the steady-state worker limit is high.
        if sqlite_open_parallelism > 32 {
            return Err(ConfigError::at(width_key, "must be between 1 and 32"));
        }
        if sqlite_open_parallelism > sqlite_workers {
            return Err(ConfigError::at(width_key, "must not exceed sqlite_workers"));
        }
        if !require_distinct_sqlite_files {
            return Err(ConfigError::at(
                width_key,
                "requires require_distinct_sqlite_files",
            ));
        }
        // Concurrent opens may have persistent effects beyond a failing
        // drive. Limit this opt-in to independent local SQLite stores.
        if forwarding.as_ref().is_some_and(|f| f.failover.is_some())
            || parsed_drives.is_empty()
            || parsed_drives
                .iter()
                .any(|d| !d.driver.can_open_sqlite_in_parallel())
        {
            return Err(ConfigError::at(
                width_key,
                "requires local SQLite snapshots or independent SQLite split stores without failover",
            ));
        }
    }
    if sqlite_wal
        && !parsed_drives
            .iter()
            .any(|drive| drive.driver.sqlite_connections() > 0)
    {
        return Err(ConfigError::at(
            "config.http.sqlite_wal",
            "requires a SQLite database",
        ));
    }
    let remote_sessions = optional_bool(object, "remote_sessions", "config.http")?.unwrap_or(false);
    let file_token = parsed_drives
        .iter()
        .position(|drive| matches!(drive.token, TokenSource::File(_)));
    let token_reload_seconds = match optional_u32(object, "token_reload_seconds", "config.http")? {
        Some(_) if file_token.is_none() => {
            return Err(ConfigError::at(
                "config.http.token_reload_seconds",
                "requires a drive whose token is a file",
            ));
        }
        Some(seconds) if seconds > 3600 => {
            return Err(ConfigError::at(
                "config.http.token_reload_seconds",
                "must be between 0 and 3600; 0 turns polling off",
            ));
        }
        Some(seconds) => u64::from(seconds),
        None => 30,
    };
    let sessions = match object.get("sessions") {
        // The limits bound remote sessions; without them they would be
        // accepted and silently do nothing.
        Some(_) if !remote_sessions => {
            return Err(ConfigError::at(
                "config.http.sessions",
                "requires remote_sessions to be true",
            ));
        }
        Some(value) => parse_session_limits(value)?,
        None => SessionLimitsConfig::default(),
    };
    if parsed_drives
        .iter()
        .any(|drive| drive.driver.driver != Some(DriverChoice::SplitStore))
    {
        let option = if remote_sessions {
            Some("config.http.remote_sessions")
        } else if forwarding.as_ref().is_some_and(|config| config.owner) {
            Some("config.http.forwarding.owner")
        } else {
            None
        };
        if let Some(option) = option {
            return Err(ConfigError::at(
                option,
                "requires splitstore drivers for every drive",
            ));
        }
    }
    if forwarding
        .as_ref()
        .is_some_and(|config| config.failover.is_some())
    {
        // A failover candidate takes a drive by acquiring its writer lease,
        // so every drive needs one, on storage the other candidates share.
        let path = "config.http.forwarding.failover";
        if parsed_drives.is_empty() {
            return Err(ConfigError::at(path, "requires at least one drive"));
        }
        for drive in &parsed_drives {
            let Some(storage) = &drive.driver.storage else {
                continue;
            };
            let reason = if storage.concurrent_writes || storage.delegated {
                "requires exclusive ownership"
            } else if matches!(storage.metadata, StorageProvider::LocalJournal { .. }) {
                "requires shared storage and cannot use a local journal"
            } else if storage.metadata == StorageProvider::Memory {
                "requires metadata storage that the other candidates share, not memory"
            } else {
                continue;
            };
            return Err(ConfigError::at(
                path,
                format!("{reason} for every drive (drive '{}')", drive.id),
            ));
        }
    }
    Ok(HttpServiceConfig {
        forwarding,
        remote_sessions,
        sessions,
        host,
        allow_non_loopback,
        port,
        max_request_bytes,
        max_buffered_upload_bytes,
        max_upload_bytes,
        max_response_bytes,
        max_directory_entries,
        read_chunk_bytes,
        tcp_nodelay,
        http2_prior_knowledge: optional_bool(object, "http2_prior_knowledge", "config.http")?
            .unwrap_or(false),
        drain_timeout_ms,
        drive_shutdown_timeout_ms,
        max_connections,
        request_timeout_ms,
        access_log,
        token_reload_seconds,
        require_distinct_tokens: optional_bool(object, "require_distinct_tokens", "config.http")?
            .unwrap_or(false),
        require_distinct_sqlite_files,
        metrics: object.get("metrics").map(parse_metrics).transpose()?,
        drives: parsed_drives,
        sqlite_workers,
        sqlite_open_parallelism,
        sqlite_wal,
        tidb_metadata_pool_limit: object
            .get("tidb_metadata_pool_limit")
            .map(|v| positive_usize(v, "config.http.tidb_metadata_pool_limit"))
            .transpose()?,
        tidb_block_pool_limit: object
            .get("tidb_block_pool_limit")
            .map(|v| positive_usize(v, "config.http.tidb_block_pool_limit"))
            .transpose()?,
        block_cache_idle_seconds: object
            .get("block_cache_idle_seconds")
            .map(|value| positive_u64(value, "config.http.block_cache_idle_seconds"))
            .transpose()?,
        cache_report_interval_seconds: object
            .get("cache_report_interval_seconds")
            .map(|value| positive_u64(value, "config.http.cache_report_interval_seconds"))
            .transpose()?,
        disk_cache_budget,
    })
}

/// Parse `http.metrics`. The listener asks for no token, so an address
/// that is not loopback has to be asked for by name.
fn parse_metrics(value: &Value) -> Result<MetricsConfig, ConfigError> {
    let path = "config.http.metrics";
    let fields = object(value, path)?;
    reject_unknown(fields, &["listen", "allow_non_loopback"], path)?;
    let listen = required_string(fields, "listen", path)?
        .parse::<std::net::SocketAddr>()
        .map_err(|_| {
            ConfigError::at(
                "config.http.metrics.listen",
                "must be an IP address and a port, such as 127.0.0.1:9464",
            )
        })?;
    let allow_non_loopback = optional_bool(fields, "allow_non_loopback", path)?.unwrap_or(false);
    if !allow_non_loopback && !listen.ip().is_loopback() {
        return Err(ConfigError::at(
            "config.http.metrics.listen",
            "must be a loopback address: the metrics are served without a token; set allow_non_loopback only where the network to this listener is private",
        ));
    }
    Ok(MetricsConfig {
        listen,
        allow_non_loopback,
    })
}

/// Parse `http.sessions`. The ranges are the ones the session registry
/// itself enforces, checked here so that a bad value names its key.
fn parse_session_limits(value: &Value) -> Result<SessionLimitsConfig, ConfigError> {
    let path = "config.http.sessions";
    let fields = object(value, path)?;
    reject_unknown(
        fields,
        &[
            "max_sessions",
            "max_sessions_per_drive",
            "max_handles_per_session",
            "idle_timeout_seconds",
        ],
        path,
    )?;
    let defaults = SessionLimitsConfig::default();
    let bounded = |key: &str, default: u32, maximum: u32| -> Result<u32, ConfigError> {
        let value = optional_u32(fields, key, path)?.unwrap_or(default);
        if !(1..=maximum).contains(&value) {
            return Err(ConfigError::at(
                &format!("{path}.{key}"),
                format!("must be between 1 and {maximum}"),
            ));
        }
        Ok(value)
    };
    Ok(SessionLimitsConfig {
        max_sessions: bounded("max_sessions", defaults.max_sessions as u32, 65536)? as usize,
        max_sessions_per_drive: bounded(
            "max_sessions_per_drive",
            defaults.max_sessions_per_drive as u32,
            4096,
        )? as usize,
        max_handles_per_session: bounded(
            "max_handles_per_session",
            defaults.max_handles_per_session as u32,
            4096,
        )? as usize,
        idle_timeout_seconds: u64::from(bounded(
            "idle_timeout_seconds",
            defaults.idle_timeout_seconds as u32,
            3600,
        )?),
    })
}

fn parse_forwarding(value: &Value, base: &Path) -> Result<ForwardingConfig, ConfigError> {
    let path = "config.http.forwarding";
    let fields = object(value, path)?;
    reject_unknown(
        fields,
        &[
            "peers",
            "certificate",
            "private_key",
            "ca",
            "redis_url",
            "redis_sentinel",
            "redis_ca",
            "allow_plaintext_redis",
            "namespace",
            "bind",
            "owner",
            "refresh_active_routes",
            "route_refresh_idle_ttls",
            "peer_connections",
            "membership_reload_seconds",
            "max_members",
            "failover",
        ],
        path,
    )?;
    let owner = optional_bool(fields, "owner", path)?.unwrap_or(false);
    let failover = fields.get("failover").map(parse_failover).transpose()?;
    if failover.is_some() && !owner {
        return Err(ConfigError::at(
            "config.http.forwarding.failover",
            "requires owner to be true",
        ));
    }
    let namespace = required_string(fields, "namespace", path)?;
    if namespace.is_empty()
        || namespace.len() > 256
        || !namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(ConfigError::at(
            "config.http.forwarding.namespace",
            "invalid registry namespace",
        ));
    }
    let route_refresh_idle_ttls =
        optional_u32(fields, "route_refresh_idle_ttls", path)?.unwrap_or(5);
    if !(1..=60).contains(&route_refresh_idle_ttls) {
        return Err(ConfigError::at(
            "config.http.forwarding.route_refresh_idle_ttls",
            "must be between 1 and 60",
        ));
    }
    let peer_connections = optional_u32(fields, "peer_connections", path)?.unwrap_or(4);
    if !(1..=16).contains(&peer_connections) {
        return Err(ConfigError::at(
            "config.http.forwarding.peer_connections",
            "must be between 1 and 16",
        ));
    }
    let membership_reload_seconds =
        optional_u32(fields, "membership_reload_seconds", path)?.unwrap_or(30);
    if membership_reload_seconds > 3600 {
        return Err(ConfigError::at(
            "config.http.forwarding.membership_reload_seconds",
            "must be between 0 and 3600; 0 turns polling off",
        ));
    }
    let max_members = optional_u32(fields, "max_members", path)?;
    if max_members.is_some_and(|members| !(1..=1024).contains(&members)) {
        return Err(ConfigError::at(
            "config.http.forwarding.max_members",
            "must be between 1 and 1024",
        ));
    }
    let redis_ca = optional_path(fields, "redis_ca", path, base)?;
    let allow_plaintext_redis =
        optional_bool(fields, "allow_plaintext_redis", path)?.unwrap_or(false);
    let (redis_url, redis_sentinel) = match (
        fields.contains_key("redis_url"),
        fields.get("redis_sentinel"),
    ) {
        (true, Some(_)) => {
            return Err(ConfigError::at(
                "config.http.forwarding.redis_sentinel",
                "cannot be combined with redis_url: name the registry either by redis_url \
                 (one Redis server) or by redis_sentinel, not both",
            ));
        }
        (false, None) => {
            return Err(ConfigError::at(
                path,
                "requires redis_url (one Redis server) or redis_sentinel",
            ));
        }
        (true, None) => (
            Some(required_env_reference(fields, "redis_url", path)?),
            None,
        ),
        (false, Some(value)) => (
            None,
            Some(parse_redis_sentinel(
                value,
                redis_ca.is_some(),
                allow_plaintext_redis,
            )?),
        ),
    };
    Ok(ForwardingConfig {
        route_refresh_idle_ttls,
        membership_reload_seconds: u64::from(membership_reload_seconds),
        max_members: max_members.map(|members| members as usize),
        peer_connections: peer_connections as usize,
        refresh_active_routes: optional_bool(fields, "refresh_active_routes", path)?
            .unwrap_or(true),
        owner,
        failover,
        peers: required_path(fields, "peers", path, base)?,
        certificate: required_path(fields, "certificate", path, base)?,
        private_key: required_path(fields, "private_key", path, base)?,
        ca: required_path(fields, "ca", path, base)?,
        redis_url,
        redis_sentinel,
        redis_ca,
        allow_plaintext_redis,
        namespace: namespace.to_owned(),
        bind: required_string(fields, "bind", path)?
            .parse()
            .map_err(|_| {
                ConfigError::at("config.http.forwarding.bind", "invalid UDP socket address")
            })?,
    })
}

/// Whether `host` can only be this machine. A name other than `localhost`
/// is never assumed to be, whatever it resolves to.
pub(crate) fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Whether `host` is a DNS name or IPv4 address that is safe to place in a
/// connection address: letters, digits, '.', '-' and '_' only.
pub(crate) fn is_plain_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

/// Parse one sentinel's `host:port`; an IPv6 literal is written `[::1]:26379`.
fn parse_sentinel_address(value: &str) -> Option<SentinelAddress> {
    let (host, port) = value.rsplit_once(':')?;
    let port = port.parse::<u16>().ok().filter(|port| *port != 0)?;
    let host = match host.strip_prefix('[') {
        Some(literal) => {
            let literal = literal.strip_suffix(']')?;
            literal.parse::<std::net::Ipv6Addr>().ok()?;
            literal
        }
        None if is_plain_host(host) => host,
        None => return None,
    };
    Some(SentinelAddress {
        host: host.to_owned(),
        port,
    })
}

/// Parse `http.forwarding.redis_sentinel`. `has_ca` and `allow_plaintext`
/// are the sibling `redis_ca` and `allow_plaintext_redis`, which apply to
/// the sentinels and to the Redis servers they name.
fn parse_redis_sentinel(
    value: &Value,
    has_ca: bool,
    allow_plaintext: bool,
) -> Result<RedisSentinelConfig, ConfigError> {
    let path = "config.http.forwarding.redis_sentinel";
    let at = |key: &str, message: &str| ConfigError::at(&format!("{path}.{key}"), message);
    let fields = object(value, path)?;
    reject_unknown(
        fields,
        &[
            "sentinels",
            "service",
            "tls",
            "username",
            "password",
            "sentinel_username",
            "sentinel_password",
            "database",
        ],
        path,
    )?;
    let listed = fields
        .get("sentinels")
        .ok_or_else(|| at("sentinels", "is required"))?
        .as_array()
        .ok_or_else(|| at("sentinels", "must be an array of \"host:port\" strings"))?;
    if listed.is_empty() || listed.len() > 16 {
        return Err(at("sentinels", "must list between 1 and 16 sentinels"));
    }
    let mut sentinels: Vec<SentinelAddress> = Vec::new();
    for (index, entry) in listed.iter().enumerate() {
        let entry_path = format!("{path}.sentinels[{index}]");
        let address = entry
            .as_str()
            .and_then(parse_sentinel_address)
            .ok_or_else(|| {
                ConfigError::at(
                    &entry_path,
                    "must be \"host:port\" with a port from 1 to 65535; write an IPv6 address \
                     as \"[::1]:26379\"",
                )
            })?;
        if sentinels
            .iter()
            .any(|seen| seen.port == address.port && seen.host.eq_ignore_ascii_case(&address.host))
        {
            return Err(ConfigError::at(&entry_path, "is listed more than once"));
        }
        sentinels.push(address);
    }
    let service = required_string(fields, "service", path)?;
    if service.len() > 256 || !is_plain_host(service) {
        return Err(at(
            "service",
            "must be the name the sentinels monitor the primary under: 1 to 256 letters, \
             digits, '.', '-' or '_'",
        ));
    }
    let tls = optional_bool(fields, "tls", path)?.unwrap_or(true);
    if has_ca && !tls {
        return Err(at(
            "tls",
            "is false but http.forwarding.redis_ca is set; a CA is only used with TLS",
        ));
    }
    if !tls
        && !allow_plaintext
        && let Some(index) = sentinels
            .iter()
            .position(|address| !is_loopback_host(&address.host))
    {
        return Err(ConfigError::at(
            &format!("{path}.sentinels[{index}]"),
            "would be an unencrypted connection to another host: leave tls on, or set \
             http.forwarding.allow_plaintext_redis to true if the network between this \
             server, the sentinels and the Redis servers is trusted",
        ));
    }
    let credentials = |user: &str, secret: &str| -> Result<_, ConfigError> {
        let username = optional_nonempty_string(fields, user, path)?;
        let password = fields
            .contains_key(secret)
            .then(|| required_env_reference(fields, secret, &format!("{path}.{secret}")))
            .transpose()?;
        if username.is_some() && password.is_none() {
            return Err(at(user, &format!("requires {secret}")));
        }
        Ok((username, password))
    };
    let (username, password) = credentials("username", "password")?;
    let (sentinel_username, sentinel_password) =
        credentials("sentinel_username", "sentinel_password")?;
    let database = optional_u32(fields, "database", path)?.unwrap_or(0);
    if database > 65_535 {
        return Err(at("database", "must be between 0 and 65535"));
    }
    Ok(RedisSentinelConfig {
        sentinels,
        service: service.to_owned(),
        tls,
        username,
        password,
        sentinel_username,
        sentinel_password,
        database,
    })
}

/// Parse `http.forwarding.failover`. An empty object takes every default.
fn parse_failover(value: &Value) -> Result<FailoverConfig, ConfigError> {
    let path = "config.http.forwarding.failover";
    let fields = object(value, path)?;
    reject_unknown(
        fields,
        &[
            "poll_interval_ms",
            "takeover_stagger_ms",
            "fail_back",
            "fail_back_after_seconds",
        ],
        path,
    )?;
    let bounded = |key: &str, default: u32, minimum: u32, maximum: u32| {
        let value = optional_u32(fields, key, path)?.unwrap_or(default);
        if !(minimum..=maximum).contains(&value) {
            return Err(ConfigError::at(
                &format!("{path}.{key}"),
                format!("must be between {minimum} and {maximum}"),
            ));
        }
        Ok(u64::from(value))
    };
    Ok(FailoverConfig {
        poll_interval_ms: bounded("poll_interval_ms", 1000, 100, 10_000)?,
        takeover_stagger_ms: bounded("takeover_stagger_ms", 2000, 0, 60_000)?,
        fail_back: optional_bool(fields, "fail_back", path)?.unwrap_or(false),
        fail_back_after_seconds: bounded("fail_back_after_seconds", 60, 10, 86_400)?,
    })
}

fn is_loopback_http_host(host: &str) -> bool {
    let normalized = match (host.starts_with('['), host.ends_with(']')) {
        (true, true) if host.len() > 2 => &host[1..host.len() - 1],
        (false, false) if !host.contains(['[', ']']) => host,
        _ => return false,
    };
    normalized.eq_ignore_ascii_case("localhost")
        || normalized
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn parse_http_drive(
    value: &Value,
    base_dir: &Path,
    path: &str,
) -> Result<HttpDriveConfig, ConfigError> {
    let object = object(value, path)?;
    reject_unknown(
        object,
        &[
            "id",
            "token",
            "driver",
            "sqlite_block_page_bytes",
            "sqlite_block_max_bytes",
        ],
        path,
    )?;
    let id = required_value_string(
        object
            .get("id")
            .ok_or_else(|| ConfigError::at(&format!("{path}.id"), "is required"))?,
        &format!("{path}.id"),
    )?;
    mount_rs_http::DriveConfig::validate_id(&id)
        .map_err(|error| ConfigError::at(&format!("{path}.id"), error.to_string()))?;
    let token = parse_token_source(object, base_dir, &format!("{path}.token"))?;
    let driver_value = object
        .get("driver")
        .ok_or_else(|| ConfigError::at(&format!("{path}.driver"), "is required"))?;
    let mut driver = ConfigSpec::default();
    parse_driver(
        driver_value,
        base_dir,
        &mut driver,
        &format!("{path}.driver"),
    )?;
    if driver.remote.is_some() {
        return Err(ConfigError::at(
            path,
            "remote drivers are mount clients, not HTTP service providers",
        ));
    }
    validate_spec(&driver)?;
    let sqlite_blocks = match &driver.storage {
        Some(storage) => matches!(storage.blocks, StorageProvider::Sqlite { .. }),
        None => driver.blocks.is_some(),
    };
    for key in ["sqlite_block_page_bytes", "sqlite_block_max_bytes"] {
        if object.contains_key(key) && !sqlite_blocks {
            return Err(ConfigError::at(
                &format!("{path}.{key}"),
                "requires a splitstore with SQLite blocks",
            ));
        }
    }
    let sqlite_block_page_bytes = object
        .get("sqlite_block_page_bytes")
        .map(|value| {
            let field = format!("{path}.sqlite_block_page_bytes");
            let bytes = positive_usize(value, &field)?;
            if !(512..=65536).contains(&bytes) || !bytes.is_power_of_two() {
                return Err(ConfigError::at(
                    &field,
                    "must be a power of two from 512 to 65536",
                ));
            }
            Ok(bytes)
        })
        .transpose()?;
    let sqlite_block_max_bytes = object
        .get("sqlite_block_max_bytes")
        .map(|value| {
            let field = format!("{path}.sqlite_block_max_bytes");
            let bytes = positive_u64(value, &field)?;
            if bytes < sqlite_block_page_bytes.unwrap_or(512) as u64 {
                return Err(ConfigError::at(
                    &field,
                    "must allow at least one SQLite page",
                ));
            }
            Ok(bytes)
        })
        .transpose()?;
    Ok(HttpDriveConfig {
        id,
        token,
        driver,
        sqlite_block_page_bytes,
        sqlite_block_max_bytes,
    })
}

fn parse_storage(value: &Value, base_dir: &Path) -> Result<SplitStorageConfig, ConfigError> {
    let object = object(value, "config.driver.storage")?;
    reject_unknown(
        object,
        &[
            "metadata",
            "blocks",
            "local_journal",
            "chunk_size_bytes",
            "lease_ttl_ms",
            "concurrent_writes",
            "inode_updates",
            "ownership_mode",
            "checkout_path",
            "owner",
            "atime",
            "verify_backing_blocks",
            "block_cache",
            "disk_cache",
            "read_parallelism",
            "read_lease_cache_window_ms",
        ],
        "config.driver.storage",
    )?;
    let (metadata, blocks) = if let Some(spec) = object.get("local_journal") {
        let path = "config.driver.storage.local_journal";
        if !cfg!(unix) {
            return Err(ConfigError::at(path, "requires Unix"));
        }
        if object.contains_key("metadata") || object.contains_key("blocks") {
            return Err(ConfigError::at(
                path,
                "provides both metadata and blocks, omit the separate providers",
            ));
        }
        let fields = self::object(spec, path)?;
        reject_unknown(
            fields,
            &[
                "directory",
                "block_max_bytes",
                "reuse_after_bytes",
                "paired_checkpoints",
                "expected_volume_id",
            ],
            path,
        )?;
        let directory = required_path(fields, "directory", path, base_dir)?;
        let expected_volume_id = fields
            .get("expected_volume_id")
            .map(|value| {
                value
                    .as_str()
                    .filter(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                    .and_then(|s| u128::from_str_radix(s, 16).ok())
                    .map(u128::to_be_bytes)
                    .ok_or_else(|| {
                        ConfigError::at(
                            "config.driver.storage.local_journal.expected_volume_id",
                            "must be 32 hexadecimal digits",
                        )
                    })
            })
            .transpose()?;
        let block_max_bytes = fields
            .get("block_max_bytes")
            .map(|v| positive_u64(v, "config.driver.storage.local_journal.block_max_bytes"))
            .transpose()?;
        if block_max_bytes.is_some_and(|n| n < 8192) {
            return Err(ConfigError::at(
                path,
                "block_max_bytes must be at least 8192",
            ));
        }
        let reuse_after_bytes = fields
            .get("reuse_after_bytes")
            .map(|v| positive_u64(v, "config.driver.storage.local_journal.reuse_after_bytes"))
            .transpose()?;
        if reuse_after_bytes.is_some_and(|n| n < 4096) {
            return Err(ConfigError::at(
                path,
                "reuse_after_bytes must be at least 4096",
            ));
        }
        let store = StorageProvider::LocalJournal {
            directory,
            block_max_bytes,
            reuse_after_bytes,
            paired_checkpoints: optional_bool(fields, "paired_checkpoints", path)?.unwrap_or(false),
            expected_volume_id,
        };
        (store.clone(), store)
    } else {
        let metadata = parse_provider(
            object
                .get("metadata")
                .ok_or_else(|| ConfigError::at("config.driver.storage.metadata", "is missing"))?,
            "config.driver.storage.metadata",
            base_dir,
            false,
        )?;
        let blocks = parse_provider(
            object
                .get("blocks")
                .ok_or_else(|| ConfigError::at("config.driver.storage.blocks", "is missing"))?,
            "config.driver.storage.blocks",
            base_dir,
            true,
        )?;
        (metadata, blocks)
    };
    let chunk_size_bytes = object
        .get("chunk_size_bytes")
        .map(|value| positive_usize(value, "config.driver.storage.chunk_size_bytes"))
        .transpose()?
        .unwrap_or(DEFAULT_CHUNK_SIZE_BYTES);
    let lease_ttl_ms = object
        .get("lease_ttl_ms")
        .map(|value| positive_u64(value, "config.driver.storage.lease_ttl_ms"))
        .transpose()?;
    let legacy_concurrent = object
        .get("concurrent_writes")
        .map(|value| required_value_bool(value, "config.driver.storage.concurrent_writes"))
        .transpose()?;
    let inode_updates = object
        .get("inode_updates")
        .map(|value| required_value_bool(value, "config.driver.storage.inode_updates"))
        .transpose()?
        .unwrap_or(false);
    let ownership = object
        .get("ownership_mode")
        .map(|value| required_value_string(value, "config.driver.storage.ownership_mode"))
        .transpose()?;
    let (concurrent_writes, writeback) = match ownership.as_deref() {
        Some("exclusive") => (false, true),
        Some("shared") => (true, false),
        None => (legacy_concurrent.unwrap_or(inode_updates), false),
        Some(_) => {
            return Err(ConfigError::at(
                "config.driver.storage.ownership_mode",
                "must be 'exclusive' or 'shared'",
            ));
        }
    };
    if ownership.is_some() && legacy_concurrent.is_some_and(|legacy| legacy != concurrent_writes) {
        return Err(ConfigError::at(
            "config.driver.storage.concurrent_writes",
            "conflicts with ownership_mode",
        ));
    }
    let delegated = ownership.as_deref() == Some("shared");
    if matches!(metadata, StorageProvider::LocalJournal { .. }) {
        let path = "config.driver.storage.local_journal";
        if concurrent_writes || writeback || inode_updates {
            return Err(ConfigError::at(
                path,
                "requires synchronous single-owner writes, omit ownership_mode and concurrent writes",
            ));
        }
        if chunk_size_bytes > 16 * 1024 * 1024 {
            return Err(ConfigError::at(
                path,
                "chunk_size_bytes must be at most 16 MiB",
            ));
        }
    }
    if inode_updates && (!concurrent_writes || delegated || writeback) {
        return Err(ConfigError::at(
            "config.driver.storage.inode_updates",
            "requires concurrent writes without directory ownership or writeback",
        ));
    }
    let checkout_path = object
        .get("checkout_path")
        .map(|value| required_value_string(value, "config.driver.storage.checkout_path"))
        .transpose()?;
    if delegated && checkout_path.is_none() {
        return Err(ConfigError::at(
            "config.driver.storage.checkout_path",
            "is required with ownership_mode 'shared' to claim the subtree before mounting",
        ));
    }
    if let Some(path) = &checkout_path {
        if !delegated {
            return Err(ConfigError::at(
                "config.driver.storage.checkout_path",
                "is only valid with ownership_mode 'shared'",
            ));
        }
        if !path.starts_with('/')
            || path.contains('\0')
            || (path != "/"
                && path
                    .split('/')
                    .skip(1)
                    .any(|part| part.is_empty() || part == "." || part == ".."))
        {
            return Err(ConfigError::at(
                "config.driver.storage.checkout_path",
                "must be a canonical absolute virtual path",
            ));
        }
    }
    if concurrent_writes {
        for role in ["metadata", "blocks"] {
            let raw = object.get(role).and_then(Value::as_object);
            if raw
                .and_then(|provider| provider.get("kind"))
                .and_then(Value::as_str)
                == Some("sqlite")
                && raw
                    .and_then(|provider| provider.get("path"))
                    .and_then(Value::as_str)
                    .is_some_and(|path| path == ":memory:" || path.starts_with("file:"))
            {
                return Err(ConfigError::at(
                    &format!("config.driver.storage.{role}.path"),
                    "concurrent SQLite storage requires a durable local database file path",
                ));
            }
        }
        if lease_ttl_ms.is_some() {
            return Err(ConfigError::at(
                "config.driver.storage.lease_ttl_ms",
                "is unused with concurrent_writes; omit the writer lease TTL",
            ));
        }
        match &metadata {
            StorageProvider::FoundationDb {
                lease_authority: mount_rs_sdk::FoundationDbLeaseAuthority::RevisionCas,
                ..
            }
            | StorageProvider::Pglite { .. }
            | StorageProvider::Tidb { .. } => {}
            StorageProvider::Sqlite { path } if sqlite_durable_path(path) => {}
            StorageProvider::Sqlite { .. } => {
                return Err(ConfigError::at(
                    "config.driver.storage.metadata.path",
                    "concurrent_writes SQLite metadata requires a durable local database path",
                ));
            }
            _ => {
                return Err(ConfigError::at(
                    "config.driver.storage.metadata",
                    "concurrent_writes requires SQLite, PGlite, TiDB, or FoundationDB metadata with lease_authority 'revision-cas'",
                ));
            }
        }
        match &blocks {
            StorageProvider::Memory => {
                return Err(ConfigError::at(
                    "config.driver.storage.blocks",
                    "concurrent_writes requires a shared block provider; memory blocks cannot serve independent mounts",
                ));
            }
            StorageProvider::Sqlite { path }
                if !matches!(&metadata, StorageProvider::Sqlite { .. })
                    || !sqlite_durable_path(path) =>
            {
                return Err(ConfigError::at(
                    "config.driver.storage.blocks",
                    "concurrent_writes requires a shared block provider; local SQLite blocks require local SQLite metadata and a durable path on the same host",
                ));
            }
            _ => {}
        }
    } else if !concurrent_writes
        && matches!(
            metadata,
            StorageProvider::FoundationDb {
                lease_authority: mount_rs_sdk::FoundationDbLeaseAuthority::RevisionCas,
                ..
            }
        )
    {
        return Err(ConfigError::at(
            "config.driver.storage.concurrent_writes",
            "must be true with FoundationDB lease_authority 'revision-cas'",
        ));
    }
    let owner = object
        .get("owner")
        .map(|value| required_value_string(value, "config.driver.storage.owner"))
        .transpose()?;
    if let Some(owner) = &owner {
        validate_owner(owner)?;
    }
    let atime_policy = match object
        .get("atime")
        .map(|value| required_value_string(value, "config.driver.storage.atime"))
        .transpose()?
        .as_deref()
    {
        Some("strict") => AtimePolicy::Strict,
        None | Some("noatime") => AtimePolicy::NoAtime,
        Some(_) => {
            return Err(ConfigError::at(
                "config.driver.storage.atime",
                "must be strict or noatime",
            ));
        }
    };
    // Owner-serving runtime policies are exclusive-ownership only. Shared
    // and concurrent modes keep their own lease and atime semantics.
    let exclusive = !concurrent_writes && !delegated;
    if !exclusive {
        for key in [
            "atime",
            "verify_backing_blocks",
            "block_cache",
            "disk_cache",
            "read_parallelism",
            "read_lease_cache_window_ms",
        ] {
            if object.contains_key(key) {
                return Err(ConfigError::at(
                    &format!("config.driver.storage.{key}"),
                    "requires exclusive ownership (no concurrent_writes or shared ownership_mode)",
                ));
            }
        }
    }
    let runtime_lease_ttl_ms = lease_ttl_ms.unwrap_or(240_000);
    let lease_ttl = std::time::Duration::from_millis(runtime_lease_ttl_ms);
    let window_ms = match object.get("read_lease_cache_window_ms") {
        // Default to 60 s, capped at a quarter of the lease; leases too short
        // for a 20 ms window fall back to per-operation renewal.
        None => match (runtime_lease_ttl_ms / 4).min(60_000) {
            window if window < 20 => 0,
            window => window,
        },
        Some(value) => value.as_u64().ok_or_else(|| {
            ConfigError::at(
                "config.driver.storage.read_lease_cache_window_ms",
                "must be a nonnegative integer",
            )
        })?,
    };
    if window_ms != 0 && (window_ms < 20 || window_ms > runtime_lease_ttl_ms / 4) {
        return Err(ConfigError::at(
            "config.driver.storage.read_lease_cache_window_ms",
            "must be zero or at least 20ms and at most one quarter of lease_ttl_ms",
        ));
    }
    let read_lease_cache_window = std::time::Duration::from_millis(window_ms);
    let block_cache = object
        .get("block_cache")
        .map(|value| {
            let path = "config.driver.storage.block_cache";
            let fields = value
                .as_object()
                .ok_or_else(|| ConfigError::at(path, "must be an object"))?;
            reject_unknown(fields, &["max_bytes", "max_entries"], path)?;
            let limit = |name: &str| {
                positive_usize(
                    fields
                        .get(name)
                        .ok_or_else(|| ConfigError::at(path, format!("{name} is missing")))?,
                    &format!("{path}.{name}"),
                )
            };
            Ok::<_, ConfigError>(BlockCacheOptions {
                max_bytes: limit("max_bytes")?,
                max_entries: limit("max_entries")?,
            })
        })
        .transpose()?;
    let mut disk_cache_layout = mount_rs_sdk::DiskCacheLayout::Auto;
    let disk_cache = object
        .get("disk_cache")
        .map(|value| {
            let path = "config.driver.storage.disk_cache";
            let fields = value
                .as_object()
                .ok_or_else(|| ConfigError::at(path, "must be an object"))?;
            reject_unknown(
                fields,
                &["root", "scope", "max_bytes", "max_entries", "hybrid"],
                path,
            )?;
            disk_cache_layout =
                mount_rs_sdk::DiskCacheLayout::from_hybrid(optional_bool(fields, "hybrid", path)?);
            let scope = required_string(fields, "scope", path)?;
            if scope.is_empty() {
                return Err(ConfigError::at(path, "scope must not be empty"));
            }
            let limit = |key: &str| {
                positive_usize(
                    fields
                        .get(key)
                        .ok_or_else(|| ConfigError::at(path, format!("{key} is missing")))?,
                    &format!("{path}.{key}"),
                )
            };
            let max_bytes = limit("max_bytes")? as u64;
            if max_bytes < 80 {
                return Err(ConfigError::at(path, "max_bytes must be at least 80"));
            }
            Ok(DiskCacheOptions {
                root: required_path(fields, "root", path, base_dir)?,
                scope: scope.to_owned(),
                max_bytes,
                max_entries: limit("max_entries")?,
            })
        })
        .transpose()?;
    Ok(SplitStorageConfig {
        verify_backing_blocks: optional_bool(
            object,
            "verify_backing_blocks",
            "config.driver.storage",
        )?
        .unwrap_or(false),
        disk_cache,
        disk_cache_layout,
        runtime: exclusive.then_some(SplitRuntimeOptions {
            read_parallelism: {
                let value = object
                    .get("read_parallelism")
                    .map(|value| positive_usize(value, "config.driver.storage.read_parallelism"))
                    .transpose()?
                    .unwrap_or(1);
                if value != 1 {
                    return Err(ConfigError::at(
                        "config.driver.storage.read_parallelism",
                        "must be 1; parallel block reads are not supported",
                    ));
                }
                value
            },
            lease_ttl,
            atime_policy,
            read_lease_cache_window,
            block_cache,
        }),
        metadata,
        blocks,
        chunk_size_bytes,
        lease_ttl_ms,
        concurrent_writes,
        inode_updates,
        writeback,
        delegated,
        checkout_path,
        owner,
    })
}

fn parse_provider(
    value: &Value,
    path: &str,
    base_dir: &Path,
    block_role: bool,
) -> Result<StorageProvider, ConfigError> {
    let object = object(value, path)?;
    let kind = required_string(object, "kind", path)?;
    let provider = match kind {
        "memory" => {
            reject_unknown(object, &["kind"], path)?;
            StorageProvider::Memory
        }
        "local" => {
            if !block_role {
                return Err(ConfigError::at(path, "provider 'local' is block-only"));
            }
            reject_unknown(object, &["kind", "path"], path)?;
            StorageProvider::Local {
                path: required_path(object, "path", path, base_dir)?,
            }
        }
        "sqlite" => {
            reject_unknown(object, &["kind", "path"], path)?;
            StorageProvider::Sqlite {
                path: required_path(object, "path", path, base_dir)?,
            }
        }
        "pglite" => {
            reject_unknown(
                object,
                &["kind", "connection", "volume_key", "durable"],
                path,
            )?;
            StorageProvider::Pglite {
                connection: required_env_reference(
                    object,
                    "connection",
                    &format!("{path}.connection"),
                )?,
                volume_key: optional_nonempty_string(object, "volume_key", path)?
                    .unwrap_or_else(|| "mount-rs".to_owned()),
                durable: object
                    .get("durable")
                    .map(|value| required_value_bool(value, &format!("{path}.durable")))
                    .transpose()?
                    .unwrap_or(false),
            }
        }
        "tidb" => {
            reject_unknown(
                object,
                &["kind", "connection", "volume_key", "durable"],
                path,
            )?;
            StorageProvider::Tidb {
                connection: required_env_reference(
                    object,
                    "connection",
                    &format!("{path}.connection"),
                )?,
                volume_key: optional_nonempty_string(object, "volume_key", path)?
                    .unwrap_or_else(|| "mount-rs".to_owned()),
                durable: object
                    .get("durable")
                    .map(|value| required_value_bool(value, &format!("{path}.durable")))
                    .transpose()?
                    .unwrap_or(false),
            }
        }
        "foundationdb" => {
            reject_unknown(
                object,
                &[
                    "kind",
                    "cluster_file",
                    "volume_key",
                    "durable",
                    "lease_authority",
                    "authority_prefix",
                ],
                path,
            )?;
            let lease_authority = required_nonempty_string(object, "lease_authority", path)?;
            let lease_authority = match lease_authority.as_str() {
                "persisted-single-authority" => {
                    if object.get("authority_prefix").is_some() {
                        return Err(ConfigError::at(
                            &format!("{path}.authority_prefix"),
                            "is only valid with lease_authority 'shared-provider'",
                        ));
                    }
                    mount_rs_sdk::FoundationDbLeaseAuthority::PersistedSingleAuthority
                }
                "shared-provider" => mount_rs_sdk::FoundationDbLeaseAuthority::SharedProvider {
                    authority_prefix: required_nonempty_string(object, "authority_prefix", path)?,
                },
                "revision-cas" => {
                    if object.get("authority_prefix").is_some() {
                        return Err(ConfigError::at(
                            &format!("{path}.authority_prefix"),
                            "is only valid with lease_authority 'shared-provider'",
                        ));
                    }
                    mount_rs_sdk::FoundationDbLeaseAuthority::RevisionCas
                }
                _ => {
                    return Err(ConfigError::at(
                        &format!("{path}.lease_authority"),
                        "expected 'persisted-single-authority', 'shared-provider', or 'revision-cas'",
                    ));
                }
            };
            StorageProvider::FoundationDb {
                cluster_file: required_path(object, "cluster_file", path, base_dir)?,
                volume_key: optional_nonempty_string(object, "volume_key", path)?
                    .unwrap_or_else(|| "mount-rs".to_owned()),
                durable: object
                    .get("durable")
                    .map(|value| required_value_bool(value, &format!("{path}.durable")))
                    .transpose()?
                    .unwrap_or(false),
                lease_authority,
            }
        }
        "r2" => {
            if !block_role {
                return Err(ConfigError::at(
                    path,
                    "provider 'r2' is block-only; metadata R2 is unsupported by mount-rs",
                ));
            }
            reject_unknown(
                object,
                &[
                    "kind",
                    "endpoint",
                    "bucket",
                    "prefix",
                    "access_key_id",
                    "secret_access_key",
                    "durable",
                ],
                path,
            )?;
            let endpoint = required_nonempty_string(object, "endpoint", path)?;
            validate_r2_endpoint(&endpoint, &format!("{path}.endpoint"))?;
            StorageProvider::R2 {
                endpoint,
                bucket: required_nonempty_string(object, "bucket", path)?,
                prefix: required_nonempty_string(object, "prefix", path)?,
                access_key_id: required_env_reference(
                    object,
                    "access_key_id",
                    &format!("{path}.access_key_id"),
                )?,
                secret_access_key: required_env_reference(
                    object,
                    "secret_access_key",
                    &format!("{path}.secret_access_key"),
                )?,
                durable: object
                    .get("durable")
                    .map(|value| required_value_bool(value, &format!("{path}.durable")))
                    .transpose()?
                    .unwrap_or(true),
            }
        }
        "rustfs" => {
            if !block_role {
                return Err(ConfigError::at(
                    path,
                    "provider 'rustfs' is block-only; metadata RustFS is unsupported by mount-rs",
                ));
            }
            reject_unknown(
                object,
                &[
                    "kind",
                    "endpoint",
                    "bucket",
                    "region",
                    "prefix",
                    "access_key_id",
                    "secret_access_key",
                    "durable",
                ],
                path,
            )?;
            let endpoint = required_nonempty_string(object, "endpoint", path)?;
            validate_rustfs_endpoint(&endpoint, &format!("{path}.endpoint"))?;
            StorageProvider::RustFs {
                endpoint,
                bucket: required_nonempty_string(object, "bucket", path)?,
                region: required_nonempty_string(object, "region", path)?,
                prefix: required_nonempty_string(object, "prefix", path)?,
                access_key_id: required_env_reference(
                    object,
                    "access_key_id",
                    &format!("{path}.access_key_id"),
                )?,
                secret_access_key: required_env_reference(
                    object,
                    "secret_access_key",
                    &format!("{path}.secret_access_key"),
                )?,
                durable: object
                    .get("durable")
                    .map(|value| required_value_bool(value, &format!("{path}.durable")))
                    .transpose()?
                    .unwrap_or(false),
            }
        }
        "aws-s3" => {
            if !block_role {
                return Err(ConfigError::at(
                    path,
                    "provider 'aws-s3' is block-only; metadata AWS S3 is unsupported by mount-rs",
                ));
            }
            reject_unknown(
                object,
                &["kind", "bucket", "region", "prefix", "durable"],
                path,
            )?;
            StorageProvider::AwsS3 {
                bucket: required_nonempty_string(object, "bucket", path)?,
                region: required_nonempty_string(object, "region", path)?,
                prefix: required_nonempty_string(object, "prefix", path)?,
                durable: object
                    .get("durable")
                    .map(|value| required_value_bool(value, &format!("{path}.durable")))
                    .transpose()?
                    .unwrap_or(true),
            }
        }
        _ => {
            return Err(ConfigError::at(
                &format!("{path}.kind"),
                format!("unknown provider '{kind}'"),
            ));
        }
    };
    Ok(provider)
}

fn validate_spec(spec: &ConfigSpec) -> Result<ConfigSpec, ConfigError> {
    if let Some(owner) = spec
        .storage
        .as_ref()
        .and_then(|storage| storage.owner.as_ref())
    {
        validate_owner(owner)?;
    }
    if spec.storage.is_some()
        && (spec.driver != Some(DriverChoice::SplitStore)
            || spec.database.is_some()
            || spec.blocks.is_some()
            || spec.root.is_some())
    {
        return Err(ConfigError::at(
            "config.driver.storage",
            "structured storage is only valid for splitstore and cannot be mixed with legacy paths",
        ));
    }
    if spec.root_uid.is_some() != spec.root_gid.is_some() {
        return Err(ConfigError::at(
            "config.driver",
            "uid and gid must be supplied together",
        ));
    }
    if (spec.root_uid.is_some() || spec.root_gid.is_some())
        && spec.driver != Some(DriverChoice::Sqlite)
    {
        return Err(ConfigError::at(
            "config.driver",
            "uid and gid are only valid for the sqlite driver",
        ));
    }
    Ok(spec.clone())
}

fn has_native_fields(spec: &ConfigSpec) -> bool {
    spec.mountpoint.is_some()
        || spec.transport.is_some()
        || spec.quiet.is_some()
        || spec.verbose.is_some()
        || spec.read_only.is_some()
        || spec.empty.is_some()
        || spec.allow_other.is_some()
        || spec.fuse_uncached.is_some()
        || spec.sqlite_single_host.is_some()
        || spec.driver.is_some()
        || spec.root.is_some()
        || spec.database.is_some()
        || spec.blocks.is_some()
        || spec.root_uid.is_some()
        || spec.root_gid.is_some()
        || spec.storage.is_some()
}

fn apply_explicit_overrides(resolved: &mut CliOptions, raw: &CliOptions) {
    let overrides = &raw.overrides;
    // Extra mountpoints exist only on the CLI; a config describes one primary
    // view and the storage backing shared by every view in this process.
    resolved.also_mountpoints = raw.also_mountpoints.clone();
    if overrides.mountpoint {
        resolved.mountpoint = raw.mountpoint.clone();
    }
    if overrides.transport {
        resolved.transport = raw.transport;
    }
    if overrides.quiet {
        resolved.quiet = raw.quiet;
    }
    if overrides.verbose {
        resolved.verbose = raw.verbose;
    }
    if overrides.read_only {
        resolved.read_only = raw.read_only;
    }
    if overrides.empty {
        resolved.empty = raw.empty;
    }
    if overrides.fuse_uncached {
        resolved.fuse_uncached = raw.fuse_uncached;
    }
    if overrides.allow_other {
        resolved.allow_other = raw.allow_other;
    }
    if overrides.sqlite_single_host {
        resolved.sqlite_single_host = raw.sqlite_single_host;
    }
    if overrides.driver {
        resolved.driver = raw.driver;
    }
    if overrides.root {
        resolved.root = raw.root.clone();
    }
    if overrides.database {
        resolved.database = raw.database.clone();
    }
    if overrides.blocks {
        resolved.blocks = raw.blocks.clone();
    }
}

pub(crate) fn validate_resolved_options(options: &CliOptions) -> Result<(), ConfigError> {
    if (options.driver == DriverChoice::Remote) != options.remote.is_some() {
        return Err(ConfigError::new(
            "remote driver requires remote configuration and cannot be overridden with another driver",
        ));
    }
    if options.remote.is_some()
        && (options.root.is_some()
            || options.database.is_some()
            || options.blocks.is_some()
            || options.storage.is_some()
            || options.sqlite_single_host)
    {
        return Err(ConfigError::new(
            "remote driver cannot include local storage or SQLite settings",
        ));
    }
    if options
        .storage
        .as_ref()
        .is_some_and(|storage| storage.delegated)
        && (matches!(
            options.transport,
            TransportChoice::Nfs | TransportChoice::P9
        ) || !options.also_mountpoints.is_empty()
            || options.sqlite_single_host)
    {
        return Err(ConfigError::new(
            "shared directory ownership native mounts require FUSE; NFS, 9p, multiple mountpoints, and the NFS SQLite profile are not qualified for cache handoff",
        ));
    }
    match options.driver {
        DriverChoice::Memory
            if options.root.is_some()
                || options.database.is_some()
                || options.blocks.is_some()
                || options.root_uid.is_some()
                || options.root_gid.is_some()
                || options.storage.is_some() =>
        {
            Err(ConfigError::new(
                "--root, --database, --blocks, and structured storage require --driver host, sqlite, or splitstore",
            ))
        }
        DriverChoice::Host
            if options.database.is_some()
                || options.blocks.is_some()
                || options.root_uid.is_some()
                || options.root_gid.is_some()
                || options.storage.is_some() =>
        {
            Err(ConfigError::new(
                "--database, --blocks, and structured storage require --driver sqlite or splitstore",
            ))
        }
        DriverChoice::Sqlite
            if options.database.is_none()
                || options.root.is_some()
                || options.blocks.is_some()
                || options.storage.is_some() =>
        {
            Err(ConfigError::new(
                "sqlite requires database and does not accept root, blocks, or structured storage",
            ))
        }
        DriverChoice::SplitStore
            if options.root.is_some()
                || (options.storage.is_none()
                    && (options.database.is_some() != options.blocks.is_some()))
                || (options.storage.is_some()
                    && (options.database.is_some() || options.blocks.is_some())) =>
        {
            if options.root.is_some() {
                Err(ConfigError::new("--root is only valid for --driver host"))
            } else if options.storage.is_some() {
                Err(ConfigError::new(
                    "structured splitstore storage cannot be mixed with legacy database/blocks paths",
                ))
            } else {
                Err(ConfigError::new(
                    "splitstore needs both database and blocks, or neither for volatile storage",
                ))
            }
        }
        _ => Ok(()),
    }?;

    if options.root_uid.is_some() != options.root_gid.is_some() {
        return Err(ConfigError::new(
            "sqlite root ownership requires both uid and gid",
        ));
    }
    if (options.root_uid.is_some() || options.root_gid.is_some())
        && options.driver != DriverChoice::Sqlite
    {
        return Err(ConfigError::new(
            "sqlite root uid/gid are only valid with --driver sqlite",
        ));
    }

    if options.fuse_uncached && options.transport != TransportChoice::Fuse {
        return Err(ConfigError::new(
            "--fuse-uncached requires --transport fuse",
        ));
    }

    if options.sqlite_single_host
        && matches!(
            options.transport,
            TransportChoice::Fuse | TransportChoice::P9
        )
    {
        return Err(ConfigError::new(
            "--sqlite-single-host is only valid with --transport nfs or auto",
        ));
    }
    if options.sqlite_single_host
        && (!options.also_mountpoints.is_empty()
            || options
                .storage
                .as_ref()
                .is_some_and(|storage| storage.concurrent_writes))
    {
        return Err(ConfigError::new(
            "--sqlite-single-host cannot be combined with shared NFS mounts",
        ));
    }
    Ok(())
}

/// Include the names SQLite may use even if the sidecars are absent
/// at startup or a database changes journal mode later.
pub(crate) fn sqlite_file_names(database: &Path) -> impl Iterator<Item = PathBuf> + '_ {
    ["", "-wal", "-shm", "-journal"]
        .into_iter()
        .map(move |suffix| {
            let mut name = database.as_os_str().to_owned();
            name.push(suffix);
            PathBuf::from(name)
        })
}

impl ConfigSpec {
    fn can_open_sqlite_in_parallel(&self) -> bool {
        match self.driver {
            Some(DriverChoice::Sqlite) => true,
            Some(DriverChoice::SplitStore) => {
                self.sqlite_connections() == 2
                    && self.storage.as_ref().is_none_or(|s| {
                        !s.concurrent_writes
                            && !s.delegated
                            && !s.writeback
                            && s.disk_cache.is_none()
                    })
            }
            _ => false,
        }
    }

    /// Snapshot drivers use one connection. Each SQLite side of a split
    /// store gets its own, even if the two paths happen to be identical.
    pub(crate) fn sqlite_connections(&self) -> usize {
        self.sqlite_paths().count()
    }

    pub(crate) fn sqlite_paths(&self) -> impl Iterator<Item = &Path> {
        let paths = match &self.storage {
            Some(storage) => [&storage.metadata, &storage.blocks].map(|provider| match provider {
                StorageProvider::Sqlite { path } => Some(path.as_path()),
                _ => None,
            }),
            None => [self.database.as_deref(), self.blocks.as_deref()],
        };
        paths.into_iter().flatten()
    }

    pub(crate) fn to_options(&self) -> CliOptions {
        CliOptions {
            mountpoint: self.mountpoint.clone(),
            also_mountpoints: Vec::new(),
            transport: self.transport.unwrap_or(TransportChoice::Auto),
            quiet: self.quiet.unwrap_or(false),
            verbose: self.verbose.unwrap_or(false),
            read_only: self.read_only.unwrap_or(false),
            empty: self.empty.unwrap_or(false),
            allow_other: self.allow_other.unwrap_or(false),
            fuse_uncached: self.fuse_uncached.unwrap_or(false),
            sqlite_single_host: self.sqlite_single_host.unwrap_or(false),
            driver: self.driver.unwrap_or(DriverChoice::Memory),
            root: self.root.clone(),
            database: self.database.clone(),
            blocks: self.blocks.clone(),
            root_uid: self.root_uid,
            root_gid: self.root_gid,
            config: None,
            storage: self.storage.clone().map(Box::new),
            remote: self.remote.clone().map(Box::new),
            overrides: CliOverrides::default(),
        }
    }
}

fn object<'a>(value: &'a Value, path: &str) -> Result<&'a Map<String, Value>, ConfigError> {
    value
        .as_object()
        .ok_or_else(|| ConfigError::at(path, "must be an object"))
}

fn reject_unknown(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), ConfigError> {
    if let Some(unknown) = object
        .keys()
        .find(|key| !allowed.iter().any(|allowed| allowed == key))
    {
        return Err(ConfigError::at(
            &format!("{path}.{unknown}"),
            "unknown field",
        ));
    }
    Ok(())
}

fn required_u64(object: &Map<String, Value>, key: &str, path: &str) -> Result<u64, ConfigError> {
    object
        .get(key)
        .ok_or_else(|| ConfigError::at(&format!("{path}.{key}"), "is required"))?
        .as_u64()
        .ok_or_else(|| ConfigError::at(&format!("{path}.{key}"), "must be an unsigned integer"))
}

fn optional_u32(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Option<u32>, ConfigError> {
    object
        .get(key)
        .map(|value| {
            let value = value.as_u64().ok_or_else(|| {
                ConfigError::at(
                    &format!("{path}.{key}"),
                    "must be an unsigned integer in the u32 range",
                )
            })?;
            u32::try_from(value).map_err(|_| {
                ConfigError::at(
                    &format!("{path}.{key}"),
                    "must be an unsigned integer in the u32 range",
                )
            })
        })
        .transpose()
}

fn required_string<'a>(
    object: &'a Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<&'a str, ConfigError> {
    object
        .get(key)
        .ok_or_else(|| ConfigError::at(&format!("{path}.{key}"), "is required"))?
        .as_str()
        .ok_or_else(|| ConfigError::at(&format!("{path}.{key}"), "must be a string"))
}

fn required_value_string(value: &Value, path: &str) -> Result<String, ConfigError> {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| ConfigError::at(path, "must be a string"))
}

fn required_nonempty_string(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<String, ConfigError> {
    let value = required_string(object, key, path)?;
    if value.is_empty() {
        return Err(ConfigError::at(
            &format!("{path}.{key}"),
            "must not be empty",
        ));
    }
    Ok(value.to_owned())
}

fn validate_r2_endpoint(endpoint: &str, path: &str) -> Result<(), ConfigError> {
    let Some((scheme, remainder)) = endpoint.split_once("://") else {
        return Err(ConfigError::at(
            path,
            "must use an http:// or https:// endpoint",
        ));
    };
    let authority = remainder.split('/').next().unwrap_or_default();
    if !matches!(scheme, "http" | "https")
        || endpoint.chars().any(|character| {
            character == '\0'
                || character.is_ascii_whitespace()
                || character == '?'
                || character == '#'
        })
        || authority.is_empty()
        || authority.contains('@')
        || remainder.starts_with('@')
    {
        return Err(ConfigError::at(
            path,
            "must be an absolute HTTP(S) endpoint without credentials, query, or fragment",
        ));
    }
    if scheme == "http" && !is_local_http_authority(authority) {
        return Err(ConfigError::at(
            path,
            "HTTP is only allowed for loopback or Docker test gateways; use HTTPS for remote services",
        ));
    }
    Ok(())
}

fn validate_rustfs_endpoint(endpoint: &str, path: &str) -> Result<(), ConfigError> {
    validate_r2_endpoint(endpoint, path)?;
    let (_, remainder) = endpoint.split_once("://").unwrap_or_default();
    let authority = remainder.split('/').next().unwrap_or_default();
    let suffix = remainder.strip_prefix(authority).unwrap_or_default();
    if (!suffix.is_empty() && suffix != "/") || !rustfs_valid_authority(authority) {
        return Err(ConfigError::at(
            path,
            "RustFS endpoint must be an HTTP(S) authority with optional trailing slash; paths, credentials, query, and fragment are forbidden",
        ));
    }
    Ok(())
}

fn rustfs_debug_endpoint_authority(endpoint: &str) -> String {
    let Some((scheme, remainder)) = endpoint.split_once("://") else {
        return "<redacted>".to_owned();
    };
    let authority = remainder.split('/').next().unwrap_or_default();
    if !matches!(scheme, "http" | "https")
        || endpoint.contains('?')
        || endpoint.contains('#')
        || !rustfs_valid_authority(authority)
    {
        return "<redacted>".to_owned();
    }
    format!("{scheme}://{authority}")
}

fn rustfs_valid_authority(authority: &str) -> bool {
    if authority.is_empty()
        || !authority.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b':' | b'[' | b']')
        })
    {
        return false;
    }
    let port = if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((host, suffix)) = bracketed.split_once(']') else {
            return false;
        };
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return false;
        }
        if suffix.is_empty() {
            None
        } else {
            let Some(port) = suffix.strip_prefix(':') else {
                return false;
            };
            Some(port)
        }
    } else {
        if authority.contains(['[', ']']) {
            return false;
        }
        let (host, port) = authority
            .split_once(':')
            .map_or((authority, None), |(host, port)| (host, Some(port)));
        if host.is_empty()
            || !host
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
        {
            return false;
        }
        port
    };
    port.is_none_or(|port| {
        !port.is_empty()
            && port.bytes().all(|byte| byte.is_ascii_digit())
            && port.parse::<u16>().is_ok_and(|value| value > 0)
    })
}

fn sqlite_durable_path(path: &Path) -> bool {
    let value = path.to_string_lossy();
    !value.is_empty() && value != ":memory:" && !value.starts_with("file:")
}

fn is_local_http_authority(authority: &str) -> bool {
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed
            .split_once(']')
            .map(|(host, _)| host)
            .unwrap_or_default()
    } else {
        authority
            .rsplit_once(':')
            .map(|(host, port)| {
                if port.chars().all(|character| character.is_ascii_digit()) {
                    host
                } else {
                    authority
                }
            })
            .unwrap_or(authority)
    };
    matches!(
        host,
        "127.0.0.1" | "localhost" | "::1" | "host.docker.internal" | "mount-rs-rustfs"
    )
}

fn optional_nonempty_string(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Option<String>, ConfigError> {
    object
        .get(key)
        .map(|value| {
            let value = required_value_string(value, &format!("{path}.{key}"))?;
            if value.is_empty() {
                return Err(ConfigError::at(
                    &format!("{path}.{key}"),
                    "must not be empty",
                ));
            }
            Ok(value)
        })
        .transpose()
}

fn required_value_bool(value: &Value, path: &str) -> Result<bool, ConfigError> {
    value
        .as_bool()
        .ok_or_else(|| ConfigError::at(path, "must be a boolean"))
}

fn optional_bool(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Option<bool>, ConfigError> {
    object
        .get(key)
        .map(|value| required_value_bool(value, &format!("{path}.{key}")))
        .transpose()
}

fn optional_transport(
    object: &Map<String, Value>,
    key: &str,
) -> Result<Option<TransportChoice>, ConfigError> {
    object
        .get(key)
        .map(|value| {
            let value = required_value_string(value, &format!("config.{key}"))?;
            TransportChoice::parse(&value)
                .map_err(|error| ConfigError::at(&format!("config.{key}"), error.message()))
        })
        .transpose()
}

fn optional_path(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    base_dir: &Path,
) -> Result<Option<PathBuf>, ConfigError> {
    object
        .get(key)
        .map(|value| parse_path(value, &format!("{path}.{key}"), base_dir))
        .transpose()
}

fn required_path(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    base_dir: &Path,
) -> Result<PathBuf, ConfigError> {
    object
        .get(key)
        .ok_or_else(|| ConfigError::at(&format!("{path}.{key}"), "is required"))
        .and_then(|value| parse_path(value, &format!("{path}.{key}"), base_dir))
}

fn parse_path(value: &Value, path: &str, base_dir: &Path) -> Result<PathBuf, ConfigError> {
    let value = required_value_string(value, path)?;
    if value.is_empty() {
        return Err(ConfigError::at(path, "must not be empty"));
    }
    let path_value = PathBuf::from(value);
    Ok(if path_value.is_absolute() {
        path_value
    } else {
        base_dir.join(path_value)
    })
}

fn positive_usize(value: &Value, path: &str) -> Result<usize, ConfigError> {
    let value = value
        .as_u64()
        .ok_or_else(|| ConfigError::at(path, "must be a positive unsigned integer"))?;
    let value = usize::try_from(value)
        .map_err(|_| ConfigError::at(path, "does not fit this platform's usize"))?;
    if value == 0 {
        return Err(ConfigError::at(path, "must be greater than zero"));
    }
    Ok(value)
}

fn positive_u64(value: &Value, path: &str) -> Result<u64, ConfigError> {
    let value = value
        .as_u64()
        .ok_or_else(|| ConfigError::at(path, "must be a positive unsigned integer"))?;
    if value == 0 {
        return Err(ConfigError::at(path, "must be greater than zero"));
    }
    Ok(value)
}

fn optional_u16(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Option<u16>, ConfigError> {
    object
        .get(key)
        .map(|value| {
            let value = value.as_u64().ok_or_else(|| {
                ConfigError::at(
                    &format!("{path}.{key}"),
                    "must be an unsigned integer in the u16 range",
                )
            })?;
            u16::try_from(value).map_err(|_| {
                ConfigError::at(
                    &format!("{path}.{key}"),
                    "must be an unsigned integer in the u16 range",
                )
            })
        })
        .transpose()
}

/// A drive's `token`: `{"env": NAME}` or `{"file": PATH}`, never both and
/// never the token itself.
fn parse_token_source(
    fields: &Map<String, Value>,
    base_dir: &Path,
    path: &str,
) -> Result<TokenSource, ConfigError> {
    let value = fields
        .get("token")
        .ok_or_else(|| ConfigError::at(path, "is required"))?;
    let source = object(value, path)?;
    reject_unknown(source, &["env", "file"], path)?;
    match (source.get("env"), source.get("file")) {
        (Some(_), Some(_)) => Err(ConfigError::at(path, "takes env or file, not both")),
        (None, Some(file)) => {
            parse_path(file, &format!("{path}.file"), base_dir).map(TokenSource::File)
        }
        _ => required_env_reference(fields, "token", path).map(TokenSource::Env),
    }
}

fn required_env_reference(
    fields: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<EnvReference, ConfigError> {
    let value = fields
        .get(key)
        .ok_or_else(|| ConfigError::at(path, "is required"))?;
    let value = object(value, path)?;
    reject_unknown(value, &["env"], path)?;
    let name = required_string(value, "env", path)?.to_owned();
    if !valid_env_name(&name) {
        return Err(ConfigError::at(
            &format!("{path}.env"),
            "must be a valid environment variable name",
        ));
    }
    Ok(EnvReference { name })
}

fn valid_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first == '_' || first.is_ascii_alphabetic() => {}
        _ => return false,
    }
    chars.all(|character| character == '_' || character.is_ascii_alphanumeric())
}

pub fn validate_owner(owner: &str) -> Result<(), ConfigError> {
    if owner.is_empty() || owner.len() > 128 {
        return Err(ConfigError::at(
            "config.driver.storage.owner",
            "must contain 1..=128 bytes",
        ));
    }
    if owner.chars().any(|character| {
        character.is_control() || !(character.is_ascii_alphanumeric() || ".-_".contains(character))
    }) {
        return Err(ConfigError::at(
            "config.driver.storage.owner",
            "may contain only ASCII letters, digits, '.', '_' and '-'",
        ));
    }
    Ok(())
}

/// Redact values commonly carried by URLs and provider diagnostics before
/// they reach stderr. The CLI never prints resolved environment values.
pub fn redact_diagnostic(input: &str) -> String {
    let mut output = input.to_owned();
    redact_url_userinfo(&mut output);
    for key in [
        "password",
        "token",
        "secret_access_key",
        "access_key_id",
        "access_key",
        "signature",
        "authorization",
        "secret",
    ] {
        redact_assignment_values(&mut output, key);
    }
    output
}

fn redact_url_userinfo(value: &mut String) {
    let mut search = 0;
    while let Some(relative) = value[search..].find("://") {
        let scheme_end = search + relative + 3;
        let end = value[scheme_end..]
            .find(|character: char| character.is_whitespace() || character == ')')
            .map(|offset| scheme_end + offset)
            .unwrap_or(value.len());
        let Some(at_offset) = value[scheme_end..end].find('@') else {
            search = scheme_end;
            continue;
        };
        let at = scheme_end + at_offset;
        let Some(colon_offset) = value[scheme_end..at].find(':') else {
            search = at + 1;
            continue;
        };
        let colon = scheme_end + colon_offset;
        value.replace_range(colon + 1..at, "[REDACTED]");
        search = colon + 1 + "[REDACTED]".len();
    }
}

fn redact_assignment_values(value: &mut String, key: &str) {
    let mut search = 0;
    while let Some(relative) = value[search..].to_ascii_lowercase().find(key) {
        let start = search + relative;
        let lower = value.to_ascii_lowercase();
        let before_ok = start == 0
            || (!lower.as_bytes()[start - 1].is_ascii_alphanumeric()
                && lower.as_bytes()[start - 1] != b'_');
        let after_key = start + key.len();
        if !before_ok || !lower[after_key..].starts_with('=') {
            search = after_key.min(lower.len());
            continue;
        }
        let value_start = after_key + 1;
        let value_end = value[value_start..]
            .find(|character: char| {
                character.is_whitespace() || matches!(character, '&' | ',' | ')' | ';')
            })
            .map(|offset| value_start + offset)
            .unwrap_or(value.len());
        value.replace_range(value_start..value_end, "[REDACTED]");
        search = (value_start + "[REDACTED]".len()).min(value.len());
        if search >= value.len() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::{Command, parse_args};

    const SPLIT_MEMORY: &str = r#"{
        "version": 1,
        "driver": {
            "kind": "splitstore",
            "storage": {
                "metadata": {"kind": "memory"},
                "blocks": {"kind": "memory"},
                "chunk_size_bytes": 4096,
                "owner": "test-owner"
            }
        }
    }"#;

    #[test]
    fn inode_updates_are_explicit_and_validate_ownership() {
        let driver = serde_json::json!({
            "version": 1,
            "driver": { "kind": "splitstore", "storage": {
                "metadata": { "kind": "sqlite", "path": "metadata.db" },
                "blocks": { "kind": "sqlite", "path": "blocks.db" }
            }}
        });
        let parse = |value: &Value| parse_config_str(&value.to_string(), Path::new("/tmp/config"));
        assert!(!parse(&driver).unwrap().storage.unwrap().inode_updates);
        let mut enabled = driver.clone();
        enabled["driver"]["storage"]["inode_updates"] = Value::Bool(true);
        let storage = parse(&enabled).unwrap().storage.unwrap();
        assert!(storage.inode_updates);
        assert!(storage.concurrent_writes);
        for (field, value) in [
            ("concurrent_writes", Value::Bool(false)),
            ("ownership_mode", Value::String("exclusive".into())),
            ("ownership_mode", Value::String("shared".into())),
        ] {
            let mut invalid = enabled.clone();
            invalid["driver"]["storage"][field] = value;
            assert!(
                parse(&invalid)
                    .unwrap_err()
                    .message()
                    .contains("inode_updates")
            );
        }
    }

    #[test]
    fn split_defaults_to_noatime_with_explicit_strict_override() {
        let config = parse_config_str(SPLIT_MEMORY, Path::new(".")).unwrap();
        assert_eq!(
            config.storage.unwrap().runtime.unwrap().atime_policy,
            AtimePolicy::NoAtime
        );
        let mut source: serde_json::Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        source["driver"]["storage"]["atime"] = serde_json::json!("strict");
        let config = parse_config_str(&source.to_string(), Path::new(".")).unwrap();
        assert_eq!(
            config.storage.unwrap().runtime.unwrap().atime_policy,
            AtimePolicy::Strict
        );
    }

    #[test]
    fn tidb_cache_config_is_static_and_strictly_validated() {
        let source = serde_json::json!({"version": 1, "driver": {"kind": "splitstore", "storage": {
            "metadata": {"kind": "tidb", "connection": {"env": "MOUNT_RS_TIDB_URL"}, "volume_key": "audit", "durable": true},
            "blocks": {"kind": "memory"}, "atime": "noatime",
            "block_cache": {"max_bytes": 1048576, "max_entries": 128}
        }}});
        let config = parse_config_str(&source.to_string(), Path::new(".")).unwrap();
        let storage = config.storage.unwrap();
        assert!(matches!(
            storage.metadata,
            StorageProvider::Tidb { durable: true, .. }
        ));
        let mut normalized = source.clone();
        normalized["driver"]["storage"]["metadata"]["normalized"] = serde_json::json!(true);
        assert!(parse_config_str(&normalized.to_string(), Path::new(".")).is_err());
        assert_eq!(storage.runtime.unwrap().atime_policy, AtimePolicy::NoAtime);
        assert_eq!(
            storage.runtime.unwrap().block_cache.unwrap().max_entries,
            128
        );
        let mut invalid = source.clone();
        invalid["driver"]["storage"]["block_cache"]["max_bytes"] = serde_json::json!(0);
        assert!(parse_config_str(&invalid.to_string(), Path::new(".")).is_err());
        invalid = source.clone();
        invalid["driver"]["storage"]["atime"] = serde_json::json!("lazy");
        assert!(parse_config_str(&invalid.to_string(), Path::new(".")).is_err());
        invalid = source;
        invalid["driver"]["storage"]["metadata"]["connection"] =
            serde_json::json!("mysql://secret");
        let error = parse_config_str(&invalid.to_string(), Path::new(".")).unwrap_err();
        assert!(!error.to_string().contains("mysql://secret"));
    }

    #[test]
    fn disk_cache_has_explicit_scope_bounds_and_config_relative_root() {
        let mut source: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        source["driver"]["storage"]["disk_cache"] = serde_json::json!({"root":"cache","scope":"volume-generation","max_bytes":4096,"max_entries":8});
        let parsed = parse_config_str(&source.to_string(), Path::new("/config-root")).unwrap();
        let storage = parsed.storage.unwrap();
        assert_eq!(
            storage.disk_cache_layout,
            mount_rs_sdk::DiskCacheLayout::Auto
        );
        for enabled in [false, true] {
            let mut explicit = source.clone();
            explicit["driver"]["storage"]["disk_cache"]["hybrid"] = serde_json::json!(enabled);
            let parsed = parse_config_str(&explicit.to_string(), Path::new(".")).unwrap();
            assert_eq!(
                parsed.storage.unwrap().disk_cache_layout,
                mount_rs_sdk::DiskCacheLayout::from_hybrid(Some(enabled))
            );
        }
        let disk = storage.disk_cache.unwrap();
        assert_eq!(disk.root, Path::new("/config-root/cache"));
        assert_eq!(disk.scope, "volume-generation");
        for (field, value) in [
            ("max_bytes", serde_json::json!(79)),
            ("hybrid", serde_json::json!("true")),
            ("max_entries", serde_json::json!(0)),
            ("scope", serde_json::json!("")),
            ("extra", serde_json::json!(true)),
        ] {
            let mut invalid = source.clone();
            invalid["driver"]["storage"]["disk_cache"][field] = value;
            assert!(parse_config_str(&invalid.to_string(), Path::new(".")).is_err());
        }
    }

    #[test]
    fn owner_serving_window_has_explicit_safe_bounds() {
        let source: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        let runtime = parse_config_str(&source.to_string(), Path::new("."))
            .unwrap()
            .storage
            .unwrap()
            .runtime
            .unwrap();
        assert_eq!(runtime.lease_ttl, std::time::Duration::from_secs(240));
        assert_eq!(runtime.read_parallelism, 1);
        assert_eq!(
            runtime.read_lease_cache_window,
            std::time::Duration::from_secs(60)
        );
        for ms in [0, 20, 5000, 7500, 60000] {
            let mut config = source.clone();
            config["driver"]["storage"]["read_lease_cache_window_ms"] = serde_json::json!(ms);
            assert_eq!(
                parse_config_str(&config.to_string(), Path::new("."))
                    .unwrap()
                    .storage
                    .unwrap()
                    .runtime
                    .unwrap()
                    .read_lease_cache_window,
                std::time::Duration::from_millis(ms)
            );
        }
        for (ttl_ms, window_ms, valid) in [
            (240_000, 60_000, true),
            (239_999, 60_000, false),
            (30_000, 7_500, true),
            (30_000, 7_501, false),
            (0, 0, false),
        ] {
            let mut config = source.clone();
            config["driver"]["storage"]["lease_ttl_ms"] = serde_json::json!(ttl_ms);
            config["driver"]["storage"]["read_lease_cache_window_ms"] =
                serde_json::json!(window_ms);
            assert_eq!(
                parse_config_str(&config.to_string(), Path::new(".")).is_ok(),
                valid
            );
        }
        for invalid in [
            serde_json::json!(1),
            serde_json::json!(19),
            serde_json::json!(60001),
            serde_json::json!(-1),
            serde_json::json!(20.5),
            serde_json::json!("5000"),
        ] {
            let mut config = source.clone();
            config["driver"]["storage"]["read_lease_cache_window_ms"] = invalid;
            assert!(parse_config_str(&config.to_string(), Path::new(".")).is_err());
        }
    }

    #[test]
    fn read_parallelism_is_explicit_and_bounded() {
        let source: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        for value in [
            serde_json::json!(1),
            serde_json::json!(4),
            serde_json::json!(0),
            serde_json::json!(5),
            serde_json::json!("4"),
        ] {
            let mut config = source.clone();
            config["driver"]["storage"]["read_parallelism"] = value.clone();
            let result = parse_config_str(&config.to_string(), Path::new("."));
            match value.as_u64() {
                Some(1) => assert_eq!(
                    result
                        .unwrap()
                        .storage
                        .unwrap()
                        .runtime
                        .unwrap()
                        .read_parallelism,
                    1
                ),
                _ => assert!(result.is_err()),
            }
        }
    }

    #[test]
    fn structured_splitstore_has_no_legacy_or_host_fields() {
        let error = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "root": "/tmp/irrelevant",
                    "storage": {
                        "metadata": {"kind": "memory"},
                        "blocks": {"kind": "memory"}
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(error.message().contains("config.driver.root"));
        assert!(error.message().contains("unknown field"));
    }

    #[test]
    fn provider_objects_are_discriminated_and_strict() {
        let error = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "memory",
                    "storage": {}
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(error.message().contains("config.driver.storage"));

        let error = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {"kind": "r2"},
                        "blocks": {"kind": "memory"}
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(error.message().contains("block-only"));
    }

    #[test]
    fn sqlite_root_owner_is_an_unsigned_pair() {
        let spec = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "sqlite",
                    "database": "state.db",
                    "uid": 501,
                    "gid": 20
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap();
        assert_eq!(spec.root_uid, Some(501));
        assert_eq!(spec.root_gid, Some(20));
        let options = spec.to_options();
        assert_eq!(options.root_uid, Some(501));
        assert_eq!(options.root_gid, Some(20));
    }

    #[test]
    fn sqlite_root_owner_rejects_partial_or_out_of_range_values() {
        let partial = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "sqlite",
                    "database": "state.db",
                    "uid": 501
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap_err();
        assert!(partial.message().contains("uid and gid"));

        let out_of_range = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "sqlite",
                    "database": "state.db",
                    "uid": 4294967296,
                    "gid": 20
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap_err();
        assert!(out_of_range.message().contains("u32 range"));

        let negative = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "sqlite",
                    "database": "state.db",
                    "uid": -1,
                    "gid": 20
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap_err();
        assert!(negative.message().contains("unsigned integer"));
    }

    #[test]
    fn sqlite_root_owner_is_rejected_for_other_drivers() {
        let error = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "memory",
                    "uid": 501,
                    "gid": 20
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap_err();
        assert!(error.message().contains("config.driver."));
        assert!(error.message().contains("unknown field"));
    }

    #[test]
    fn pglite_and_r2_credentials_are_env_references_only() {
        let spec = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {
                            "kind": "pglite",
                            "connection": {"env": "PGLITE_URL"}
                        },
                        "blocks": {
                            "kind": "r2",
                            "endpoint": "https://account.example",
                            "bucket": "bucket",
                            "prefix": "blocks",
                            "access_key_id": {"env": "R2_ACCESS_KEY_ID"},
                            "secret_access_key": {"env": "R2_SECRET_ACCESS_KEY"}
                        }
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap();
        let Some(SplitStorageConfig {
            metadata: StorageProvider::Pglite { connection, .. },
            blocks:
                StorageProvider::R2 {
                    access_key_id,
                    secret_access_key,
                    ..
                },
            ..
        }) = spec.storage
        else {
            panic!("expected independent PGlite/R2 providers");
        };
        assert_eq!(connection.name, "PGLITE_URL");
        assert_eq!(access_key_id.name, "R2_ACCESS_KEY_ID");
        assert_eq!(secret_access_key.name, "R2_SECRET_ACCESS_KEY");
    }

    #[test]
    fn r2_endpoint_validation_rejects_unsafe_url_shapes() {
        for endpoint in [
            "ftp://account.example",
            "https://user:password@account.example",
            "https://account.example?signature=secret",
            "https://account.example#fragment",
            "https:///missing-authority",
            "http://object-store.example",
        ] {
            let config = format!(
                r#"{{
                    "version": 1,
                    "driver": {{
                        "kind": "splitstore",
                        "storage": {{
                            "metadata": {{"kind": "memory"}},
                            "blocks": {{
                                "kind": "r2",
                                "endpoint": "{endpoint}",
                                "bucket": "mount-rs-tests",
                                "prefix": "blocks",
                                "access_key_id": {{"env": "R2_ACCESS_KEY_ID"}},
                                "secret_access_key": {{"env": "R2_SECRET_ACCESS_KEY"}}
                            }}
                        }}
                    }}
                }}"#
            );
            let error = parse_config_str(&config, Path::new("/tmp/config")).unwrap_err();
            assert!(error.message().contains("endpoint"), "{endpoint}: {error}");
            assert!(!error.message().contains("password"), "{endpoint}: {error}");
        }

        for endpoint in [
            "http://127.0.0.1:9878",
            "http://host.docker.internal:9878",
            "http://mount-rs-rustfs:9000",
        ] {
            let config = format!(
                r#"{{
                    "version": 1,
                    "driver": {{
                        "kind": "splitstore",
                        "storage": {{
                            "metadata": {{"kind": "memory"}},
                            "blocks": {{
                                "kind": "r2",
                                "endpoint": "{endpoint}",
                                "bucket": "mount-rs-tests",
                                "prefix": "blocks",
                                "access_key_id": {{"env": "R2_ACCESS_KEY_ID"}},
                                "secret_access_key": {{"env": "R2_SECRET_ACCESS_KEY"}}
                            }}
                        }}
                    }}
                }}"#
            );
            parse_config_str(&config, Path::new("/tmp/config"))
                .unwrap_or_else(|error| panic!("{endpoint}: {error}"));
        }
    }

    #[test]
    fn aws_s3_provider_uses_region_and_rejects_s3_compatible_fields() {
        let spec = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {"kind": "memory"},
                        "blocks": {
                            "kind": "aws-s3",
                            "bucket": "mount-rs-integration",
                            "region": "ap-southeast-2",
                            "prefix": "mount-rs-tests/aws-s3"
                        }
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap();
        let Some(SplitStorageConfig {
            blocks:
                StorageProvider::AwsS3 {
                    bucket,
                    region,
                    prefix,
                    durable,
                },
            ..
        }) = spec.storage
        else {
            panic!("expected AWS S3 block provider");
        };
        assert_eq!(bucket, "mount-rs-integration");
        assert_eq!(region, "ap-southeast-2");
        assert_eq!(prefix, "mount-rs-tests/aws-s3");
        assert!(durable);

        let error = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {"kind": "memory"},
                        "blocks": {
                            "kind": "aws-s3",
                            "bucket": "mount-rs-integration",
                            "region": "ap-southeast-2",
                            "prefix": "mount-rs-tests/aws-s3",
                            "endpoint": "https://example.invalid"
                        }
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(error.message().contains("endpoint"));
        assert!(error.message().contains("unknown field"));

        let error = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {"kind": "aws-s3"},
                        "blocks": {"kind": "memory"}
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(error.message().contains("block-only"));
    }

    #[test]
    fn tidb_and_rustfs_storage_is_strict_and_uses_env_references() {
        let spec = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {
                            "kind": "tidb",
                            "connection": {"env": "MOUNT_RS_TIDB_URL"},
                            "volume_key": "cli-tidb-rustfs",
                            "durable": true
                        },
                        "blocks": {
                            "kind": "rustfs",
                            "endpoint": "http://127.0.0.1:9878",
                            "bucket": "mount-rs-rustfs",
                            "region": "us-east-1",
                            "prefix": "mount-rs/tidb-rustfs",
                            "access_key_id": {"env": "RUSTFS_ACCESS_KEY_ID"},
                            "secret_access_key": {"env": "RUSTFS_SECRET_ACCESS_KEY"}
                        }
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap();
        let Some(SplitStorageConfig {
            metadata:
                StorageProvider::Tidb {
                    connection,
                    volume_key,
                    durable,
                },
            blocks: StorageProvider::RustFs { .. },
            ..
        }) = spec.storage
        else {
            panic!("expected TiDB metadata and RustFS blocks");
        };
        assert_eq!(connection.name, "MOUNT_RS_TIDB_URL");
        assert_eq!(volume_key, "cli-tidb-rustfs");
        assert!(durable);
    }

    #[test]
    fn foundationdb_storage_requires_an_explicit_supported_authority_mode() {
        let spec = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {
                            "kind": "foundationdb",
                            "cluster_file": "fdb.cluster",
                            "volume_key": "cli-fdb-rustfs",
                            "lease_authority": "persisted-single-authority"
                        },
                        "blocks": {
                            "kind": "rustfs",
                            "endpoint": "http://127.0.0.1:9878",
                            "bucket": "mount-rs-rustfs",
                            "region": "us-east-1",
                            "prefix": "mount-rs/fdb-rustfs",
                            "access_key_id": {"env": "RUSTFS_ACCESS_KEY_ID"},
                            "secret_access_key": {"env": "RUSTFS_SECRET_ACCESS_KEY"}
                        }
                    }
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap();
        let Some(SplitStorageConfig {
            metadata:
                StorageProvider::FoundationDb {
                    cluster_file,
                    volume_key,
                    lease_authority,
                    ..
                },
            blocks: StorageProvider::RustFs { .. },
            ..
        }) = spec.storage
        else {
            panic!("expected FoundationDB metadata and RustFS blocks");
        };
        assert_eq!(cluster_file, Path::new("/tmp/config/fdb.cluster"));
        assert_eq!(volume_key, "cli-fdb-rustfs");
        assert_eq!(
            lease_authority,
            mount_rs_sdk::FoundationDbLeaseAuthority::PersistedSingleAuthority
        );

        let shared_spec = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {
                            "kind": "foundationdb",
                            "cluster_file": "fdb.cluster",
                            "volume_key": "cli-fdb-rustfs",
                            "lease_authority": "shared-provider",
                            "authority_prefix": "mount-rs/lease-authority"
                        },
                        "blocks": {"kind": "memory"}
                    }
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap();
        let Some(SplitStorageConfig {
            metadata:
                StorageProvider::FoundationDb {
                    lease_authority, ..
                },
            blocks: StorageProvider::Memory,
            ..
        }) = shared_spec.storage
        else {
            panic!("expected shared-provider FoundationDB metadata and memory blocks");
        };
        assert_eq!(
            lease_authority,
            mount_rs_sdk::FoundationDbLeaseAuthority::SharedProvider {
                authority_prefix: "mount-rs/lease-authority".to_owned(),
            }
        );

        let missing_authority = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {
                            "kind": "foundationdb",
                            "cluster_file": "fdb.cluster"
                        },
                        "blocks": {"kind": "memory"}
                    }
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap_err();
        assert!(missing_authority.message().contains("lease_authority"));

        let invalid_authority = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {
                            "kind": "foundationdb",
                            "cluster_file": "fdb.cluster",
                            "lease_authority": "host-clock"
                        },
                        "blocks": {"kind": "memory"}
                    }
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap_err();
        assert!(
            invalid_authority
                .message()
                .contains("persisted-single-authority")
        );
    }

    #[test]
    fn explicit_exclusive_ownership_is_accepted() {
        let mut value: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        value["driver"]["storage"]["ownership_mode"] = serde_json::json!("exclusive");
        let spec = parse_config_str(&value.to_string(), Path::new("/tmp")).unwrap();
        assert!(!spec.storage.as_ref().unwrap().concurrent_writes);
        assert!(spec.storage.as_ref().unwrap().writeback);
    }

    #[test]
    fn explicit_shared_requires_a_checkout_path() {
        let mut value: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        value["driver"]["storage"]["ownership_mode"] = serde_json::json!("shared");
        let error = parse_config_str(&value.to_string(), Path::new("/tmp")).unwrap_err();
        assert!(error.message().contains("checkout_path"));
    }

    #[test]
    fn shared_checkout_requires_supported_providers_and_rejects_invalid_paths() {
        let mut value: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        value["driver"]["storage"]["ownership_mode"] = serde_json::json!("shared");
        value["driver"]["storage"]["checkout_path"] = serde_json::json!("/project");
        assert!(parse_config_str(&value.to_string(), Path::new("/tmp")).is_err());
        value["driver"]["storage"]["metadata"] =
            serde_json::json!({"kind":"sqlite","path":"/tmp/shared-meta.sqlite"});
        value["driver"]["storage"]["blocks"] =
            serde_json::json!({"kind":"sqlite","path":"/tmp/shared-blocks.sqlite"});
        assert!(parse_config_str(&value.to_string(), Path::new("/tmp")).is_ok());
        for invalid in ["", "relative", "/project/../other", "/project//child"] {
            value["driver"]["storage"]["checkout_path"] = serde_json::json!(invalid);
            assert!(parse_config_str(&value.to_string(), Path::new("/tmp")).is_err());
        }
        value["driver"]["storage"]["checkout_path"] = serde_json::json!("/project");
        value["driver"]["storage"]["ownership_mode"] = serde_json::json!("exclusive");
        assert!(parse_config_str(&value.to_string(), Path::new("/tmp")).is_err());
        value["driver"]["storage"]
            .as_object_mut()
            .unwrap()
            .remove("ownership_mode");
        assert!(parse_config_str(&value.to_string(), Path::new("/tmp")).is_err());
    }

    #[test]
    fn ownership_mode_rejects_conflicting_legacy_option() {
        let mut value: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        value["driver"]["storage"]["ownership_mode"] = serde_json::json!("exclusive");
        value["driver"]["storage"]["concurrent_writes"] = serde_json::json!(true);
        let error = parse_config_str(&value.to_string(), Path::new("/tmp")).unwrap_err();
        assert!(error.message().contains("conflicts"));
    }

    #[test]
    fn shared_ownership_accepts_supported_providers_and_agreeing_legacy_option() {
        let mut value = serde_json::json!({"version": 1, "driver": {
            "kind": "splitstore", "storage": {
                "ownership_mode": "shared",
                "checkout_path": "/project",
                "metadata": {"kind": "sqlite", "path": "/tmp/meta.sqlite"},
                "blocks": {"kind": "sqlite", "path": "/tmp/blocks.sqlite"}
            }
        }});
        for legacy in [None, Some(true)] {
            if let Some(legacy) = legacy {
                value["driver"]["storage"]["concurrent_writes"] = serde_json::json!(legacy);
            }
            let spec = parse_config_str(&value.to_string(), Path::new("/tmp")).unwrap();
            let storage = spec.storage.unwrap();
            assert!(storage.concurrent_writes);
            assert!(storage.delegated);
            assert_eq!(storage.checkout_path.as_deref(), Some("/project"));
            assert!(!storage.writeback);
        }
    }

    #[test]
    fn ownership_rejects_invalid_names_and_retains_legacy_write_through() {
        let mut value: Value = serde_json::from_str(SPLIT_MEMORY).unwrap();
        let legacy = parse_config_str(&value.to_string(), Path::new("/tmp")).unwrap();
        assert!(!legacy.storage.unwrap().writeback);
        for invalid in [
            serde_json::json!("single-host"),
            serde_json::json!(true),
            serde_json::json!(null),
        ] {
            value["driver"]["storage"]["ownership_mode"] = invalid;
            assert!(parse_config_str(&value.to_string(), Path::new("/tmp")).is_err());
        }
        value["driver"]["storage"]["ownership_mode"] = serde_json::json!("exclusive");
        value["driver"]["storage"]["concurrent_writes"] = serde_json::json!(false);
        assert!(
            parse_config_str(&value.to_string(), Path::new("/tmp"))
                .unwrap()
                .storage
                .unwrap()
                .writeback
        );
    }

    #[test]
    fn static_validation_does_not_require_provider_credentials() {
        let spec = parse_config_str(SPLIT_MEMORY, Path::new("/tmp")).unwrap();
        assert_eq!(spec.storage.as_ref().unwrap().chunk_size_bytes, 4096);
        assert!(validate_resolved_options(&spec.to_options()).is_ok());
    }

    #[test]
    fn local_sqlite_nfs_lock_profile_cannot_be_used_for_shared_views() {
        let options = CliOptions {
            sqlite_single_host: true,
            also_mountpoints: vec![PathBuf::from("/tmp/second-view")],
            ..CliOptions::default()
        };
        let error = validate_resolved_options(&options)
            .expect_err("the local SQLite profile is incompatible with shared views");
        assert!(error.message().contains("shared NFS mounts"));
    }

    #[test]
    fn concurrent_tidb_config_accepts_shared_blocks_and_rejects_local_blocks() {
        let config = |blocks: Value| {
            serde_json::json!({
                "version": 1,
                "driver": {"kind": "splitstore", "storage": {
                    "concurrent_writes": true,
                    "metadata": {"kind": "tidb", "connection": {"env": "MOUNT_RS_TIDB_URL"},
                                 "volume_key": "shared-tidb", "durable": true},
                    "blocks": blocks
                }}
            })
        };
        for blocks in [
            serde_json::json!({"kind": "tidb", "connection": {"env": "MOUNT_RS_TIDB_URL"},
                               "volume_key": "shared-tidb-blocks", "durable": true}),
            serde_json::json!({"kind": "rustfs", "endpoint": "http://127.0.0.1:9000",
                               "bucket": "test", "prefix": "shared-tidb", "region": "us-east-1",
                               "access_key_id": {"env": "RUSTFS_ACCESS_KEY_ID"},
                               "secret_access_key": {"env": "RUSTFS_SECRET_ACCESS_KEY"}}),
        ] {
            let valid = config(blocks);
            parse_config_str(&valid.to_string(), Path::new("/tmp"))
                .expect("TiDB supports independent clients with shared blocks");
            let mut unused_ttl = valid;
            unused_ttl["driver"]["storage"]["lease_ttl_ms"] = serde_json::json!(1000);
            assert!(parse_config_str(&unused_ttl.to_string(), Path::new("/tmp")).is_err());
        }
        for blocks in [
            serde_json::json!({"kind": "memory"}),
            serde_json::json!({"kind": "sqlite", "path": "blocks.sqlite"}),
        ] {
            let error = parse_config_str(&config(blocks).to_string(), Path::new("/tmp"))
                .expect_err("TiDB requires blocks shared across hosts");
            assert!(error.message().contains("shared block"));
        }
    }

    #[test]
    fn concurrent_fdb_config_rejects_blocks_local_to_one_process_or_host() {
        for blocks in [
            serde_json::json!({"kind": "memory"}),
            serde_json::json!({"kind": "sqlite", "path": "local-blocks.sqlite"}),
        ] {
            let config = serde_json::json!({
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "concurrent_writes": true,
                        "metadata": {
                            "kind": "foundationdb",
                            "cluster_file": "/nonexistent/fdb.cluster",
                            "volume_key": "shared-test",
                            "durable": true,
                            "lease_authority": "revision-cas"
                        },
                        "blocks": blocks
                    }
                }
            });
            let error = parse_config_str(&config.to_string(), Path::new("/tmp"))
                .expect_err("process-local blocks must fail static validation");
            assert!(error.message().contains("config.driver.storage.blocks"));
            assert!(error.message().contains("shared block"));
        }
    }

    #[test]
    fn concurrent_sqlite_config_requires_local_durable_metadata_and_blocks() {
        for (metadata, blocks) in [
            (
                serde_json::json!({"kind": "sqlite", "path": ":memory:"}),
                serde_json::json!({"kind": "sqlite", "path": "blocks.sqlite"}),
            ),
            (
                serde_json::json!({"kind": "sqlite", "path": "metadata.sqlite"}),
                serde_json::json!({"kind": "memory"}),
            ),
            (
                serde_json::json!({"kind": "pglite", "connection": {"env": "PGLITE_DATABASE_URL"}}),
                serde_json::json!({"kind": "sqlite", "path": "blocks.sqlite"}),
            ),
        ] {
            let config = serde_json::json!({
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "concurrent_writes": true,
                        "metadata": metadata,
                        "blocks": blocks
                    }
                }
            });
            assert!(parse_config_str(&config.to_string(), Path::new("/tmp")).is_err());
        }
        let valid = serde_json::json!({
            "version": 1,
            "driver": {
                "kind": "splitstore",
                "storage": {
                    "concurrent_writes": true,
                    "metadata": {"kind": "sqlite", "path": "metadata.sqlite"},
                    "blocks": {"kind": "sqlite", "path": "blocks.sqlite"}
                }
            }
        });
        parse_config_str(&valid.to_string(), Path::new("/tmp"))
            .expect("two local SQLite files support same-host concurrent mode");
        let mut legacy = valid;
        legacy["driver"]["storage"]["concurrent_writes"] = serde_json::json!(false);
        legacy["driver"]["storage"]["metadata"]["path"] = serde_json::json!(":memory:");
        parse_config_str(&legacy.to_string(), Path::new("/tmp"))
            .expect("nonconcurrent SQLite path parsing remains compatible");
    }

    #[test]
    fn rustfs_is_named_block_only_provider_with_environment_credentials() {
        let config = serde_json::json!({
            "version": 1,
            "driver": {
                "kind": "splitstore",
                "storage": {
                    "metadata": {"kind": "sqlite", "path": "metadata.sqlite"},
                    "blocks": {
                        "kind": "rustfs",
                        "endpoint": "http://127.0.0.1:9878",
                        "bucket": "mount-rs-test",
                        "region": "us-east-1",
                        "prefix": "mount-rs/test",
                        "access_key_id": {"env": "RUSTFS_ACCESS_KEY_ID"},
                        "secret_access_key": {"env": "RUSTFS_SECRET_ACCESS_KEY"}
                    }
                }
            }
        });
        let spec = parse_config_str(&config.to_string(), Path::new("/tmp"))
            .expect("RustFS block config should parse without opening backend");
        assert!(matches!(
            spec.storage.unwrap().blocks,
            StorageProvider::RustFs { .. }
        ));
        let metadata = serde_json::json!({
            "version": 1,
            "driver": {
                "kind": "splitstore",
                "storage": {
                    "metadata": config["driver"]["storage"]["blocks"],
                    "blocks": {"kind": "memory"}
                }
            }
        });
        let error = parse_config_str(&metadata.to_string(), Path::new("/tmp"))
            .expect_err("RustFS does not publish metadata revision CAS");
        assert!(error.message().contains("block-only"));
    }

    #[test]
    fn rustfs_durability_requires_an_explicit_caller_assertion() {
        let mut config = serde_json::json!({
            "version": 1,
            "driver": {
                "kind": "splitstore",
                "storage": {
                    "metadata": {"kind": "sqlite", "path": "metadata.sqlite"},
                    "blocks": {
                        "kind": "rustfs",
                        "endpoint": "http://127.0.0.1:9878",
                        "bucket": "mount-rs-test",
                        "region": "us-east-1",
                        "prefix": "mount-rs/test",
                        "access_key_id": {"env": "RUSTFS_ACCESS_KEY_ID"},
                        "secret_access_key": {"env": "RUSTFS_SECRET_ACCESS_KEY"}
                    }
                }
            }
        });
        let spec = parse_config_str(&config.to_string(), Path::new("/tmp"))
            .expect("RustFS durability defaults to caller-unasserted");
        assert!(matches!(
            spec.storage.unwrap().blocks,
            StorageProvider::RustFs { durable: false, .. }
        ));
        config["driver"]["storage"]["blocks"]["durable"] = serde_json::json!(true);
        let spec = parse_config_str(&config.to_string(), Path::new("/tmp"))
            .expect("explicit RustFS durability assertion is accepted");
        assert!(matches!(
            spec.storage.unwrap().blocks,
            StorageProvider::RustFs { durable: true, .. }
        ));
    }

    #[test]
    fn rustfs_endpoint_paths_fail_static_validation_without_echoing_them() {
        let mut config = serde_json::json!({
            "version": 1,
            "driver": {
                "kind": "splitstore",
                "storage": {
                    "metadata": {"kind": "sqlite", "path": "metadata.sqlite"},
                    "blocks": {
                        "kind": "rustfs",
                        "endpoint": "https://example.invalid",
                        "bucket": "mount-rs-test",
                        "region": "us-east-1",
                        "prefix": "mount-rs/test",
                        "access_key_id": {"env": "RUSTFS_ACCESS_KEY_ID"},
                        "secret_access_key": {"env": "RUSTFS_SECRET_ACCESS_KEY"}
                    }
                }
            }
        });
        for endpoint in [
            "https://example.invalid/tenant-secret",
            "https://example.invalid//",
            "https://example.invalid/%2F",
            "https://example.invalid:tenant-secret",
            "https://example.invalid:0",
            "https://example.invalid:65536",
        ] {
            config["driver"]["storage"]["blocks"]["endpoint"] = serde_json::json!(endpoint);
            let error = parse_config_str(&config.to_string(), Path::new("/tmp"))
                .expect_err("RustFS endpoint paths must be rejected before provider open");
            assert!(error.message().contains("endpoint"), "{error}");
            assert!(!error.message().contains("tenant-secret"), "{error}");
        }
        config["driver"]["storage"]["blocks"]["endpoint"] =
            serde_json::json!("https://example.invalid/");
        parse_config_str(&config.to_string(), Path::new("/tmp"))
            .expect("one optional trailing slash remains valid");
        config["driver"]["storage"]["blocks"]["endpoint"] = serde_json::json!("https://[::1]:443/");
        parse_config_str(&config.to_string(), Path::new("/tmp"))
            .expect("bracketed IPv6 with a numeric port remains valid");
    }

    #[test]
    fn rustfs_provider_debug_omits_endpoint_path_values() {
        let mut provider = StorageProvider::RustFs {
            endpoint: "https://example.invalid/tenant-secret".to_owned(),
            bucket: "mount-rs-test".to_owned(),
            region: "us-east-1".to_owned(),
            prefix: "mount-rs/test".to_owned(),
            access_key_id: EnvReference {
                name: "RUSTFS_ACCESS_KEY_ID".to_owned(),
            },
            secret_access_key: EnvReference {
                name: "RUSTFS_SECRET_ACCESS_KEY".to_owned(),
            },
            durable: false,
        };
        let debug = format!("{provider:?}");
        assert!(debug.contains("https://example.invalid"));
        assert!(!debug.contains("tenant-secret"), "{debug}");
        if let StorageProvider::RustFs { endpoint, .. } = &mut provider {
            *endpoint = "https://example.invalid:tenant-secret".to_owned();
        }
        let debug = format!("{provider:?}");
        assert!(!debug.contains("tenant-secret"), "{debug}");
    }

    #[test]
    fn explicit_lease_ttl_is_positive_milliseconds() {
        let spec = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {"kind": "memory"},
                        "blocks": {"kind": "memory"},
                        "lease_ttl_ms": 120000
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap();
        assert_eq!(spec.storage.as_ref().unwrap().lease_ttl_ms, Some(120_000));
        assert_eq!(
            spec.storage
                .as_ref()
                .unwrap()
                .runtime
                .unwrap()
                .read_lease_cache_window,
            std::time::Duration::from_secs(30)
        );

        let error = parse_config_str(
            r#"{
                "version": 1,
                "driver": {
                    "kind": "splitstore",
                    "storage": {
                        "metadata": {"kind": "memory"},
                        "blocks": {"kind": "memory"},
                        "lease_ttl_ms": 0
                    }
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(error.message().contains("lease_ttl_ms"));
        assert!(error.message().contains("greater than zero"));
    }

    #[test]
    fn default_owner_is_unique_and_explicit_owner_is_validated() {
        let first = unique_default_owner();
        let second = unique_default_owner();
        assert_ne!(first, second);
        let first_parts: Vec<_> = first.split('-').collect();
        let second_parts: Vec<_> = second.split('-').collect();
        assert_eq!(first_parts.len(), 5);
        assert_eq!(second_parts.len(), 5);
        assert_eq!(&first_parts[..3], &["mount", "rs", "cli"]);
        assert_eq!(first_parts[3].len(), 32);
        assert_eq!(first_parts[3], second_parts[3]);
        assert!(validate_owner("writer-a_1").is_ok());
        assert!(validate_owner("writer with spaces").is_err());
    }

    #[test]
    fn explicit_cli_flags_override_config_but_defaults_do_not() {
        let path = std::env::temp_dir().join(format!(
            "mount-rs-cli-config-{}-{}.json",
            std::process::id(),
            unique_default_owner()
        ));
        std::fs::write(
            &path,
            r#"{
                "version": 1,
                "transport": "nfs",
                "quiet": true,
                "driver": {"kind": "memory"}
            }"#,
        )
        .unwrap();

        let raw = match parse_args([
            "mount-rs",
            "--config",
            path.to_str().unwrap(),
            "--transport",
            "fuse",
        ])
        .unwrap()
        {
            Command::Mount(options) => options,
            other => panic!("expected mount, got {other:?}"),
        };
        let resolved = resolve_cli_options(raw).unwrap();
        assert_eq!(resolved.transport, TransportChoice::Fuse);
        assert!(resolved.quiet);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn redaction_removes_url_and_query_credentials() {
        let message = redact_diagnostic(
            "connect postgres://user:secret@host/db?password=another&token=third",
        );
        assert!(!message.contains("secret"));
        assert!(!message.contains("another"));
        assert!(!message.contains("third"));
        assert!(message.contains("[REDACTED]"));
    }

    #[test]
    fn aggregate_cache_capacity_reserves_all_drives_before_opening() {
        let drive = |id: &str| {
            serde_json::json!({"id":id,"token":{"env":"TEST_TOKEN"},
            "driver":{"kind":"splitstore","storage":{
                "metadata":{"kind":"memory"},"blocks":{"kind":"memory"},
                "block_cache":{"max_bytes":1024,"max_entries":8},
                "disk_cache":{"root":".","scope":id,"max_bytes":2048,"max_entries":8}
            }}})
        };
        let mut source = serde_json::json!({"version":1,"http":{
            "cache_capacity":{"ram_bytes":2048,"disk_bytes":4096},
            "drives":[drive("a"),drive("b")]
        }});
        let with_pagers = 2048 + 2 * mount_rs_sdk::DiskCacheBudget::HYBRID_PAGER_BYTES;
        for budget in [None, Some(serde_json::json!({"workers":4,"fill_copies":2}))] {
            if let Some(budget) = budget {
                source["http"]["disk_cache_budget"] = budget;
            }
            source["http"]["cache_capacity"]["ram_bytes"] = (with_pagers - 1).into();
            assert!(parse_config_str(&source.to_string(), Path::new(".")).is_err());
            source["http"]["cache_capacity"]["ram_bytes"] = with_pagers.into();
            assert!(parse_config_str(&source.to_string(), Path::new(".")).is_ok());
        }
        source["http"]["disk_cache_budget"] =
            serde_json::json!({"workers":4,"fill_copies":2,"hybrid":false});
        source["http"]["cache_capacity"]["ram_bytes"] = 2048.into();
        assert!(parse_config_str(&source.to_string(), Path::new(".")).is_ok());
        for limits in [
            serde_json::json!({"ram_bytes":2047,"disk_bytes":4096}),
            serde_json::json!({"ram_bytes":2048,"disk_bytes":4095}),
            serde_json::json!({"ram_bytes":2048}),
            serde_json::json!({"ram_bytes":-1,"disk_bytes":4096}),
            serde_json::json!({"ram_bytes":2048,"disk_bytes":4096,"extra":1}),
        ] {
            source["http"]["cache_capacity"] = limits;
            assert!(parse_config_str(&source.to_string(), Path::new(".")).is_err());
        }
        source["http"]["disk_cache_budget"] =
            serde_json::json!({"workers":4,"fill_copies":2,"hot_bytes":4096,"hybrid":true});
        let total = 2048 + 4096 + 2 * mount_rs_sdk::DiskCacheBudget::HYBRID_PAGER_BYTES;
        let mut mixed = source.clone();
        mixed["http"]["drives"][0]["driver"]["storage"]["disk_cache"]["hybrid"] = false.into();
        let mixed_total = total - mount_rs_sdk::DiskCacheBudget::HYBRID_PAGER_BYTES;
        mixed["http"]["cache_capacity"] =
            serde_json::json!({"ram_bytes":mixed_total,"disk_bytes":4096});
        assert!(parse_config_str(&mixed.to_string(), Path::new(".")).is_ok());
        mixed["http"]["cache_capacity"]["ram_bytes"] = (mixed_total - 1).into();
        assert!(parse_config_str(&mixed.to_string(), Path::new(".")).is_err());
        source["http"]["cache_capacity"] = serde_json::json!({"ram_bytes":total,"disk_bytes":4096});
        assert!(parse_config_str(&source.to_string(), Path::new(".")).is_ok());
        source["http"]["cache_capacity"]["ram_bytes"] = serde_json::json!(total - 1);
        assert!(parse_config_str(&source.to_string(), Path::new(".")).is_err());
        source["http"]["cache_capacity"] =
            serde_json::json!({"ram_bytes":u64::MAX,"disk_bytes":u64::MAX});
        for index in 0..2 {
            source["http"]["drives"][index]["driver"]["storage"]["disk_cache"]["max_bytes"] =
                serde_json::json!(u64::MAX);
        }
        assert!(parse_config_str(&source.to_string(), Path::new(".")).is_err());
    }

    #[test]
    fn ingress_only_config_resolves_peer_files_and_requires_redis_env_reference() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod"
        }}});
        let base = Path::new("/etc/mount-rs");
        let config = parse_config_str(&source.to_string(), base)
            .unwrap()
            .http
            .unwrap();
        assert!(config.drives.is_empty());
        assert_eq!(config.forwarding.unwrap().peers, base.join("peers.json"));
        source["http"]["forwarding"]["redis_url"] = serde_json::json!("redis://localhost/");
        assert!(parse_config_str(&source.to_string(), base).is_err());
        source["http"].as_object_mut().unwrap().remove("forwarding");
        assert!(parse_config_str(&source.to_string(), base).is_err());
    }

    #[test]
    fn redis_ca_and_plaintext_opt_in_are_optional_and_strictly_typed() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod"
        }}});
        let base = Path::new("/etc/mount-rs");
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), base)
                .map(|config| config.http.unwrap().forwarding.unwrap())
        };
        let defaults = parse(&source).unwrap();
        assert_eq!(defaults.redis_ca, None);
        assert!(!defaults.allow_plaintext_redis);

        source["http"]["forwarding"]["redis_ca"] = "redis-ca.pem".into();
        source["http"]["forwarding"]["allow_plaintext_redis"] = true.into();
        let set = parse(&source).unwrap();
        assert_eq!(set.redis_ca, Some(base.join("redis-ca.pem")));
        assert!(set.allow_plaintext_redis);
        source["http"]["forwarding"]["redis_ca"] = "/secrets/redis-ca.pem".into();
        assert_eq!(
            parse(&source).unwrap().redis_ca,
            Some(PathBuf::from("/secrets/redis-ca.pem"))
        );

        for (key, invalid) in [
            ("redis_ca", serde_json::json!("")),
            ("redis_ca", serde_json::json!(true)),
            ("redis_ca", serde_json::json!({"env":"REDIS_CA"})),
            ("allow_plaintext_redis", serde_json::json!("true")),
            ("allow_plaintext_redis", serde_json::json!(1)),
        ] {
            let mut source = source.clone();
            source["http"]["forwarding"][key] = invalid;
            assert!(parse(&source).is_err(), "{key}");
        }
        // A misspelled key is refused rather than silently ignored.
        source["http"]["forwarding"]["allow_plaintext"] = true.into();
        assert!(parse(&source).is_err());
    }

    fn sentinel_source(sentinel: serde_json::Value) -> serde_json::Value {
        serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","namespace":"prod","redis_sentinel":sentinel
        }}})
    }

    fn parse_forwarding_source(
        source: &serde_json::Value,
    ) -> Result<ForwardingConfig, ConfigError> {
        parse_config_str(&source.to_string(), Path::new("/etc/mount-rs"))
            .map(|config| config.http.unwrap().forwarding.unwrap())
    }

    #[test]
    fn redis_sentinel_takes_addresses_a_service_and_separate_credentials() {
        let minimal = parse_forwarding_source(&sentinel_source(serde_json::json!({
            "sentinels":["sentinel-1.internal:26379"],"service":"mount-rs"
        })))
        .unwrap();
        assert_eq!(minimal.redis_url, None);
        let sentinel = minimal.redis_sentinel.unwrap();
        assert_eq!(
            sentinel,
            RedisSentinelConfig {
                sentinels: vec![SentinelAddress {
                    host: "sentinel-1.internal".into(),
                    port: 26379
                }],
                service: "mount-rs".into(),
                // TLS unless it is turned off.
                tls: true,
                username: None,
                password: None,
                sentinel_username: None,
                sentinel_password: None,
                database: 0,
            }
        );

        let mut source = sentinel_source(serde_json::json!({
            "sentinels":["10.0.0.1:26379","[2001:db8::2]:26380","sentinel-3:26379"],
            "service":"registry_1.a","tls":true,"database":3,
            "username":"svc","password":{"env":"REDIS_PASSWORD"},
            "sentinel_username":"watcher","sentinel_password":{"env":"SENTINEL_PASSWORD"}
        }));
        source["http"]["forwarding"]["redis_ca"] = "redis-ca.pem".into();
        let full = parse_forwarding_source(&source).unwrap();
        assert_eq!(
            full.redis_ca,
            Some(PathBuf::from("/etc/mount-rs/redis-ca.pem"))
        );
        let sentinel = full.redis_sentinel.unwrap();
        assert_eq!(
            sentinel
                .sentinels
                .iter()
                .map(|address| (address.host.as_str(), address.port))
                .collect::<Vec<_>>(),
            [
                ("10.0.0.1", 26379),
                ("2001:db8::2", 26380),
                ("sentinel-3", 26379)
            ]
        );
        assert_eq!(sentinel.service, "registry_1.a");
        assert_eq!(sentinel.database, 3);
        assert_eq!(sentinel.username.as_deref(), Some("svc"));
        assert_eq!(sentinel.password.unwrap().name, "REDIS_PASSWORD");
        assert_eq!(sentinel.sentinel_username.as_deref(), Some("watcher"));
        assert_eq!(
            sentinel.sentinel_password.unwrap().name,
            "SENTINEL_PASSWORD"
        );
    }

    #[test]
    fn redis_sentinel_and_redis_url_are_alternatives() {
        let sentinel = serde_json::json!({"sentinels":["127.0.0.1:26379"],"service":"mount-rs"});
        let mut both = sentinel_source(sentinel.clone());
        both["http"]["forwarding"]["redis_url"] = serde_json::json!({"env":"MOUNT_REGISTRY"});
        let error = parse_forwarding_source(&both).unwrap_err().to_string();
        assert!(
            error.contains("config.http.forwarding.redis_sentinel"),
            "{error}"
        );
        assert!(
            error.contains("cannot be combined with redis_url"),
            "{error}"
        );

        let mut neither = sentinel_source(sentinel);
        let forwarding = neither["http"]["forwarding"].as_object_mut().unwrap();
        forwarding.remove("redis_sentinel");
        let error = parse_forwarding_source(&neither).unwrap_err().to_string();
        assert!(
            error.contains("requires redis_url (one Redis server) or redis_sentinel"),
            "{error}"
        );
    }

    #[test]
    fn redis_sentinel_fields_are_validated() {
        let valid = serde_json::json!({
            "sentinels":["127.0.0.1:26379","127.0.0.1:26380"],"service":"mount-rs"
        });
        assert!(parse_forwarding_source(&sentinel_source(valid.clone())).is_ok());
        let rejected = |key: &str, value: serde_json::Value, expected: &str| {
            let mut sentinel = valid.clone();
            if value.is_null() {
                sentinel.as_object_mut().unwrap().remove(key);
            } else {
                sentinel[key] = value;
            }
            let error = parse_forwarding_source(&sentinel_source(sentinel))
                .expect_err(key)
                .to_string();
            assert!(error.contains(expected), "{key}: {error}");
        };
        let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
        rejected(
            "sentinels",
            json("null"),
            "redis_sentinel.sentinels: is required",
        );
        rejected("sentinels", json("[]"), "between 1 and 16");
        rejected(
            "sentinels",
            json(r#""127.0.0.1:26379""#),
            "must be an array",
        );
        rejected(
            "sentinels",
            serde_json::Value::Array(
                (0..17)
                    .map(|index| format!("127.0.0.1:{}", 26379 + index).into())
                    .collect(),
            ),
            "between 1 and 16",
        );
        for address in [
            r#"["127.0.0.1"]"#,
            r#"["127.0.0.1:0"]"#,
            r#"["127.0.0.1:65536"]"#,
            r#"[":26379"]"#,
            r#"["::1:26379"]"#,
            r#"["[::1]"]"#,
            r#"["[not-ipv6]:26379"]"#,
            r#"["redis://127.0.0.1:26379"]"#,
            r#"["user:secret@127.0.0.1:26379"]"#,
            r#"["127.0.0.1:26379/0"]"#,
            r#"[26379]"#,
        ] {
            rejected(
                "sentinels",
                json(address),
                "sentinels[0]: must be \"host:port\"",
            );
        }
        rejected(
            "sentinels",
            json(r#"["LOCALHOST:26379","localhost:26379"]"#),
            "sentinels[1]: is listed more than once",
        );
        rejected(
            "service",
            json("null"),
            "redis_sentinel.service: is required",
        );
        for service in [r#""""#, r#""my master""#, r#""a/b""#, "7"] {
            rejected("service", json(service), "redis_sentinel.service");
        }
        rejected("tls", json(r#""yes""#), "must be a boolean");
        rejected("username", json(r#""svc""#), "username: requires password");
        rejected("username", json(r#""""#), "must not be empty");
        rejected(
            "sentinel_username",
            json(r#""watcher""#),
            "sentinel_username: requires sentinel_password",
        );
        // A password is named by its environment variable, never written.
        rejected("password", json(r#""hunter2""#), "must be an object");
        rejected(
            "sentinel_password",
            json(r#"{"env":"not a name"}"#),
            "valid environment",
        );
        rejected("database", json("-1"), "unsigned integer");
        rejected("database", json("65536"), "between 0 and 65535");
        rejected("master", json(r#""mount-rs""#), "unknown field");
    }

    #[test]
    fn redis_sentinel_applies_the_plaintext_and_ca_rules_to_every_sentinel() {
        let plain = |sentinels: &[&str]| {
            sentinel_source(serde_json::json!({
                "sentinels":sentinels,"service":"mount-rs","tls":false
            }))
        };
        // Plaintext to this host only, unless it is explicitly allowed.
        let local = plain(&["127.0.0.1:26379", "localhost:26380", "[::1]:26381"]);
        assert!(
            !parse_forwarding_source(&local)
                .unwrap()
                .redis_sentinel
                .unwrap()
                .tls
        );
        let mut remote = plain(&["127.0.0.1:26379", "10.0.0.2:26379"]);
        let error = parse_forwarding_source(&remote).unwrap_err().to_string();
        assert!(error.contains("redis_sentinel.sentinels[1]"), "{error}");
        assert!(error.contains("allow_plaintext_redis"), "{error}");
        remote["http"]["forwarding"]["allow_plaintext_redis"] = true.into();
        assert!(parse_forwarding_source(&remote).is_ok());
        // With TLS any host is accepted, and only then may a CA be set.
        let mut tls = sentinel_source(serde_json::json!({
            "sentinels":["10.0.0.2:26379"],"service":"mount-rs"
        }));
        tls["http"]["forwarding"]["redis_ca"] = "redis-ca.pem".into();
        assert!(parse_forwarding_source(&tls).is_ok());
        let mut ca_without_tls = plain(&["127.0.0.1:26379"]);
        ca_without_tls["http"]["forwarding"]["redis_ca"] = "redis-ca.pem".into();
        let error = parse_forwarding_source(&ca_without_tls)
            .unwrap_err()
            .to_string();
        assert!(error.contains("redis_sentinel.tls"), "{error}");
        assert!(error.contains("redis_ca"), "{error}");
    }

    #[test]
    fn route_refresh_idle_window_defaults_to_five_ttls_and_is_bounded() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod",
            "refresh_active_routes":true
        }}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new(".")).map(|config| {
                config
                    .http
                    .unwrap()
                    .forwarding
                    .unwrap()
                    .route_refresh_idle_ttls
            })
        };
        assert_eq!(parse(&source).unwrap(), 5);
        source["http"]["forwarding"]["route_refresh_idle_ttls"] = 25.into();
        assert_eq!(parse(&source).unwrap(), 25);
        for invalid in [
            serde_json::json!(0),
            serde_json::json!(61),
            serde_json::json!("25"),
        ] {
            source["http"]["forwarding"]["route_refresh_idle_ttls"] = invalid;
            assert!(parse(&source).is_err());
        }
    }

    #[test]
    fn active_route_refresh_defaults_on_and_can_be_turned_off() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod"
        }}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new(".")).map(|config| {
                config
                    .http
                    .unwrap()
                    .forwarding
                    .unwrap()
                    .refresh_active_routes
            })
        };
        assert!(parse(&source).unwrap());
        source["http"]["forwarding"]["refresh_active_routes"] = false.into();
        assert!(!parse(&source).unwrap());
        source["http"]["forwarding"]["refresh_active_routes"] = "false".into();
        assert!(parse(&source).is_err());
    }

    #[test]
    fn failover_is_off_by_default_and_its_keys_are_bounded() {
        let drive = |metadata: serde_json::Value| {
            serde_json::json!({"id":"shared","token":{"env":"TOKEN"},"driver":{
                "kind":"splitstore","storage":{
                    "metadata":metadata,
                    "blocks":{"kind":"local","path":"blocks"},
                    "chunk_size_bytes":65536}}})
        };
        let sqlite = serde_json::json!({"kind":"sqlite","path":"meta.db"});
        let mut source = serde_json::json!({"version":1,"http":{
            "drives":[drive(sqlite.clone())],
            "forwarding":{
                "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem",
                "ca":"ca.pem","bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},
                "namespace":"prod","owner":true
        }}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new("."))
                .map(|config| config.http.unwrap().forwarding.unwrap().failover)
        };
        // An owner without the key is not a candidate: nothing changes.
        assert_eq!(parse(&source).unwrap(), None);
        source["http"]["forwarding"]["failover"] = serde_json::json!({});
        assert_eq!(
            parse(&source).unwrap(),
            Some(FailoverConfig {
                poll_interval_ms: 1000,
                takeover_stagger_ms: 2000,
                fail_back: false,
                fail_back_after_seconds: 60,
            })
        );
        source["http"]["forwarding"]["failover"] = serde_json::json!({
            "poll_interval_ms":100,"takeover_stagger_ms":0,"fail_back":true,
            "fail_back_after_seconds":86400});
        assert_eq!(
            parse(&source).unwrap(),
            Some(FailoverConfig {
                poll_interval_ms: 100,
                takeover_stagger_ms: 0,
                fail_back: true,
                fail_back_after_seconds: 86_400,
            })
        );
        for (key, invalid) in [
            ("poll_interval_ms", serde_json::json!(99)),
            ("poll_interval_ms", serde_json::json!(10_001)),
            ("poll_interval_ms", serde_json::json!("1000")),
            ("takeover_stagger_ms", serde_json::json!(60_001)),
            ("takeover_stagger_ms", serde_json::json!(-1)),
            ("fail_back", serde_json::json!("true")),
            ("fail_back_after_seconds", serde_json::json!(9)),
            ("fail_back_after_seconds", serde_json::json!(86_401)),
            ("route_ttl_ms", serde_json::json!(15_000)),
        ] {
            let mut bad = source.clone();
            bad["http"]["forwarding"]["failover"] = serde_json::json!({});
            bad["http"]["forwarding"]["failover"][key] = invalid.clone();
            let error = parse(&bad).unwrap_err();
            assert!(error.message().contains(key), "{key} {invalid}: {error:?}");
        }
        source["http"]["forwarding"]["failover"] = serde_json::json!([]);
        assert!(parse(&source).is_err());
        source["http"]["forwarding"]["failover"] = serde_json::json!({});

        // Only an owner can be a candidate, and only for drives with a
        // writer lease on storage that another server can also reach.
        let mut ingress = source.clone();
        ingress["http"]["forwarding"]["owner"] = false.into();
        let error = parse(&ingress).unwrap_err();
        assert!(error.message().contains("requires owner"), "{error:?}");
        let mut empty = source.clone();
        empty["http"]["drives"] = serde_json::json!([]);
        assert!(parse(&empty).is_err());
        let mut memory = source.clone();
        memory["http"]["drives"] = serde_json::json!([drive(serde_json::json!({"kind":"memory"}))]);
        let error = parse(&memory).unwrap_err();
        assert!(error.message().contains("not memory"), "{error:?}");
        let mut concurrent = source.clone();
        concurrent["http"]["drives"][0]["driver"]["storage"]["concurrent_writes"] = true.into();
        assert!(parse(&concurrent).is_err());
        // Without failover the same storage is accepted as before.
        memory["http"]["forwarding"]
            .as_object_mut()
            .unwrap()
            .remove("failover");
        assert_eq!(parse(&memory).unwrap(), None);
    }

    #[test]
    fn peer_connections_default_to_four_and_are_bounded() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod"
        }}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new("."))
                .map(|config| config.http.unwrap().forwarding.unwrap().peer_connections)
        };
        assert_eq!(parse(&source).unwrap(), 4);
        for valid in [1, 16] {
            source["http"]["forwarding"]["peer_connections"] = valid.into();
            assert_eq!(parse(&source).unwrap(), valid);
        }
        for invalid in [
            serde_json::json!(0),
            serde_json::json!(17),
            serde_json::json!("4"),
        ] {
            source["http"]["forwarding"]["peer_connections"] = invalid;
            assert!(parse(&source).is_err());
        }
    }

    #[test]
    fn membership_reload_polls_every_thirty_seconds_and_can_be_turned_off() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod"
        }}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new(".")).map(|config| {
                config
                    .http
                    .unwrap()
                    .forwarding
                    .unwrap()
                    .membership_reload_seconds
            })
        };
        assert_eq!(parse(&source).unwrap(), 30);
        for valid in [0, 1, 3600] {
            source["http"]["forwarding"]["membership_reload_seconds"] = valid.into();
            assert_eq!(parse(&source).unwrap(), valid);
        }
        for invalid in [
            serde_json::json!(3601),
            serde_json::json!(-1),
            serde_json::json!(1.5),
            serde_json::json!("30"),
            serde_json::json!(false),
        ] {
            source["http"]["forwarding"]["membership_reload_seconds"] = invalid;
            assert!(parse(&source).is_err());
        }
    }

    #[test]
    fn member_capacity_is_derived_unless_set_and_is_bounded() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[],"forwarding":{
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod"
        }}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new("."))
                .map(|config| config.http.unwrap().forwarding.unwrap().max_members)
        };
        assert_eq!(parse(&source).unwrap(), None);
        for valid in [1, 1024] {
            source["http"]["forwarding"]["max_members"] = valid.into();
            assert_eq!(parse(&source).unwrap(), Some(valid));
        }
        for invalid in [
            serde_json::json!(0),
            serde_json::json!(1025),
            serde_json::json!("64"),
        ] {
            source["http"]["forwarding"]["max_members"] = invalid;
            assert!(parse(&source).is_err());
        }
        source["http"]["forwarding"]["max_members"] = 64.into();
        source["http"]["forwarding"]["membership_reload"] = 30.into();
        assert!(parse(&source).is_err());
    }

    #[test]
    fn session_limits_default_to_the_former_fixed_values_and_are_bounded() {
        let mut source = serde_json::json!({"version":1,"http":{"remote_sessions":true,"drives":[{
            "id":"volume","token":{"env":"TEST_TOKEN"},"driver":{"kind":"splitstore","storage":{
                "metadata":{"kind":"memory"},"blocks":{"kind":"memory"}
            }}
        }]}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new("."))
                .map(|config| config.http.unwrap().sessions)
        };
        let defaults = SessionLimitsConfig {
            max_sessions: 4096,
            max_sessions_per_drive: 128,
            max_handles_per_session: 128,
            idle_timeout_seconds: 60,
        };
        assert_eq!(parse(&source).unwrap(), defaults);
        source["http"]["sessions"] = serde_json::json!({});
        assert_eq!(parse(&source).unwrap(), defaults);
        // One key set leaves the others at their defaults.
        source["http"]["sessions"] = serde_json::json!({"idle_timeout_seconds": 300});
        assert_eq!(
            parse(&source).unwrap(),
            SessionLimitsConfig {
                idle_timeout_seconds: 300,
                ..defaults
            }
        );
        for (key, maximum) in [
            ("max_sessions", 65536u64),
            ("max_sessions_per_drive", 4096),
            ("max_handles_per_session", 4096),
            ("idle_timeout_seconds", 3600),
        ] {
            for valid in [1, maximum] {
                source["http"]["sessions"] = serde_json::json!({ key: valid });
                assert!(parse(&source).is_ok(), "{key}={valid}");
            }
            for invalid in [
                serde_json::json!(0),
                serde_json::json!(maximum + 1),
                serde_json::json!(-1),
                serde_json::json!(1.5),
                serde_json::json!("1"),
                serde_json::json!(null),
            ] {
                source["http"]["sessions"] = serde_json::json!({ key: invalid });
                assert!(parse(&source).is_err(), "{key}={invalid}");
            }
        }
        source["http"]["sessions"] = serde_json::json!({
            "max_sessions": 1000, "max_sessions_per_drive": 10,
            "max_handles_per_session": 20, "idle_timeout_seconds": 30
        });
        assert_eq!(
            parse(&source).unwrap(),
            SessionLimitsConfig {
                max_sessions: 1000,
                max_sessions_per_drive: 10,
                max_handles_per_session: 20,
                idle_timeout_seconds: 30,
            }
        );
    }

    #[test]
    fn session_limits_reject_unknown_keys_wrong_shapes_and_disabled_sessions() {
        let mut source = serde_json::json!({"version":1,"http":{"remote_sessions":true,"drives":[{
            "id":"volume","token":{"env":"TEST_TOKEN"},"driver":{"kind":"splitstore","storage":{
                "metadata":{"kind":"memory"},"blocks":{"kind":"memory"}
            }}
        }]}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new("."))
                .map(|config| config.http.unwrap().sessions)
        };
        for invalid in [
            serde_json::json!({"max_session": 10}),
            serde_json::json!({"max_sessions": 10, "idle_timeout_ms": 1000}),
            serde_json::json!([]),
            serde_json::json!(128),
            serde_json::json!(null),
        ] {
            source["http"]["sessions"] = invalid;
            assert!(parse(&source).is_err());
        }
        // Limits for sessions that are not enabled would silently do nothing.
        source["http"]["sessions"] = serde_json::json!({"max_sessions": 10});
        assert!(parse(&source).is_ok());
        source["http"]["remote_sessions"] = false.into();
        assert!(parse(&source).is_err());
        source["http"]
            .as_object_mut()
            .unwrap()
            .remove("remote_sessions");
        assert!(parse(&source).is_err());
        source["http"].as_object_mut().unwrap().remove("sessions");
        assert!(parse(&source).is_ok());
    }

    #[test]
    fn a_drive_token_is_an_environment_variable_or_a_file() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[
            {"id":"a","token":{"file":"secrets/a.token"},"driver":{"kind":"memory"}},
            {"id":"b","token":{"file":"/run/secrets/b.token"},"driver":{"kind":"memory"}},
            {"id":"c","token":{"env":"TEST_TOKEN"},"driver":{"kind":"memory"}}
        ]}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new("/config-root"))
                .map(|config| config.http.unwrap())
        };
        let http = parse(&source).unwrap();
        assert_eq!(
            http.drives
                .iter()
                .map(|drive| drive.token.clone())
                .collect::<Vec<_>>(),
            [
                // Relative to the config file, like every other path in it.
                TokenSource::File("/config-root/secrets/a.token".into()),
                TokenSource::File("/run/secrets/b.token".into()),
                TokenSource::Env(EnvReference {
                    name: "TEST_TOKEN".into()
                }),
            ]
        );
        assert_eq!(http.token_reload_seconds, 30);
        for valid in [0, 1, 3600] {
            source["http"]["token_reload_seconds"] = valid.into();
            assert_eq!(parse(&source).unwrap().token_reload_seconds, valid);
        }
        for invalid in [
            serde_json::json!(3601),
            serde_json::json!(-1),
            serde_json::json!("30"),
        ] {
            source["http"]["token_reload_seconds"] = invalid;
            assert!(parse(&source).is_err());
        }
        source["http"]
            .as_object_mut()
            .unwrap()
            .remove("token_reload_seconds");

        for invalid in [
            serde_json::json!({"env":"TEST_TOKEN","file":"a.token"}),
            serde_json::json!({"file":""}),
            serde_json::json!({"file":7}),
            serde_json::json!({"file":"a.token","mode":"0600"}),
            serde_json::json!({}),
            serde_json::json!("a-token-written-into-the-config"),
        ] {
            let mut source = source.clone();
            source["http"]["drives"][0]["token"] = invalid;
            let error = parse(&source).unwrap_err().to_string();
            assert!(error.contains("config.http.drives[0].token"), "{error}");
            assert!(!error.contains("a-token-written"), "{error}");
        }
    }

    #[test]
    fn the_metrics_listener_is_off_unless_configured_and_loopback_unless_allowed() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[
            {"id":"c","token":{"env":"TEST_TOKEN"},"driver":{"kind":"memory"}}
        ]}});
        let parse = |source: &serde_json::Value| {
            parse_config_str(&source.to_string(), Path::new("."))
                .map(|config| config.http.unwrap().metrics)
        };
        assert_eq!(parse(&source).unwrap(), None);
        for (listen, allow) in [
            ("127.0.0.1:9464", None),
            ("[::1]:9464", None),
            ("127.0.0.1:0", Some(false)),
            ("0.0.0.0:9464", Some(true)),
            ("10.1.2.3:9464", Some(true)),
        ] {
            source["http"]["metrics"] = serde_json::json!({"listen": listen});
            if let Some(allow) = allow {
                source["http"]["metrics"]["allow_non_loopback"] = allow.into();
            }
            assert_eq!(
                parse(&source).unwrap(),
                Some(MetricsConfig {
                    listen: listen.parse().unwrap(),
                    allow_non_loopback: allow.unwrap_or(false),
                }),
                "{listen}"
            );
        }
        for refused in [
            serde_json::json!({"listen": "0.0.0.0:9464"}),
            serde_json::json!({"listen": "10.1.2.3:9464", "allow_non_loopback": false}),
            serde_json::json!({"listen": "[::]:9464"}),
        ] {
            source["http"]["metrics"] = refused;
            let error = parse(&source).unwrap_err().to_string();
            assert!(error.contains("config.http.metrics.listen"), "{error}");
            assert!(error.contains("loopback"), "{error}");
        }
        for invalid in [
            serde_json::json!({}),
            serde_json::json!(true),
            serde_json::json!("127.0.0.1:9464"),
            serde_json::json!({"listen": "localhost:9464"}),
            serde_json::json!({"listen": "127.0.0.1"}),
            serde_json::json!({"listen": 9464}),
            serde_json::json!({"listen": "127.0.0.1:9464", "path": "/metrics"}),
            serde_json::json!({"listen": "127.0.0.1:9464", "allow_non_loopback": "yes"}),
        ] {
            source["http"]["metrics"] = invalid.clone();
            assert!(parse(&source).is_err(), "{invalid}");
        }
    }

    #[test]
    fn a_reload_interval_needs_a_token_file() {
        let source = serde_json::json!({"version":1,"http":{"token_reload_seconds":5,"drives":[
            {"id":"c","token":{"env":"TEST_TOKEN"},"driver":{"kind":"memory"}}
        ]}});
        let error = parse_config_str(&source.to_string(), Path::new("."))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("config.http.token_reload_seconds"),
            "{error}"
        );
        assert!(
            error.contains("requires a drive whose token is a file"),
            "{error}"
        );
    }

    #[test]
    fn a_token_file_is_accepted_with_remote_sessions_and_forwarding() {
        // Sessions, a cluster owner and a failover candidate all read the
        // drive's one token set, which a reload replaces.
        let storage = serde_json::json!({
            "metadata":{"kind":"sqlite","path":"meta.db"},"blocks":{"kind":"memory"}
        });
        let drives = serde_json::json!([
            {"id":"first","token":{"env":"TEST_TOKEN"},"driver":{"kind":"splitstore","storage":storage}},
            {"id":"second","token":{"file":"second.token"},"driver":{"kind":"splitstore","storage":storage}}
        ]);
        let forwarding = serde_json::json!({
            "peers":"peers.json","certificate":"cert.pem","private_key":"key.pem","ca":"ca.pem",
            "bind":"0.0.0.0:0","redis_url":{"env":"MOUNT_REGISTRY"},"namespace":"prod"
        });
        let mut owner = forwarding.clone();
        owner["owner"] = true.into();
        let mut candidate = owner.clone();
        candidate["failover"] = serde_json::json!({});
        for http in [
            serde_json::json!({"remote_sessions":true,"drives":drives}),
            serde_json::json!({"forwarding":forwarding,"drives":drives}),
            serde_json::json!({"forwarding":owner,"drives":drives}),
            serde_json::json!({"remote_sessions":true,"forwarding":owner,"drives":drives}),
            serde_json::json!({"remote_sessions":true,"forwarding":candidate,
                "token_reload_seconds":5,"drives":drives}),
        ] {
            let source = serde_json::json!({"version":1,"http":http});
            let spec = parse_config_str(&source.to_string(), Path::new("/config-root"))
                .unwrap_or_else(|error| panic!("{source}: {error}"));
            let http = spec.http.expect("http");
            assert_eq!(
                http.drives[1].token,
                TokenSource::File("/config-root/second.token".into()),
            );
        }
    }

    #[test]
    fn shared_disk_budget_is_explicit_and_bounded() {
        let mut source = serde_json::json!({"version":1,"http":{"drives":[{
            "id":"memory","token":{"env":"TEST_TOKEN"},"driver":{"kind":"memory"}
        }]}});
        assert!(
            parse_config_str(&source.to_string(), Path::new("."))
                .unwrap()
                .http
                .unwrap()
                .disk_cache_budget
                .is_none()
        );
        source["http"]["disk_cache_budget"] = serde_json::json!({"workers":8,"fill_copies":4});
        let budget = parse_config_str(&source.to_string(), Path::new("."))
            .unwrap()
            .http
            .unwrap()
            .disk_cache_budget
            .unwrap();
        assert_eq!((budget.workers, budget.fill_copies), (8, 4));
        assert!(!budget.background_read_fills && !budget.io_uring);
        assert_eq!((budget.open_files, budget.segment_bytes), (None, 0));
        let no_files =
            parse_disk_budget(&serde_json::json!({"workers":2,"fill_copies":2,"open_files":0}))
                .unwrap();
        assert_eq!(no_files.open_files, Some(0));
        let explicit = parse_disk_budget(&serde_json::json!({
            "workers":4, "fill_copies":2, "background_read_fills":true, "io_uring":true, "open_files":128,"segment_bytes":8388608,"hybrid":true,"hot_bytes":65536
        }))
        .unwrap();
        assert!(explicit.background_read_fills && explicit.io_uring);
        use mount_rs_sdk::DiskCacheLayout;
        assert_eq!(budget.layout, DiskCacheLayout::Auto);
        assert_eq!(explicit.layout, DiskCacheLayout::Hybrid);
        assert_eq!(explicit.hot_bytes, 65536);
        let implicit =
            parse_disk_budget(&serde_json::json!({"workers":2,"fill_copies":2,"hot_bytes":8192}))
                .unwrap();
        assert_eq!(implicit.layout, DiskCacheLayout::Auto);
        assert_eq!(implicit.hot_bytes, 8192);
        assert!(
            parse_disk_budget(
                &serde_json::json!({"workers":2,"fill_copies":2,"hot_bytes":8192,"hybrid":false})
            )
            .is_err()
        );
        assert_eq!(
            (explicit.open_files, explicit.segment_bytes),
            (Some(128), 8388608)
        );
        for invalid in [
            serde_json::json!({"workers":8,"fill_copies":4,"io_uring":"yes"}),
            serde_json::json!({"workers":8,"fill_copies":4,"open_files":-1}),
            serde_json::json!({"workers":0,"fill_copies":4}),
            serde_json::json!({"workers":513,"fill_copies":4}),
            serde_json::json!({"workers":8}),
            serde_json::json!({"workers":8,"fill_copies":4,"extra":1}),
        ] {
            source["http"]["disk_cache_budget"] = invalid;
            assert!(parse_config_str(&source.to_string(), Path::new(".")).is_err());
        }
    }

    #[test]
    fn http_upload_budget_and_drain_defaults() {
        let config = |http: serde_json::Value| {
            let mut http = http;
            http["drives"] = serde_json::json!([{
                "id": "memory",
                "token": {"env": "MOUNT_RS_MEMORY_TOKEN"},
                "driver": {"kind": "memory"}
            }]);
            parse_config_str(
                &serde_json::json!({"version": 1, "http": http}).to_string(),
                Path::new("."),
            )
            .map(|spec| spec.http.expect("HTTP config"))
        };

        let defaults = config(serde_json::json!({})).unwrap();
        assert_eq!(defaults.max_request_bytes, 8 * 1024 * 1024);
        assert_eq!(defaults.max_buffered_upload_bytes, 32 * 1024 * 1024);
        assert_eq!(defaults.max_directory_entries, 100_000);
        assert_eq!(defaults.max_upload_bytes, 5 * 1024 * 1024 * 1024);
        assert_eq!(
            config(serde_json::json!({"max_upload_bytes": 1u64 << 40}))
                .unwrap()
                .max_upload_bytes,
            1 << 40
        );
        assert!(
            config(serde_json::json!({"max_request_bytes": 4096, "max_upload_bytes": 4095}))
                .is_err()
        );
        assert!(config(serde_json::json!({"max_upload_bytes": 0})).is_err());
        assert_eq!(defaults.max_response_bytes, 32 * 1024 * 1024);
        // A graceful stop outlasts the slowest request it accepted.
        assert_eq!(defaults.request_timeout_ms, 30_000);
        assert_eq!(defaults.drain_timeout_ms, 35_000);
        assert!(defaults.drain_timeout_ms >= defaults.request_timeout_ms);

        let explicit = config(serde_json::json!({
            "max_request_bytes": 4096,
            "max_buffered_upload_bytes": 4096
        }))
        .unwrap();
        assert_eq!(explicit.max_buffered_upload_bytes, 4096);

        for invalid in [
            serde_json::json!({"max_request_bytes": 4096, "max_buffered_upload_bytes": 4095}),
            serde_json::json!({"max_buffered_upload_bytes": 0}),
            serde_json::json!({"max_buffered_upload_bytes": "32MiB"}),
            serde_json::json!({"max_buffered_upload_bytes": -1}),
        ] {
            let error = config(invalid).unwrap_err();
            assert!(
                error.to_string().contains("max_buffered_upload_bytes"),
                "{error}"
            );
        }
    }

    #[test]
    fn http_config_reuses_driver_shapes_for_multiple_named_drives() {
        let spec = parse_config_str(
            r#"{
                "version": 1,
                "http": {
                    "port": 0,
                    "max_request_bytes": 4096,
                    "max_response_bytes": 8192,
                    "max_directory_entries": 12,
                    "read_chunk_bytes": 1024,
                    "drain_timeout_ms": 250,
                    "max_connections": 12,
                    "request_timeout_ms": 750,
                    "drives": [
                        {
                            "id": "memory",
                            "token": {"env": "MOUNT_RS_MEMORY_TOKEN"},
                            "driver": {"kind": "memory"}
                        },
                        {
                            "id": "sqlite",
                            "token": {"env": "MOUNT_RS_SQLITE_TOKEN"},
                            "driver": {
                                "kind": "sqlite",
                                "database": "state/sqlite.db",
                                "uid": 501,
                                "gid": 20
                            }
                        }
                    ]
                }
            }"#,
            Path::new("/tmp/config"),
        )
        .unwrap();
        let http = spec.http.as_ref().expect("HTTP config");
        assert_eq!(http.host, "127.0.0.1");
        assert_eq!(http.port, 0);
        assert_eq!(http.max_request_bytes, 4096);
        // Four uploads of the largest size, unless configured.
        assert_eq!(http.max_buffered_upload_bytes, 4 * 4096);
        assert_eq!(http.max_response_bytes, 8192);
        assert_eq!(http.max_directory_entries, 12);
        assert_eq!(http.read_chunk_bytes, 1024);
        assert!(http.tcp_nodelay);
        assert!(!http.http2_prior_knowledge);
        assert_eq!(http.drain_timeout_ms, 250);
        assert_eq!(http.max_connections, 12);
        assert_eq!(
            http.sqlite_workers,
            if cfg!(target_os = "linux") { 64 } else { 8 }
        );
        assert!(!http.sqlite_wal);
        assert!(!http.require_distinct_tokens);
        assert_eq!(http.drives[0].driver.sqlite_connections(), 0);
        assert_eq!(http.drives[1].driver.sqlite_connections(), 1);
        assert_eq!(http.request_timeout_ms, 750);
        assert_eq!(http.drives.len(), 2);
        assert_eq!(
            http.drives[0].token,
            TokenSource::Env(EnvReference {
                name: "MOUNT_RS_MEMORY_TOKEN".into()
            })
        );
        assert_eq!(http.token_reload_seconds, 30);
        assert_eq!(
            http.drives[1].driver.database,
            Some("/tmp/config/state/sqlite.db".into())
        );
        assert_eq!(http.drives[1].driver.root_uid, Some(501));
    }

    #[test]
    fn distinct_tidb_keys_are_checked_without_reading_connection_secrets() {
        let drive = |name: &str| {
            serde_json::json!({
                "id": name,
                "token": {"env": "TEST_TOKEN"},
                "driver": {"kind": "splitstore", "storage": {
                    "metadata": {"kind": "tidb", "connection": {"env": "FIRST_SQL"}, "volume_key": name},
                    "blocks": {"kind": "tidb", "connection": {"env": "SECOND_SQL"}, "volume_key": name}
                }}
            })
        };
        let mut http = serde_json::json!({
            "require_distinct_tidb_keys": true,
            "drives": [drive("a"),drive("b")],
        });
        let parse = |v: &Value| parse_http(v, Path::new("."));
        assert_eq!(parse(&http).unwrap().drives.len(), 2);
        for role in ["metadata", "blocks"] {
            let mut aliased = http.clone();
            let second = &mut aliased["drives"][1]["driver"]["storage"][role];
            second["connection"]["env"] = "ALIAS_SQL".into();
            second["volume_key"] = "a".into();
            let err = parse(&aliased).unwrap_err();
            assert!(
                err.message()
                    .contains(&format!("storage.{role}.volume_key")),
                "{err}"
            );
            for drive in aliased["drives"].as_array_mut().unwrap() {
                drive["driver"]["storage"][role]
                    .as_object_mut()
                    .unwrap()
                    .remove("volume_key");
            }
            assert!(
                parse(&aliased)
                    .unwrap_err()
                    .message()
                    .contains("require_distinct_tidb_keys")
            );
            aliased
                .as_object_mut()
                .unwrap()
                .remove("require_distinct_tidb_keys");
            assert!(parse(&aliased).is_ok());
        }
        http["require_distinct_tidb_keys"] = "true".into();
        assert!(parse(&http).is_err());
    }

    #[test]
    fn distinct_tokens_requires_a_boolean_and_does_not_read_credentials_at_parse_time() {
        let mut config = serde_json::json!({
            "require_distinct_tokens": true,
            "drives": [{"id":"a", "token":{"file":"not-read"}, "driver":{"kind":"memory"}}]
        });
        assert!(
            parse_http(&config, Path::new("."))
                .unwrap()
                .require_distinct_tokens
        );
        config["require_distinct_tokens"] = "true".into();
        assert!(
            parse_http(&config, Path::new("."))
                .unwrap_err()
                .to_string()
                .contains("require_distinct_tokens")
        );
    }

    #[test]
    #[cfg(unix)]
    fn local_journal_requires_a_private_pair_and_synchronous_ownership() {
        use serde_json::json;
        let root = Path::new("/tmp/config");
        let value = json!({"local_journal":{"directory":"a","block_max_bytes":8192,"reuse_after_bytes":4096}});
        let parsed = parse_storage(&value, root).unwrap();
        assert_eq!(
            parsed.metadata,
            StorageProvider::LocalJournal {
                directory: root.join("a"),
                block_max_bytes: Some(8192),
                reuse_after_bytes: Some(4096),
                paired_checkpoints: false,
                expected_volume_id: None,
            }
        );
        assert_eq!(parsed.blocks, parsed.metadata);
        assert!(!parsed.writeback && !parsed.concurrent_writes);
        let paired = parse_storage(
            &json!({"local_journal":{"directory":"b","paired_checkpoints":true}}),
            root,
        )
        .unwrap();
        assert_eq!(paired.blocks, paired.metadata);
        assert!(matches!(
            paired.metadata,
            StorageProvider::LocalJournal {
                paired_checkpoints: true,
                ..
            }
        ));
        for bad in [
            json!({}),
            json!({"directory":""}),
            json!({"directory":"b","paired_checkpoints":1}),
            json!({"directory":"b","paired_checkpoints":null}),
            json!({"directory":"b","extra":5}),
            json!({"directory":"b","block_max_bytes":8191}),
            json!({"directory":"b","reuse_after_bytes":4095}),
            json!({"directory":"b","reuse_after_bytes":null}),
            json!({"directory":"b","expected_volume_id":null}),
            json!({"directory":"b","expected_volume_id":123}),
            json!({"directory":"b","expected_volume_id":"a"}),
            json!({"directory":"b","expected_volume_id":"+0000000000000000000000000000000"}),
            json!({"directory":"b","expected_volume_id":"z".repeat(32)}),
        ] {
            assert!(parse_storage(&json!({"local_journal":bad}), root).is_err())
        }
        for (key, v) in [
            ("metadata", json!({"kind":"memory"})),
            ("blocks", json!({"kind":"memory"})),
            ("concurrent_writes", json!(true)),
            ("ownership_mode", json!("exclusive")),
            ("ownership_mode", json!("shared")),
            ("inode_updates", json!(true)),
            ("chunk_size_bytes", json!(16777217)),
        ] {
            let mut bad = value.clone();
            bad[key] = v;
            assert!(parse_storage(&bad, root).is_err(), "{key}");
        }
        let drive = |id: &str| json!({"id":id,"token":{"env":id},"driver":{"kind":"splitstore","storage":value}});
        let mut cfg = json!({"drives":[drive("A"),drive("B")]});
        assert!(
            parse_http(&cfg, root)
                .unwrap_err()
                .message()
                .contains("own local journal")
        );
        cfg["drives"][1]["driver"]["storage"]["local_journal"]["directory"] = json!("b");
        assert!(parse_http(&cfg, root).is_ok());
        for (i, name) in ["ab", "AB"].iter().enumerate() {
            cfg["drives"][i]["driver"]["storage"]["local_journal"]["expected_volume_id"] =
                json!(name.repeat(16));
        }
        assert!(
            parse_http(&cfg, root)
                .unwrap_err()
                .message()
                .contains("volume ID")
        );
        cfg["drives"][1]["driver"]["storage"]["local_journal"]["expected_volume_id"] =
            json!("cd".repeat(16));
        assert!(parse_http(&cfg, root).is_ok());
    }

    #[test]
    fn distinct_sqlite_files_reserve_databases_and_sidecars_across_driver_shapes() {
        let mut config = serde_json::json!({
            "drives": [
                {"id":"a", "token":{"env":"A"}, "driver":{
                    "kind":"splitstore", "storage":{"metadata":{"kind":"sqlite","path":"meta.db"},
                    "blocks":{"kind":"sqlite","path":"blocks.db"}}}},
                {"id":"b", "token":{"env":"B"}, "driver":{"kind":"splitstore",
                    "database":"other.db", "blocks":"other-blocks.db"}},
                {"id":"c", "token":{"env":"C"}, "driver":{"kind":"sqlite","database":"blocks.db"}}
            ]
        });
        let parse = |value: &Value| parse_http(value, Path::new("/tmp"));
        assert!(!parse(&config).unwrap().require_distinct_sqlite_files);
        config["require_distinct_sqlite_files"] = "yes".into();
        assert!(
            parse(&config)
                .unwrap_err()
                .message()
                .contains("require_distinct_sqlite_files")
        );
        config["require_distinct_sqlite_files"] = true.into();
        for file in [
            "blocks.db",
            "meta.db-wal",
            "other.db-shm",
            "other-blocks.db-journal",
        ] {
            config["drives"][2]["driver"]["database"] = file.into();
            let error = parse(&config).unwrap_err();
            assert!(error.message().contains("drives[2].driver"), "{error}");
            assert!(
                error.message().contains("require_distinct_sqlite_files"),
                "{error}"
            );
        }
        config["drives"][2]["driver"]["database"] = "snapshot.db".into();
        assert!(parse(&config).unwrap().require_distinct_sqlite_files);
        config["drives"][1]["driver"]["blocks"] = "other.db".into();
        assert!(
            parse(&config)
                .unwrap_err()
                .message()
                .contains("drives[1].driver")
        );
    }

    #[test]
    fn distinct_sqlite_files_reserve_paths_against_token_files_in_either_order() {
        let mut value = serde_json::json!({
            "require_distinct_sqlite_files": true,
            "drives": [
                {"id":"a", "token":{"file":"secret"}, "driver":{"kind":"memory"}},
                {"id":"b", "token":{"file":"secret"}, "driver":{"kind":"splitstore",
                    "database":"meta.db","blocks":"blocks.db"}}
            ]
        });
        let parse = |v: &Value| parse_http(v, Path::new("/tmp"));
        // Token sharing is governed by require_distinct_tokens.
        parse(&value).unwrap();
        for index in [0, 1] {
            for path in [
                "meta.db",
                "blocks.db-wal",
                "meta.db-shm",
                "blocks.db-journal",
            ] {
                value["drives"][index]["token"]["file"] = path.into();
                let error = parse(&value).unwrap_err().to_string();
                assert!(error.contains("require_distinct_sqlite_files"), "{error}");
                assert!(
                    error.contains(&format!("drives[{index}].token.file")),
                    "{error}"
                );
            }
            value["drives"][index]["token"]["file"] = "secret".into();
            value["drives"].as_array_mut().unwrap().reverse();
        }
        value["require_distinct_sqlite_files"] = false.into();
        value["drives"][1]["token"]["file"] = "meta.db".into();
        parse(&value).unwrap();
    }

    #[test]
    fn sqlite_open_parallelism_requires_independent_sqlite_drives_and_bounded_workers() {
        let mut config = serde_json::json!({
            "sqlite_workers": 4, "drives": [
                {"id":"a", "token":{"env":"A"}, "driver":{"kind":"sqlite","database":"a.db"}},
                {"id":"b", "token":{"env":"B"}, "driver":{"kind":"splitstore",
                    "database":"meta-b.db","blocks":"blocks-b.db"}},
                {"id":"c", "token":{"env":"C"}, "driver":{"kind":"splitstore",
                    "storage":{"metadata":{"kind":"sqlite","path":"meta-c.db"},
                               "blocks":{"kind":"sqlite","path":"blocks-c.db"}}}}
            ]
        });
        let parse = |value: &Value| parse_http(value, Path::new("/tmp"));
        assert_eq!(parse(&config).unwrap().sqlite_open_parallelism, 1);
        config["sqlite_open_parallelism"] = 1.into();
        assert_eq!(parse(&config).unwrap().sqlite_open_parallelism, 1);
        config["sqlite_open_parallelism"] = 4.into();
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("require_distinct_sqlite_files")
        );
        config["require_distinct_sqlite_files"] = true.into();
        for wal in [true, false] {
            config["sqlite_wal"] = wal.into();
            assert_eq!(parse(&config).unwrap().sqlite_open_parallelism, 4);
        }
        for width in [0.into(), (-1).into(), "2".into(), Value::Null, 5.into()] {
            config["sqlite_open_parallelism"] = width;
            assert!(
                parse(&config)
                    .unwrap_err()
                    .to_string()
                    .contains("sqlite_open_parallelism")
            );
        }
        config["sqlite_workers"] = 64.into();
        config["sqlite_open_parallelism"] = 33.into();
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("sqlite_open_parallelism")
        );
        config["sqlite_open_parallelism"] = 4.into();
        config["drives"][2]["driver"]["storage"]["blocks"] = serde_json::json!({"kind":"memory"});
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("sqlite_open_parallelism")
        );
        config["drives"][2]["driver"] = serde_json::json!({"kind":"memory"});
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("sqlite_open_parallelism")
        );
        config["sqlite_open_parallelism"] = 1.into();
        parse(&config).unwrap();
    }

    #[test]
    fn sqlite_block_page_bytes_is_per_drive_and_requires_sqlite_blocks_and_wal() {
        let mut config = serde_json::json!({
            "sqlite_wal": true,
            "drives": [
                {"id":"a", "token":{"env":"A"}, "sqlite_block_page_bytes":16384, "driver":{
                    "kind":"splitstore", "storage":{"metadata":{"kind":"memory"},
                    "blocks":{"kind":"sqlite","path":"blocks"}}}},
                {"id":"b", "token":{"env":"B"}, "driver":{"kind":"splitstore",
                    "database":"b.db", "blocks":"blocks.db"}},
                {"id":"c", "token":{"env":"C"}, "driver":{"kind":"sqlite","database":"c.db"}}
            ]
        });
        let parse = |value: &Value| parse_http(value, Path::new("/tmp"));
        let http = parse(&config).unwrap();
        assert_eq!(http.drives[0].sqlite_block_page_bytes, Some(16384));
        assert_eq!(http.drives[1].sqlite_block_page_bytes, None);
        config["drives"][1]["sqlite_block_page_bytes"] = 8192.into();
        assert_eq!(
            parse(&config).unwrap().drives[1].sqlite_block_page_bytes,
            Some(8192)
        );
        for invalid in [
            0.into(),
            256.into(),
            12345.into(),
            131072.into(),
            "8192".into(),
            Value::Null,
        ] {
            config["drives"][0]["sqlite_block_page_bytes"] = invalid;
            assert!(
                parse(&config)
                    .unwrap_err()
                    .to_string()
                    .contains("drives[0].sqlite_block_page_bytes")
            );
        }
        config["drives"][0]["sqlite_block_page_bytes"] = 16384.into();
        config["sqlite_wal"] = false.into();
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("requires config.http.sqlite_wal")
        );
        config["sqlite_wal"] = true.into();
        config["drives"][2]["sqlite_block_page_bytes"] = 4096.into();
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("drives[2].sqlite_block_page_bytes")
        );
        config["drives"][0]["driver"]["storage"]["blocks"] = serde_json::json!({"kind":"memory"});
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("drives[0].sqlite_block_page_bytes")
        );
    }

    #[test]
    fn sqlite_block_max_bytes_only_applies_to_sqlite_blocks() {
        let mut config = serde_json::json!({
            "drives":[
                {"id":"a", "token":{"env":"A"}, "driver":{"kind":"splitstore",
                    "database":"meta.db","blocks":"blocks.db"}},
                {"id":"b", "token":{"env":"B"}, "driver":{"kind":"sqlite","database":"b.db"}}
            ]
        });
        let parse = |value: &Value| parse_http(value, Path::new("/tmp"));
        assert_eq!(
            parse(&config).unwrap().drives[0].sqlite_block_max_bytes,
            None
        );
        for bad in [
            Value::Null,
            false.into(),
            "4096".into(),
            0.into(),
            (-1).into(),
            511.into(),
        ] {
            config["drives"][0]["sqlite_block_max_bytes"] = bad;
            assert!(
                parse(&config)
                    .unwrap_err()
                    .to_string()
                    .contains("drives[0].sqlite_block_max_bytes")
            );
        }
        config["drives"][0]["sqlite_block_max_bytes"] = (1_u64 << 35).into();
        let http = parse(&config).unwrap();
        assert_eq!(http.drives[0].sqlite_block_max_bytes, Some(1_u64 << 35));
        assert_eq!(http.drives[1].sqlite_block_max_bytes, None);
        config["sqlite_wal"] = true.into();
        config["drives"][0]["sqlite_block_page_bytes"] = 16384.into();
        config["drives"][0]["sqlite_block_max_bytes"] = 8192.into();
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("drives[0].sqlite_block_max_bytes")
        );
        config["drives"][0]["sqlite_block_max_bytes"] = 131072.into();
        assert!(parse(&config).is_ok());
        config["drives"][1]["sqlite_block_max_bytes"] = 131072.into();
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("drives[1].sqlite_block_max_bytes")
        );
    }

    #[test]
    fn sqlite_worker_and_wal_settings_are_checked_before_opening_drives() {
        let mut config = serde_json::json!({
            "sqlite_workers": 4, "sqlite_wal": true,
            "drives": [
                {"id":"a", "token":{"env":"A"}, "driver":{"kind":"splitstore",
                    "storage":{"metadata":{"kind":"sqlite","path":"meta"},
                               "blocks":{"kind":"sqlite","path":"blocks"}}}},
                {"id":"b", "token":{"env":"B"}, "driver":{"kind":"splitstore",
                    "database":"b.db","blocks":"blocks.db"}},
                {"id":"c", "token":{"env":"C"}, "driver":{"kind":"splitstore",
                    "storage":{"metadata":{"kind":"sqlite","path":"c.db"},
                               "blocks":{"kind":"memory"}}}}
            ]
        });
        let parse = |value: &Value| parse_http(value, Path::new("/tmp"));
        let http = parse(&config).unwrap();
        assert_eq!(http.sqlite_workers, 4);
        assert!(http.sqlite_wal);
        assert_eq!(
            http.drives
                .iter()
                .map(|drive| drive.driver.sqlite_connections())
                .collect::<Vec<_>>(),
            [2, 2, 1]
        );
        for invalid in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!("8"),
            Value::Null,
        ] {
            config["sqlite_workers"] = invalid;
            assert!(
                parse(&config)
                    .unwrap_err()
                    .to_string()
                    .contains("sqlite_workers")
            );
        }
        config["sqlite_workers"] = 8.into();
        config["sqlite_wal"] = "true".into();
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("sqlite_wal")
        );
        config["sqlite_wal"] = true.into();
        config["drives"] =
            serde_json::json!([{"id":"m","token":{"env":"M"},"driver":{"kind":"memory"}}]);
        assert!(
            parse(&config)
                .unwrap_err()
                .to_string()
                .contains("sqlite_wal")
        );
    }

    #[test]
    fn http_owner_requires_splitstore_before_opening_any_drives() {
        let mut value = serde_json::json!({
            "forwarding": {"peers":"peers.json", "certificate":"peer.pem", "private_key":"peer.key",
                "ca":"ca.pem", "redis_url":{"env":"TEST_REDIS"}, "namespace":"test",
                "bind":"127.0.0.1:0", "owner":true},
            "drives":[{"id":"volume", "token":{"env":"TEST_TOKEN"}, "driver":{"kind":"memory"}}]
        });
        let error = parse_http(&value, Path::new("/tmp")).unwrap_err();
        assert!(error.to_string().contains("config.http.forwarding.owner"));
        value["forwarding"]["owner"] = false.into();
        assert!(parse_http(&value, Path::new("/tmp")).is_ok());
    }

    #[test]
    fn http_access_log_is_off_unless_asked_for_and_requires_boolean() {
        let mut value = serde_json::json!({
            "drives": [{"id":"memory", "token":{"env":"TEST_TOKEN"},
                "driver":{"kind":"memory"}}]
        });
        assert!(!parse_http(&value, Path::new("/tmp")).unwrap().access_log);
        value["access_log"] = true.into();
        assert!(parse_http(&value, Path::new("/tmp")).unwrap().access_log);
        for invalid in [
            serde_json::json!("true"),
            serde_json::json!(1),
            serde_json::json!({"enabled": true}),
            serde_json::Value::Null,
        ] {
            value["access_log"] = invalid;
            let error = parse_http(&value, Path::new("/tmp")).unwrap_err();
            assert!(
                error.to_string().contains("config.http.access_log"),
                "{error}"
            );
        }
        // A misspelt key is refused, not ignored.
        value.as_object_mut().unwrap().remove("access_log");
        value["access_logs"] = true.into();
        let error = parse_http(&value, Path::new("/tmp")).unwrap_err();
        assert!(error.to_string().contains("config.http.access_logs"));
        assert!(error.to_string().contains("unknown field"));
    }

    #[test]
    fn http_drive_shutdown_timeout_defaults_to_thirty_seconds_and_must_be_positive() {
        let mut value = serde_json::json!({
            "drives": [{"id":"memory", "token":{"env":"TEST_TOKEN"},
                "driver":{"kind":"memory"}}]
        });
        let parsed = parse_http(&value, Path::new("/tmp")).unwrap();
        assert_eq!(parsed.drive_shutdown_timeout_ms, 30_000);
        value["drive_shutdown_timeout_ms"] = 250.into();
        let parsed = parse_http(&value, Path::new("/tmp")).unwrap();
        assert_eq!(parsed.drive_shutdown_timeout_ms, 250);
        for invalid in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!(1.5),
            serde_json::json!("30s"),
            serde_json::json!(false),
            serde_json::Value::Null,
        ] {
            value["drive_shutdown_timeout_ms"] = invalid;
            let error = parse_http(&value, Path::new("/tmp")).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("config.http.drive_shutdown_timeout_ms"),
                "{error}"
            );
        }
        value
            .as_object_mut()
            .unwrap()
            .remove("drive_shutdown_timeout_ms");
        value["drive_shutdown_timeout"] = 30.into();
        let error = parse_http(&value, Path::new("/tmp")).unwrap_err();
        assert!(error.to_string().contains("unknown field"), "{error}");
    }

    #[test]
    fn http_idle_cache_timeout_is_optional_and_positive() {
        let mut value = serde_json::json!({
            "drives":[{"id":"memory","token":{"env":"TEST_TOKEN"},"driver":{"kind":"memory"}}]
        });
        let timeout = |v: &Value| {
            parse_http(v, Path::new("."))
                .unwrap()
                .block_cache_idle_seconds
        };
        assert_eq!(timeout(&value), None);
        value["block_cache_idle_seconds"] = 5.into();
        assert_eq!(timeout(&value), Some(5));
        for bad in [
            0.into(),
            (-1).into(),
            1.5.into(),
            "1".into(),
            true.into(),
            Value::Null,
        ] {
            value["block_cache_idle_seconds"] = bad;
            let err = parse_http(&value, Path::new(".")).unwrap_err();
            assert!(
                err.to_string()
                    .contains("config.http.block_cache_idle_seconds")
            );
        }
    }

    #[test]
    fn http_tidb_pool_limits_are_positive_and_independent() {
        let mut value = serde_json::json!({
            "drives": [{"id":"memory", "token":{"env":"TEST_TOKEN"},
                "driver":{"kind":"memory"}}]
        });
        let limits = |v: &Value| {
            let c = parse_http(v, Path::new(".")).unwrap();
            (c.tidb_metadata_pool_limit, c.tidb_block_pool_limit)
        };
        assert_eq!(limits(&value), (None, None));
        value["tidb_metadata_pool_limit"] = 16.into();
        assert_eq!(limits(&value), (Some(16), None));
        value["tidb_block_pool_limit"] = 8.into();
        assert_eq!(limits(&value), (Some(16), Some(8)));
        value
            .as_object_mut()
            .unwrap()
            .remove("tidb_metadata_pool_limit");
        assert_eq!(limits(&value), (None, Some(8)));
        for invalid in [0.into(), (-1).into(), 1.5.into(), "8".into(), Value::Null] {
            value["tidb_block_pool_limit"] = invalid;
            let error = parse_http(&value, Path::new(".")).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("config.http.tidb_block_pool_limit")
            );
        }
    }

    #[test]
    fn http_tcp_nodelay_override_requires_boolean() {
        let mut value = serde_json::json!({
            "tcp_nodelay": false,
            "drives": [{"id":"memory", "token":{"env":"TEST_TOKEN"},
                "driver":{"kind":"memory"}}]
        });
        assert!(!parse_http(&value, Path::new("/tmp")).unwrap().tcp_nodelay);
        value["tcp_nodelay"] = serde_json::json!("false");
        assert!(parse_http(&value, Path::new("/tmp")).is_err());
    }

    #[test]
    fn http_config_rejects_duplicate_or_unsafe_drive_ids() {
        let duplicate = parse_config_str(
            r#"{
                "version": 1,
                "http": {
                    "drives": [
                        {"id": "same", "token": {"env": "TOKEN_A"}, "driver": {"kind": "memory"}},
                        {"id": "same", "token": {"env": "TOKEN_B"}, "driver": {"kind": "memory"}}
                    ]
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(duplicate.message().contains("duplicates another"));

        for id in [".", "..", "../escape"] {
            let config = serde_json::json!({"version": 1, "http": {"drives": [{
                "id": id, "token": {"env": "TOKEN"}, "driver": {"kind": "memory"}
            }]}});
            let error = parse_config_str(&config.to_string(), Path::new("/tmp")).unwrap_err();
            assert!(error.message().contains("1-64 ASCII"));
        }
    }

    #[test]
    fn http_config_rejects_non_loopback_hosts() {
        let error = parse_config_str(
            r#"{
                "version": 1,
                "http": {
                    "host": "0.0.0.0",
                    "drives": [
                        {"id": "memory", "token": {"env": "TOKEN"}, "driver": {"kind": "memory"}}
                    ]
                }
            }"#,
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(error.message().contains("must be a loopback host"));
        assert!(error.message().contains("allow_non_loopback"));
    }

    #[test]
    fn http_config_accepts_a_non_loopback_host_only_when_allowed() {
        let parse = |allow: &str| {
            parse_config_str(
                &format!(
                    r#"{{
                        "version": 1,
                        "http": {{
                            "host": "0.0.0.0",
                            {allow}
                            "drives": [
                                {{"id": "memory", "token": {{"env": "TOKEN"}}, "driver": {{"kind": "memory"}}}}
                            ]
                        }}
                    }}"#
                ),
                Path::new("/tmp"),
            )
        };
        assert!(parse(r#""allow_non_loopback": false,"#).is_err());
        let config = parse(r#""allow_non_loopback": true,"#).expect("allowed");
        let http = config.http.expect("http config");
        assert_eq!(http.host, "0.0.0.0");
        assert!(http.allow_non_loopback);
        let error = parse(r#""allow_non_loopback": "yes","#).unwrap_err();
        assert!(
            error.message().contains("boolean") || error.message().contains("bool"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn native_mount_config_cannot_silently_consume_http_settings() {
        let path = std::env::temp_dir().join(format!(
            "mount-rs-cli-http-config-{}-{}.json",
            std::process::id(),
            unique_default_owner()
        ));
        std::fs::write(
            &path,
            r#"{
                "version": 1,
                "http": {
                    "drives": [
                        {"id": "memory", "token": {"env": "TOKEN"}, "driver": {"kind": "memory"}}
                    ]
                }
            }"#,
        )
        .unwrap();
        let raw = match parse_args(["mount-rs", "--config", path.to_str().unwrap()]).unwrap() {
            Command::Mount(options) => options,
            other => panic!("expected mount, got {other:?}"),
        };
        let error = resolve_cli_options(raw).unwrap_err();
        assert!(error.message().contains("serve-http"));
        let _ = std::fs::remove_file(path);
    }
    #[test]
    fn uncached_fuse_requires_explicit_fuse_and_preserves_config_merge() {
        for transport in ["auto", "nfs", "9p"] {
            assert!(parse_args(["mount-rs", "--fuse-uncached", "--transport", transport]).is_err());
        }
        let parsed = parse_args(["mount-rs", "--fuse-uncached", "--transport", "fuse"]).unwrap();
        let Command::Mount(options) = parsed else {
            panic!("expected mount")
        };
        assert!(options.fuse_uncached);
        assert!(
            parse_config_str(
                r#"{"version":1,"transport":"fuse","fuse_uncached":"yes"}"#,
                Path::new("/tmp")
            )
            .is_err()
        );
        let incompatible = parse_config_str(
            r#"{"version":1,"transport":"nfs","fuse_uncached":true}"#,
            Path::new("/tmp"),
        )
        .unwrap();
        assert!(validate_resolved_options(&incompatible.to_options()).is_err());
        let spec = parse_config_str(
            r#"{"version":1,"transport":"fuse","fuse_uncached":true}"#,
            Path::new("/tmp"),
        )
        .unwrap();
        assert!(spec.to_options().fuse_uncached);
        let path =
            std::env::temp_dir().join(format!("fuse-uncached-{}.json", unique_default_owner()));
        std::fs::write(
            &path,
            r#"{"version":1,"transport":"fuse","fuse_uncached":false}"#,
        )
        .unwrap();
        let parsed = parse_args([
            "mount-rs",
            "--config",
            path.to_str().unwrap(),
            "--fuse-uncached",
        ])
        .unwrap();
        let Command::Mount(options) = parsed else {
            panic!("expected mount")
        };
        let result = resolve_cli_options(options);
        std::fs::remove_file(path).unwrap();
        assert!(result.unwrap().fuse_uncached);
    }
    #[test]
    fn remote_configuration_is_static_and_credential_reference_only() {
        let spec = parse_config_str(r#"{"version":1,"driver":{"kind":"remote","server":"https://mount.example","volume":"drive-1","token":{"env":"MOUNT_CLIENT_TOKEN"}}}"#, Path::new(".")).unwrap();
        let options = spec.to_options();
        validate_resolved_options(&options).unwrap();
        assert_eq!(options.driver, DriverChoice::Remote);
        assert_eq!(options.remote.as_ref().unwrap().timeout_ms, 30_000);
        let mut mixed = options.clone();
        mixed.database = Some("local.db".into());
        assert!(validate_resolved_options(&mixed).is_err());
        mixed = options;
        mixed.driver = DriverChoice::Memory;
        assert!(validate_resolved_options(&mixed).is_err());
        for driver in [
            r#"{"kind":"remote","server":"https://mount.example","volume":"drive","token":"secret"}"#,
            r#"{"kind":"remote","server":"http://mount.example","volume":"drive","token":{"env":"TOKEN"}}"#,
            r#"{"kind":"remote","server":"https://mount.example","volume":"../drive","token":{"env":"TOKEN"}}"#,
            r#"{"kind":"remote","server":"https://mount.example","volume":"drive","token":{"env":"TOKEN"},"timeout_ms":0}"#,
            r#"{"kind":"remote","server":"https://mount.example","volume":"drive","token":{"env":"TOKEN"},"storage":{}}"#,
        ] {
            assert!(
                parse_config_str(
                    &format!("{{\"version\":1,\"driver\":{driver}}}"),
                    Path::new(".")
                )
                .is_err()
            );
        }
    }
    #[test]
    fn remote_http_sessions_require_explicit_splitstore_configuration() {
        let mut value = serde_json::json!({
            "remote_sessions": true,
            "drives": [{"id":"volume", "token":{"env":"TOKEN"}, "driver":{"kind":"memory"}}]
        });
        assert!(parse_http(&value, Path::new("/tmp")).is_err());
        value["drives"][0]["driver"] = serde_json::json!({"kind":"splitstore", "storage":{
            "metadata":{"kind":"memory"},"blocks":{"kind":"memory"}
        }});
        assert!(
            parse_http(&value, Path::new("/tmp"))
                .unwrap()
                .remote_sessions
        );
        value["remote_sessions"] = serde_json::json!("true");
        assert!(parse_http(&value, Path::new("/tmp")).is_err());
        value.as_object_mut().unwrap().remove("remote_sessions");
        assert!(
            !parse_http(&value, Path::new("/tmp"))
                .unwrap()
                .remote_sessions
        );
    }
}
