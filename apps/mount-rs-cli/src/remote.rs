//! Remote service bootstrap and provider configuration.
mod hosting;
#[cfg(target_os = "linux")]
mod nbd;
#[cfg(target_os = "linux")]
mod volume;
#[cfg(target_os = "linux")]
mod volume_map;
mod worker_status;
use crate::{
    CliError,
    config::parse_config_str,
    runtime::{
        CtrlCHandler, DriverRuntime, drive_sqlite_pool, effective_identity,
        prepare_mountpoints_before_driver, retry_unmount, wait_for_multiple_nfs_shutdown,
    },
};
use mount_rs_cluster::transport::pem;
use mount_rs_core::FsDriver;
use mount_rs_service::catalog::{CatalogSnapshot, SqliteCatalog};
use serde::Deserialize;
use std::{
    collections::BTreeSet,
    ffi::OsString,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceConfig {
    version: u32,
    catalog: PathBuf,
    listen: SocketAddr,
    branch_https_listen: Option<SocketAddr>,
    certificate: PathBuf,
    private_key: PathBuf,
    #[serde(default = "default_connection_limit")]
    max_connections: usize,
    #[serde(default = "default_sqlite_workers")]
    sqlite_workers: usize,
    #[serde(default)]
    sqlite_wal: bool,
    #[serde(default)]
    cache: Option<crate::server_cache::CacheServiceConfig>,
    #[serde(default)]
    pinned_jwks: Option<std::collections::BTreeMap<String, PathBuf>>,
    #[serde(default)]
    branch_repositories: Vec<hosting::RepositoryConfig>,
    #[serde(default)]
    branch_workers: Vec<hosting::WorkerConfig>,
    #[serde(default)]
    branch_cache_standbys: Vec<hosting::StandbyCacheConfig>,
    #[serde(default)]
    branch_worker_report_seconds: Option<std::num::NonZeroU16>,
    #[serde(default)]
    branch_worker_status_directory: Option<PathBuf>,
    #[serde(default)]
    exit_on_branch_worker_failure: bool,
}
fn default_connection_limit() -> usize {
    mount_rs_service::server::RemoteServerOptions::default().max_connections
}
fn default_sqlite_workers() -> usize {
    crate::config::DEFAULT_SQLITE_WORKERS
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApplyConfig {
    version: u32,
    catalog: PathBuf,
    document: PathBuf,
    expected_revision: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MountConfig {
    version: u32,
    driver: RemoteProvider,
    #[serde(default)]
    transport: Option<String>,
    #[serde(default)]
    read_only: bool,
    #[serde(default)]
    allow_other: bool,
    #[serde(default)]
    database: bool,
    #[serde(default)]
    workspace: bool,
    client_cache: Option<bool>,
    #[serde(default)]
    client_writeback: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteProvider {
    kind: String,
    endpoint: SocketAddr,
    server_name: String,
    partition: String,
    credentials: Credentials,
    #[serde(default)]
    ca_certificate: Option<PathBuf>,
    mounts: Vec<DriveMount>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DriveMount {
    drive: String,
    mountpoint: PathBuf,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Credentials {
    File(PathBuf),
    Command(Vec<String>),
}

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, CliError> {
    let bytes = std::fs::read(path).map_err(|_| CliError::runtime("cannot read configuration"))?;
    if bytes.len() > 8 * 1024 * 1024 {
        return Err(CliError::usage("configuration too large"));
    }
    serde_json::from_slice(&bytes).map_err(|_| CliError::usage("invalid remote configuration"))
}
fn relative(config: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_owned()
    } else {
        config.parent().unwrap_or(Path::new(".")).join(path)
    }
}
fn version(value: u32) -> Result<(), CliError> {
    if value == 1 {
        Ok(())
    } else {
        Err(CliError::usage("unsupported configuration version"))
    }
}
fn id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_ .".contains(&b) && b != b' ')
}
fn validate_mount(config: &MountConfig) -> Result<(), CliError> {
    version(config.version)?;
    let provider = &config.driver;
    if provider.kind != "remote"
        || !id(&provider.partition)
        || provider.server_name.is_empty()
        || provider.mounts.is_empty()
        || provider.mounts.len() > 64
    {
        return Err(CliError::usage("invalid remote provider"));
    }
    if config.database
        && (config.read_only
            || config.allow_other
            || !matches!(
                config.transport.as_deref(),
                None | Some("auto" | "nfs" | "fuse")
            ))
    {
        return Err(CliError::usage(
            "a database mount requires a private writable NFS or FUSE client",
        ));
    }
    if config.workspace
        && (config.database
            || config.read_only
            || config.allow_other
            || !cfg!(target_os = "linux")
            || config.transport.as_deref() != Some("fuse"))
    {
        return Err(CliError::usage(
            "a workspace mount requires private writable FUSE",
        ));
    }
    if (config.client_cache == Some(true) || config.client_writeback) && !config.workspace {
        return Err(CliError::usage(
            "client caching requires the workspace profile",
        ));
    }
    let mut drives = BTreeSet::new();
    let mut paths = BTreeSet::new();
    for mount in &provider.mounts {
        if !id(&mount.drive) || !drives.insert(&mount.drive) || !paths.insert(&mount.mountpoint) {
            return Err(CliError::usage("duplicate or invalid remote mount"));
        }
    }
    if let Credentials::Command(argv) = &provider.credentials
        && (argv.is_empty() || argv[0].is_empty())
    {
        return Err(CliError::usage("empty credential command"));
    }
    Ok(())
}

pub(crate) async fn apply(path: &Path) -> Result<(), CliError> {
    let config: ApplyConfig = read(path)?;
    version(config.version)?;
    let document_path = relative(path, &config.document);
    let mut document: CatalogSnapshot = read(&document_path)?;
    // A bare filename has an empty parent, which canonicalize cannot open.
    let parent = document_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let document_base = std::fs::canonicalize(parent)
        .map_err(|_| CliError::runtime("cannot resolve catalog document directory"))?;
    // Reuse the normal CLI backend parser for every independent Drive.
    for partition in document.partitions.values_mut() {
        for drive in partition.drives.values_mut() {
            if hosting::is_branch(&drive.driver)? {
                continue;
            }
            // Validate the original strings before joining them to the
            // document directory. An empty path must never select that directory.
            let spec = parse_config_str(
                &serde_json::json!({"version":1,"driver":drive.driver}).to_string(),
                &document_base,
            )?;
            if spec.driver.is_none() {
                return Err(CliError::usage("Drive requires a storage driver"));
            }
            resolve_backend_paths(&mut drive.driver, &document_base)?;
        }
    }
    let catalog = SqliteCatalog::open(relative(path, &config.catalog))
        .await
        .map_err(|_| CliError::runtime("cannot open service catalog"))?;
    let revision = catalog
        .compare_and_swap(config.expected_revision, document)
        .await
        .map_err(|_| CliError::runtime("catalog validation or revision conflict"))?;
    println!("catalog revision {revision}");
    Ok(())
}

pub(crate) async fn serve(path: &Path) -> Result<(), CliError> {
    let config: ServiceConfig = read(path)?;
    version(config.version)?;
    let server_options = mount_rs_service::server::RemoteServerOptions {
        max_connections: config.max_connections,
    };
    server_options.validate().map_err(CliError::usage)?;
    if let Some(cache) = &config.cache {
        cache.validate()?;
    }
    let catalog = Arc::new(
        SqliteCatalog::open(relative(path, &config.catalog))
            .await
            .map_err(|_| CliError::runtime("cannot open service catalog"))?,
    );
    let snapshot = catalog
        .load_shared_current()
        .await
        .map_err(|_| CliError::runtime("cannot load service catalog"))?;
    let cert_bytes = std::fs::read(relative(path, &config.certificate))
        .map_err(|_| CliError::runtime("cannot read TLS certificate"))?;
    let key_bytes = std::fs::read(relative(path, &config.private_key))
        .map_err(|_| CliError::runtime("cannot read TLS private key"))?;
    let certs = pem::certs(&mut cert_bytes.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| CliError::usage("invalid TLS certificate"))?;
    let key = pem::private_key(&mut key_bytes.as_slice())
        .map_err(|_| CliError::usage("invalid TLS private key"))?
        .ok_or_else(|| CliError::usage("missing TLS private key"))?;
    let (uid, gid) = effective_identity();
    // Size a single worker pool across partitions. Keep databases and
    // writer leases separate, including both sides of each split store.
    let mut drives = Vec::new();
    let mut databases = 0;
    for (partition_id, partition) in &snapshot.partitions {
        for (drive_id, drive) in &partition.drives {
            if hosting::is_branch(&drive.driver)? {
                continue;
            }
            let spec = parse_config_str(
                &serde_json::json!({"version":1,"driver":drive.driver}).to_string(),
                path.parent().unwrap_or(Path::new(".")),
            )?;
            databases += spec.sqlite_connections();
            drives.push((partition_id, drive_id, drive, spec));
        }
    }
    let sqlite_pool = drive_sqlite_pool(databases, config.sqlite_workers, config.sqlite_wal)?;
    let authenticator = hosting::authenticator(path, &config, catalog.clone())?;
    let mut signal = CtrlCHandler::install().await?;
    let cache = config
        .cache
        .as_ref()
        .map(|cache| crate::server_cache::ServerCache::start(cache, path))
        .transpose()?;
    let mut runtimes = Vec::new();
    let mut hosted = hosting::Hosted::default();
    let mut status = None;
    let result = async {
        let mut dispatcher = mount_rs_service::dispatch::DriveDispatcher::new(catalog.clone());
        for (partition_id, drive_id, drive, spec) in drives {
            let options = spec.to_options();
            let decorator = cache
                .as_ref()
                .map(|cache| cache.decorator(partition_id, drive_id));
            if decorator.is_some()
                && options.driver == crate::DriverChoice::SplitStore
                && !options
                    .storage
                    .as_ref()
                    .is_some_and(|storage| storage.concurrent_writes)
            {
                return Err(CliError::usage(
                    "server blob cache requires concurrent_writes for split-storage drives",
                ));
            }
            let runtime = DriverRuntime::open_with_block_decorator(
                &options,
                uid,
                gid,
                decorator
                    .as_ref()
                    .map(|d| d as &dyn mount_rs_sdk::BlockStoreDecorator),
                sqlite_pool.clone(),
            )
            .await?;
            dispatcher
                .register_definition(
                    partition_id,
                    drive_id,
                    drive.driver.clone(),
                    runtime.driver(),
                )
                .map_err(CliError::usage)?;
            runtimes.push(runtime);
        }
        hosted
            .register(hosting::Startup {
                config: &config,
                path,
                catalog: catalog.clone(),
                snapshot: &snapshot,
                cache: cache.as_ref(),
                authenticator: authenticator.clone(),
                dispatcher: &mut dispatcher,
            })
            .await?;
        let live = catalog
            .load_shared_current()
            .await
            .map_err(|_| CliError::runtime("cannot verify service catalog"))?;
        if live.revision != snapshot.revision {
            return Err(CliError::runtime("catalog changed during server startup"));
        }
        let dispatcher = Arc::new(dispatcher);
        let https_config = config.branch_https_listen.map(|listen| {
            (
                listen,
                certs.clone(),
                key.clone_key(),
                dispatcher.clone(),
                authenticator.clone(),
            )
        });
        let server = mount_rs_service::server::RemoteServer::bind_with_options(
            config.listen,
            certs,
            key,
            dispatcher,
            authenticator,
            server_options,
        )
        .await
        .map_err(|_| CliError::runtime("cannot start remote service"))?;
        let mut report_seconds = config.branch_worker_report_seconds;
        if let Some(directory) = &config.branch_worker_status_directory {
            let interval = *report_seconds.get_or_insert(std::num::NonZeroU16::MIN);
            let opened = worker_status::StatusFile::open(
                &relative(path, directory),
                interval,
                &server.local_addr().to_string(),
                path,
            );
            match opened {
                Ok(file) => {
                    if let Err(error) = hosted.report_workers(cache.as_ref(), Some(&file), false) {
                        server.close().await;
                        return Err(error);
                    }
                    status = Some(file);
                }
                Err(error) => {
                    server.close().await;
                    return Err(error);
                }
            }
        }
        let https = if let Some((listen, certs, key, dispatcher, authenticator)) = https_config {
            match mount_rs_service::https::BranchHttpsServer::bind(
                listen,
                certs,
                key,
                dispatcher,
                authenticator,
            )
            .await
            {
                Ok(https) => {
                    println!("branch HTTPS listening at {}", https.local_addr());
                    Some(https)
                }
                Err(_) => {
                    server.close().await;
                    return Err(CliError::runtime("cannot start branch HTTPS service"));
                }
            }
        } else {
            None
        };
        let result = async {
            hosted.mount_local_workspaces().await?;
            println!("remote listening at {}", server.local_addr());
            hosted
                .wait_for_stop(
                    &mut signal,
                    report_seconds,
                    config.exit_on_branch_worker_failure,
                    cache.as_ref(),
                    status.as_ref(),
                )
                .await
        }
        .await;
        if let Some(https) = https {
            https.close().await;
        }
        server.close().await;
        result
    }
    .await;
    let unmount = hosted.unmount_local_workspaces(&mut signal).await;
    let shutdown = hosted.shutdown(status.as_ref()).await;
    let mut shutdown_error = unmount.and(shutdown).err();
    for runtime in runtimes.iter().rev() {
        if let Err(error) = runtime.shutdown().await {
            shutdown_error.get_or_insert_with(|| CliError::from(error));
        }
    }
    if let Some(cache) = cache {
        cache.shutdown().await;
    }
    result.and(shutdown_error.map_or(Ok(()), Err))
}

pub(crate) use hosting::control;
pub(crate) use worker_status::show as branch_worker_status;
async fn connect(
    path: &Path,
    endpoint: SocketAddr,
    server_name: &str,
    partition: &str,
    credentials: &Credentials,
    ca_certificate: &Option<PathBuf>,
    block_workspace: bool,
) -> Result<Arc<mount_rs_remote_client::connection::RemoteConnection>, CliError> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(ca) = ca_certificate {
        let bytes = std::fs::read(relative(path, ca))
            .map_err(|_| CliError::runtime("cannot read CA certificate"))?;
        for cert in pem::certs(&mut bytes.as_slice()) {
            roots
                .add(cert.map_err(|_| CliError::usage("invalid CA certificate"))?)
                .map_err(|_| CliError::usage("invalid CA certificate"))?;
        }
    }
    let credentials = match credentials {
        Credentials::File(file) => {
            mount_rs_remote_client::credentials::CredentialSource::File(relative(path, file))
        }
        Credentials::Command(argv) => {
            mount_rs_remote_client::credentials::CredentialSource::Command(
                argv.iter().map(OsString::from).collect(),
            )
        }
    };
    let connection =
        mount_rs_remote_client::connection::RemoteConnection::connect_with_loopback_window(
            endpoint,
            server_name,
            roots,
            partition.to_owned(),
            credentials,
            block_workspace,
        )
        .await
        .map_err(|_| CliError::runtime("remote connection failed"))?;
    Ok(connection)
}

pub(crate) async fn mount(path: &Path) -> Result<(), CliError> {
    let config: MountConfig = read(path)?;
    validate_mount(&config)?;
    let transport = match config.transport.as_deref().unwrap_or("auto") {
        "auto" => mount_rs_auto::AutoTransport::Auto,
        "fuse" => mount_rs_auto::AutoTransport::Fuse,
        "nfs" => mount_rs_auto::AutoTransport::Nfs,
        "9p" => mount_rs_auto::AutoTransport::P9,
        _ => return Err(CliError::usage("invalid mount transport")),
    };
    let connection = connect(
        path,
        config.driver.endpoint,
        &config.driver.server_name,
        &config.driver.partition,
        &config.driver.credentials,
        &config.driver.ca_certificate,
        false,
    )
    .await?;
    let mut drivers = Vec::new();
    let mut paths = Vec::new();
    // Preflight every Drive before creating any native mounts.
    for mount in &config.driver.mounts {
        let driver = mount_rs_remote_client::driver::RemoteFsDriver::new_with_workspace(
            connection.clone(),
            mount.drive.clone(),
            config.workspace,
        )
        .await
        .map_err(|_| CliError::runtime("remote Drive authorization failed"))?;
        if config.database && (!driver.exclusive_session() || driver.capabilities().read_only) {
            connection.close();
            return Err(CliError::runtime(
                "database mount requires an exclusive writable Drive",
            ));
        }
        if config.workspace != driver.workspace() {
            connection.close();
            return Err(CliError::usage(
                "client and server must agree on workspace durability",
            ));
        }
        if driver.exclusive_session() && !(config.database || config.workspace) {
            connection.close();
            return Err(CliError::usage(
                "exclusive Drive requires database=true or workspace=true",
            ));
        }
        drivers.push(driver);
        paths.push(relative(path, &mount.mountpoint));
    }
    let options = crate::parser::CliOptions {
        read_only: config.read_only,
        allow_other: config.allow_other,
        ..Default::default()
    };
    prepare_mountpoints_before_driver(&options, &paths, false).await?;
    let mut signal = CtrlCHandler::install().await?;
    let transport = match (config.database, transport) {
        (true, mount_rs_auto::AutoTransport::Auto) if cfg!(target_os = "linux") => {
            mount_rs_auto::AutoTransport::Fuse
        }
        (true, mount_rs_auto::AutoTransport::Auto) => mount_rs_auto::AutoTransport::Nfs,
        (_, transport) => transport,
    };
    let mut mounted = Vec::new();
    for (driver, mountpoint) in drivers.iter().cloned().zip(&paths) {
        let options = mount_rs_auto::AutoMountOptions {
            transport,
            nfs: (config.database && transport == mount_rs_auto::AutoTransport::Nfs)
                .then(mount_rs_auto::NfsMountOptions::database_single_host),
            read_only: Some(config.read_only || driver.capabilities().read_only),
            fuse: Some(mount_rs_auto::MountOptions {
                allow_other: config.allow_other,
                defer_close_flush: config.workspace,
                workspace_cache: config.client_cache.unwrap_or(config.workspace),
                workspace_writeback: config.client_writeback,
                ..Default::default()
            }),
            ..Default::default()
        };
        match mount_rs_auto::mount(driver, mountpoint, options).await {
            Ok(mount) => {
                println!("mounted {}", mountpoint.display());
                mounted.push(mount);
            }
            Err(_) => {
                for previous in mounted.iter().rev() {
                    retry_unmount(previous, &mut signal).await;
                }
                return Err(CliError::runtime("remote native mount failed"));
            }
        }
    }
    wait_for_multiple_nfs_shutdown(&mounted, &mut signal).await;
    if config.workspace {
        for driver in &drivers {
            driver
                .drain_workspace_io()
                .await
                .map_err(|_| CliError::runtime("workspace I/O drain unconfirmed"))?;
        }
    }
    if config.database || config.workspace {
        // All mounts on this connection are private writable checkouts.
        // The server releases the entire session in one acknowledged drain.
        connection.release_session(&config.driver.mounts[0].drive).await.map_err(|_| {
            CliError::runtime(if config.database {
                "database session release unconfirmed, inspect the owner and published head before handoff"
            } else {
                "workspace session release unconfirmed, inspect the owner and published head before handoff"
            })
        })?;
    } else {
        connection.close();
    }
    Ok(())
}

fn resolve_backend_paths(value: &mut serde_json::Value, base: &Path) -> Result<(), CliError> {
    if let Some(object) = value.as_object_mut() {
        for (key, value) in object {
            if matches!(
                key.as_str(),
                "root" | "database" | "blocks" | "path" | "cluster_file"
            ) && let Some(path) = value.as_str()
            {
                if !Path::new(path).is_absolute() {
                    let resolved = base
                        .join(path)
                        .into_os_string()
                        .into_string()
                        .map_err(|_| CliError::usage("catalog storage paths must be UTF-8"))?;
                    *value = serde_json::Value::String(resolved);
                }
            } else {
                // "blocks" can also be a provider object with its own path.
                resolve_backend_paths(value, base)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn is_remote(path: &Path) -> Result<bool, CliError> {
    let value: serde_json::Value = read(path)?;
    Ok(value
        .pointer("/driver/kind")
        .and_then(serde_json::Value::as_str)
        == Some("remote"))
}
pub(crate) fn validate(path: &Path) -> Result<(), CliError> {
    let config: MountConfig = read(path)?;
    validate_mount(&config)?;
    match config.transport.as_deref().unwrap_or("auto") {
        "auto" | "fuse" | "nfs" | "9p" => Ok(()),
        _ => Err(CliError::usage("invalid mount transport")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn server_connection_capacity_is_explicit_with_compatible_default() {
        let mut value = serde_json::json!({"version":1,"catalog":"catalog.sqlite","listen":"127.0.0.1:4433","certificate":"cert.pem","private_key":"key.pem"});
        let config: ServiceConfig = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(config.max_connections, 128);
        assert_eq!(config.sqlite_workers, 8);
        assert!(!config.sqlite_wal);
        assert!(config.branch_worker_report_seconds.is_none());
        for invalid in [0, -1, 65536] {
            value["branch_worker_report_seconds"] = invalid.into();
            assert!(serde_json::from_value::<ServiceConfig>(value.clone()).is_err());
        }
        value["branch_worker_report_seconds"] = 5.into();
        value["max_connections"] = serde_json::json!(1024);
        value["sqlite_workers"] = 4.into();
        value["sqlite_wal"] = true.into();
        let config: ServiceConfig = serde_json::from_value(value).unwrap();
        assert_eq!(config.max_connections, 1024);
        assert_eq!(config.branch_worker_report_seconds.unwrap().get(), 5);
        assert_eq!(config.sqlite_workers, 4);
        assert!(config.sqlite_wal);
    }

    #[test]
    fn sqlite_drives_share_workers_only_above_the_limit_or_when_wal_is_requested() {
        assert!(drive_sqlite_pool(0, 0, false).is_err());
        assert!(drive_sqlite_pool(0, 8, true).is_err());
        assert!(drive_sqlite_pool(8, 8, false).unwrap().is_none());
        assert!(drive_sqlite_pool(2000, 8, false).unwrap().is_some());
        assert!(drive_sqlite_pool(1, 8, true).unwrap().is_some());
    }

    #[test]
    fn server_cache_configuration_selects_compiled_discovery() {
        let value = serde_json::json!({
            "version":1,"catalog":"catalog.sqlite","listen":"127.0.0.1:4433",
            "certificate":"cert.pem","private_key":"key.pem",
            "cache":{
                "cluster":"production","node_id":"node-1","disk_path":"cache",
                "ram_bytes":1048576,"disk_bytes":8388608,"max_entries":1024,
                "peer_listen":"127.0.0.1:4434","ca_certificate":"ca.pem",
                "certificate":"peer.pem","private_key":"peer-key.pem",
                "discovery":"deterministic","peers":[]
            }
        });
        let config: ServiceConfig = serde_json::from_value(value).unwrap();
        assert!(config.cache.unwrap().validate().is_ok());
    }

    fn valid() -> serde_json::Value {
        serde_json::json!({"version":1,"driver":{"kind":"remote","endpoint":"127.0.0.1:4433","server_name":"localhost","partition":"red","credentials":{"file":"token.jwt"},"mounts":[{"drive":"data","mountpoint":"mnt"}]}})
    }
    #[test]
    fn workspace_mounts_require_private_fuse_and_exclude_database_mode() {
        let mut value = valid();
        value["workspace"] = true.into();
        value["transport"] = "fuse".into();
        let validate = |value| validate_mount(&serde_json::from_value(value).unwrap());
        assert_eq!(validate(value.clone()).is_ok(), cfg!(target_os = "linux"));
        for key in ["database", "read_only", "allow_other"] {
            let mut incompatible = value.clone();
            incompatible[key] = true.into();
            assert!(validate(incompatible).is_err());
        }
        value["transport"] = "nfs".into();
        assert!(validate(value).is_err());
    }
    #[test]
    fn one_partition_multiple_drives() {
        let mut value = valid();
        value["driver"]["mounts"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"drive":"logs","mountpoint":"logs"}));
        let config: MountConfig = serde_json::from_value(value).unwrap();
        assert!(validate_mount(&config).is_ok());
    }

    #[test]
    fn database_clients_are_private_writable_and_have_one_mount_per_drive() {
        let mut value = valid();
        value["database"] = true.into();
        for transport in ["auto", "nfs", "fuse"] {
            value["transport"] = transport.into();
            assert!(validate_mount(&serde_json::from_value(value.clone()).unwrap()).is_ok());
        }
        for (key, setting) in [
            ("allow_other", true.into()),
            ("read_only", true.into()),
            ("transport", "9p".into()),
        ] {
            let mut bad = value.clone();
            bad[key] = setting;
            assert!(validate_mount(&serde_json::from_value(bad).unwrap()).is_err());
        }
        let mut duplicate = value["driver"]["mounts"][0].clone();
        duplicate["mountpoint"] = "another".into();
        value["driver"]["mounts"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
        assert!(validate_mount(&serde_json::from_value(value).unwrap()).is_err());
    }

    #[test]
    fn catalog_branch_bindings_are_incarnation_only() {
        use serde_json::json;
        assert!(!hosting::is_branch(&json!({"kind":"memory"})).unwrap());
        let control = json!({"kind":"branch_control","repository":"repo"});
        assert!(hosting::is_branch(&control).unwrap());
        for kind in ["branch", "branch_worker"] {
            let base = json!({"kind":kind,"repository":"repo","name":"main","id":1});
            assert!(hosting::is_branch(&base).unwrap());
            for (field, value) in [
                ("path", json!("/tmp/other")),
                ("id", json!(0)),
                ("id", json!(u64::MAX)),
                ("name", json!("main#2")),
                ("name", json!("../main")),
                ("repository", json!("")),
                ("credentials", json!({"file":"token"})),
            ] {
                let mut bad = base.clone();
                bad[field] = value;
                assert!(hosting::is_branch(&bad).is_err());
            }
        }
        let branch = json!({"kind":"branch","repository":"repo","name":"main","id":1,
            "mount_revision":23});
        assert!(hosting::is_branch(&branch).unwrap());
        for revision in [json!(0), json!(null), json!(u64::MAX)] {
            let mut invalid = branch.clone();
            invalid["mount_revision"] = revision;
            assert!(hosting::is_branch(&invalid).is_err());
        }
        let mut worker = branch;
        worker["kind"] = json!("branch_worker");
        assert!(hosting::is_branch(&worker).is_err());
    }
    #[test]
    fn drive_cannot_override_partition() {
        let mut value = valid();
        value["driver"]["mounts"][0]["partition"] = serde_json::json!("blue");
        assert!(serde_json::from_value::<MountConfig>(value).is_err());
    }
    #[test]
    fn duplicates_and_empty_command_rejected() {
        let mut value = valid();
        let entry = value["driver"]["mounts"][0].clone();
        value["driver"]["mounts"]
            .as_array_mut()
            .unwrap()
            .push(entry);
        assert!(validate_mount(&serde_json::from_value(value).unwrap()).is_err());
        let mut value = valid();
        value["driver"]["credentials"] = serde_json::json!({"command":[]});
        assert!(validate_mount(&serde_json::from_value(value).unwrap()).is_err());
    }
    #[tokio::test]
    async fn apply_resolves_both_split_paths_relative_to_the_document() {
        let directory = tempfile::tempdir().unwrap();
        let base = directory.path().join("tenant");
        std::fs::create_dir(&base).unwrap();
        let document = serde_json::json!({
            "revision":0,
            "partitions":{"red":{"drives":{"data":{"driver":{
                "kind":"splitstore",
                "storage":{
                    "metadata":{"kind":"sqlite","path":"metadata.db"},
                    "blocks":{"kind":"sqlite","path":"blocks.db"},
                    "chunk_size_bytes":16384
                }
            }}}}},
            "issuer_policies":{},"grants":{}
        });
        std::fs::write(base.join("catalog.json"), document.to_string()).unwrap();
        let path = directory.path().join("apply.json");
        let config = serde_json::json!({
            "version":1,"catalog":"service.sqlite",
            "document":"tenant/catalog.json","expected_revision":0
        });
        std::fs::write(&path, config.to_string()).unwrap();
        apply(&path).await.unwrap();
        let catalog = SqliteCatalog::open(directory.path().join("service.sqlite"))
            .await
            .unwrap();
        let snapshot = catalog.load_current().await.unwrap();
        let storage = &snapshot.partitions["red"].drives["data"].driver["storage"];
        for kind in ["metadata", "blocks"] {
            assert_eq!(
                Path::new(storage[kind]["path"].as_str().unwrap()),
                base.canonicalize().unwrap().join(format!("{kind}.db"))
            );
        }
    }

    #[tokio::test]
    async fn operator_apply_resolves_independent_backends_and_rejects_stale_revision() {
        let directory = tempfile::tempdir().unwrap();
        let document = directory.path().join("catalog.json");
        let path = directory.path().join("apply.json");
        std::fs::write(&document,serde_json::json!({"revision":0,"partitions":{"red":{"drives":{"data":{"driver":{"kind":"sqlite","database":"red.sqlite"}}}},"blue":{"drives":{"data":{"driver":{"kind":"memory"}}}}},"issuer_policies":{},"grants":{}}).to_string()).unwrap();
        std::fs::write(&path,serde_json::json!({"version":1,"catalog":"service.sqlite","document":"catalog.json","expected_revision":0}).to_string()).unwrap();
        apply(&path).await.unwrap();
        assert!(apply(&path).await.is_err());
        let catalog = SqliteCatalog::open(directory.path().join("service.sqlite"))
            .await
            .unwrap();
        let snapshot = catalog.load_current().await.unwrap();
        assert_eq!(snapshot.revision, 1);
        assert!(
            Path::new(
                snapshot.partitions["red"].drives["data"].driver["database"]
                    .as_str()
                    .unwrap()
            )
            .is_absolute()
        );
        assert_eq!(
            snapshot.partitions["blue"].drives["data"].driver,
            serde_json::json!({"kind":"memory"})
        );
    }
}
