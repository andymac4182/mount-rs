//! Shared SQLite drives, catalog, certificates and post-shutdown checks
//! for the protocol and RemoteFsDriver load tests.

#[path = "oidc.rs"]
mod oidc;
#[allow(dead_code)]
#[path = "tidb_wire.rs"]
pub mod wire;

use mount_rs_core::{ErrorCode, Loopback};
use mount_rs_sdk::{Filesystem, SplitOptions, SplitRuntimeOptions, SqliteWorkerPool, StoreConfig};
use mount_rs_service::{
    auth::CatalogAuthenticator,
    dispatch::SessionIdentity,
    server::{Authenticator, RemoteServer},
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub fn payload(index: usize, generation: u64) -> Vec<u8> {
    payload_bytes(index, generation, 4096)
}

pub fn payload_bytes(index: usize, generation: u64, size: usize) -> Vec<u8> {
    let mut state = ((index as u64 + 1) << 32) | generation;
    let mut bytes = vec![0; size];
    for chunk in bytes.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    bytes
}

const CHUNK_SIZE: usize = 16384;

fn database(root: &Path, index: usize, kind: &str) -> std::path::PathBuf {
    root.join(format!("{index}-{kind}.db"))
}

async fn open(root: &Path, index: usize, pool: Option<&SqliteWorkerPool>) -> Filesystem {
    let provider = |kind| {
        let path = database(root, index, kind);
        match pool {
            Some(pool) => StoreConfig::SqliteShared {
                path,
                pool: pool.clone(),
            },
            None => StoreConfig::Sqlite { path },
        }
    };
    let mut options = SplitOptions::memory(format!("owner-{index}"), CHUNK_SIZE);
    options.metadata = provider("metadata");
    options.blocks = provider("blocks");
    Filesystem::split_with_runtime(options, SplitRuntimeOptions::default())
        .await
        .unwrap()
}

pub fn percentiles(mut times: Vec<u64>) -> serde_json::Value {
    times.sort_unstable();
    let at = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
    json!({"count": times.len(), "p50_us": at(50), "p95_us": at(95), "p99_us": at(99), "max_us": at(100)})
}

pub fn signed_token(issuer: &oidc::TestIssuer, index: usize, ttl: u64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    issuer.sign(
        json!({"iss":"https://load.example.com","aud":"mount-rs","sub":format!("owner-{index}"),
               "sandbox_id":index.to_string(),"iat":now,"exp":now+ttl}),
        json!({"alg":"ES256","kid":"test-key"}),
    )
}

// Verify that each signed identity actually authenticated twice. A file
// client can otherwise pass by continuing to use its first, unexpired token.
struct CheckedAuth {
    inner: CatalogAuthenticator,
    counts: Arc<Vec<AtomicUsize>>,
}

#[async_trait::async_trait]
impl Authenticator for CheckedAuth {
    async fn authenticate(&self, token: &str, partition: &str) -> Result<SessionIdentity, ()> {
        let session = self.inner.authenticate(token, partition).await?;
        let index = session.claims["sandbox_id"]
            .as_str()
            .ok_or(())?
            .parse::<usize>()
            .map_err(|_| ())?;
        self.counts
            .get(index)
            .ok_or(())?
            .fetch_add(1, Ordering::Relaxed);
        Ok(session)
    }
}

pub struct Drives {
    pub server: RemoteServer,
    pub issuer: Option<Arc<oidc::TestIssuer>>,
    stores: Vec<Filesystem>,
    counts: Arc<Vec<AtomicUsize>>,
    directory: tempfile::TempDir,
    _catalog: tempfile::TempDir,
}

impl Drives {
    pub async fn start(
        count: usize,
        mode: &str,
        signed: bool,
        separate_partitions: bool,
    ) -> (Self, quinn::ClientConfig, rustls::RootCertStore) {
        let pool = match mode {
            "dedicated" => None,
            "pooled" | "wal" => {
                Some(SqliteWorkerPool::for_databases(8, count * 2, mode == "wal").unwrap())
            }
            _ => panic!("expected dedicated, pooled or wal"),
        };
        let directory = tempfile::tempdir().unwrap();
        let mut stores = Vec::new();
        for index in 0..count {
            stores.push(open(directory.path(), index, pool.as_ref()).await);
        }
        let issuer = signed.then(|| Arc::new(oidc::TestIssuer::new()));
        let drives = stores
            .iter()
            .enumerate()
            .map(|(i, fs)| wire::TestDrive {
                driver: fs.driver(),
                definition: signed.then(|| {
                    json!({"kind":"splitstore","storage":{
                        "metadata":{"kind":"sqlite","path":database(directory.path(),i,"metadata")},
                        "blocks":{"kind":"sqlite","path":database(directory.path(),i,"blocks")},
                        "owner": format!("owner-{i}"),"chunk_size_bytes":CHUNK_SIZE,
                    }})
                }),
            })
            .collect();
        let counts = Arc::new((0..count).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
        let (server, config, roots, _catalog) =
            wire::setup_with_drives_and_auth(drives, separate_partitions, |catalog| {
                if let Some(issuer) = &issuer {
                    let source = Arc::new(oidc::TestKeySource {
                        key: issuer.public_key(),
                    });
                    Arc::new(CheckedAuth {
                        inner: CatalogAuthenticator::with_key_source(catalog, source),
                        counts: counts.clone(),
                    })
                } else {
                    Arc::new(wire::WorkloadAuthenticator)
                }
            })
            .await
            .unwrap();

        (
            Self {
                server,
                issuer,
                stores,
                counts,
                directory,
                _catalog,
            },
            config,
            roots,
        )
    }

    pub async fn verify(self) {
        let Self {
            server,
            issuer,
            stores,
            counts,
            directory,
            _catalog,
        } = self;
        let count = stores.len();
        server.close().await;
        if issuer.is_some() {
            for (i, total) in counts.iter().enumerate() {
                assert_eq!(
                    total.load(Ordering::Relaxed),
                    2,
                    "sign-in and renewal for client {i}"
                );
            }
        }
        for store in stores {
            store.shutdown().await.unwrap();
        }
        // Verify using fresh independent connections and no server state.
        for index in 0..count {
            let fs = open(directory.path(), index, None).await;
            let volume = Loopback::from_arc(fs.driver());
            assert_eq!(
                volume.read_file("/marker").await.unwrap(),
                payload(index, 0)
            );
            assert!(
                volume
                    .stat("/work")
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Enoent)
            );
            fs.shutdown().await.unwrap();
        }
    }
}
