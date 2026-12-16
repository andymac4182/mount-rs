//! Drive the same signed service fixture as the wire benchmark through
//! the client used by mounts. Each drive has its own rotating credential.
//! MOUNT_RS_QUIC_SEPARATE_PARTITIONS=1 reuses the drive name "home"
//! in every partition and checks the other partitions reject each login.

#[path = "../../mount-rs-service/tests/support/sqlite_drives.rs"]
mod drives;

use drives::{Drives, payload, percentiles, signed_token, wire::drive_location};
use mount_rs_core::Loopback;
use mount_rs_remote_client::{
    connection::{ClientError, RemoteConnection},
    credentials::CredentialSource,
    driver::RemoteFsDriver,
};
use mount_rs_remote_protocol::{Operation, OperationName, inline};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Barrier, Semaphore};
use tokio::task::JoinSet;

struct Client {
    index: usize,
    connection: Arc<RemoteConnection>,
    volume: Loopback,
}

impl Client {
    async fn check_neighbour(&self, count: usize) {
        let other = format!("sandbox-{}", (self.index + 1) % count);
        for name in [OperationName::Stat, OperationName::Unlink] {
            let operation = Operation {
                name,
                body: json!({"path":"/marker"}),
            };
            assert_eq!(
                self.connection.request(&other, operation).await.map(|_| ()),
                Err(ClientError::Remote("EACCES".into()))
            );
        }
    }

    async fn cycle(&self, generation: u64, times: &mut [Vec<u64>; 3]) {
        let data = payload(self.index, generation);
        let start = Instant::now();
        self.volume.write_file("/work", &data).await.unwrap();
        times[0].push(start.elapsed().as_micros() as u64);
        let start = Instant::now();
        assert_eq!(self.volume.read_file("/work").await.unwrap(), data);
        times[1].push(start.elapsed().as_micros() as u64);
        let start = Instant::now();
        self.volume.unlink("/work").await.unwrap();
        times[2].push(start.elapsed().as_micros() as u64);
    }

    async fn check_file_boundaries(&self, count: usize) {
        let other = format!("sandbox-{}", (self.index + 1) % count);
        for operation in [
            Operation {
                name: OperationName::OpenRead,
                body: json!({"path":"/marker"}),
            },
            Operation {
                name: OperationName::Write,
                body: json!({"path":"/marker","data_base64":"eA=="}),
            },
        ] {
            assert_eq!(
                self.connection.request(&other, operation).await,
                Err(ClientError::Remote("EACCES".into()))
            );
        }
        let limit = inline::MAX_BYTES;
        for size in [0, 1, limit - 1, limit, limit + 1, 65536, 131073, 13] {
            let data: Vec<u8> = (0..size).map(|i| (self.index + i * 73) as u8).collect();
            self.volume.write_file("/work", &data).await.unwrap();
            assert_eq!(self.volume.read_file("/work").await.unwrap(), data);
        }
        self.volume.unlink("/work").await.unwrap();
        assert_eq!(
            self.volume.read_file("/work").await.unwrap_err().code,
            mount_rs_core::ErrorCode::Enoent
        );
    }
}

async fn exercise(
    count: usize,
    width: usize,
    cycles: usize,
    mode: &str,
    check_boundaries: bool,
    separate: bool,
) {
    let (fixture, _, roots) = Drives::start(count, mode, true, separate).await;
    let address = fixture.server.local_addr();
    let tokens = tempfile::tempdir().unwrap();
    if separate {
        // Attempt the next real partition with this client's own signed
        // credential. Keep this outside setup and the measured interval.
        let mut checks = JoinSet::new();
        let admission = Arc::new(Semaphore::new(width.min(32)));
        for index in 0..count {
            let roots = roots.clone();
            let issuer = fixture.issuer.clone().unwrap();
            let path = tokens.path().join(index.to_string());
            let admission = admission.clone();
            checks.spawn(async move {
                let _permit = admission.acquire().await.unwrap();
                tokio::fs::write(&path, signed_token(&issuer, index, 900))
                    .await
                    .unwrap();
                let (other, _) = drive_location((index + 1) % count, true);
                let attempted = RemoteConnection::connect(
                    address,
                    "localhost",
                    roots,
                    other,
                    CredentialSource::File(path),
                )
                .await;
                assert!(matches!(attempted, Err(ClientError::Authentication)));
            });
        }
        while let Some(result) = checks.join_next().await {
            result.unwrap();
        }
    }
    let mut setup = JoinSet::new();
    let admission = Arc::new(Semaphore::new(width));
    let connecting = Instant::now();
    for index in 0..count {
        let roots = roots.clone();
        let issuer = fixture.issuer.clone().unwrap();
        let path = tokens.path().join(index.to_string());
        let admission = admission.clone();
        setup.spawn(async move {
            let _permit = admission.acquire().await.unwrap();
            let (partition, drive) = drive_location(index, separate);
            // Sign in within the renewal margin. Before fetching capabilities,
            // supply a replacement using the same subject and grant.
            tokio::fs::write(&path, signed_token(&issuer, index, 50))
                .await
                .unwrap();
            let connection = RemoteConnection::connect(
                address,
                "localhost",
                roots,
                partition,
                CredentialSource::File(path.clone()),
            )
            .await
            .unwrap();
            tokio::fs::write(&path, signed_token(&issuer, index, 900))
                .await
                .unwrap();
            let driver = RemoteFsDriver::new(connection.clone(), drive)
                .await
                .unwrap();
            let volume = Loopback::new(driver);
            let marker = payload(index, 0);
            volume.write_file("/marker", &marker).await.unwrap();
            assert_eq!(volume.read_file("/marker").await.unwrap(), marker);
            Client {
                index,
                connection,
                volume,
            }
        });
    }
    let mut clients = Vec::with_capacity(count);
    while let Some(result) = setup.join_next().await {
        clients.push(result.unwrap());
    }
    let setup_s = connecting.elapsed().as_secs_f64();
    // All markers exist. Check the grants with all clients connected.
    let mut checks = JoinSet::new();
    for client in clients.drain(..) {
        checks.spawn(async move {
            client.check_neighbour(count).await;
            client
        });
    }
    while let Some(result) = checks.join_next().await {
        clients.push(result.unwrap());
    }
    let start = Arc::new(Barrier::new(count + 1));
    let mut tasks = JoinSet::new();
    for client in clients.drain(..) {
        let start = start.clone();
        tasks.spawn(async move {
            let mut times = std::array::from_fn(|_| Vec::with_capacity(cycles));
            start.wait().await;
            for step in 1..=cycles {
                client.cycle(step as u64, &mut times).await;
            }
            (Instant::now(), client, times)
        });
    }
    let begin = Instant::now();
    start.wait().await;
    let mut end = begin;
    let mut samples: [Vec<u64>; 3] = std::array::from_fn(|_| Vec::with_capacity(count * cycles));
    while let Some(result) = tasks.join_next().await {
        let (finished, client, times) = result.unwrap();
        end = end.max(finished);
        clients.push(client);
        for (all, batch) in samples.iter_mut().zip(times) {
            all.extend(batch);
        }
    }
    let seconds = (end - begin).as_secs_f64();
    assert_eq!(clients.len(), count);
    for client in clients {
        if check_boundaries {
            client.check_file_boundaries(count).await;
        }
        client.connection.close();
    }
    fixture.verify().await;
    if check_boundaries {
        return;
    }
    let all = percentiles(samples.iter().flatten().copied().collect());
    let [write, read, delete] = samples.map(percentiles);
    let operations = count * cycles * 3;
    println!(
        "REMOTE_CLIENTS {}",
        json!({
            "clients":count,"cycles":cycles,"setup_width":width,"setup_s":setup_s,
            "separate_partitions":separate,"denied_logins":if separate { count } else { 0 },
            "mode":mode,"reopened":count,"seconds":seconds,"operations":operations,
            "inline_file_io":true,"timed_rpcs": operations,
            "iops":operations as f64/seconds,"all":all,"write":write,"read":read,"delete":delete
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_drives_renew_before_file_operations() {
    tokio::time::timeout(
        Duration::from_secs(60),
        exercise(4, 4, 2, "pooled", true, false),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identical_drive_names_in_different_partitions_keep_independent_bytes_and_grants() {
    tokio::time::timeout(
        Duration::from_secs(60),
        exercise(4, 4, 2, "pooled", true, true),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "local end-to-end QUIC load on disposable SQLite drives"]
async fn mixed_remote_clients() {
    let number =
        |key, default| std::env::var(key).map_or(default, |value| value.parse::<usize>().unwrap());
    let count = number("MOUNT_RS_QUIC_DRIVES", 32);
    let width = number("MOUNT_RS_QUIC_SETUP", count.min(32));
    let cycles = number("MOUNT_RS_QUIC_CYCLES", 16);
    let mode = std::env::var("MOUNT_RS_QUIC_SQLITE").unwrap_or_else(|_| "pooled".to_string());
    let separate = number("MOUNT_RS_QUIC_SEPARATE_PARTITIONS", 0);
    assert!(separate <= 1);
    assert!((2..=1000).contains(&count) && (1..=1000).contains(&cycles));
    assert!((1..=count).contains(&width));
    assert!(count <= number("MOUNT_RS_REMOTE_SATURATION_CONNECTION_LIMIT", 128));
    tokio::time::timeout(
        Duration::from_secs(600),
        exercise(count, width, cycles, &mode, false, separate == 1),
    )
    .await
    .unwrap();
}
