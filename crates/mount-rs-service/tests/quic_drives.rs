//! One authenticated QUIC session and one SQLite split store per client.
//! Set MOUNT_RS_QUIC_SIGNED=1 to verify and renew independent ES256 tokens
//! and check each complete SQLite drive definition on every call.
//! Each client uses a separate UDP socket by default. Set
//! MOUNT_RS_QUIC_ENDPOINTS=1 to share one socket across clients.
//! MOUNT_RS_QUIC_BYTES sets the size of each timed read and write.
//! All modes check the current catalog and audit grants on each operation.

#[path = "support/sqlite_drives.rs"]
mod drives;
#[cfg(all(unix, feature = "resource-profiling"))]
#[path = "support/resource_profile.rs"]
mod resource_profile;

use drives::{Drives, payload, payload_bytes, percentiles, signed_token, wire};
use mount_rs_core::diagnostics::profile;
use mount_rs_remote_protocol::{
    Message, OperationName, PROTOCOL_VERSION, binary::IoRequest, read_frame, write_frame,
};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Barrier, Semaphore};
use tokio::task::JoinSet;

struct Client {
    connection: quinn::Connection,
    index: usize,
    drive: String,
    size: usize,
    renewal: Option<String>,
}

impl Client {
    async fn renew(&self) {
        let Some(token) = &self.renewal else {
            return;
        };
        let (mut send, mut recv) = self.connection.open_bi().await.unwrap();
        write_frame(
            &mut send,
            &Message::Renew {
                bearer: token.clone(),
            },
        )
        .await
        .unwrap();
        send.finish().unwrap();
        assert!(matches!(
            read_frame(&mut recv).await.unwrap(),
            Message::ServerHello {
                version: PROTOCOL_VERSION,
                ..
            }
        ));
        recv.read_to_end(0).await.unwrap();
    }

    async fn check_isolation(&self, count: usize) {
        let other = format!("sandbox-{}", (self.index + 1) % count);
        for (i, op) in [OperationName::Stat, OperationName::Unlink]
            .into_iter()
            .enumerate()
        {
            let denied = wire::request(
                &self.connection,
                100_000 + i as u64,
                &other,
                op,
                json!({"path":"/marker"}),
            )
            .await
            .unwrap();
            assert_eq!(denied, Err("EACCES".into()));
        }
    }

    // Keep a marker through shutdown. Every timed cycle creates, verifies
    // and removes a separate file. Count three data operations, including
    // the cost of the two additional open/close RPCs in elapsed time.
    async fn cycle(&self, generation: u64, samples: &mut [Vec<u64>; 3]) {
        let path = if generation == 0 { "/marker" } else { "/work" };
        let id = generation * 5 + 1;
        let handle = wire::success(
            &self.connection,
            id,
            &self.drive,
            OperationName::Open,
            json!({"path":path, "flags":"w+", "mode":420}),
        )
        .await
        .unwrap()
        .as_u64()
        .unwrap();
        let io = IoRequest {
            drive_id: self.drive.clone(),
            handle,
            position: Some(0),
        };
        let data = if generation == 0 {
            payload(self.index, 0)
        } else {
            payload_bytes(self.index, generation, self.size)
        };
        let mut bytes = vec![0; data.len()];
        let start = Instant::now();
        let written = wire::handle_write(&self.connection, id + 1, &io, &data)
            .await
            .unwrap();
        assert_eq!(written, data.len());
        samples[0].push(start.elapsed().as_micros() as u64);
        let start = Instant::now();
        let read = wire::handle_read(&self.connection, id + 2, &io, &mut bytes)
            .await
            .unwrap();
        assert_eq!(read, data.len());
        assert_eq!(bytes, data);
        samples[1].push(start.elapsed().as_micros() as u64);
        wire::success(
            &self.connection,
            id + 3,
            &self.drive,
            OperationName::HandleClose,
            json!({"handle":handle}),
        )
        .await
        .unwrap();
        if generation != 0 {
            let start = Instant::now();
            wire::success(
                &self.connection,
                id + 4,
                &self.drive,
                OperationName::Unlink,
                json!({"path":path}),
            )
            .await
            .unwrap();
            samples[2].push(start.elapsed().as_micros() as u64);
        }
    }
}

struct Load {
    count: usize,
    active: usize,
    setup_width: usize,
    isolation_width: usize,
    endpoint_count: usize,
    cycles: usize,
    size: usize,
    signed: bool,
}

async fn exercise(load: Load, mode: &str) {
    let Load {
        count,
        active,
        setup_width,
        isolation_width,
        endpoint_count,
        cycles,
        size,
        signed,
    } = load;
    let (fixture, config, _) = Drives::start(count, mode, signed, false).await;
    // A real mount has its own client endpoint. Sharing one receive
    // queue across many mounts can add packet loss to a loopback test.
    let endpoints: Vec<_> = (0..endpoint_count)
        .map(|_| wire::client_endpoint(&config).unwrap())
        .collect();
    let addresses: std::collections::BTreeSet<_> =
        endpoints.iter().map(|e| e.local_addr().unwrap()).collect();
    assert_eq!(addresses.len(), endpoint_count);
    let address = fixture.server.local_addr();
    let admission = Arc::new(Semaphore::new(setup_width));
    let mut setup = JoinSet::new();
    let connecting = Instant::now();
    for index in 0..count {
        let admission = admission.clone();
        let endpoint = endpoints[index % endpoint_count].clone();
        let issuer = fixture.issuer.clone();
        setup.spawn(async move {
            let _permit = admission.acquire().await.unwrap();
            let (connection, renewal) = if let Some(issuer) = issuer {
                let token = signed_token(&issuer, index, 900);
                let connection = wire::connect_token(&endpoint, address, "load", &token)
                    .await
                    .unwrap();
                (connection, Some(signed_token(&issuer, index, 1800)))
            } else {
                (
                    wire::connect_sandbox(&endpoint, address, index)
                        .await
                        .unwrap(),
                    None,
                )
            };
            let client = Client {
                connection,
                index,
                drive: format!("sandbox-{index}"),
                size,
                renewal,
            };
            client.cycle(0, &mut Default::default()).await;
            client
        });
    }
    let mut clients = Vec::new();
    while let Some(client) = setup.join_next().await {
        clients.push(client.unwrap());
    }
    let setup_s = connecting.elapsed().as_secs_f64();
    let checking = Instant::now();
    // All neighbouring markers exist. Check both read and write access.
    // Older servers can lose a renewal response before any data load
    // starts. Pace this phase independently to isolate that failure.
    let isolation = Arc::new(Semaphore::new(isolation_width));
    let mut checks = JoinSet::new();
    for client in clients {
        let isolation = isolation.clone();
        checks.spawn(async move {
            let _permit = isolation.acquire().await.unwrap();
            tokio::join!(client.check_isolation(count), client.renew());
            client
        });
    }
    let mut clients = Vec::new();
    while let Some(client) = checks.join_next().await {
        clients.push(client.unwrap());
    }
    let isolation_and_renew_s = checking.elapsed().as_secs_f64();
    // Network deltas pair counters in connection order. The task sets
    // return clients in arbitrary completion order at both boundaries.
    #[cfg(all(unix, feature = "resource-profiling"))]
    let initial = {
        clients.sort_unstable_by_key(|client| client.index);
        resource_profile::Snapshot::capture(&clients).unwrap()
    };
    let barrier = Arc::new(Barrier::new(count + 1));
    // Keep all sessions connected, including when only a subset may
    // issue the next cycle. The throughput clock includes this queue.
    let traffic = Arc::new(Semaphore::new(active));
    let mut jobs = JoinSet::new();
    for client in clients {
        let barrier = barrier.clone();
        let traffic = traffic.clone();
        jobs.spawn(async move {
            let mut samples = std::array::from_fn(|_| Vec::with_capacity(cycles));
            barrier.wait().await;
            for step in 1..=cycles {
                let _permit = traffic.acquire().await.unwrap();
                client.cycle(step as u64, &mut samples).await;
            }
            (Instant::now(), client, samples)
        });
    }
    let before = profile::enabled().then(profile::snapshot);
    let begin = Instant::now();
    barrier.wait().await;
    let mut end = begin;
    let mut completions = Vec::with_capacity(count);
    let mut samples: [Vec<u64>; 3] = std::array::from_fn(|_| Vec::with_capacity(cycles * count));
    let mut connected = Vec::new();
    while let Some(job) = jobs.join_next().await {
        let (finished, client, times) = job.unwrap_or_else(|error| {
            if let Some(start) = &before {
                let snapshot =
                    serde_json::to_string(&profile::snapshot().delta(start).unwrap()).unwrap();
                eprintln!("QUIC_FAILURE_PROFILE {snapshot}");
            }
            panic!("mixed QUIC client failed: {error}");
        });
        end = end.max(finished);
        completions.push((finished - begin).as_micros() as u64);
        connected.push(client);
        for (dest, src) in samples.iter_mut().zip(times) {
            dest.extend(src);
        }
    }
    let seconds = (end - begin).as_secs_f64();
    let profile = before.map(|start| profile::snapshot().delta(&start).unwrap());
    assert_eq!(connected.len(), count);
    #[cfg(all(unix, feature = "resource-profiling"))]
    let resources = {
        connected.sort_unstable_by_key(|client| client.index);
        resource_profile::Snapshot::capture(&connected)
            .unwrap()
            .delta(&initial)
            .unwrap()
    };
    #[cfg(not(all(unix, feature = "resource-profiling")))]
    let resources = serde_json::Value::Null;
    for client in connected {
        client.connection.close(0_u32.into(), b"done");
    }
    drop(endpoints);
    fixture.verify().await;
    let total = count * cycles * 3;
    let all = percentiles(samples.iter().flatten().copied().collect());
    let [write, read, delete] = samples.map(percentiles);
    println!(
        "QUIC_DRIVES {}",
        json!({"mode":mode,"clients":count,"active":active,"reopened":count,"cycles":cycles,
        "setup_width":setup_width,"setup_s":setup_s,"client_endpoints":endpoint_count,
        "isolation_width":isolation_width,"payload_bytes":size,
        "signed":signed,"renewed":if signed {count} else {0},
        "full_definitions":signed,"isolation_and_renew_s":isolation_and_renew_s,
        "client_completion":percentiles(completions),
        "profile":profile,"resources":resources,
        "operations":total,"timed_rpcs":count*cycles*5,"seconds":seconds,"iops":total as f64/seconds,
        "all":all,"read":read,"write":write,"delete":delete})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_drives_renew_and_reopen_without_crossing_grants() {
    // Enough simultaneous clients for the grant index and the shared pool.
    // Keep a small instance of the release workload in the standard suite.
    tokio::time::timeout(
        Duration::from_secs(60),
        exercise(
            Load {
                count: 24,
                active: 24,
                setup_width: 24,
                isolation_width: 24,
                endpoint_count: 24,
                cycles: 2,
                size: 16385,
                signed: true,
            },
            "pooled",
        ),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "bounded local QUIC load with independent SQLite drives"]
async fn mixed_sqlite_drives() {
    let number =
        |key, default| std::env::var(key).map_or(default, |value| value.parse::<usize>().unwrap());
    let count = number("MOUNT_RS_QUIC_DRIVES", 32);
    let active = number("MOUNT_RS_QUIC_ACTIVE", count);
    let setup_width = number("MOUNT_RS_QUIC_SETUP", active.min(32));
    let isolation_width = number("MOUNT_RS_QUIC_ISOLATION", active);
    let endpoint_count = number("MOUNT_RS_QUIC_ENDPOINTS", count);
    let signed = number("MOUNT_RS_QUIC_SIGNED", 0);
    let cycles = number("MOUNT_RS_QUIC_CYCLES", 16);
    let size = number("MOUNT_RS_QUIC_BYTES", 4096);
    let mode = std::env::var("MOUNT_RS_QUIC_SQLITE").unwrap_or_else(|_| "pooled".to_string());
    assert!((2..=1000).contains(&count) && (1..=1000).contains(&cycles));
    assert!((1..=mount_rs_remote_protocol::binary::MAX_IO_BYTES).contains(&size));
    assert!((1..=count).contains(&active));
    assert!((1..=count).contains(&isolation_width));
    assert!((1..=count).contains(&endpoint_count));
    assert!((1..=count).contains(&setup_width) && signed <= 1);
    assert!(count <= number("MOUNT_RS_REMOTE_SATURATION_CONNECTION_LIMIT", 128));
    tokio::time::timeout(
        Duration::from_secs(600),
        exercise(
            Load {
                count,
                active,
                setup_width,
                isolation_width,
                endpoint_count,
                cycles,
                size,
                signed: signed == 1,
            },
            &mode,
        ),
    )
    .await
    .unwrap();
}
