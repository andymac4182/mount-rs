//! One database checkout, two QUIC sessions with identical credentials.
#![cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]

#[allow(dead_code)]
#[path = "support/tidb_wire.rs"]
mod wire;

use mount_rs_branches::Repository;
use mount_rs_chunked::ChunkedOptions;
use mount_rs_memfs::MemoryFs;
use mount_rs_remote_protocol::{
    Message, OperationName as Op, binary::IoRequest, read_frame, write_frame,
};
use mount_rs_service::{
    branches::BranchService,
    catalog::{CatalogSnapshot, GrantDefinition, PartitionDefinition, Permission, SqliteCatalog},
    dispatch::DriveDispatcher,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

fn options() -> ChunkedOptions {
    ChunkedOptions::fixed("database-host", 4096).unwrap()
}

#[tokio::test]
async fn registration_cannot_bypass_exclusivity_with_a_drive_alias() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        SqliteCatalog::open(directory.path().join("drives.sqlite"))
            .await
            .unwrap(),
    );
    for alias_first in [true, false] {
        let mut dispatcher = DriveDispatcher::new(catalog.clone());
        let memory = Arc::new(MemoryFs::empty());
        dispatcher.register("load", "db", memory.clone()).unwrap();
        if alias_first {
            dispatcher.register("other", "db", memory).unwrap();
            assert!(dispatcher.require_exclusive_session("load", "db").is_err());
        } else {
            dispatcher.require_exclusive_session("load", "db").unwrap();
            assert!(dispatcher.register("other", "db", memory).is_err());
        }
    }
}

async fn preflight(client: &quinn::Connection) -> Result<Value, String> {
    wire::request(client, 1, "db", Op::Capabilities, Value::Null)
        .await
        .unwrap()
}

async fn acquire_after_close(client: &quinn::Connection) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match preflight(client).await {
                Err(code) if code == "EBUSY" => tokio::time::sleep(Duration::from_millis(10)).await,
                result => {
                    assert_eq!(result.unwrap()["exclusive_session"], true);
                    break;
                }
            }
        }
    })
    .await
    .expect("disconnected client's checkout was not released");
}

async fn exercise() {
    let directory = tempfile::tempdir().unwrap();
    let repo = Repository::init(directory.path().join("repo"), options())
        .await
        .unwrap();
    let catalog = Arc::new(
        SqliteCatalog::open(directory.path().join("drives.sqlite"))
            .await
            .unwrap(),
    );
    let auth = Arc::new(wire::WorkloadAuthenticator);
    let service = BranchService::new(repo.clone(), "load", catalog.clone(), auth.clone());
    let branch = repo.named_head("main").await.unwrap();
    let clone = repo.fork("main", "clone").await.unwrap();
    let mut snapshot = CatalogSnapshot::empty();
    snapshot.partitions.insert(
        "load".into(),
        PartitionDefinition {
            drives: BTreeMap::from([
                ("db".into(), service.definition(&branch)),
                ("clone".into(), service.definition(&clone)),
            ]),
        },
    );
    snapshot.issuer_policies.insert(
        "load-policy".into(),
        json!({
            "issuer":"https://load.example.com", "audiences":["mount-rs"]
        }),
    );
    for (id, grant) in [("1", Permission::Write), ("2", Permission::Read)] {
        snapshot.grants.insert(
            format!("grant-{id}"),
            GrantDefinition {
                partition_id: "load".into(),
                policy_id: "load-policy".into(),
                drives: BTreeMap::from([("db".into(), grant), ("clone".into(), grant)]),
                claim_conditions: BTreeMap::from([("/sandbox_id".into(), id.into())]),
            },
        );
    }
    catalog.compare_and_swap(0, snapshot).await.unwrap();
    let mut dispatcher = DriveDispatcher::new(catalog.clone());
    assert!(dispatcher.require_exclusive_session("load", "db").is_err());
    for drive in ["db", "clone"] {
        service
            .register_checkout(&mut dispatcher, drive, options())
            .await
            .unwrap();
        dispatcher.require_exclusive_session("load", drive).unwrap();
    }
    let (server, config, _, _directory) = wire::bind_dispatcher(dispatcher, directory, auth)
        .await
        .unwrap();
    let addr = server.local_addr();
    let endpoint = wire::client_endpoint(&config).unwrap();
    let reader = wire::connect_sandbox(&endpoint, addr, 2).await.unwrap();
    let owner = wire::connect_sandbox(&endpoint, addr, 1).await.unwrap();
    let next = wire::connect_sandbox(&endpoint, addr, 1).await.unwrap();
    let open = json!({"path":"/ledger","flags":"w+","mode":384});
    assert_eq!(preflight(&reader).await.unwrap_err(), "EACCES");
    assert_eq!(
        wire::request(&next, 2, "db", Op::Open, open.clone())
            .await
            .unwrap()
            .unwrap_err(),
        "EACCES"
    );
    assert_eq!(preflight(&owner).await.unwrap()["exclusive_session"], true);
    assert_eq!(preflight(&next).await.unwrap_err(), "EBUSY");
    // The losing client can still operate an independent fork.
    let separate = wire::success(&next, 3, "clone", Op::Capabilities, Value::Null)
        .await
        .unwrap();
    assert_eq!(separate["exclusive_session"], true);
    let handle = wire::success(&owner, 2, "db", Op::Open, open)
        .await
        .unwrap()
        .as_u64()
        .unwrap();
    let io = IoRequest {
        drive_id: "db".into(),
        handle,
        position: Some(0),
    };
    assert_eq!(
        wire::handle_write(&owner, 3, &io, b"committed")
            .await
            .unwrap(),
        9
    );
    // A separate socket with the same bearer cannot bypass preflight by
    // sending a raw I/O frame. This fixture closes it on the first error.
    let bypass = wire::connect_sandbox(&endpoint, addr, 1).await.unwrap();
    assert_eq!(
        wire::handle_write(&bypass, 2, &io, b"lost")
            .await
            .unwrap_err(),
        "EACCES"
    );

    let (mut send, mut recv) = owner.open_bi().await.unwrap();
    write_frame(
        &mut send,
        &Message::Renew {
            bearer: "load-token-1".into(),
        },
    )
    .await
    .unwrap();
    send.finish().unwrap();
    assert!(matches!(
        read_frame(&mut recv).await.unwrap(),
        Message::ServerHello { .. }
    ));
    recv.read_to_end(0).await.unwrap();
    assert_eq!(preflight(&next).await.unwrap_err(), "EBUSY");
    wire::success(&owner, 4, "db", Op::HandleSync, json!({"handle":handle}))
        .await
        .unwrap();
    // Abrupt session exit with a live handle. The successor sees the data,
    // never the first client's handle table or its native lock domain.
    owner.close(0_u32.into(), b"lost client");
    acquire_after_close(&next).await;
    let stat = wire::request(&next, 4, "db", Op::HandleStat, json!({"handle":handle}))
        .await
        .unwrap();
    assert_eq!(stat.unwrap_err(), "EBADF");
    let fresh = wire::success(
        &next,
        5,
        "db",
        Op::Open,
        json!({"path":"/ledger","flags":"r","mode":0}),
    )
    .await
    .unwrap();
    let mut buf = [0u8; 9];
    let io = IoRequest {
        handle: fresh.as_u64().unwrap(),
        ..io
    };
    assert_eq!(wire::handle_read(&next, 6, &io, &mut buf).await.unwrap(), 9);
    assert_eq!(&buf, b"committed");
    let stat = wire::request(&next, 7, "clone", Op::Stat, json!({"path":"/ledger"}))
        .await
        .unwrap();
    assert_eq!(stat.unwrap_err(), "ENOENT");

    // Release without closing the socket. The acknowledgement, even with a
    // live handle and two claimed Drives, permits immediate reacquisition.
    assert_eq!(
        wire::request(&next, 8, "db", Op::ReleaseSession, json!({"unexpected":1}))
            .await
            .unwrap()
            .unwrap_err(),
        "EINVAL"
    );
    let successor = wire::connect_sandbox(&endpoint, addr, 1).await.unwrap();
    assert_eq!(preflight(&successor).await.unwrap_err(), "EBUSY");
    assert_eq!(
        wire::success(&next, 9, "db", Op::ReleaseSession, Value::Null)
            .await
            .unwrap(),
        true
    );
    assert_eq!(
        preflight(&successor).await.unwrap()["exclusive_session"],
        true
    );
    wire::success(&successor, 10, "clone", Op::Capabilities, Value::Null)
        .await
        .unwrap();

    // A replacement under the same catalog name never inherits the session.
    let mut update = catalog.load_current().await.unwrap();
    update
        .partitions
        .get_mut("load")
        .unwrap()
        .drives
        .get_mut("db")
        .unwrap()
        .driver["id"] = json!(99999);
    catalog.compare_and_swap(1, update).await.unwrap();
    assert_eq!(preflight(&successor).await.unwrap_err(), "ESTALE");
    successor.close(0_u32.into(), b"done");
    reader.close(0_u32.into(), b"done");
    next.close(0_u32.into(), b"done");
    server.close().await;
    service.shutdown().await.unwrap();
    repo.checkout("main", options())
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
}

#[tokio::test]
async fn quic_owns_a_database_checkout_until_disconnect_and_drain() {
    tokio::time::timeout(Duration::from_secs(30), exercise())
        .await
        .expect("exclusive checkout test timed out");
}
