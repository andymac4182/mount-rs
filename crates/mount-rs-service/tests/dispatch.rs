use std::{collections::BTreeMap, sync::Arc};

use mount_rs_core::FsDriver;
use mount_rs_memfs::{MemoryFs, MemoryOptions};
use mount_rs_remote_protocol::{Operation, OperationName};
use mount_rs_service::{
    catalog::{
        CatalogSnapshot, DriveDefinition, GrantDefinition, PartitionDefinition, Permission,
        SqliteCatalog,
    },
    dispatch::{DriveDispatcher, SessionHandles, SessionIdentity},
};
use serde_json::json;

#[tokio::test]
async fn many_drive_authorization_rechecks_claims_and_observes_same_revision_edits() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog.sqlite");
    let catalog = Arc::new(SqliteCatalog::open(&path).await.unwrap());
    let mut snapshot = CatalogSnapshot::empty();
    snapshot.issuer_policies.insert(
        "policy".into(),
        json!({"issuer":"https://issuer.example.com","audiences":["mount-rs"]}),
    );
    let mut drives = BTreeMap::new();
    for i in 0..1000 {
        let name = format!("d{i}");
        drives.insert(
            name.clone(),
            DriveDefinition {
                driver: json!({"kind":"memory"}),
            },
        );
        snapshot.grants.insert(
            name.clone(),
            GrantDefinition {
                partition_id: "red".into(),
                policy_id: "policy".into(),
                drives: BTreeMap::from([(name, Permission::Read)]),
                claim_conditions: BTreeMap::from([("/owner".into(), i.to_string())]),
            },
        );
    }
    // Drive IDs are local to a partition. The same policy and drive ID
    // grant a different owner write access in the second partition.
    snapshot.partitions.insert(
        "blue".into(),
        PartitionDefinition {
            drives: BTreeMap::from([("d999".into(), drives["d999"].clone())]),
        },
    );
    snapshot.grants.insert(
        "blue.d999".into(),
        GrantDefinition {
            partition_id: "blue".into(),
            policy_id: "policy".into(),
            drives: BTreeMap::from([("d999".into(), Permission::Write)]),
            claim_conditions: BTreeMap::from([("/owner".into(), "998".into())]),
        },
    );
    snapshot
        .partitions
        .insert("red".into(), PartitionDefinition { drives });
    catalog.compare_and_swap(0, snapshot).await.unwrap();
    let mut dispatcher = DriveDispatcher::new(catalog.clone());
    dispatcher
        .register(
            "blue",
            "d999",
            Arc::new(MemoryFs::new(MemoryOptions::default())),
        )
        .unwrap();
    dispatcher
        .register(
            "red",
            "d999",
            Arc::new(MemoryFs::new(MemoryOptions::default())),
        )
        .unwrap();
    let mut identity = SessionIdentity {
        partition_id: "red".into(),
        policy_id: "policy".into(),
        issuer: "https://issuer.example.com".into(),
        subject: "workload".into(),
        signing_algorithm: "ES256".into(),
        claims: json!({"owner":"999","aud":"mount-rs"}),
        expires_at: i64::MAX,
    };
    let stat = Operation {
        name: OperationName::Stat,
        body: json!({"path":"/"}),
    };
    let mkdir = Operation {
        name: OperationName::Mkdir,
        body: json!({"path":"/new","mode":493}),
    };
    dispatcher.dispatch(&identity, "d999", &stat).await.unwrap();
    assert_eq!(
        dispatcher
            .dispatch(&identity, "d999", &mkdir)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    identity.claims["owner"] = "998".into();
    assert_eq!(
        dispatcher
            .dispatch(&identity, "d999", &stat)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    identity.partition_id = "blue".into();
    dispatcher
        .dispatch(&identity, "d999", &mkdir)
        .await
        .unwrap();
    identity.partition_id = "red".into();
    identity.claims["owner"] = "999".into();

    // Bypass compare_and_swap to change the authoritative bytes at the
    // same revision. A stale grant list would miss the new write grant.
    let writer = rusqlite::Connection::open(&path).unwrap();
    let replace = |snapshot: &CatalogSnapshot| {
        assert_eq!(snapshot.revision, 1);
        writer
            .execute(
                "UPDATE service_catalog SET document=?1",
                [serde_json::to_vec(snapshot).unwrap()],
            )
            .unwrap();
    };
    let mut current = catalog.load_current().await.unwrap();
    let mut write = current.grants["d999"].clone();
    write.drives.insert("d999".into(), Permission::Write);
    current.grants.insert("extra".into(), write);
    replace(&current);
    dispatcher
        .dispatch(&identity, "d999", &mkdir)
        .await
        .unwrap();
    current.grants.remove("extra");
    current.grants.remove("d999");
    replace(&current);
    assert_eq!(
        dispatcher
            .dispatch(&identity, "d999", &stat)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
}

#[tokio::test]
async fn dispatcher_enforces_current_drive_grant_and_partition() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        SqliteCatalog::open(directory.path().join("catalog.sqlite"))
            .await
            .unwrap(),
    );
    let mut snapshot = CatalogSnapshot::empty();
    for partition in ["red", "blue"] {
        snapshot.partitions.insert(
            partition.into(),
            PartitionDefinition {
                drives: BTreeMap::from([(
                    "data".into(),
                    DriveDefinition {
                        driver: json!({"kind":"memory"}),
                    },
                )]),
            },
        );
    }
    snapshot.issuer_policies.insert(
        "oidc".into(),
        json!({"issuer":"https://issuer.example.com","audiences":["mount-rs"]}),
    );
    snapshot.grants.insert(
        "reader".into(),
        GrantDefinition {
            partition_id: "red".into(),
            policy_id: "oidc".into(),
            drives: BTreeMap::from([("data".into(), Permission::Read)]),
            claim_conditions: BTreeMap::from([("/repository_id".into(), "repo-1".into())]),
        },
    );
    catalog.compare_and_swap(0, snapshot).await.unwrap();
    let mut dispatcher = DriveDispatcher::new(catalog.clone());
    dispatcher
        .register(
            "red",
            "data",
            Arc::new(MemoryFs::new(MemoryOptions::default())) as Arc<dyn FsDriver>,
        )
        .unwrap();
    dispatcher
        .register(
            "blue",
            "data",
            Arc::new(MemoryFs::new(MemoryOptions::default())) as Arc<dyn FsDriver>,
        )
        .unwrap();
    let identity = SessionIdentity {
        partition_id: "red".into(),
        policy_id: "oidc".into(),
        issuer: "https://issuer.example.com".into(),
        subject: "workload-1".into(),
        signing_algorithm: "ES256".into(),
        claims: json!({"repository_id":"repo-1","aud":"mount-rs"}),
        expires_at: i64::MAX,
    };
    let stat = Operation {
        name: OperationName::Stat,
        body: json!({"path":"/"}),
    };
    assert!(dispatcher.dispatch(&identity, "data", &stat).await.is_ok());
    let small_write = Operation {
        name: OperationName::Write,
        body: json!({"path":"/small","data_base64":"AP8="}),
    };
    let small_read = Operation {
        name: OperationName::OpenRead,
        body: json!({"path":"/small"}),
    };
    // The initial grant permits open_read, never the whole-file replacement.
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &small_write)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &small_read)
            .await
            .unwrap_err()
            .code,
        "ENOENT"
    );
    let noncanonical = Operation {
        name: OperationName::Stat,
        body: json!({"path":"/../"}),
    };
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &noncanonical)
            .await
            .unwrap_err()
            .code,
        "EINVAL"
    );
    let mkdir = Operation {
        name: OperationName::Mkdir,
        body: json!({"path":"/new","mode":493}),
    };
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &mkdir)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    assert_eq!(
        dispatcher
            .dispatch(&identity, "blue/data", &stat)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    let mut writable = catalog.load_current().await.unwrap();
    writable
        .grants
        .get_mut("reader")
        .unwrap()
        .drives
        .insert("data".into(), Permission::Write);
    catalog.compare_and_swap(1, writable).await.unwrap();
    dispatcher
        .dispatch(&identity, "data", &small_write)
        .await
        .unwrap();
    let encoded_limit = mount_rs_remote_protocol::inline::MAX_BYTES.div_ceil(3) * 4;
    for data in [json!("!"), json!(null), json!("A".repeat(encoded_limit))] {
        let mut invalid = small_write.clone();
        invalid.body["data_base64"] = data;
        assert_eq!(
            dispatcher
                .dispatch(&identity, "data", &invalid)
                .await
                .unwrap_err()
                .code,
            "EINVAL"
        );
    }
    let mut ambiguous = small_write.clone();
    ambiguous.body["data"] = json!([42]);
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &ambiguous)
            .await
            .unwrap_err()
            .code,
        "EINVAL"
    );
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &small_read)
            .await
            .unwrap(),
        json!({"complete":"AP8="})
    );
    let handles = SessionHandles::default();
    let open = Operation {
        name: OperationName::Open,
        body: json!({"path":"/file","flags":"w+","mode":420}),
    };
    let id = dispatcher
        .dispatch_with_handles(&identity, "data", &open, &handles)
        .await
        .unwrap()
        .as_u64()
        .unwrap();
    let write = Operation {
        name: OperationName::HandleWrite,
        body: json!({"handle":id,"data":[104,105],"position":0}),
    };
    assert_eq!(
        dispatcher
            .dispatch_with_handles(&identity, "data", &write, &handles)
            .await
            .unwrap(),
        json!(2)
    );
    let read = Operation {
        name: OperationName::HandleRead,
        body: json!({"handle":id,"length":2,"position":0}),
    };
    assert_eq!(
        dispatcher
            .dispatch_with_handles(&identity, "data", &read, &handles)
            .await
            .unwrap(),
        json!([104, 105])
    );
    // A rejected w+ must leave the existing file intact, even when
    // every other slot belongs to a read-only open.
    let reader = Operation {
        name: OperationName::Open,
        body: json!({"path":"/file","flags":"r","mode":0}),
    };
    for _ in 1..mount_rs_remote_protocol::MAX_SESSION_HANDLES {
        dispatcher
            .dispatch_with_handles(&identity, "data", &reader, &handles)
            .await
            .unwrap();
    }
    assert_eq!(
        dispatcher
            .dispatch_with_handles(&identity, "data", &open, &handles)
            .await
            .unwrap_err()
            .code,
        "EMFILE"
    );
    let contents = Operation {
        name: OperationName::OpenRead,
        body: json!({"path":"/file"}),
    };
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &contents)
            .await
            .unwrap(),
        json!({"complete":"aGk="})
    );
    let other_connection = SessionHandles::default();
    assert_eq!(
        dispatcher
            .dispatch_with_handles(&identity, "data", &read, &other_connection)
            .await
            .unwrap_err()
            .code,
        "EBADF"
    );
    handles.close_all().await;
    assert_eq!(
        dispatcher
            .dispatch_with_handles(&identity, "data", &read, &handles)
            .await
            .unwrap_err()
            .code,
        "EBADF"
    );
    let mut revoked = catalog.load_current().await.unwrap();
    revoked.grants.clear();
    catalog.compare_and_swap(2, revoked).await.unwrap();
    for op in [small_read, small_write] {
        assert_eq!(
            dispatcher
                .dispatch(&identity, "data", &op)
                .await
                .unwrap_err()
                .code,
            "EACCES"
        );
    }
    assert_eq!(
        dispatcher
            .dispatch(&identity, "data", &stat)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
}
