//! Branch service acceptance using file-backed SQLite and local object packs.
//! Both fixtures require Unix file identity and durability support.
#![cfg(unix)]

#[path = "support/oidc.rs"]
mod oidc;
#[allow(dead_code)]
#[path = "support/tidb_wire.rs"]
mod wire;

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use mount_rs_branches::{Head, LandMode, Repository};
use mount_rs_chunked::{AtimePolicy, ChunkedOptions};
use mount_rs_remote_protocol::{Operation, OperationName};
use mount_rs_service::{
    auth::CatalogAuthenticator,
    branches::{BranchCommand as Command, BranchService},
    catalog::{
        CatalogSnapshot, DriveDefinition, GrantDefinition, PartitionDefinition, Permission,
        SqliteCatalog,
    },
    dispatch::{DriveDispatcher, SessionIdentity},
    server::Authenticator,
};
use mount_rs_sqlite::SqliteBlockStore;
use serde_json::json;

struct TestAuth;

#[async_trait]
impl Authenticator for TestAuth {
    async fn authenticate(&self, token: &str, partition_id: &str) -> Result<SessionIdentity, ()> {
        let (subject, partition, expiry) = match token {
            "operator" | "reader" | "worker" | "sandbox" => (token, partition_id, i64::MAX),
            "expired" => ("operator", partition_id, 0),
            "another" => ("operator", "another", i64::MAX),
            _ => return Err(()),
        };
        Ok(SessionIdentity {
            subject: subject.into(),
            policy_id: "policy".into(),
            partition_id: partition.into(),
            issuer: "https://issuer.example.com".into(),
            signing_algorithm: "RS256".into(),
            claims: json!({"sub":subject, "aud":"mount-rs"}),
            expires_at: expiry,
        })
    }
}

fn options(owner: &str) -> ChunkedOptions {
    ChunkedOptions::fixed(owner, 4096)
        .unwrap()
        .with_atime_policy(AtimePolicy::NoAtime)
}

fn catalog_snapshot(repository: &str, main_id: u64) -> CatalogSnapshot {
    use Permission::{Read, Write};
    let mut snapshot = CatalogSnapshot::empty();
    let mut drives = BTreeMap::new();
    for (id, repo, name) in [
        ("primary", repository, "main"),
        ("job", repository, "agent-1"),
        ("backup", repository, "before"),
        ("wrong", "other", "main"),
        ("invalid", repository, "@1"),
    ] {
        drives.insert(
            id.into(),
            DriveDefinition {
                driver: json!({"kind":"branch","repository":repo,"name":name,"id":main_id}),
            },
        );
    }
    drives.insert(
        "admin".into(),
        DriveDefinition {
            driver: json!({"kind":"branch_control","repository":repository}),
        },
    );
    snapshot
        .partitions
        .insert("red".into(), PartitionDefinition { drives });
    snapshot.issuer_policies.insert(
        "policy".into(),
        json!({"issuer":"https://issuer.example.com","audiences":["mount-rs"]}),
    );
    for (name, rights) in [
        ("reader", vec![("primary", Read)]),
        ("worker", vec![("primary", Read), ("job", Write)]),
        (
            "operator",
            vec![
                ("primary", Write),
                ("job", Write),
                ("backup", Write),
                ("admin", Write),
                ("invalid", Write),
                ("wrong", Write),
            ],
        ),
    ] {
        snapshot.grants.insert(
            name.into(),
            GrantDefinition {
                partition_id: "red".into(),
                policy_id: "policy".into(),
                drives: rights
                    .into_iter()
                    .map(|(id, mode)| (id.into(), mode))
                    .collect(),
                claim_conditions: BTreeMap::from([("/sub".into(), name.into())]),
            },
        );
    }
    snapshot
}

async fn fixture(root: &std::path::Path) -> (BranchService<SqliteBlockStore>, Arc<SqliteCatalog>) {
    let repo = Repository::init(root.join("repository"), options("init"))
        .await
        .unwrap();
    let main = repo
        .list()
        .await
        .unwrap()
        .into_iter()
        .find(|head| head.name == "main")
        .unwrap();
    let catalog = Arc::new(
        SqliteCatalog::open(root.join("catalog.sqlite"))
            .await
            .unwrap(),
    );
    catalog
        .compare_and_swap(0, catalog_snapshot(repo.repository_id(), main.id))
        .await
        .unwrap();
    let service = BranchService::new(repo, "red", catalog.clone(), Arc::new(TestAuth));
    (service, catalog)
}

fn fork() -> Command {
    Command::Fork {
        control: "admin".into(),
        source: "primary".into(),
        name: "agent-1".into(),
    }
}

fn land() -> Command {
    Command::Land {
        source: "job".into(),
        target: "primary".into(),
        mode: LandMode::Merge,
        options: Default::default(),
    }
}

#[tokio::test]
async fn branch_lifecycle_uses_catalog_names_and_mount_grants() {
    let root = tempfile::tempdir().unwrap();
    let (service, catalog) = fixture(root.path()).await;
    let snapshot = service
        .execute(
            "operator",
            Command::Snapshot {
                control: "admin".into(),
                source: "primary".into(),
                name: "before".into(),
            },
        )
        .await
        .unwrap();
    let snapshot: Head = serde_json::from_value(snapshot).unwrap();
    assert!(snapshot.snapshot);
    let job: Head =
        serde_json::from_value(service.execute("operator", fork()).await.unwrap()).unwrap();
    assert_eq!(job.name, "agent-1");

    // New grants only become useful after a trusted catalog update binds
    // the actual immutable IDs that creation returned.
    let mut current = catalog.load_current().await.unwrap();
    let drives = &mut current.partitions.get_mut("red").unwrap().drives;
    drives.insert("job".into(), service.definition(&job));
    drives.insert("backup".into(), service.definition(&snapshot));
    catalog.compare_and_swap(1, current).await.unwrap();

    let visible = service.execute("reader", Command::List).await.unwrap();
    let visible = visible.as_array().unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0]["drive"], "primary");

    let mut files = DriveDispatcher::new(catalog.clone());
    service
        .register_checkout(&mut files, "job", options("worker"))
        .await
        .unwrap();
    service.register_view(&mut files, "backup").await.unwrap();
    let worker = TestAuth.authenticate("worker", "red").await.unwrap();
    let operator = TestAuth.authenticate("operator", "red").await.unwrap();
    let reader = TestAuth.authenticate("reader", "red").await.unwrap();
    let mkdir = Operation {
        name: OperationName::Mkdir,
        body: json!({"path":"/feature","mode":493}),
    };
    let stat = Operation {
        name: OperationName::Stat,
        body: json!({"path":"/feature"}),
    };
    assert_eq!(
        files
            .dispatch(&reader, "job", &mkdir)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    files.dispatch(&worker, "job", &mkdir).await.unwrap();
    files.dispatch(&worker, "job", &stat).await.unwrap();
    assert_eq!(
        files
            .dispatch(&operator, "backup", &stat)
            .await
            .unwrap_err()
            .code,
        "ENOENT"
    );
    assert_eq!(
        files
            .dispatch(&operator, "backup", &mkdir)
            .await
            .unwrap_err()
            .code,
        "EROFS"
    );
    let sync = service
        .execute(
            "worker",
            Command::Sync {
                drive: "job".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(sync["checkout_flushed"], true);
    drop(files);
    service.shutdown().await.unwrap();

    let diff = Command::Diff {
        base: "primary".into(),
        head: "job".into(),
    };
    let changes = service.execute("worker", diff.clone()).await.unwrap();
    assert!(
        changes
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["path"] == "/feature")
    );
    assert_eq!(
        service
            .execute(
                "worker",
                Command::Preview {
                    target: "primary".into(),
                    source: "job".into(),
                    options: Default::default(),
                }
            )
            .await
            .unwrap(),
        json!([])
    );
    assert_eq!(
        service.execute("worker", land()).await.unwrap_err().code,
        "EACCES"
    );
    let merged = service.execute("operator", land()).await.unwrap();
    assert!(merged["revision"].is_u64());
    assert_eq!(merged["conflicts"], json!([]));
    assert_eq!(
        service.execute("operator", diff.clone()).await.unwrap(),
        json!([])
    );
    let history = service
        .execute(
            "operator",
            Command::History {
                control: "admin".into(),
                drive: "primary".into(),
                limit: 2,
            },
        )
        .await
        .unwrap();
    assert!(!history.as_array().unwrap().is_empty());
    service
        .execute(
            "operator",
            Command::Restore {
                target: "primary".into(),
                source: "backup".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(service.execute("worker", diff).await.unwrap(), changes);
    let delete = Command::Delete {
        control: "admin".into(),
        drive: "job".into(),
    };
    assert_eq!(
        service
            .execute("worker", delete.clone())
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    service.execute("operator", delete).await.unwrap();
    let replacement: Head =
        serde_json::from_value(service.execute("operator", fork()).await.unwrap()).unwrap();
    assert_ne!(replacement.id, job.id);
    let old = Command::Status {
        drive: "job".into(),
    };
    assert_eq!(
        service.execute("worker", old).await.unwrap_err().code,
        "ESTALE"
    );
    let stale = Command::Sync {
        drive: "job".into(),
    };
    assert_eq!(
        service.execute("worker", stale).await.unwrap_err().code,
        "ESTALE"
    );
    let mut dispatcher = DriveDispatcher::new(catalog.clone());
    assert_eq!(
        service
            .register_checkout(&mut dispatcher, "job", options("stale"))
            .await
            .unwrap_err()
            .code,
        "ESTALE"
    );
    assert_eq!(
        service
            .register_view(&mut dispatcher, "job")
            .await
            .unwrap_err()
            .code,
        "ESTALE"
    );
    assert_eq!(
        service
            .execute(
                "operator",
                Command::Delete {
                    control: "admin".into(),
                    drive: "job".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "ESTALE"
    );
    service
        .execute(
            "operator",
            Command::Gc {
                control: "admin".into(),
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn branch_control_denies_ungranted_sources_targets_and_mismatched_bindings() {
    let root = tempfile::tempdir().unwrap();
    let (service, _catalog) = fixture(root.path()).await;
    for token in ["expired", "another", "invalid", "reader", "worker"] {
        assert_eq!(
            service.execute(token, fork()).await.unwrap_err().code,
            "EACCES"
        );
    }
    for id in ["invalid", "wrong", "admin", "main", "@1"] {
        assert_eq!(
            service
                .execute("operator", Command::Status { drive: id.into() })
                .await
                .unwrap_err()
                .code,
            "EACCES"
        );
    }
    assert_eq!(
        service
            .execute(
                "worker",
                Command::Restore {
                    source: "backup".into(),
                    target: "job".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    assert_eq!(
        service
            .execute(
                "operator",
                Command::Gc {
                    control: "primary".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    assert_eq!(
        service
            .execute(
                "reader",
                Command::Sync {
                    drive: "primary".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    let wrong_catalog = Arc::new(
        SqliteCatalog::open(root.path().join("unrelated.sqlite"))
            .await
            .unwrap(),
    );
    let mut unrelated = DriveDispatcher::new(wrong_catalog);
    assert_eq!(
        service
            .register_view(&mut unrelated, "primary")
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
}

#[tokio::test]
async fn signed_control_and_existing_quic_session_follow_catalog_changes() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(root.path().join("repository"), options("init"))
        .await
        .unwrap();
    let catalog = Arc::new(
        SqliteCatalog::open(root.path().join("catalog.sqlite"))
            .await
            .unwrap(),
    );
    let main = repo.named_head("main").await.unwrap();
    catalog
        .compare_and_swap(0, catalog_snapshot(repo.repository_id(), main.id))
        .await
        .unwrap();
    let issuer = oidc::TestIssuer::new();
    let auth = Arc::new(CatalogAuthenticator::with_key_source(
        catalog.clone(),
        Arc::new(oidc::TestKeySource {
            key: issuer.public_key(),
        }),
    ));
    let service = BranchService::new(repo, "red", catalog.clone(), auth.clone());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let sign = |subject| {
        let claims = json!({
            "iss": "https://issuer.example.com",
            "aud": "mount-rs",
            "sub": subject,
            "iat": now,
            "exp": now + 300,
        });
        issuer.sign(claims, json!({"alg":"ES256","kid":"test-key"}))
    };
    let reader = sign("reader");
    let operator = sign("operator");
    let create: Command = serde_json::from_value(
        json!({"action":"fork","control":"admin","source":"primary","name":"signed"}),
    )
    .unwrap();
    assert_eq!(
        service
            .execute(&reader, create.clone())
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    let forked = service.execute(&operator, create).await.unwrap();
    assert_eq!(forked["name"], "signed");
    let mut files = DriveDispatcher::new(catalog.clone());
    service.register_view(&mut files, "primary").await.unwrap();
    let (server, config, _, _root) = wire::bind_dispatcher(files, root, auth).await.unwrap();
    let endpoint = wire::client_endpoint(&config).unwrap();
    let connection = wire::connect_token(&endpoint, server.local_addr(), "red", &reader)
        .await
        .unwrap();
    let stat = |id| {
        wire::request(
            &connection,
            id,
            "primary",
            OperationName::Stat,
            json!({"path":"/"}),
        )
    };
    stat(1).await.unwrap().unwrap();
    let mut changed = catalog.load_current().await.unwrap();
    let mut revoked = changed.clone();
    changed
        .partitions
        .get_mut("red")
        .unwrap()
        .drives
        .get_mut("primary")
        .unwrap()
        .driver["repository"] = "other".into();
    catalog.compare_and_swap(1, changed).await.unwrap();
    assert_eq!(stat(2).await.unwrap().unwrap_err(), "ESTALE");
    assert_eq!(
        service
            .execute(&reader, Command::List)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    revoked.grants.remove("reader");
    catalog.compare_and_swap(2, revoked).await.unwrap();
    assert_eq!(
        service
            .execute(&reader, Command::List)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    assert_eq!(stat(3).await.unwrap().unwrap_err(), "EACCES");
    let mut policy_changed = catalog.load_current().await.unwrap();
    policy_changed.issuer_policies.get_mut("policy").unwrap()["audiences"] = json!(["another"]);
    catalog.compare_and_swap(3, policy_changed).await.unwrap();
    assert_eq!(
        service
            .execute(&operator, Command::List)
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    connection.close(0u32.into(), b"done");
    server.close().await;
}

#[tokio::test]
async fn journal_status_is_private_and_sync_requires_the_owner() {
    use mount_rs_core::FsDriver;
    use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
    use mount_rs_writeback::{Durability, WritebackOptions};
    let root = tempfile::tempdir().unwrap();
    let storage =
        PackedBlockStore::open_local(root.path().join("objects"), PackOptions::default()).unwrap();
    let repo = Repository::init_with(root.path().join("repo"), storage, options("init"))
        .await
        .unwrap();
    let main = repo.named_head("main").await.unwrap();
    let catalog = Arc::new(
        SqliteCatalog::open(root.path().join("catalog.sqlite"))
            .await
            .unwrap(),
    );
    catalog
        .compare_and_swap(0, catalog_snapshot(repo.repository_id(), main.id))
        .await
        .unwrap();
    let service = BranchService::new(repo.clone(), "red", catalog.clone(), Arc::new(TestAuth));
    let observer = BranchService::new(repo.clone(), "red", catalog.clone(), Arc::new(TestAuth));
    let mut files = DriveDispatcher::new(catalog);
    let writeback = WritebackOptions {
        durability: Durability::LocalJournal(root.path().join("private-journal")),
        publication_interval: None,
        ..Default::default()
    };
    service
        .register_writeback(&mut files, "primary", options("writer"), writeback)
        .await
        .unwrap();
    let operator = TestAuth.authenticate("operator", "red").await.unwrap();
    let write = Operation {
        name: OperationName::Write,
        body: json!({"path":"/out","data":[1,2,3]}),
    };
    files.dispatch(&operator, "primary", &write).await.unwrap();
    let status = Command::Status {
        drive: "primary".into(),
    };
    let sync = Command::Sync {
        drive: "primary".into(),
    };
    let redacted = service.execute("reader", status.clone()).await.unwrap();
    assert!(redacted.get("writeback").is_none());
    let live = service.execute("operator", status.clone()).await.unwrap();
    assert_eq!(live["writeback"]["source"], "live");
    assert_eq!(live["writeback"]["pending_namespace"], true);
    let external = observer.execute("operator", status.clone()).await.unwrap();
    assert_eq!(external["writeback"]["source"], "journal");
    assert!(!external.to_string().contains("private-journal"));
    assert_eq!(
        observer
            .execute("operator", sync.clone())
            .await
            .unwrap_err()
            .code,
        "EBUSY"
    );

    assert_eq!(
        service.execute("operator", sync).await.unwrap()["checkout_flushed"],
        true
    );
    let stored = service.execute("operator", status).await.unwrap();
    assert_eq!(stored["writeback"]["pending_namespace"], false);
    assert_eq!(stored["writeback"]["pending_bytes"], 0);
    assert_eq!(stored["writeback"]["uploaded_bytes"], 3);
    assert_ne!(live["revision"], stored["revision"]);
    drop(files);
    service.shutdown().await.unwrap();
    assert!(repo.writeback_status("main").await.unwrap().is_none());
    assert_eq!(
        repo.view("main")
            .await
            .unwrap()
            .stat("/out")
            .await
            .unwrap()
            .size,
        3
    );
}

#[path = "branches/review.rs"]
mod review;

#[tokio::test]
async fn provisioned_read_only_drive_mounts_without_restarting_quic_service() {
    use mount_rs_core::{FsDriver, MkdirOptions};

    let root = tempfile::tempdir().unwrap();
    let (service, catalog) = fixture(root.path()).await;
    let repo = Repository::open(root.path().join("repository"))
        .await
        .unwrap();
    let original = repo.checkout("main", options("seed")).await.unwrap();
    original
        .mkdir("/initial", MkdirOptions::default())
        .await
        .unwrap();
    original.shutdown().await.unwrap();

    let service = Arc::new(service);
    let mut dispatcher = DriveDispatcher::new(catalog.clone());
    dispatcher
        .register_branch_control("admin", service.clone())
        .unwrap();
    let (server, config, _, _root) = wire::bind_dispatcher(dispatcher, root, Arc::new(TestAuth))
        .await
        .unwrap();
    let endpoint = wire::client_endpoint(&config).unwrap();
    let provision = |permission| {
        serde_json::from_value(json!({"action":"fork_provision","control":"admin",
            "source":"primary","name":"live-view","drive":"live-view","subject":"sandbox",
            "permission":permission,"mount_read_only":true}))
        .unwrap()
    };
    assert_eq!(
        service
            .execute("operator", provision("write"))
            .await
            .unwrap_err()
            .code,
        "EINVAL"
    );
    let result = service
        .execute("operator", provision("read"))
        .await
        .unwrap();
    assert_eq!(result["native_read_only"], true);
    let connection = wire::connect_token(&endpoint, server.local_addr(), "red", "sandbox")
        .await
        .unwrap();
    let capabilities = wire::request(
        &connection,
        1,
        "live-view",
        OperationName::Capabilities,
        serde_json::Value::Null,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(capabilities["read_only"], true);
    let stat = |id, path| {
        wire::request(
            &connection,
            id,
            "live-view",
            OperationName::Stat,
            json!({"path":path}),
        )
    };
    stat(2, "/initial").await.unwrap().unwrap();
    let writer = repo.checkout("live-view", options("edit")).await.unwrap();
    writer
        .mkdir("/later", MkdirOptions::default())
        .await
        .unwrap();
    writer.shutdown().await.unwrap();
    assert_eq!(stat(3, "/later").await.unwrap().unwrap_err(), "ENOENT");
    let remount = wire::connect_token(&endpoint, server.local_addr(), "red", "sandbox")
        .await
        .unwrap();
    assert_eq!(
        wire::request(
            &remount,
            1,
            "live-view",
            OperationName::Stat,
            json!({"path":"/later"}),
        )
        .await
        .unwrap()
        .unwrap_err(),
        "ENOENT"
    );
    remount.close(0u32.into(), b"done");
    assert_eq!(
        wire::request(
            &connection,
            4,
            "live-view",
            OperationName::Mkdir,
            json!({"path":"/denied","mode":493})
        )
        .await
        .unwrap()
        .unwrap_err(),
        "EACCES"
    );
    assert_eq!(
        wire::request(
            &connection,
            5,
            "primary",
            OperationName::Stat,
            json!({"path":"/initial"})
        )
        .await
        .unwrap()
        .unwrap_err(),
        "EACCES"
    );
    service
        .execute(
            "operator",
            Command::RevokeProvision {
                control: "admin".into(),
                drive: "live-view".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(stat(6, "/initial").await.unwrap().unwrap_err(), "EACCES");
    connection.close(0u32.into(), b"done");
    server.close().await;
}

#[tokio::test]
async fn https_provision_batch_edits_and_revocation_use_live_branch_grants() {
    use mount_rs_service::https::BranchHttpsServer;
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    let root = tempfile::tempdir().unwrap();
    let (service, catalog) = fixture(root.path()).await;
    let mut files = DriveDispatcher::new(catalog.clone());
    service
        .register_checkout(&mut files, "primary", options("seed"))
        .await
        .unwrap();
    let operator = TestAuth.authenticate("operator", "red").await.unwrap();
    for path in ["/first", "/second"] {
        files
            .dispatch(
                &operator,
                "primary",
                &Operation {
                    name: OperationName::Write,
                    body: json!({"path":path,"data":[65,65,65]}),
                },
            )
            .await
            .unwrap();
    }
    drop(files);
    service.shutdown().await.unwrap();

    let service = Arc::new(service);
    let mut dispatcher = DriveDispatcher::new(catalog.clone());
    dispatcher
        .register_branch_control("admin", service)
        .unwrap();

    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let ca = reqwest::Certificate::from_der(cert.cert.der()).unwrap();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
    let server = BranchHttpsServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        vec![cert.cert.der().clone()],
        key,
        Arc::new(dispatcher),
        Arc::new(TestAuth),
    )
    .await
    .unwrap();
    let client = reqwest::Client::builder()
        .add_root_certificate(ca)
        .resolve("localhost", server.local_addr())
        .build()
        .unwrap();
    let url = format!(
        "https://localhost:{}/v1/branches/red/admin",
        server.local_addr().port()
    );
    let post = |credential: &'static str, payload: serde_json::Value| {
        client
            .post(&url)
            .bearer_auth(credential)
            .header("content-type", "application/json")
            .body(payload.to_string())
    };
    let provision = json!({"action":"fork_provision","control":"admin","source":"primary","name":"https-job",
        "drive":"https-job","subject":"sandbox","permission":"write"});
    let denied = post("reader", provision.clone()).send().await.unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);
    let created = post("operator", provision.clone())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let created: serde_json::Value =
        serde_json::from_slice(&created.bytes().await.unwrap()).unwrap();
    assert_eq!(created["drive"], "https-job");
    assert_eq!(
        post("operator", provision).send().await.unwrap().status(),
        reqwest::StatusCode::CONFLICT
    );
    let revision = created["head"]["revision"].as_u64().unwrap();
    let primary =
        json!({"action":"read_file","drive":"primary","path":"/first","offset":0,"length":3});
    assert_eq!(
        post("sandbox", primary).send().await.unwrap().status(),
        reqwest::StatusCode::FORBIDDEN
    );
    let list = post("sandbox", json!({"action":"list"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let list: serde_json::Value = serde_json::from_slice(&list.bytes().await.unwrap()).unwrap();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["drive"], "https-job");
    assert_eq!(
        post("another", json!({"action":"list"}))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(
        post("bad-token", json!({"action":"list"}))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post(
            "operator",
            json!({"action":"land","target":"primary","source":"https-job","mode":"merge"})
        )
        .send()
        .await
        .unwrap()
        .status(),
        reqwest::StatusCode::BAD_REQUEST
    );

    let read =
        json!({"action":"read_file","drive":"https-job","path":"/first","offset":0,"length":3});
    assert_eq!(
        post("reader", read.clone()).send().await.unwrap().status(),
        reqwest::StatusCode::FORBIDDEN
    );
    let update = |other| {
        json!({"action":"overwrite_batch","drive":"https-job","expected_revision":revision,
        "edits":[{"path":"/first","offset":1,"bytes":[66]}, {"path":other,"offset":2,"bytes":[67]}]})
    };
    assert_eq!(
        post("sandbox", update("/missing"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    let original = post("sandbox", read.clone())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let original: serde_json::Value =
        serde_json::from_slice(&original.bytes().await.unwrap()).unwrap();
    assert_eq!(original["bytes"], "QUFB");
    assert_eq!(original["revision"], revision);
    post("sandbox", update("/second"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        post("sandbox", update("/second"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::CONFLICT
    );
    let first = post("sandbox", read.clone())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let first: serde_json::Value = serde_json::from_slice(&first.bytes().await.unwrap()).unwrap();
    assert_eq!(first["bytes"], "QUJB");
    assert_ne!(first["revision"], revision);
    let second = post(
        "sandbox",
        json!({"action":"read_file","drive":"https-job","path":"/second","offset":0,"length":3}),
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let second: serde_json::Value = serde_json::from_slice(&second.bytes().await.unwrap()).unwrap();
    assert_eq!(second["bytes"], "QUFD");
    assert_eq!(second["revision"], first["revision"]);

    let revoke = json!({"action":"revoke_provision","control":"admin","drive":"https-job"});
    assert_eq!(
        post("sandbox", revoke.clone())
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    post("operator", revoke)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        post("sandbox", read).send().await.unwrap().status(),
        reqwest::StatusCode::FORBIDDEN
    );
    server.close().await;
}
