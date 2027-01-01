//! Exercise the storage worker protocol on the production QUIC server.
#![cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]

#[allow(dead_code)]
#[path = "support/tidb_wire.rs"]
mod wire;

use base64::{Engine, engine::general_purpose::STANDARD};
use mount_rs_branches::Repository;
use mount_rs_chunked::ChunkedOptions;
use mount_rs_core::{
    ErrorCode, FsDriver, FsError, Result as FsResult,
    storage::{BlockId, BlockStore, ConcurrentBackingId, Namespace, NodeData},
};
use mount_rs_remote_protocol::{
    OperationName as Op, branch_delta,
    worker::{JSON_DELTA_VERSION, PART_BYTES, PUBLISH_FLUSH_VERSION},
};
use mount_rs_service::{
    catalog::{
        CatalogSnapshot, DriveDefinition, GrantDefinition, PartitionDefinition, Permission,
        SqliteCatalog,
    },
    dispatch::DriveDispatcher,
};
use mount_rs_sqlite::SqliteBlockStore;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Clone)]
struct FlushFault {
    backing: SqliteBlockStore,
    fail_flush: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl BlockStore for FlushFault {
    async fn put(&self, bytes: &[u8]) -> FsResult<BlockId> {
        self.backing.put(bytes).await
    }

    async fn get(&self, id: &BlockId) -> FsResult<Vec<u8>> {
        self.backing.get(id).await
    }

    async fn delete(&self, id: &BlockId) -> FsResult<()> {
        self.backing.delete(id).await
    }

    async fn flush(&self) -> FsResult<()> {
        if self.fail_flush.load(Ordering::Relaxed) {
            return Err(FsError::new(ErrorCode::Eio));
        }
        self.backing.flush().await
    }

    fn durable(&self) -> bool {
        self.backing.durable()
    }

    fn uses_sha256_block_ids(&self) -> bool {
        self.backing.uses_sha256_block_ids()
    }

    async fn prepare_concurrent_backing(&self) -> FsResult<ConcurrentBackingId> {
        self.backing.prepare_concurrent_backing().await
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> FsResult<()> {
        self.backing.verify_concurrent_backing(expected).await
    }
}

struct Worker {
    client: quinn::Connection,
    sequence: u64,
}
impl Worker {
    async fn call(&mut self, drive: &str, body: Value) -> Result<Value, String> {
        self.sequence += 1;
        wire::request(&self.client, self.sequence, drive, Op::BranchWorker, body)
            .await
            .unwrap()
    }
    async fn ok(&mut self, body: Value) -> Value {
        self.call("main", body).await.unwrap()
    }
    async fn rejects(&mut self, body: Value, code: &str) {
        assert_eq!(self.call("main", body).await.unwrap_err(), code);
    }
    async fn upload(&mut self, bytes: &[u8]) -> String {
        let reply = self
            .ok(json!({"op":"put","blocks":[STANDARD.encode(bytes)]}))
            .await;
        reply["ids"][0].as_str().unwrap().to_string()
    }
}

fn publish(ns: &Namespace, revision: u64, lease: &Value, id: &str) -> Value {
    let mut next = ns.clone();
    let NodeData::File(layout) = &mut next.nodes.get_mut(&2).unwrap().data else {
        panic!("missing seed file")
    };
    layout.extents[0].block = BlockId(id.into());
    let delta = branch_delta::encode(ns, &next).unwrap();
    json!({"op":"publish","lease":lease,"expected":revision,"offset":0,"total":delta.len(),"data":STANDARD.encode(delta)})
}

fn publish_json(legacy: &Value) -> Value {
    let body = STANDARD.decode(legacy["data"].as_str().unwrap()).unwrap();
    json!({
        "op": "publish_json",
        "lease": legacy["lease"],
        "expected": legacy["expected"],
        "data": String::from_utf8(body).unwrap(),
        "flush_blocks": legacy["flush_blocks"].as_bool().unwrap_or(false),
    })
}

#[tokio::test]
async fn worker_fences_uploads_revisions_and_the_catalog_session_over_quic() {
    let directory = tempfile::tempdir().unwrap();
    let options = || ChunkedOptions::fixed("test-owner", 4096).unwrap();
    let fail_flush = Arc::new(AtomicBool::new(false));
    let backing = FlushFault {
        backing: SqliteBlockStore::create_private(directory.path().join("blocks")).unwrap(),
        fail_flush: fail_flush.clone(),
    };
    let repo = Repository::init_with(directory.path().join("repo"), backing, options())
        .await
        .unwrap();
    let seed = repo.checkout("main", options()).await.unwrap();
    seed.write_file("/file", b"seed").await.unwrap();
    // Make both snapshot replies exceed the small generic response budget.
    let target = "x".repeat(PART_BYTES + PART_BYTES / 4);
    seed.symlink(&target, "/large-metadata").await.unwrap();
    seed.shutdown().await.unwrap();
    drop(seed);
    let main = repo.named_head("main").await.unwrap();
    let other = repo.fork("main", "other").await.unwrap();
    let catalog = Arc::new(
        SqliteCatalog::open(directory.path().join("catalog"))
            .await
            .unwrap(),
    );
    let mut snapshot = CatalogSnapshot::empty();
    let mut drives = BTreeMap::new();
    let mut dispatcher = DriveDispatcher::new(catalog.clone());
    for head in [main, other] {
        let name = &head.name;
        drives.insert(name.to_string(),DriveDefinition {
            driver:json!({"kind":"branch_worker","repository":repo.repository_id(),"id":head.id,"name":name})
        });
        dispatcher
            .register_branch_worker("load", name, repo.clone(), name)
            .await
            .unwrap();
    }
    snapshot
        .partitions
        .insert("load".into(), PartitionDefinition { drives });
    snapshot.issuer_policies.insert(
        "load-policy".into(),
        json!({"issuer":"https://load.example.com","audiences":["mount-rs"]}),
    );
    for (id, grant) in [("1", Permission::Write), ("2", Permission::Read)] {
        snapshot.grants.insert(
            format!("grant-{id}"),
            GrantDefinition {
                partition_id: "load".into(),
                policy_id: "load-policy".into(),
                drives: BTreeMap::from([("main".into(), grant), ("other".into(), grant)]),
                claim_conditions: BTreeMap::from([("/sandbox_id".into(), id.into())]),
            },
        );
    }
    catalog.compare_and_swap(0, snapshot).await.unwrap();
    let (server, config, _, _directory) =
        wire::bind_dispatcher(dispatcher, directory, Arc::new(wire::WorkloadAuthenticator))
            .await
            .unwrap();
    let endpoint = wire::client_endpoint(&config).unwrap();
    let open = async |id| Worker {
        client: wire::connect_sandbox(&endpoint, server.local_addr(), id)
            .await
            .unwrap(),
        sequence: 0,
    };
    let mut owner = open(1).await;
    let mut next = open(1).await;
    let mut reader = open(2).await;
    let describe = json!({"op":"describe","version":1});
    reader.rejects(describe.clone(), "EACCES").await;
    owner
        .rejects(json!({"op":"describe","version":999}), "ENOTSUP")
        .await;
    assert_eq!(
        owner.ok(describe.clone()).await["authority"],
        repo.authority().to_hex()
    );
    for version in [JSON_DELTA_VERSION, PUBLISH_FLUSH_VERSION] {
        let reply = owner.ok(json!({"op":"describe","version":version})).await;
        assert_eq!(reply["version"], version);
        assert_eq!(reply["authority"], repo.authority().to_hex());
    }
    assert_eq!(
        owner.call("other", describe.clone()).await.unwrap_err(),
        "ESTALE"
    );
    let load = json!({"op":"load","known":null});
    owner.rejects(load.clone(), "ESTALE").await;
    let acquire = json!({"op":"acquire","owner":"one","ttl_ms":30000});
    let initial = owner.ok(acquire.clone()).await["lease"].clone();
    next.rejects(acquire.clone(), "EBUSY").await;
    let renewal = owner
        .ok(json!({"op":"renew","lease":initial,"ttl_ms":60000}))
        .await["lease"]
        .clone();
    owner
        .rejects(json!({"op":"release","lease":initial}), "ESTALE")
        .await;
    next.rejects(json!({"op":"flush_current","lease":renewal}), "ESTALE")
        .await;
    let checked = |lease: &Value, authority: &str| json!({"op":"flush_current","lease":lease,"authority":authority});
    let backing = repo.authority().to_hex();
    owner.rejects(checked(&initial, &backing), "ESTALE").await;
    owner.rejects(checked(&renewal, "other"), "ESTALE").await;
    assert_eq!(
        owner.ok(checked(&renewal, &backing)).await["result"],
        "done"
    );
    let checked_put = |authority: &str| {
        json!({
            "op":"put", "blocks":[STANDARD.encode(b"bound")], "authority":authority
        })
    };
    owner.rejects(checked_put("other"), "ESTALE").await;
    let checked_id = owner.ok(checked_put(&backing)).await["ids"][0].clone();
    assert_eq!(
        owner.ok(json!({"op":"get","id":checked_id})).await["data"],
        STANDARD.encode(b"bound")
    );
    let head = owner.ok(load.clone()).await;
    let revision = head["revision"].as_u64().unwrap();
    let mut bytes = STANDARD.decode(head["data"].as_str().unwrap()).unwrap();
    assert_eq!(bytes.len(), PART_BYTES);
    let tail = owner
        .ok(json!({"op":"continue","revision":revision,"offset":PART_BYTES}))
        .await;
    bytes.extend(STANDARD.decode(tail["data"].as_str().unwrap()).unwrap());
    assert_eq!(bytes.len() as u64, head["total"].as_u64().unwrap());
    let ns: Namespace = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        owner.ok(json!({"op":"load","known":revision})).await["result"],
        "unchanged"
    );
    owner
        .rejects(
            json!({"op":"continue","revision":revision,"offset":0}),
            "ESTALE",
        )
        .await;
    reader
        .rejects(json!({"op":"load_paged","known":null}), "EACCES")
        .await;
    let page = owner.ok(json!({"op":"load_paged","known":null})).await;
    assert_eq!(page["result"], "metadata_page");
    assert_eq!(page["revision"], revision);
    assert_eq!(page["offset"], 0);
    assert_eq!(page["done"], false);
    assert_eq!(page["data"], head["data"]);
    let last = owner
        .ok(json!({"op":"continue_paged","revision":revision,"offset":PART_BYTES}))
        .await;
    assert_eq!(last["result"], "metadata_page");
    assert_eq!(last["revision"], revision);
    assert_eq!(last["offset"], PART_BYTES);
    assert_eq!(last["done"], true);
    assert_eq!(last["data"], tail["data"]);
    assert_eq!(
        owner.ok(json!({"op":"load_paged","known":revision})).await["result"],
        "unchanged"
    );
    owner
        .rejects(
            json!({"op":"continue_paged","revision":revision,"offset":0}),
            "ESTALE",
        )
        .await;
    // A real block in the same backing, uploaded on another fork. The
    // main session must not read or publish it by guessing its digest.
    let mut sibling = open(1).await;
    sibling.call("other", acquire.clone()).await.unwrap();
    let receipt = sibling
        .call(
            "other",
            json!({"op":"put","blocks":[STANDARD.encode(b"stay")]}),
        )
        .await
        .unwrap();
    let foreign = receipt["ids"][0].as_str().unwrap();
    owner
        .rejects(json!({"op":"get","id":foreign}), "EACCES")
        .await;
    let foreign_publish = publish(&ns, revision, &renewal, foreign);
    owner.rejects(foreign_publish.clone(), "EACCES").await;
    owner
        .rejects(publish_json(&foreign_publish), "EACCES")
        .await;
    let short = owner.upload(b"x").await;
    owner
        .rejects(publish(&ns, revision, &renewal, &short), "EACCES")
        .await;
    let id = owner.upload(b"next").await;
    let mut request = publish(&ns, revision, &renewal, &id);
    request["flush_blocks"] = json!(true);
    let premature = json!({
        "op": "publish", "lease": renewal, "expected": revision, "offset": 0,
        "total": PART_BYTES + 1, "data": STANDARD.encode(vec![0; PART_BYTES]),
        "flush_blocks": true,
    });
    owner.rejects(premature, "EINVAL").await;
    let compact = publish_json(&request);
    reader.rejects(compact.clone(), "EACCES").await;
    let mut stale = compact.clone();
    stale["lease"] = initial.clone();
    owner.rejects(stale, "ESTALE").await;
    let mut malformed = compact.clone();
    malformed["data"] = json!("[] trailing bytes");
    owner.rejects(malformed, "EINVAL").await;
    let mut oversized = compact.clone();
    oversized["data"] = json!("x".repeat(PART_BYTES + 1));
    owner.rejects(oversized, "EINVAL").await;
    fail_flush.store(true, Ordering::Relaxed);
    owner.rejects(request.clone(), "EIO").await;
    owner.rejects(compact.clone(), "EIO").await;
    assert_eq!(repo.named_head("main").await.unwrap().revision, revision);
    fail_flush.store(false, Ordering::Relaxed);
    let mut out_of_order = request.clone();
    out_of_order["offset"] = json!(1);
    out_of_order["total"] = json!(request["total"].as_u64().unwrap() + 1);
    owner.rejects(out_of_order, "ESTALE").await;
    assert_eq!(owner.ok(compact.clone()).await["result"], "published");
    owner.rejects(compact, "ESTALE").await;
    owner.rejects(request.clone(), "ESTALE").await;
    owner.ok(json!({"op":"release","lease":renewal})).await;
    let later = next.ok(acquire.clone()).await["lease"].clone();
    assert!(later["fence"].as_u64() > renewal["fence"].as_u64());
    next.rejects(request, "ESTALE").await;
    next.rejects(json!({"op":"get","id":id}), "EACCES").await;
    next.ok(load).await;
    assert_eq!(
        next.ok(json!({"op":"get","id":id})).await["data"],
        STANDARD.encode(b"next")
    );
    // Even an unchanged grant on a new revision needs fresh admission.
    let current = catalog.load_current().await.unwrap();
    catalog.compare_and_swap(1, current).await.unwrap();
    next.rejects(json!({"op":"flush_current","lease":later}), "ESTALE")
        .await;
    owner.rejects(describe, "ESTALE").await;
    server.close().await;
}

#[tokio::test]
async fn coordinator_rejects_a_writer_after_lease_expiry_and_reacquisition() {
    use mount_rs_core::storage::MetadataStore;
    let directory = tempfile::tempdir().unwrap();
    let options = ChunkedOptions::fixed("test-owner", 4096).unwrap();
    let repo = Repository::init(directory.path().join("repo"), options)
        .await
        .unwrap();
    let (store, _) = repo.worker_stores("main").await.unwrap();
    let loaded = store.load().await.unwrap();
    let old = store
        .acquire_writer("same-name", Duration::from_millis(10))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    let new = store
        .acquire_writer("same-name", Duration::from_secs(30))
        .await
        .unwrap();
    assert!(new.fence > old.fence);
    assert!(
        store
            .renew_writer(&old, Duration::from_secs(30))
            .await
            .is_err()
    );
    assert!(store.release_writer(&old).await.is_err());
    assert!(
        store
            .publish(loaded.revision, &old, loaded.namespace.unwrap())
            .await
            .is_err()
    );
    assert_eq!(store.load().await.unwrap().revision, loaded.revision);
    store.release_writer(&new).await.unwrap();
}
