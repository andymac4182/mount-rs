use super::*;
use mount_rs_core::{Capabilities, DirEntry, FsError, Stats};
use std::time::Duration;
use tokio::sync::Notify;

fn identity() -> SessionIdentity {
    SessionIdentity {
        partition_id: "tenant".into(),
        policy_id: "test".into(),
        issuer: "https://issuer.example".into(),
        subject: "worker-1".into(),
        signing_algorithm: "ES256".into(),
        claims: Value::Null,
        expires_at: i64::MAX,
    }
}

fn operation(name: OperationName) -> Operation {
    Operation {
        name,
        body: Value::Null,
    }
}

fn session() -> SessionHandles {
    let session = SessionHandles::default();
    session.revision.store(stored_revision(1), Ordering::SeqCst);
    session
}

fn drive(driver: Arc<dyn FsDriver>) -> RegisteredDrive {
    RegisteredDrive {
        workspace: false,
        driver,
        flush_namespace: false,
        owner: Some(ArcSwapOption::empty()),
    }
}

#[test]
fn database_namespace_barriers_cover_sqlite_commit_and_guarded_creates() {
    let mut db = drive(Arc::new(mount_rs_memfs::MemoryFs::empty()));
    assert!(!db.needs_barrier(&operation(OperationName::Unlink)));
    db.flush_namespace = true;
    for name in [
        OperationName::Unlink,
        OperationName::Rename,
        OperationName::Truncate,
        OperationName::HandleTruncate,
        OperationName::Mkdir,
        OperationName::Write,
    ] {
        assert!(db.needs_barrier(&operation(name)));
    }
    for name in [
        OperationName::Stat,
        OperationName::HandleSync,
        OperationName::HandleRead,
        OperationName::HandleWrite,
        OperationName::Syncfs,
    ] {
        assert!(!db.needs_barrier(&operation(name)));
    }
    for flags in [
        serde_json::json!("w"),
        serde_json::json!({"create":true}),
        serde_json::json!({"truncate":true}),
    ] {
        assert!(db.needs_barrier(&Operation {
            name: OperationName::Open,
            body: serde_json::json!({"flags":flags})
        }));
        assert!(db.needs_barrier(&Operation {
            name: OperationName::GuardedMutation,
            body: serde_json::json!({"Open":{"flags":flags}})
        }));
    }
    assert!(!db.needs_barrier(&Operation {
        name: OperationName::Open,
        body: serde_json::json!({"flags":{"write":true,"create":false,"truncate":false}})
    }));
}

#[tokio::test]
async fn workspace_owner_requires_an_explicit_capability_request() {
    let mut workspace = drive(Arc::new(mount_rs_memfs::MemoryFs::empty()));
    workspace.workspace = true;
    let owner = session();
    assert_eq!(claim(&workspace, &owner), Err("EACCES".to_owned()));
    let mut request = operation(OperationName::Capabilities);
    request.body = serde_json::json!({"workspace": true});
    workspace
        .admit(&owner, &identity(), 1, Permission::Write, &request)
        .unwrap()
        .unwrap()
        .complete();
    assert!(owner.disconnect());
    owner.close_all().await;
}

fn claim(drive: &RegisteredDrive, session: &SessionHandles) -> Result<(), String> {
    drive
        .admit(
            session,
            &identity(),
            1,
            Permission::Write,
            &operation(OperationName::Capabilities),
        )
        .map_err(|e| e.code)?
        .expect("exclusive admission")
        .complete();
    Ok(())
}

#[tokio::test]
async fn checking_data_admission_has_no_per_request_allocations() {
    let who = identity();
    for exclusive in [false, true] {
        let owner = session();
        let memory = Arc::new(mount_rs_memfs::MemoryFs::empty());
        let db = if exclusive {
            drive(memory)
        } else {
            RegisteredDrive::new(memory)
        };
        if exclusive {
            claim(&db, &owner).unwrap();
        }
        let write = operation(OperationName::HandleWrite);
        let check = || {
            let permission = db
                .admit(&owner, &who, 1, Permission::Write, &write)
                .unwrap();
            assert_eq!(permission.is_some(), exclusive);
            if let Some(guard) = permission {
                guard.complete();
            }
        };
        check();
        let allocations = crate::dispatch::allocation_tests::count(|| {
            for _ in 0..64 {
                check();
            }
        });
        assert_eq!(allocations, (0, 0));
        assert_eq!(owner.disconnect(), exclusive);
        owner.close_all().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_capabilities_choose_one_connection_and_release_only_that_owner() {
    let db = Arc::new(drive(Arc::new(mount_rs_memfs::MemoryFs::empty())));
    let line = Arc::new(tokio::sync::Barrier::new(16));
    let mut racers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let line = line.clone();
        let db = db.clone();
        racers.spawn(async move {
            let handles = session();
            line.wait().await;
            (claim(&db, &handles), handles)
        });
    }
    let mut winner = None;
    while let Some(result) = racers.join_next().await {
        match result.unwrap() {
            (Ok(()), handles) => assert!(winner.replace(handles).is_none()),
            (Err(code), handles) => {
                assert_eq!(code, "EBUSY");
                handles.close_all().await;
            }
        }
    }
    let first = winner.unwrap();
    claim(&db, &first).unwrap();
    let next = session();
    assert_eq!(claim(&db, &next).unwrap_err(), "EBUSY");
    first.close_all().await;
    claim(&db, &next).unwrap();
    first.close_all().await;
    assert_eq!(claim(&db, &first).unwrap_err(), "EBADF");
    assert_eq!(claim(&db, &session()).unwrap_err(), "EBUSY");
    next.close_all().await;
}

#[tokio::test]
async fn rejected_claim_never_reserves_a_drive_or_transfers_a_session() {
    let db = drive(Arc::new(mount_rs_memfs::MemoryFs::empty()));
    let first = session();
    let who = identity();
    let capability = operation(OperationName::Capabilities);
    let read = operation(OperationName::HandleRead);
    let deny =
        |session, principal: &SessionIdentity, revision, permission, operation: &Operation| {
            db.admit(session, principal, revision, permission, operation)
                .err()
                .expect("access should be denied")
                .code
        };
    assert_eq!(deny(&first, &who, 1, Permission::Write, &read), "EACCES");
    assert_eq!(
        deny(&first, &who, 1, Permission::Read, &capability),
        "EACCES"
    );
    assert_eq!(
        deny(&first, &who, 0, Permission::Write, &capability),
        "ESTALE"
    );
    let invalid = Operation {
        name: OperationName::Capabilities,
        body: Value::Bool(true),
    };
    assert_eq!(deny(&first, &who, 1, Permission::Write, &invalid), "EINVAL");
    first.close_all().await;
    assert_eq!(claim(&db, &first).unwrap_err(), "EBADF");
    let owner = session();
    claim(&db, &owner).unwrap();
    for field in ["subject", "issuer", "policy", "partition"] {
        let mut other = who.clone();
        match field {
            "subject" => other.subject.clear(),
            "issuer" => other.issuer.clear(),
            "policy" => other.policy_id.clear(),
            _ => other.partition_id.clear(),
        }
        assert_eq!(deny(&owner, &other, 1, Permission::Write, &read), "EACCES");
        assert_eq!(
            deny(&owner, &other, 1, Permission::Write, &capability),
            "EACCES"
        );
    }
    assert_eq!(claim(&db, &session()).unwrap_err(), "EBUSY");
    db.admit(&owner, &who, 1, Permission::Write, &read)
        .unwrap()
        .unwrap()
        .complete();
    owner.refresh_revision(2).await;
    assert!(owner.is_closed().await);
    assert_eq!(deny(&owner, &who, 2, Permission::Write, &read), "EBADF");
    let replacement = session();
    claim(&db, &replacement).unwrap();
    replacement.close_all().await;
}

#[derive(Default)]
struct Barrier {
    calls: AtomicUsize,
    release: Notify,
    fail: AtomicBool,
}

#[async_trait::async_trait]
impl FileHandle for Barrier {
    async fn read(&self, _: &mut [u8], _: Option<u64>) -> mount_rs_core::Result<usize> {
        unreachable!()
    }
    async fn write(&self, _: &[u8], _: Option<u64>) -> mount_rs_core::Result<usize> {
        unreachable!()
    }
    async fn stat(&self) -> mount_rs_core::Result<Stats> {
        unreachable!()
    }
    async fn truncate(&self, _: u64) -> mount_rs_core::Result<()> {
        unreachable!()
    }
    async fn close(&self) -> mount_rs_core::Result<()> {
        self.syncfs().await
    }
}

#[async_trait::async_trait]
impl FsDriver for Barrier {
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn stat(&self, _: &str) -> mount_rs_core::Result<Stats> {
        unreachable!()
    }
    async fn readdir(&self, _: &str) -> mount_rs_core::Result<Vec<DirEntry>> {
        unreachable!()
    }
    async fn open(&self, _: &str, _: &str, _: u32) -> mount_rs_core::Result<Arc<dyn FileHandle>> {
        unreachable!()
    }
    async fn syncfs(&self) -> mount_rs_core::Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.release.notified().await;
        if self.fail.load(Ordering::SeqCst) {
            return Err(FsError::backend("sync failed"));
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_handoff_waits_for_in_flight_writes_and_resumes_the_same_fs_barrier() {
    let barrier = Arc::new(Barrier::default());
    let file = Arc::new(Barrier::default());
    let db = drive(barrier.clone());
    let owner = session();
    let next = session();
    claim(&db, &owner).unwrap();
    owner.insert("db", 1, file.clone()).await.unwrap();
    let writing = db
        .admit(
            &owner,
            &identity(),
            1,
            Permission::Write,
            &operation(OperationName::HandleWrite),
        )
        .unwrap()
        .unwrap();
    let attempt = || tokio::time::timeout(Duration::from_millis(10), owner.close_all());
    assert!(owner.disconnect());
    assert_eq!(claim(&db, &owner).unwrap_err(), "EBADF");
    assert!(attempt().await.is_err());
    assert_eq!(file.calls.load(Ordering::SeqCst), 0);
    assert_eq!(barrier.calls.load(Ordering::SeqCst), 0);
    assert_eq!(claim(&db, &next).unwrap_err(), "EBUSY");
    writing.complete();
    assert!(attempt().await.is_err());
    assert_eq!(file.calls.load(Ordering::SeqCst), 1);
    assert_eq!(barrier.calls.load(Ordering::SeqCst), 0);
    assert_eq!(claim(&db, &next).unwrap_err(), "EBUSY");
    file.release.notify_one();
    assert!(attempt().await.is_err());
    assert_eq!(file.calls.load(Ordering::SeqCst), 1);
    assert_eq!(barrier.calls.load(Ordering::SeqCst), 1);
    assert_eq!(claim(&db, &next).unwrap_err(), "EBUSY");
    barrier.release.notify_one();
    attempt().await.unwrap();
    assert_eq!(barrier.calls.load(Ordering::SeqCst), 1);
    claim(&db, &next).unwrap();
    barrier.release.notify_one();
    next.close_all().await;
}

#[tokio::test(start_paused = true)]
async fn failed_or_abandoned_handoffs_never_unlock_the_checkout() {
    for fault in [
        "close-error",
        "sync-error",
        "abandoned",
        "timeout",
        "cancel-write",
    ] {
        let barrier = Arc::new(Barrier::default());
        let db = drive(barrier.clone());
        let owner = session();
        claim(&db, &owner).unwrap();
        match fault {
            "close-error" | "sync-error" => {
                if fault == "close-error" {
                    owner.insert("db", 1, barrier.clone()).await.unwrap();
                }
                barrier.fail.store(true, Ordering::SeqCst);
                barrier.release.notify_one();
                owner.close_all().await;
            }
            "timeout" => assert!(crate::server::drain_session(&owner).await.is_err()),
            "cancel-write" => {
                let permit = db
                    .admit(
                        &owner,
                        &identity(),
                        1,
                        Permission::Write,
                        &operation(OperationName::Write),
                    )
                    .unwrap()
                    .unwrap();
                drop(permit);
                owner.close_all().await;
            }
            _ => {}
        }
        drop(owner);
        assert_eq!(claim(&db, &session()).unwrap_err(), "EIO", "{fault}");
    }
}
