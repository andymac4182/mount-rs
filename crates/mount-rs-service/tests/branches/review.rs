use super::*;
use mount_rs_core::FsDriver;
use serde_json::Value;

fn review(mode: LandMode) -> Command {
    Command::Review {
        target: "primary".into(),
        source: "job".into(),
        mode,
        options: Default::default(),
    }
}

fn accept(mode: LandMode, reviewed: &Value) -> Command {
    Command::LandReviewed {
        target: "primary".into(),
        source: "job".into(),
        target_revision: reviewed["target_revision"].as_u64().unwrap(),
        source_revision: reviewed["source_revision"].as_u64().unwrap(),
        mode,
        options: Default::default(),
    }
}

fn edit(drive: &str, path: &str, expected_revision: u64) -> Command {
    Command::Overwrite {
        drive: drive.into(),
        path: path.into(),
        offset: 1,
        bytes: b"XY".to_vec(),
        expected_revision,
    }
}

#[tokio::test]
async fn reviewed_landing_fences_both_heads_and_rechecks_permissions() {
    let root = tempfile::tempdir().unwrap();
    let (service, catalog) = fixture(root.path()).await;
    let mut files = DriveDispatcher::new(catalog.clone());
    service
        .register_checkout(&mut files, "primary", options("seed"))
        .await
        .unwrap();
    let operator = TestAuth.authenticate("operator", "red").await.unwrap();
    for path in ["/work", "/other"] {
        let write = Operation {
            name: OperationName::Write,
            body: json!({"path":path,"data":b"abcd"}),
        };
        files.dispatch(&operator, "primary", &write).await.unwrap();
    }
    let status = service
        .execute(
            "worker",
            Command::Status {
                drive: "primary".into(),
            },
        )
        .await
        .unwrap();
    let revision = status["revision"].as_u64().unwrap();
    let edit_main = edit("primary", "/other", revision);
    assert_eq!(
        service
            .execute("worker", edit_main.clone())
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    assert_eq!(
        service
            .execute("operator", edit_main.clone())
            .await
            .unwrap_err()
            .code,
        "EBUSY"
    );
    drop(files);
    service.shutdown().await.unwrap();

    let branch: Head =
        serde_json::from_value(service.execute("operator", fork()).await.unwrap()).unwrap();
    assert_eq!(branch.revision, revision);
    let mut current = catalog.load_current().await.unwrap();
    current
        .partitions
        .get_mut("red")
        .unwrap()
        .drives
        .insert("job".into(), service.definition(&branch));
    catalog.compare_and_swap(1, current).await.unwrap();

    let ff = LandMode::FastForward;
    assert_eq!(
        service
            .execute("reader", review(ff))
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    let initial = service.execute("worker", review(ff)).await.unwrap();
    assert_eq!(
        initial,
        json!({"base_revision":revision,"target_revision":revision,"source_revision":revision,"conflicts":[]})
    );
    let reviewed = accept(ff, &initial);
    assert_eq!(
        service
            .execute("worker", reviewed.clone())
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );

    let edit_job = edit("job", "/work", revision);
    let updated = service.execute("worker", edit_job.clone()).await.unwrap();
    let changed = updated["revision"].as_u64().unwrap();
    assert_ne!(changed, revision);
    assert_eq!(updated, json!({"revision":changed}));
    assert_eq!(
        service.execute("worker", edit_job).await.unwrap_err().code,
        "EAGAIN"
    );
    assert_eq!(
        service
            .execute("operator", reviewed)
            .await
            .unwrap_err()
            .code,
        "EAGAIN"
    );

    let merge = LandMode::Merge;
    let next = service.execute("worker", review(merge)).await.unwrap();
    assert_eq!(next["source_revision"], changed);
    assert_eq!(next["target_revision"], revision);
    service.execute("operator", edit_main).await.unwrap();
    assert_eq!(
        service
            .execute("operator", accept(merge, &next))
            .await
            .unwrap_err()
            .code,
        "EAGAIN"
    );
    assert_eq!(
        service
            .execute("worker", review(ff))
            .await
            .unwrap_err()
            .code,
        "EAGAIN"
    );

    let latest = service.execute("worker", review(merge)).await.unwrap();
    assert_eq!(latest["conflicts"], json!([]));
    let approval = accept(merge, &latest);
    let mut downgraded = catalog.load_current().await.unwrap();
    downgraded
        .grants
        .get_mut("operator")
        .unwrap()
        .drives
        .remove("job");
    catalog.compare_and_swap(2, downgraded).await.unwrap();
    assert_eq!(
        service
            .execute("operator", approval.clone())
            .await
            .unwrap_err()
            .code,
        "EACCES"
    );
    let mut restored = catalog.load_current().await.unwrap();
    restored
        .grants
        .get_mut("operator")
        .unwrap()
        .drives
        .insert("job".into(), Permission::Read);
    catalog.compare_and_swap(3, restored).await.unwrap();
    let outcome = service.execute("operator", approval).await.unwrap();
    assert_eq!(outcome["conflicts"], json!([]));
    let repo = Repository::open(root.path().join("repository"))
        .await
        .unwrap();
    let view = repo.view("main").await.unwrap();
    assert_eq!(outcome["revision"], view.revision().id);
    assert_eq!(view.read_file("/work").await.unwrap(), b"aXYd");
    assert_eq!(view.read_file("/other").await.unwrap(), b"aXYd");
    let source = repo.view("agent-1").await.unwrap();
    assert_eq!(source.read_file("/other").await.unwrap(), b"abcd");
}

#[tokio::test]
async fn matching_revisions_do_not_authorize_a_recreated_branch() {
    let root = tempfile::tempdir().unwrap();
    let (service, catalog) = fixture(root.path()).await;
    let original: Head =
        serde_json::from_value(service.execute("operator", fork()).await.unwrap()).unwrap();
    let mut current = catalog.load_current().await.unwrap();
    current
        .partitions
        .get_mut("red")
        .unwrap()
        .drives
        .insert("job".into(), service.definition(&original));
    catalog.compare_and_swap(1, current).await.unwrap();

    let mode = LandMode::FastForward;
    let reviewed = service.execute("operator", review(mode)).await.unwrap();
    service
        .execute(
            "operator",
            Command::Delete {
                control: "admin".into(),
                drive: "job".into(),
            },
        )
        .await
        .unwrap();
    let replacement: Head =
        serde_json::from_value(service.execute("operator", fork()).await.unwrap()).unwrap();
    assert_ne!(replacement.id, original.id);
    assert_eq!(replacement.revision, original.revision);
    for request in [
        review(mode),
        accept(mode, &reviewed),
        edit("job", "/work", original.revision),
    ] {
        assert_eq!(
            service.execute("operator", request).await.unwrap_err().code,
            "ESTALE"
        );
    }
}

#[tokio::test]
async fn control_overwrites_validate_the_same_paths_and_lengths_as_drive_writes() {
    let root = tempfile::tempdir().unwrap();
    let (service, _) = fixture(root.path()).await;
    for path in [
        "relative",
        "/embedded\0nul",
        "//work",
        "/a/../b",
        &format!("/{}", "x".repeat(4096)),
    ] {
        let command = edit("primary", path, 1);
        assert_eq!(
            service.execute("operator", command).await.unwrap_err().code,
            "EINVAL"
        );
    }
    let overwrite = |offset, bytes| Command::Overwrite {
        drive: "primary".into(),
        path: "/private-file".into(),
        expected_revision: 1,
        offset,
        bytes,
    };
    let large = overwrite(0, vec![0; 1024 * 1024 + 1]);
    let serialized = serde_json::to_vec(&large).unwrap();
    assert!(serde_json::from_slice::<Command>(&serialized).is_err());
    assert_eq!(
        service.execute("operator", large).await.unwrap_err().code,
        "EINVAL"
    );
    let overflow = overwrite(u64::MAX, vec![42]);
    let debug = format!("{overflow:?}");
    assert!(!debug.contains("/private-file"));
    assert!(!debug.contains("42"));
    let decoded = serde_json::from_value(serde_json::to_value(overflow).unwrap()).unwrap();
    assert_eq!(
        service.execute("operator", decoded).await.unwrap_err().code,
        "EFBIG"
    );
}
