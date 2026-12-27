use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use async_trait::async_trait;
use bytes::Bytes;
use mount_rs_core::{
    Capabilities, DirEntry, ErrorCode, FileHandle, FsDriver, FsError, MkdirOptions,
    Result as FsResult, Stats,
};
use mount_rs_memfs::MemoryFs;
use mount_rs_webdav::protocol::{
    LockTimeout, RangeSpec, collect_body, evaluate_conditionals, href_of, parse_depth,
    parse_destination, parse_http_date_ms, parse_if, parse_lock_info, parse_lock_token,
    parse_overwrite, parse_range, parse_target_path, parse_xml, resource_etag, status_of_error,
    xml_document,
};
use mount_rs_webdav::{
    ALLOW_HEADER, DAV_COMPLIANCE, DAV_NS, DavFault, DavLockGrant, DavLockRequest, DavLockTable,
    DavLockTableOptions, Depth, LockDepth, WebdavError, WebdavRequestBody, WebdavRequestHead,
    WebdavServer, WebdavServerError, WebdavServerHooks, WebdavServerOptions, WebdavSession,
    WebdavSessionHooks, WebdavSessionOptions, WebdavTransportErrorKind, create_webdav_server,
    create_webdav_server_with_hooks, create_webdav_server_with_session_hooks, status_for_error,
    status_line, status_text,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::{Duration, timeout};

fn method(name: &str) -> reqwest::Method {
    reqwest::Method::from_bytes(name.as_bytes()).expect("valid HTTP method")
}

#[test]
fn public_constants_and_status_helpers_match_the_transport_contract() {
    assert_eq!(DAV_NS, "DAV:");
    assert_eq!(DAV_COMPLIANCE, "1, 2, 3");
    assert_eq!(
        ALLOW_HEADER,
        "OPTIONS, HEAD, GET, PUT, DELETE, MKCOL, COPY, MOVE, PROPFIND, PROPPATCH, LOCK, UNLOCK"
    );
    assert_eq!(status_text(207), Some("Multi-Status"));
    assert_eq!(status_line(423), "HTTP/1.1 423 Locked");
    assert_eq!(status_for_error(mount_rs_core::ErrorCode::Enoent), 404);
}

#[test]
fn lock_snapshots_preserve_grant_order() {
    let next_token = Arc::new(AtomicUsize::new(0));
    let token_counter = Arc::clone(&next_token);
    let mut table = DavLockTable::new(DavLockTableOptions {
        new_token: Some(Arc::new(move || {
            format!(
                "urn:uuid:ordered-{}",
                token_counter.fetch_add(1, Ordering::SeqCst)
            )
        })),
        ..DavLockTableOptions::default()
    });
    let request = |path: &str| DavLockRequest {
        path: path.to_owned(),
        collection: false,
        depth: LockDepth::Zero,
        exclusive: true,
        owner: None,
        timeout: None,
    };

    assert!(matches!(
        table.create(request("/first"), 0),
        DavLockGrant::Granted(_)
    ));
    assert!(matches!(
        table.create(request("/second"), 0),
        DavLockGrant::Granted(_)
    ));

    let snapshots = table.all(0);
    assert_eq!(
        snapshots
            .iter()
            .map(|lock| lock.path.as_str())
            .collect::<Vec<_>>(),
        ["/first", "/second"]
    );
}

#[test]
fn lock_coverage_snapshots_preserve_grant_order() {
    let next_token = Arc::new(AtomicUsize::new(0));
    let token_counter = Arc::clone(&next_token);
    let mut table = DavLockTable::new(DavLockTableOptions {
        new_token: Some(Arc::new(move || {
            format!(
                "urn:uuid:coverage-{}",
                token_counter.fetch_add(1, Ordering::SeqCst)
            )
        })),
        ..DavLockTableOptions::default()
    });
    let request = |path: &str, depth: LockDepth| DavLockRequest {
        path: path.to_owned(),
        collection: false,
        depth,
        exclusive: false,
        owner: None,
        timeout: None,
    };

    assert!(matches!(
        table.create(request("/root", LockDepth::Infinity), 0),
        DavLockGrant::Granted(_)
    ));
    assert!(matches!(
        table.create(request("/root/member", LockDepth::Zero), 0),
        DavLockGrant::Granted(_)
    ));
    assert!(matches!(
        table.create(request("/root/member/child", LockDepth::Zero), 0),
        DavLockGrant::Granted(_)
    ));

    assert_eq!(
        table
            .covering("/root/member", 0)
            .iter()
            .map(|lock| lock.path.as_str())
            .collect::<Vec<_>>(),
        ["/root", "/root/member"]
    );
    assert_eq!(
        table
            .within("/root", 0)
            .iter()
            .map(|lock| lock.path.as_str())
            .collect::<Vec<_>>(),
        ["/root", "/root/member", "/root/member/child"]
    );
    assert_eq!(
        table
            .conflict("/root/member", LockDepth::Zero, true, 0)
            .expect("shared lock must block an exclusive request")
            .path,
        "/root"
    );
}

#[test]
fn duplicate_generated_lock_token_does_not_replace_an_existing_lock() {
    let mut table = DavLockTable::new(DavLockTableOptions {
        new_token: Some(Arc::new(|| "urn:uuid:fixed-token".to_owned())),
        max_locks: 2,
        ..DavLockTableOptions::default()
    });
    let request = |path: &str| DavLockRequest {
        path: path.to_owned(),
        collection: false,
        depth: LockDepth::Zero,
        exclusive: true,
        owner: None,
        timeout: None,
    };
    let DavLockGrant::Granted(first) = table.create(request("/first"), 0) else {
        panic!("first lock must be granted");
    };
    let DavLockGrant::Granted(second) = table.create(request("/second"), 0) else {
        panic!("second disjoint lock must be granted");
    };

    assert_ne!(first.token, second.token, "lock tokens must be unique");
    assert_eq!(table.find(&first.token, 0).unwrap().path, "/first");
    assert_eq!(table.find(&second.token, 0).unwrap().path, "/second");
    assert_eq!(table.size(0), 2);
}

#[test]
fn expired_lock_token_is_not_reissued_for_another_resource() {
    let mut table = DavLockTable::new(DavLockTableOptions {
        new_token: Some(Arc::new(|| "urn:uuid:fixed-token".to_owned())),
        ..DavLockTableOptions::default()
    });
    let request = |path: &str| DavLockRequest {
        path: path.to_owned(),
        collection: false,
        depth: LockDepth::Zero,
        exclusive: true,
        owner: None,
        timeout: None,
    };
    let DavLockGrant::Granted(first) = table.create(request("/first"), 0) else {
        panic!("first lock must be granted");
    };
    let DavLockGrant::Granted(second) = table.create(request("/second"), first.expires_at) else {
        panic!("second lock must be granted after expiry");
    };

    assert_ne!(
        first.token, second.token,
        "expired tokens must not be reused"
    );
    assert!(table.find(&first.token, first.expires_at).is_none());
    assert_eq!(
        table.find(&second.token, first.expires_at).unwrap().path,
        "/second"
    );
}

#[test]
fn injected_token_history_exhaustion_fails_closed() {
    let next = Arc::new(AtomicUsize::new(0));
    let token_counter = Arc::clone(&next);
    let mut table = DavLockTable::new(DavLockTableOptions {
        max_locks: 2,
        new_token: Some(Arc::new(move || {
            format!(
                "urn:uuid:history-{}",
                token_counter.fetch_add(1, Ordering::SeqCst)
            )
        })),
        ..DavLockTableOptions::default()
    });
    let request = |path: &str| DavLockRequest {
        path: path.to_owned(),
        collection: false,
        depth: LockDepth::Zero,
        exclusive: true,
        owner: None,
        timeout: None,
    };

    let mut last_token = String::new();
    for index in 0..mount_rs_webdav::MAX_LOCKS {
        let DavLockGrant::Granted(lock) = table.create(request("/history"), 0) else {
            panic!("grant below the lifetime cap must succeed");
        };
        if index + 1 == mount_rs_webdav::MAX_LOCKS {
            last_token = lock.token;
        } else {
            assert!(table.remove(&lock.token));
        }
    }
    assert!(matches!(
        table.create(request("/next"), 0),
        DavLockGrant::Full
    ));
    assert_eq!(next.load(Ordering::SeqCst), mount_rs_webdav::MAX_LOCKS);
    assert_eq!(table.size(0), 1);
    let before = table.find(&last_token, 0).unwrap().expires_at;
    let refreshed = table.refresh(&last_token, None, 1_000).unwrap();
    assert_eq!(refreshed.token, last_token);
    assert!(refreshed.expires_at > before);
}

#[test]
fn oversized_generated_token_fails_closed_before_grant() {
    let oversized = format!("urn:uuid:{}", "x".repeat(1_024));
    let mut table = DavLockTable::new(DavLockTableOptions {
        new_token: Some(Arc::new(move || oversized.clone())),
        ..DavLockTableOptions::default()
    });
    let request = DavLockRequest {
        path: "/oversized".to_owned(),
        collection: false,
        depth: LockDepth::Zero,
        exclusive: true,
        owner: None,
        timeout: None,
    };

    assert!(matches!(table.create(request, 0), DavLockGrant::Full));
    assert_eq!(table.size(0), 0);
}

#[test]
fn unusable_generated_tokens_fail_closed_before_grant() {
    let mut granted = Vec::new();
    for token in [
        "",
        "<bad>",
        "urn:uuid:bad>content",
        "urn:uuid:bad\r\nInjected: value",
        "urn:uuid:bad\t",
        "urn:uuid:bad\0",
        "urn:uuid:bad space",
        "urn:uuid:bad#fragment",
        "urn:uuid:bad%GG",
        "urn:uuid:é",
        "not-a-uri",
        "http://",
        "http://[broken",
        "DAV:no-lock",
        "dav:no-lock",
    ] {
        let generated = token.to_owned();
        let mut table = DavLockTable::new(DavLockTableOptions {
            new_token: Some(Arc::new(move || generated.clone())),
            ..DavLockTableOptions::default()
        });
        let request = DavLockRequest {
            path: "/unusable".to_owned(),
            collection: false,
            depth: LockDepth::Zero,
            exclusive: true,
            owner: None,
            timeout: None,
        };

        if !matches!(table.create(request, 0), DavLockGrant::Full) || table.size(0) != 0 {
            granted.push(token);
        }
    }
    assert!(
        granted.is_empty(),
        "unusable tokens were granted: {granted:?}"
    );
}

#[tokio::test]
async fn full_lock_table_does_not_create_an_unmapped_resource() {
    let session = WebdavSession::new(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions {
            locks: DavLockTableOptions {
                max_locks: 0,
                ..DavLockTableOptions::default()
            },
            ..WebdavSessionOptions::default()
        },
    );
    let response = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/unmapped".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(response.status, 503);
    assert_eq!(session.lock_count(), 0);

    let get = session
        .handle_request(
            WebdavRequestHead {
                method: "GET".to_owned(),
                target: "/unmapped".to_owned(),
                headers: Default::default(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(
        get.status, 404,
        "a rejected LOCK must leave the URL unmapped"
    );
}

#[tokio::test]
async fn failed_unmapped_lock_creation_releases_its_grant() {
    let driver = DurableBarrierFs::new();
    driver.fail_next_syncfs.store(true, Ordering::SeqCst);
    let session = WebdavSession::new(
        Arc::clone(&driver) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    );
    let response = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/failed-lock".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;

    assert_eq!(response.status, 500);
    assert_eq!(driver.syncfs_calls(), 1);
    assert_eq!(
        session.lock_count(),
        0,
        "failed LOCK must release its token"
    );
}

#[tokio::test]
async fn cancelling_lock_at_the_durability_barrier_releases_its_grant() {
    let driver = DurableBarrierFs::new();
    driver.stall_next_syncfs.store(true, Ordering::SeqCst);
    let session = Arc::new(WebdavSession::new(
        Arc::clone(&driver) as Arc<dyn FsDriver>,
        WebdavSessionOptions {
            locks: DavLockTableOptions {
                new_token: Some(Arc::new(|| "urn:uuid:cancelled-token".to_owned())),
                ..DavLockTableOptions::default()
            },
            ..WebdavSessionOptions::default()
        },
    ));
    let running = Arc::clone(&session);
    let request = WebdavRequestHead {
        method: "LOCK".to_owned(),
        target: "/cancelled-lock".to_owned(),
        headers: Default::default(),
    };
    let task = tokio::spawn(async move {
        running
            .handle_request(
                request,
                br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
            )
            .await
    });
    timeout(Duration::from_secs(5), driver.syncfs_started.notified())
        .await
        .expect("LOCK must reach the held persistence barrier");
    let pending = session.lock_records();
    assert_eq!(pending.len(), 1);
    let pending_token = pending[0].token.clone();

    task.abort();
    match task.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(_) => panic!("LOCK task must be cancelled"),
    }
    assert_eq!(
        session.lock_count(),
        0,
        "cancelled LOCK left an active token"
    );

    let retry = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/cancelled-lock".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(retry.status, 200);
    let retry_token = parse_lock_token(retry.headers.get("lock-token").map(String::as_str))
        .expect("retry lock token");
    assert_ne!(
        retry_token, pending_token,
        "cancelled token must stay issued"
    );
}

#[test]
fn bounded_lock_scope_matrix_matches_the_path_hierarchy() {
    let paths = ["/", "/a", "/a/b", "/ab", "/b"];
    let covers = |root: &str, depth: LockDepth, path: &str| {
        root == path
            || (depth == LockDepth::Infinity
                && match root {
                    "/" => true,
                    "/a" => path == "/a/b",
                    _ => false,
                })
    };

    for first_path in paths {
        for first_depth in [LockDepth::Zero, LockDepth::Infinity] {
            for first_exclusive in [false, true] {
                for second_path in paths {
                    for second_depth in [LockDepth::Zero, LockDepth::Infinity] {
                        for second_exclusive in [false, true] {
                            let next = Arc::new(AtomicUsize::new(0));
                            let token_counter = Arc::clone(&next);
                            let mut table = DavLockTable::new(DavLockTableOptions {
                                new_token: Some(Arc::new(move || {
                                    format!(
                                        "urn:uuid:matrix-{}",
                                        token_counter.fetch_add(1, Ordering::SeqCst)
                                    )
                                })),
                                ..DavLockTableOptions::default()
                            });
                            let request =
                                |path: &str, depth: LockDepth, exclusive: bool| DavLockRequest {
                                    path: path.to_owned(),
                                    collection: false,
                                    depth,
                                    exclusive,
                                    owner: None,
                                    timeout: None,
                                };
                            let DavLockGrant::Granted(first) =
                                table.create(request(first_path, first_depth, first_exclusive), 0)
                            else {
                                panic!("first lock must be granted");
                            };
                            for target in paths {
                                let expected = covers(first_path, first_depth, target);
                                assert_eq!(DavLockTable::in_scope(&first, target), expected);
                                assert_eq!(
                                    table.covering(target, 0).len() == 1,
                                    expected,
                                    "coverage: {first_path} {first_depth} -> {target}"
                                );
                            }

                            let overlaps = paths.iter().any(|target| {
                                covers(first_path, first_depth, target)
                                    && covers(second_path, second_depth, target)
                            });
                            let expected_conflict =
                                overlaps && (first_exclusive || second_exclusive);
                            assert_eq!(
                                table
                                    .conflict(second_path, second_depth, second_exclusive, 0)
                                    .is_some(),
                                expected_conflict,
                                "conflict: {first_path} {first_depth} {first_exclusive} vs \
                                 {second_path} {second_depth} {second_exclusive}"
                            );
                            match (
                                table.create(
                                    request(second_path, second_depth, second_exclusive),
                                    0,
                                ),
                                expected_conflict,
                            ) {
                                (DavLockGrant::Conflict(_), true)
                                | (DavLockGrant::Granted(_), false) => {}
                                (DavLockGrant::Full, _) => {
                                    panic!("unexpected Full: {first_path} vs {second_path}")
                                }
                                _ => panic!(
                                    "wrong grant: {first_path} {first_depth} vs \
                                     {second_path} {second_depth}"
                                ),
                            }
                        }
                    }
                }
            }
        }
    }

    let mut table = DavLockTable::default();
    let DavLockGrant::Granted(lock) = table.create(
        DavLockRequest {
            path: "/a".to_owned(),
            collection: true,
            depth: LockDepth::Infinity,
            exclusive: true,
            owner: None,
            timeout: None,
        },
        0,
    ) else {
        panic!("expiry fixture lock must be granted");
    };
    assert!(table.covering("/a/b", lock.expires_at).is_empty());
    assert!(
        table
            .conflict("/a/b", LockDepth::Zero, true, lock.expires_at)
            .is_none()
    );
}

#[test]
fn lock_scope_preserves_literal_depth_zero_and_canonical_infinity() {
    let mut table = DavLockTable::new(DavLockTableOptions {
        new_token: Some(Arc::new(|| "urn:uuid:scope-contract".to_owned())),
        ..DavLockTableOptions::default()
    });
    let request = |depth| DavLockRequest {
        path: "/a/./".to_owned(),
        collection: false,
        depth,
        exclusive: false,
        owner: None,
        timeout: None,
    };
    let DavLockGrant::Granted(zero) = table.create(request(LockDepth::Zero), 0) else {
        panic!("depth-zero lock must be granted");
    };
    assert!(DavLockTable::in_scope(&zero, "/a/./"));
    assert!(!DavLockTable::in_scope(&zero, "/a"));
    assert!(!DavLockTable::in_scope(&zero, "/a/x"));
    assert_eq!(table.covering("/a", 0).len(), 0);
    assert!(table.conflict("/a", LockDepth::Zero, true, 0).is_none());

    let DavLockGrant::Granted(infinity) = table.create(request(LockDepth::Infinity), 0) else {
        panic!("shared infinity lock must be granted");
    };
    assert!(DavLockTable::in_scope(&infinity, "/a"));
    assert!(DavLockTable::in_scope(&infinity, "/a/x"));
    assert!(!DavLockTable::in_scope(&infinity, "/ab"));
    assert_eq!(table.covering("/a/x", 0).len(), 1);
    assert!(table.conflict("/a/x", LockDepth::Zero, true, 0).is_some());
}

#[test]
fn conflict_prefers_a_covering_lock_before_an_earlier_descendant() {
    let next = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&next);
    let mut table = DavLockTable::new(DavLockTableOptions {
        new_token: Some(Arc::new(move || {
            format!(
                "urn:uuid:priority-{}",
                counter.fetch_add(1, Ordering::SeqCst)
            )
        })),
        ..DavLockTableOptions::default()
    });
    let request = |path: &str| DavLockRequest {
        path: path.to_owned(),
        collection: false,
        depth: LockDepth::Zero,
        exclusive: false,
        owner: None,
        timeout: None,
    };
    assert!(matches!(
        table.create(request("/a/x"), 0),
        DavLockGrant::Granted(_)
    ));
    assert!(matches!(
        table.create(request("/a"), 0),
        DavLockGrant::Granted(_)
    ));
    assert_eq!(
        table
            .conflict("/a", LockDepth::Infinity, true, 0)
            .expect("both locks overlap")
            .path,
        "/a"
    );
}

#[test]
fn large_lock_timeout_does_not_wrap_expiration_into_the_past() {
    let mut table = DavLockTable::new(DavLockTableOptions {
        default_timeout_seconds: u64::MAX,
        max_timeout_seconds: u64::MAX,
        new_token: Some(Arc::new(|| "urn:uuid:large-timeout".to_owned())),
        ..DavLockTableOptions::default()
    });
    let DavLockGrant::Granted(lock) = table.create(
        DavLockRequest {
            path: "/large-timeout".to_owned(),
            collection: false,
            depth: LockDepth::Zero,
            exclusive: true,
            owner: None,
            timeout: None,
        },
        0,
    ) else {
        panic!("the first lock must be granted");
    };
    assert_eq!(lock.expires_at, i64::MAX);
    assert_eq!(table.size(1), 1);
    let refreshed = table
        .refresh(&lock.token, None, 1)
        .expect("the live lock can refresh");
    assert_eq!(refreshed.expires_at, i64::MAX);
    assert_eq!(table.size(1), 1);
}

#[test]
fn remaining_lock_time_handles_extreme_millisecond_values() {
    let lock = mount_rs_webdav::DavLock {
        token: "urn:uuid:extreme-time".to_owned(),
        path: "/extreme-time".to_owned(),
        collection: false,
        depth: LockDepth::Zero,
        exclusive: true,
        owner: None,
        timeout_seconds: u64::MAX,
        expires_at: i64::MAX,
    };
    assert_eq!(DavLockTable::remaining(&lock, i64::MIN), u64::MAX / 1_000);
    assert_eq!(DavLockTable::remaining(&lock, i64::MAX), 0);
}

#[test]
fn refresh_preserves_one_shared_scope_after_the_other_expires() {
    let next_token = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&next_token);
    let mut table = DavLockTable::new(DavLockTableOptions {
        default_timeout_seconds: 1,
        max_timeout_seconds: 2,
        new_token: Some(Arc::new(move || {
            format!(
                "urn:uuid:refresh-scope-{}",
                counter.fetch_add(1, Ordering::SeqCst)
            )
        })),
        ..DavLockTableOptions::default()
    });
    let request = |path: &str, depth: LockDepth, exclusive: bool| DavLockRequest {
        path: path.to_owned(),
        collection: false,
        depth,
        exclusive,
        owner: None,
        timeout: None,
    };
    let DavLockGrant::Granted(parent) = table.create(request("/a", LockDepth::Infinity, false), 0)
    else {
        panic!("shared parent lock must be granted");
    };
    let DavLockGrant::Granted(member) = table.create(request("/a/b", LockDepth::Zero, false), 0)
    else {
        panic!("shared member lock must be granted");
    };
    assert_eq!(table.covering("/a/b", 999).len(), 2);
    let refreshed = table
        .refresh(&parent.token, Some(LockTimeout::Infinite), 999)
        .expect("parent still active");
    assert_eq!(refreshed.expires_at, 2_999);
    assert_eq!(table.covering("/a/b", 1_000).len(), 1);
    assert!(table.find(&member.token, 1_000).is_none());
    assert_eq!(
        table
            .conflict("/a/b", LockDepth::Zero, true, 1_000)
            .expect("refreshed parent still protects member")
            .token,
        parent.token
    );
    assert!(
        table
            .conflict("/a/b", LockDepth::Zero, true, 2_999)
            .is_none()
    );
    assert!(matches!(
        table.create(request("/a/b", LockDepth::Zero, true), 2_999),
        DavLockGrant::Granted(_)
    ));
}

#[tokio::test]
async fn if_token_in_a_false_list_is_still_submitted() {
    let session = WebdavSession::new(Arc::new(MemoryFs::empty()), WebdavSessionOptions::default());
    let lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/if-list".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(lock.status, 201);
    let token = lock.headers.get("lock-token").expect("lock token");

    // RFC 4918 section 10.4.8: another true list keeps the request
    // conditional while a token in the false list is still submitted.
    let put = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/if-list".to_owned(),
                headers: [(
                    "if".to_owned(),
                    format!("({token} [\"stale\"]) (Not <DAV:no-lock>)"),
                )]
                .into_iter()
                .collect(),
            },
            b"updated".as_slice(),
        )
        .await;
    assert_eq!(put.status, 204);
}

#[tokio::test]
async fn negated_if_token_is_still_submitted() {
    let session = WebdavSession::new(Arc::new(MemoryFs::empty()), WebdavSessionOptions::default());
    let lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/negated-list".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(lock.status, 201);
    let token = lock.headers.get("lock-token").expect("lock token");

    let put = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/negated-list".to_owned(),
                headers: [(
                    "if".to_owned(),
                    format!("(Not {token}) (Not <DAV:no-lock>)"),
                )]
                .into_iter()
                .collect(),
            },
            b"updated".as_slice(),
        )
        .await;
    assert_eq!(put.status, 204);
}

#[tokio::test]
async fn bodyless_lock_requires_a_single_lock_token() {
    let now = Arc::new(AtomicI64::new(0));
    let clock = Arc::clone(&now);
    let session = WebdavSession::new(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions {
            now: Some(Arc::new(move || clock.load(Ordering::SeqCst))),
            ..WebdavSessionOptions::default()
        },
    );
    let body = br#"<lockinfo xmlns="DAV:"><lockscope><shared/></lockscope><locktype><write/></locktype></lockinfo>"#;
    let first = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/shared-refresh".to_owned(),
                headers: Default::default(),
            },
            body.as_slice(),
        )
        .await;
    assert_eq!(first.status, 201);
    let second = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/shared-refresh".to_owned(),
                headers: Default::default(),
            },
            body.as_slice(),
        )
        .await;
    assert_eq!(second.status, 200);
    let first_token = first.headers.get("lock-token").expect("first token");
    let second_token = second.headers.get("lock-token").expect("second token");
    let before = session
        .lock_records()
        .iter()
        .map(|lock| lock.expires_at)
        .collect::<Vec<_>>();

    now.store(1_000, Ordering::SeqCst);
    let refresh = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/shared-refresh".to_owned(),
                headers: [(
                    "if".to_owned(),
                    format!("(Not {first_token}) ({second_token})"),
                )]
                .into_iter()
                .collect(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(refresh.status, 400);
    assert_eq!(session.lock_count(), 2);
    assert_eq!(
        session
            .lock_records()
            .iter()
            .map(|lock| lock.expires_at)
            .collect::<Vec<_>>(),
        before,
        "ambiguous refresh must not extend either lock"
    );

    let unknown = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/shared-refresh".to_owned(),
                headers: [(
                    "if".to_owned(),
                    format!("({second_token}) (Not <urn:uuid:unknown-lock>)"),
                )]
                .into_iter()
                .collect(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(unknown.status, 400);
    assert_eq!(
        session
            .lock_records()
            .iter()
            .map(|lock| lock.expires_at)
            .collect::<Vec<_>>(),
        before,
        "an unknown second token must not refresh the current lock"
    );

    let dav_unknown = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/shared-refresh".to_owned(),
                headers: [(
                    "if".to_owned(),
                    format!("({second_token}) (Not <DAV:unknown>)"),
                )]
                .into_iter()
                .collect(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(dav_unknown.status, 400);
    assert_eq!(
        session
            .lock_records()
            .iter()
            .map(|lock| lock.expires_at)
            .collect::<Vec<_>>(),
        before,
        "a DAV token other than the no-lock sentinel must not refresh"
    );

    let single = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/shared-refresh".to_owned(),
                headers: [(
                    "if".to_owned(),
                    format!("({second_token}) (Not <DAV:no-lock>)"),
                )]
                .into_iter()
                .collect(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(single.status, 200);
    let after = session
        .lock_records()
        .iter()
        .map(|lock| lock.expires_at)
        .collect::<Vec<_>>();
    assert_eq!(after[0], before[0]);
    assert!(after[1] > before[1]);

    let lowercase_scheme = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/shared-refresh".to_owned(),
                headers: [(
                    "if".to_owned(),
                    format!("({second_token}) (Not <dav:no-lock>)"),
                )]
                .into_iter()
                .collect(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(lowercase_scheme.status, 200);
}

#[tokio::test]
async fn bodyless_lock_counts_custom_dav_tokens() {
    let session = WebdavSession::new(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions {
            locks: DavLockTableOptions {
                new_token: Some(Arc::new(|| "DAV:custom".to_owned())),
                ..DavLockTableOptions::default()
            },
            ..WebdavSessionOptions::default()
        },
    );
    let granted = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/dav-token".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(granted.status, 201);
    assert_eq!(
        granted.headers.get("lock-token").map(String::as_str),
        Some("<DAV:custom>")
    );

    let refresh = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/dav-token".to_owned(),
                headers: [(
                    "if".to_owned(),
                    "(<DAV:custom>) (Not <DAV:other>)".to_owned(),
                )]
                .into_iter()
                .collect(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(refresh.status, 400);
}

#[tokio::test]
async fn a_write_under_two_covering_locks_requires_both_tokens() {
    let session = WebdavSession::new(Arc::new(MemoryFs::empty()), WebdavSessionOptions::default());
    let mkcol = session
        .handle_request(
            WebdavRequestHead {
                method: "MKCOL".to_owned(),
                target: "/collection".to_owned(),
                headers: Default::default(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(mkcol.status, 201);
    let shared_lock = br#"<lockinfo xmlns="DAV:"><lockscope><shared/></lockscope><locktype><write/></locktype></lockinfo>"#;
    let parent_lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/collection".to_owned(),
                headers: Default::default(),
            },
            shared_lock.as_slice(),
        )
        .await;
    assert_eq!(parent_lock.status, 200);
    let parent_token = parent_lock.headers.get("lock-token").expect("parent token");
    let member_lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/collection/member".to_owned(),
                headers: [
                    ("depth".to_owned(), "0".to_owned()),
                    ("if".to_owned(), format!("({parent_token})")),
                ]
                .into_iter()
                .collect(),
            },
            shared_lock.as_slice(),
        )
        .await;
    assert_eq!(member_lock.status, 201);
    let member_token = member_lock.headers.get("lock-token").expect("member token");

    for token in [parent_token, member_token] {
        let response = session
            .handle_request(
                WebdavRequestHead {
                    method: "PUT".to_owned(),
                    target: "/collection/member".to_owned(),
                    headers: [("if".to_owned(), format!("({token})"))]
                        .into_iter()
                        .collect(),
                },
                b"single token".as_slice(),
            )
            .await;
        assert_eq!(response.status, 423);
    }
    let allowed = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/collection/member".to_owned(),
                headers: [("if".to_owned(), format!("({parent_token} {member_token})"))]
                    .into_iter()
                    .collect(),
            },
            b"both tokens".as_slice(),
        )
        .await;
    assert_eq!(allowed.status, 204);
}

#[tokio::test]
async fn depth_zero_parent_lock_protects_member_creation() {
    let session = WebdavSession::new(Arc::new(MemoryFs::empty()), WebdavSessionOptions::default());
    let mkcol = session
        .handle_request(
            WebdavRequestHead {
                method: "MKCOL".to_owned(),
                target: "/members".to_owned(),
                headers: Default::default(),
            },
            b"".as_slice(),
        )
        .await;
    assert_eq!(mkcol.status, 201);
    let lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/members".to_owned(),
                headers: [("depth".to_owned(), "0".to_owned())]
                    .into_iter()
                    .collect(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(lock.status, 200);
    let token = lock.headers.get("lock-token").expect("parent token");

    let blocked = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/members/new".to_owned(),
                headers: Default::default(),
            },
            b"new member".as_slice(),
        )
        .await;
    assert_eq!(blocked.status, 423);

    let allowed = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/members/new".to_owned(),
                headers: [("if".to_owned(), format!("</members> ({token})"))]
                    .into_iter()
                    .collect(),
            },
            b"new member".as_slice(),
        )
        .await;
    assert_eq!(allowed.status, 201);
}

async fn server() -> WebdavServer {
    let fs = Arc::new(MemoryFs::empty());
    let server = create_webdav_server(fs, WebdavServerOptions::default()).expect("loopback bind");
    server.listen().await.expect("listen");
    server
}

struct DurableBarrierFs {
    inner: MemoryFs,
    syncfs_calls: AtomicUsize,
    fail_next_read_open: AtomicBool,
    fail_next_rename: AtomicBool,
    unlinks: AtomicUsize,
    fail_next_syncfs: AtomicBool,
    stall_next_syncfs: AtomicBool,
    syncfs_started: Notify,
    syncfs_released: Notify,
}

impl DurableBarrierFs {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryFs::empty(),
            syncfs_calls: AtomicUsize::new(0),
            fail_next_read_open: AtomicBool::new(false),
            fail_next_rename: AtomicBool::new(false),
            unlinks: AtomicUsize::new(0),
            fail_next_syncfs: AtomicBool::new(false),
            stall_next_syncfs: AtomicBool::new(false),
            syncfs_started: Notify::new(),
            syncfs_released: Notify::new(),
        })
    }

    fn syncfs_calls(&self) -> usize {
        self.syncfs_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl FsDriver for DurableBarrierFs {
    fn capabilities(&self) -> Capabilities {
        let mut capabilities = self.inner.capabilities();
        capabilities.durable_writes = true;
        capabilities
    }

    async fn syncfs(&self) -> FsResult<()> {
        self.syncfs_calls.fetch_add(1, Ordering::SeqCst);
        if self.stall_next_syncfs.swap(false, Ordering::SeqCst) {
            self.syncfs_started.notify_one();
            self.syncfs_released.notified().await;
        }
        if self.fail_next_syncfs.swap(false, Ordering::SeqCst) {
            return Err(FsError::new(ErrorCode::Eio).with_syscall("syncfs"));
        }
        Ok(())
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        self.inner.stat(path).await
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir_bounded(path, max_entries).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        if flags == "r" && self.fail_next_read_open.swap(false, Ordering::SeqCst) {
            return Err(FsError::new(ErrorCode::Eio).with_syscall("open"));
        }
        self.inner.open(path, flags, mode).await
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> FsResult<Option<String>> {
        self.inner.mkdir(path, options).await
    }

    async fn rmdir(&self, path: &str) -> FsResult<()> {
        self.inner.rmdir(path).await
    }

    async fn unlink(&self, path: &str) -> FsResult<()> {
        self.unlinks.fetch_add(1, Ordering::SeqCst);
        self.inner.unlink(path).await
    }

    async fn rename(&self, old_path: &str, new_path: &str) -> FsResult<()> {
        if self.fail_next_rename.swap(false, Ordering::SeqCst) {
            return Err(FsError::new(ErrorCode::Eio).with_syscall("rename"));
        }
        self.inner.rename(old_path, new_path).await
    }

    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> FsResult<()> {
        self.inner.utimes(path, atime_ms, mtime_ms).await
    }
}

#[tokio::test]
async fn failed_copy_source_open_preserves_destination_and_can_be_retried() {
    let driver = DurableBarrierFs::new();
    driver.inner.write_file("/from", b"new").await.unwrap();
    driver.inner.write_file("/to", b"old").await.unwrap();
    let session = WebdavSession::new(driver.clone(), Default::default());
    let request = || WebdavRequestHead {
        method: "COPY".into(),
        target: "/from".into(),
        headers: [("destination".into(), "/to".into())].into(),
    };
    driver.fail_next_read_open.store(true, Ordering::SeqCst);
    assert_eq!(session.handle_request(request(), b"").await.status, 207);
    assert_eq!(driver.unlinks.load(Ordering::SeqCst), 0);
    assert_eq!(driver.inner.read_file("/to").await.unwrap(), b"old");
    assert_eq!(driver.syncfs_calls(), 0);
    assert_eq!(session.handle_request(request(), b"").await.status, 204);
    assert_eq!(driver.inner.read_file("/to").await.unwrap(), b"new");
    assert_eq!(driver.syncfs_calls(), 1);
}

#[tokio::test]
async fn failed_atomic_move_preserves_both_files_and_can_be_retried() {
    let driver = DurableBarrierFs::new();
    driver.inner.write_file("/from", b"new").await.unwrap();
    driver.inner.write_file("/to", b"old").await.unwrap();
    let session = WebdavSession::new(driver.clone(), Default::default());
    let request = || WebdavRequestHead {
        method: "MOVE".into(),
        target: "/from".into(),
        headers: [("destination".into(), "/to".into())].into(),
    };
    driver.fail_next_rename.store(true, Ordering::SeqCst);
    assert_eq!(session.handle_request(request(), b"").await.status, 500);
    assert_eq!(driver.inner.read_file("/from").await.unwrap(), b"new");
    assert_eq!(driver.inner.read_file("/to").await.unwrap(), b"old");
    assert_eq!(driver.syncfs_calls(), 0);
    assert_eq!(session.handle_request(request(), b"").await.status, 204);
    assert!(driver.inner.stat("/from").await.is_err());
    assert_eq!(driver.inner.read_file("/to").await.unwrap(), b"new");
    assert_eq!(driver.syncfs_calls(), 1);
    assert_eq!(driver.unlinks.load(Ordering::SeqCst), 0);
}

struct ShortSourceFs {
    inner: MemoryFs,
}

#[async_trait]
impl FsDriver for ShortSourceFs {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        let mut stats = self.inner.stat(path).await?;
        if path == "/source" {
            stats.size = stats.size.saturating_add(1);
        }
        Ok(stats)
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir_bounded(path, max_entries).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        let handle = self.inner.open(path, flags, mode).await?;
        if path == "/source" {
            return Ok(Arc::new(ShortSourceHandle { inner: handle }));
        }
        Ok(handle)
    }
}

/// Reports one byte more than it can read, so a streamed body ends short.
struct ShortSourceHandle {
    inner: Arc<dyn FileHandle>,
}

#[async_trait]
impl FileHandle for ShortSourceHandle {
    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> FsResult<usize> {
        self.inner.read(buffer, position).await
    }

    async fn write(&self, buffer: &[u8], position: Option<u64>) -> FsResult<usize> {
        self.inner.write(buffer, position).await
    }

    async fn stat(&self) -> FsResult<Stats> {
        let mut stats = self.inner.stat().await?;
        stats.size = stats.size.saturating_add(1);
        Ok(stats)
    }

    async fn truncate(&self, length: u64) -> FsResult<()> {
        self.inner.truncate(length).await
    }

    async fn close(&self) -> FsResult<()> {
        self.inner.close().await
    }
}

struct StalledResponseFs {
    inner: MemoryFs,
    handle: Arc<StalledReadHandle>,
}

struct StalledReadHandle {
    started: Arc<AtomicBool>,
    started_notify: Arc<Notify>,
    released: Arc<Notify>,
    closed: Arc<AtomicBool>,
}

#[async_trait]
impl FileHandle for StalledReadHandle {
    async fn read(&self, _buffer: &mut [u8], _position: Option<u64>) -> FsResult<usize> {
        self.started.store(true, Ordering::SeqCst);
        self.started_notify.notify_waiters();
        self.released.notified().await;
        Ok(0)
    }

    async fn write(&self, buffer: &[u8], _position: Option<u64>) -> FsResult<usize> {
        Ok(buffer.len())
    }

    async fn stat(&self) -> FsResult<Stats> {
        Ok(Stats {
            dev: 0,
            ino: 1,
            mode: mount_rs_core::S_IFREG,
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            size: 1,
            blksize: 1,
            blocks: 1,
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        })
    }

    async fn truncate(&self, _length: u64) -> FsResult<()> {
        Ok(())
    }

    async fn close(&self) -> FsResult<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl FsDriver for StalledResponseFs {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        self.inner.stat(path).await
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir_bounded(path, max_entries).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        if path == "/stalled" && flags == "r" {
            return Ok(Arc::clone(&self.handle) as Arc<dyn FileHandle>);
        }
        self.inner.open(path, flags, mode).await
    }
}

struct StalledWriteFs {
    inner: MemoryFs,
    handle: Arc<StalledWriteHandle>,
}

struct StalledWriteHandle {
    started: Arc<AtomicBool>,
    started_notify: Arc<Notify>,
    released: Arc<Notify>,
    closed: Arc<AtomicBool>,
}

#[async_trait]
impl FileHandle for StalledWriteHandle {
    async fn read(&self, _buffer: &mut [u8], _position: Option<u64>) -> FsResult<usize> {
        Ok(0)
    }

    async fn write(&self, _buffer: &[u8], _position: Option<u64>) -> FsResult<usize> {
        self.started.store(true, Ordering::SeqCst);
        self.started_notify.notify_waiters();
        self.released.notified().await;
        Ok(0)
    }

    async fn stat(&self) -> FsResult<Stats> {
        Ok(Stats {
            dev: 0,
            ino: 2,
            mode: mount_rs_core::S_IFREG,
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            size: 0,
            blksize: 1,
            blocks: 0,
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        })
    }

    async fn truncate(&self, _length: u64) -> FsResult<()> {
        Ok(())
    }

    async fn close(&self) -> FsResult<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl FsDriver for StalledWriteFs {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        self.inner.stat(path).await
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir_bounded(path, max_entries).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        if path == "/stalled-write" && flags == "w" {
            return Ok(Arc::clone(&self.handle) as Arc<dyn FileHandle>);
        }
        self.inner.open(path, flags, mode).await
    }
}

struct FailingChildStatFs {
    inner: MemoryFs,
}

#[async_trait]
impl FsDriver for FailingChildStatFs {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        if path == "/source/member" {
            return Err(FsError::new(ErrorCode::Eio).with_syscall("stat"));
        }
        self.inner.stat(path).await
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir_bounded(path, max_entries).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        self.inner.open(path, flags, mode).await
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> FsResult<Option<String>> {
        self.inner.mkdir(path, options).await
    }
}

struct CleanupStatFaultFs {
    inner: MemoryFs,
    locked_stat_calls: AtomicUsize,
}

impl CleanupStatFaultFs {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryFs::empty(),
            locked_stat_calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl FsDriver for CleanupStatFaultFs {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        let call = if path == "/locked" {
            self.locked_stat_calls.fetch_add(1, Ordering::SeqCst) + 1
        } else {
            0
        };
        if path == "/locked" && call >= 3 {
            return Err(FsError::new(ErrorCode::Eio).with_syscall("stat"));
        }
        self.inner.stat(path).await
    }

    async fn lstat(&self, path: &str) -> FsResult<Stats> {
        self.inner.lstat(path).await
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        self.inner.open(path, flags, mode).await
    }

    async fn unlink(&self, path: &str) -> FsResult<()> {
        self.inner.unlink(path).await
    }
}

struct OverflowBoundedDirectoryFs {
    inner: MemoryFs,
}

#[async_trait]
impl FsDriver for OverflowBoundedDirectoryFs {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    async fn stat(&self, path: &str) -> FsResult<Stats> {
        self.inner.stat(path).await
    }

    async fn readdir(&self, path: &str) -> FsResult<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn readdir_bounded(&self, _path: &str, _max_entries: usize) -> FsResult<Vec<DirEntry>> {
        Err(FsError::new(ErrorCode::Eoverflow).with_syscall("scandir"))
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> FsResult<Arc<dyn FileHandle>> {
        self.inner.open(path, flags, mode).await
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> FsResult<Option<String>> {
        self.inner.mkdir(path, options).await
    }

    async fn rmdir(&self, path: &str) -> FsResult<()> {
        self.inner.rmdir(path).await
    }

    async fn unlink(&self, path: &str) -> FsResult<()> {
        self.inner.unlink(path).await
    }
}

#[tokio::test]
async fn transport_connection_failures_are_reported() {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let notified = Arc::new(Notify::new());
    let callback_reports = Arc::clone(&reports);
    let callback_notified = Arc::clone(&notified);
    let hooks = WebdavServerHooks {
        on_transport_error: Some(Arc::new(move |error| {
            callback_reports
                .lock()
                .expect("WebDAV hook lock")
                .push(error);
            callback_notified.notify_waiters();
        })),
    };
    let server = create_webdav_server_with_hooks(
        Arc::new(MemoryFs::empty()),
        WebdavServerOptions::default(),
        hooks,
    )
    .expect("loopback bind");
    server.listen().await.expect("listen");
    let mut stream = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("connect");
    stream
        .write_all(b"not a valid HTTP request\r\n\r\n")
        .await
        .expect("write malformed request");

    timeout(Duration::from_secs(1), async {
        loop {
            if !reports.lock().expect("WebDAV report lock").is_empty() {
                break;
            }
            notified.notified().await;
        }
    })
    .await
    .expect("transport callback");
    let report = reports.lock().expect("WebDAV report lock")[0].clone();
    assert_eq!(report.kind, WebdavTransportErrorKind::Connection);
    assert!(
        report
            .peer
            .as_deref()
            .is_some_and(|peer| peer.starts_with("127.0.0.1:"))
    );
    server.close().await.expect("close");
}

#[tokio::test]
async fn streamed_response_read_fault_is_reported_as_connection_failure() {
    let inner = MemoryFs::empty();
    inner.write_file("/source", b"source").await.unwrap();
    let reports = Arc::new(Mutex::new(Vec::new()));
    let notified = Arc::new(Notify::new());
    let callback_reports = Arc::clone(&reports);
    let callback_notified = Arc::clone(&notified);
    let hooks = WebdavServerHooks {
        on_transport_error: Some(Arc::new(move |error| {
            callback_reports
                .lock()
                .expect("WebDAV response-fault hook lock")
                .push(error);
            callback_notified.notify_waiters();
        })),
    };
    let server = create_webdav_server_with_hooks(
        Arc::new(ShortSourceFs { inner }),
        WebdavServerOptions {
            session: WebdavSessionOptions {
                read_chunk_bytes: 2,
                ..WebdavSessionOptions::default()
            },
            ..WebdavServerOptions::default()
        },
        hooks,
    )
    .expect("loopback bind");
    server.listen().await.expect("listen");

    let response = reqwest::get(format!("{}/source", server.url()))
        .await
        .expect("response headers");
    assert_eq!(response.status(), 200);
    assert!(
        response.bytes().await.is_err(),
        "short response must fail the body"
    );

    timeout(Duration::from_secs(1), async {
        loop {
            if !reports
                .lock()
                .expect("WebDAV response-fault report lock")
                .is_empty()
            {
                break;
            }
            notified.notified().await;
        }
    })
    .await
    .expect("response read fault callback");
    let report = reports.lock().expect("WebDAV response-fault report lock")[0].clone();
    assert_eq!(report.kind, WebdavTransportErrorKind::Connection);
    assert!(
        report
            .peer
            .as_deref()
            .is_some_and(|peer| peer.starts_with("127.0.0.1:"))
    );
    server.close().await.expect("close");
}

#[tokio::test(flavor = "current_thread")]
async fn immediate_close_after_listen_does_not_lose_shutdown_wakeup() {
    let server = create_webdav_server(
        Arc::new(MemoryFs::empty()),
        WebdavServerOptions {
            drain_timeout: Duration::from_millis(250),
            ..WebdavServerOptions::default()
        },
    )
    .expect("loopback bind");

    server.listen().await.expect("listen");
    timeout(Duration::from_secs(1), server.close())
        .await
        .expect("close did not complete")
        .expect("close");
    assert_eq!(server.connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_listen_calls_share_one_lifecycle() {
    let probe = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("reserve loopback port");
    let port = probe.local_addr().expect("probe address").port();
    drop(probe);

    let server = Arc::new(
        create_webdav_server(
            Arc::new(MemoryFs::empty()),
            WebdavServerOptions {
                port,
                ..WebdavServerOptions::default()
            },
        )
        .expect("loopback bind"),
    );
    let mut calls = Vec::new();
    for _ in 0..16 {
        let server = Arc::clone(&server);
        calls.push(tokio::spawn(async move { server.listen().await }));
    }
    for call in calls {
        call.await.expect("listen task").expect("listen");
    }
    assert_eq!(server.port(), port);
    server.close().await.expect("close");
}

#[tokio::test(flavor = "current_thread")]
async fn close_timeout_keeps_the_server_in_a_draining_state() {
    let server = create_webdav_server(
        Arc::new(MemoryFs::empty()),
        WebdavServerOptions {
            drain_timeout: Duration::from_millis(25),
            ..WebdavServerOptions::default()
        },
    )
    .expect("loopback bind");
    server.listen().await.expect("listen");

    let mut stream = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .expect("connect");
    stream
        .write_all(
            b"PUT /stalled HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\nx",
        )
        .await
        .expect("write partial request");
    timeout(Duration::from_secs(1), async {
        while server.connections() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("server accepted the stalled request");
    timeout(Duration::from_secs(1), async {
        while server.session.stats().requests == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("server began dispatching the stalled request");

    let first_close = server.close().await.expect_err("close should time out");
    assert!(matches!(
        first_close,
        WebdavServerError::Io(error) if error.kind() == std::io::ErrorKind::TimedOut
    ));
    let listen_while_draining = server
        .listen()
        .await
        .expect_err("relisten must not race the timed-out drain");
    assert!(
        listen_while_draining.to_string().contains("closing")
            || listen_while_draining.to_string().contains("draining")
    );

    timeout(Duration::from_secs(1), async {
        while server.connections() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed-out close must force-cancel the stalled connection");

    server
        .close()
        .await
        .expect("a retry after forced cancellation must complete");

    drop(stream);
    assert_eq!(server.connections(), 0);
}

#[tokio::test]
async fn session_errors_are_reported_once_with_the_request_head() {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let callback_reports = Arc::clone(&reports);
    let session = WebdavSession::new_with_hooks(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions::default(),
        WebdavSessionHooks {
            on_error: Some(Arc::new(move |error, head| {
                callback_reports
                    .lock()
                    .expect("WebDAV request hook lock")
                    .push((error.to_string(), head));
            })),
        },
    );
    let unsupported_head = WebdavRequestHead {
        method: "PATCH".to_owned(),
        target: "/unsupported".to_owned(),
        headers: Default::default(),
    };
    let unsupported = session
        .handle_request(unsupported_head.clone(), Vec::<u8>::new())
        .await;
    assert_eq!(unsupported.status, 405);

    let authenticated = WebdavSession::new_with_hooks(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions {
            credentials: Some(mount_rs_webdav::WebdavCredentials {
                username: "user".to_owned(),
                password: "secret".to_owned(),
            }),
            ..WebdavSessionOptions::default()
        },
        WebdavSessionHooks {
            on_error: Some(Arc::new({
                let reports = Arc::clone(&reports);
                move |error, head| {
                    reports
                        .lock()
                        .expect("WebDAV request hook lock")
                        .push((error.to_string(), head));
                }
            })),
        },
    );
    let unauthorized_head = WebdavRequestHead {
        method: "OPTIONS".to_owned(),
        target: "/".to_owned(),
        headers: Default::default(),
    };
    let unauthorized = authenticated
        .handle_request(unauthorized_head.clone(), Vec::<u8>::new())
        .await;
    assert_eq!(unauthorized.status, 401);

    let reports = reports.lock().expect("WebDAV request report lock");
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].1.method, unsupported_head.method);
    assert_eq!(reports[0].1.target, unsupported_head.target);
    assert_eq!(reports[1].1.method, unauthorized_head.method);
    assert_eq!(reports[1].1.target, unauthorized_head.target);
}

#[tokio::test]
async fn durable_mutations_wait_for_and_report_syncfs_barriers() {
    let driver = DurableBarrierFs::new();
    let session = WebdavSession::new(
        Arc::clone(&driver) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    );

    let put = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/durable.txt".to_owned(),
                headers: Default::default(),
            },
            b"durable".as_slice(),
        )
        .await;
    assert_eq!(put.status, 201);
    assert_eq!(driver.syncfs_calls(), 1);

    let mkcol = session
        .handle_request(
            WebdavRequestHead {
                method: "MKCOL".to_owned(),
                target: "/dir".to_owned(),
                headers: Default::default(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(mkcol.status, 201);
    assert_eq!(driver.syncfs_calls(), 2);

    let proppatch = session
        .handle_request(
            WebdavRequestHead {
                method: "PROPPATCH".to_owned(),
                target: "/durable.txt".to_owned(),
                headers: Default::default(),
            },
            br#"<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><D:getlastmodified>Wed, 21 Oct 2015 07:28:00 GMT</D:getlastmodified></D:prop></D:set></D:propertyupdate>"#,
        )
        .await;
    assert_eq!(proppatch.status, 207);
    assert_eq!(driver.syncfs_calls(), 3);

    let copy = session
        .handle_request(
            WebdavRequestHead {
                method: "COPY".to_owned(),
                target: "/durable.txt".to_owned(),
                headers: [("destination".to_owned(), "/dir/copied.txt".to_owned())]
                    .into_iter()
                    .collect(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(copy.status, 201);
    assert_eq!(driver.syncfs_calls(), 4);

    let move_response = session
        .handle_request(
            WebdavRequestHead {
                method: "MOVE".to_owned(),
                target: "/dir/copied.txt".to_owned(),
                headers: [("destination".to_owned(), "/dir/moved.txt".to_owned())]
                    .into_iter()
                    .collect(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(move_response.status, 201);
    assert_eq!(driver.syncfs_calls(), 5);

    let delete_file = session
        .handle_request(
            WebdavRequestHead {
                method: "DELETE".to_owned(),
                target: "/dir/moved.txt".to_owned(),
                headers: Default::default(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(delete_file.status, 204);
    assert_eq!(driver.syncfs_calls(), 6);

    let lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/locked.txt".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(lock.status, 201);
    assert_eq!(driver.syncfs_calls(), 7);
    let lock_token = lock.headers.get("lock-token").cloned().expect("lock token");

    let unlock = session
        .handle_request(
            WebdavRequestHead {
                method: "UNLOCK".to_owned(),
                target: "/locked.txt".to_owned(),
                headers: [("lock-token".to_owned(), lock_token)]
                    .into_iter()
                    .collect(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(unlock.status, 204);
    assert_eq!(driver.syncfs_calls(), 7);

    let delete_dir = session
        .handle_request(
            WebdavRequestHead {
                method: "DELETE".to_owned(),
                target: "/dir".to_owned(),
                headers: Default::default(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(delete_dir.status, 204);
    assert_eq!(driver.syncfs_calls(), 8);

    driver.fail_next_syncfs.store(true, Ordering::SeqCst);
    let failed = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/retry.txt".to_owned(),
                headers: Default::default(),
            },
            b"retry".as_slice(),
        )
        .await;
    assert_eq!(failed.status, 500);
    assert_eq!(driver.syncfs_calls(), 9);

    let retried = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/retry.txt".to_owned(),
                headers: Default::default(),
            },
            b"retry".as_slice(),
        )
        .await;
    assert_eq!(retried.status, 204);
    assert_eq!(driver.syncfs_calls(), 10);
}

struct FailingRequestBody {
    state: FailingRequestBodyState,
}

enum FailingRequestBodyState {
    Prefix,
    Error,
    End,
}

impl FailingRequestBody {
    fn new() -> Self {
        Self {
            state: FailingRequestBodyState::Prefix,
        }
    }
}

impl WebdavRequestBody for FailingRequestBody {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, WebdavError>>> {
        match self.state {
            FailingRequestBodyState::Prefix => {
                self.state = FailingRequestBodyState::Error;
                Poll::Ready(Some(Ok(Bytes::from_static(b"partial"))))
            }
            FailingRequestBodyState::Error => {
                self.state = FailingRequestBodyState::End;
                Poll::Ready(Some(Err(WebdavError::Body(
                    "deliberate WebDAV request stream failure".to_owned(),
                ))))
            }
            FailingRequestBodyState::End => Poll::Ready(None),
        }
    }
}

#[tokio::test]
async fn failed_streaming_put_preserves_the_written_prefix_by_contract() {
    let filesystem: Arc<dyn FsDriver> = Arc::new(MemoryFs::empty());
    let session = WebdavSession::new(Arc::clone(&filesystem), WebdavSessionOptions::default());
    let response = session
        .handle_request_stream(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/streamed-failure.txt".to_owned(),
                headers: Default::default(),
            },
            FailingRequestBody::new(),
        )
        .await;
    assert_eq!(response.status, 500);
    assert_eq!(
        response.headers.get("connection"),
        Some(&"close".to_owned())
    );

    let handle = filesystem
        .open("/streamed-failure.txt", "r", 0)
        .await
        .expect("failed PUT must leave its in-place destination");
    let mut bytes = [0_u8; 7];
    assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), bytes.len());
    assert_eq!(&bytes, b"partial");
    handle.close().await.unwrap();
}

#[tokio::test]
async fn cancelling_streamed_put_closes_file_handle() {
    let started = Arc::new(AtomicBool::new(false));
    let started_notify = Arc::new(Notify::new());
    let closed = Arc::new(AtomicBool::new(false));
    let fs = Arc::new(StalledWriteFs {
        inner: MemoryFs::empty(),
        handle: Arc::new(StalledWriteHandle {
            started: Arc::clone(&started),
            started_notify: Arc::clone(&started_notify),
            released: Arc::new(Notify::new()),
            closed: Arc::clone(&closed),
        }),
    });
    let session = Arc::new(WebdavSession::new(
        Arc::clone(&fs) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    ));
    let task_session = Arc::clone(&session);
    let task = tokio::spawn(async move {
        task_session
            .handle_request_stream(
                WebdavRequestHead {
                    method: "PUT".to_owned(),
                    target: "/stalled-write".to_owned(),
                    headers: Default::default(),
                },
                FailingRequestBody::new(),
            )
            .await
    });

    timeout(Duration::from_secs(1), async {
        while !started.load(Ordering::SeqCst) {
            started_notify.notified().await;
        }
    })
    .await
    .expect("streamed PUT write did not start");

    task.abort();
    match task.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(_) => panic!("cancelled PUT task returned a response"),
    }
    timeout(Duration::from_secs(1), async {
        while !closed.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled streamed PUT did not close its file handle");
}

#[tokio::test]
async fn unread_body_faults_report_once_and_close_the_connection() {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let callback_reports = Arc::clone(&reports);
    let session = WebdavSession::new_with_hooks(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions::default(),
        WebdavSessionHooks {
            on_error: Some(Arc::new(move |error, head| {
                callback_reports
                    .lock()
                    .expect("WebDAV body-drain hook lock")
                    .push((error.to_string(), head));
            })),
        },
    );
    let response = session
        .handle_request_stream(
            WebdavRequestHead {
                method: "OPTIONS".to_owned(),
                target: "*".to_owned(),
                headers: Default::default(),
            },
            FailingRequestBody::new(),
        )
        .await;

    assert_eq!(response.status, 200);
    assert_eq!(
        response.headers.get("connection"),
        Some(&"close".to_owned())
    );
    let reports = reports.lock().expect("WebDAV body-drain reports lock");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1.method, "OPTIONS");
    assert_eq!(reports[0].1.target, "*");
    assert!(
        reports[0]
            .0
            .contains("deliberate WebDAV request stream failure")
    );
}

#[tokio::test]
async fn overwrite_never_removes_a_source_ancestor_or_linked_tree() {
    for verb in ["COPY", "MOVE"] {
        let fs = Arc::new(MemoryFs::empty());
        fs.mkdir("/work", Default::default()).await.unwrap();
        fs.mkdir("/work/src", Default::default()).await.unwrap();
        fs.write_file("/work/src/a", b"source").await.unwrap();
        fs.write_file("/work/sibling", b"other").await.unwrap();
        fs.write_file("/outside", b"outside").await.unwrap();
        fs.symlink("/work/src", "/alias").await.unwrap();
        let session = WebdavSession::new(fs.clone(), Default::default());
        for (from, to) in [
            ("/work/src/a", "/work/src/"),
            ("/work/src", "/work"),
            ("/work/src/a", "/"),
            ("/alias/a", "/work"),
            ("/work/src/a", "/alias/a"),
            ("/outside", "/alias"),
            ("/work", "/alias/inside"),
        ] {
            let response = session
                .handle_request(
                    WebdavRequestHead {
                        method: verb.into(),
                        target: from.into(),
                        headers: [("destination".into(), to.into())].into(),
                    },
                    b"",
                )
                .await;
            assert_eq!(response.status, 403, "{verb} {from} to {to}");
            assert_eq!(fs.read_file("/work/src/a").await.unwrap(), b"source");
            assert_eq!(fs.read_file("/work/sibling").await.unwrap(), b"other");
            assert_eq!(fs.read_file("/outside").await.unwrap(), b"outside");
            assert_eq!(fs.readlink("/alias").await.unwrap(), "/work/src");
        }
        // A common string prefix alone does not make a path an ancestor.
        fs.write_file("/work/src-old", b"new").await.unwrap();
        let response = session
            .handle_request(
                WebdavRequestHead {
                    method: verb.into(),
                    target: "/work/src-old".into(),
                    headers: [("destination".into(), "/work/src".into())].into(),
                },
                b"",
            )
            .await;
        assert_eq!(response.status, 204);
        assert_eq!(fs.read_file("/work/src").await.unwrap(), b"new");
        assert_eq!(fs.read_file("/work/sibling").await.unwrap(), b"other");
    }
}

#[tokio::test]
async fn copy_reports_premature_source_eof_in_multistatus() {
    let driver = Arc::new(ShortSourceFs {
        inner: MemoryFs::empty(),
    });
    let session = WebdavSession::new(
        Arc::clone(&driver) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    );
    let created = session
        .handle_request(
            WebdavRequestHead {
                method: "PUT".to_owned(),
                target: "/source".to_owned(),
                headers: Default::default(),
            },
            b"source".as_slice(),
        )
        .await;
    assert_eq!(created.status, 201);

    let copied = session
        .handle_request(
            WebdavRequestHead {
                method: "COPY".to_owned(),
                target: "/source".to_owned(),
                headers: [("destination".to_owned(), "/copy".to_owned())]
                    .into_iter()
                    .collect(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(copied.status, 207);
    let document = copied
        .body
        .expect("COPY failure should return a multistatus body")
        .into_bytes()
        .await
        .expect("multistatus body");
    assert!(String::from_utf8_lossy(&document).contains("HTTP/1.1 500 Internal Server Error"));
    assert_eq!(driver.inner.stat("/copy").await.unwrap().size, 6);
}

#[tokio::test]
async fn copy_reports_child_stat_failures_in_multistatus() {
    let inner = MemoryFs::empty();
    inner
        .mkdir("/source", MkdirOptions::default())
        .await
        .unwrap();
    inner.write_file("/source/member", b"member").await.unwrap();
    let driver = Arc::new(FailingChildStatFs { inner });
    let session = WebdavSession::new(
        Arc::clone(&driver) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    );

    let copied = session
        .handle_request(
            WebdavRequestHead {
                method: "COPY".to_owned(),
                target: "/source".to_owned(),
                headers: [("destination".to_owned(), "/copy".to_owned())]
                    .into_iter()
                    .collect(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(copied.status, 207);
    let document = copied
        .body
        .expect("COPY failure should return a multistatus body")
        .into_bytes()
        .await
        .expect("multistatus body");
    let document = String::from_utf8_lossy(&document);
    assert!(document.contains("/source/member"));
    assert!(document.contains("HTTP/1.1 500 Internal Server Error"));
}

#[tokio::test]
async fn depth_one_propfind_fails_closed_when_bounded_listing_overflows() {
    let session = WebdavSession::new(
        Arc::new(OverflowBoundedDirectoryFs {
            inner: MemoryFs::empty(),
        }),
        WebdavSessionOptions::default(),
    );
    let response = session
        .handle_request(
            WebdavRequestHead {
                method: "PROPFIND".to_owned(),
                target: "/".to_owned(),
                headers: [("depth".to_owned(), "1".to_owned())].into_iter().collect(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(response.status, 413);
    assert_eq!(
        response.headers.get("connection"),
        Some(&"close".to_owned())
    );
}

#[tokio::test]
async fn recursive_mutations_fail_closed_when_bounded_listing_overflows() {
    let inner = MemoryFs::empty();
    inner.mkdir("/tree", MkdirOptions::default()).await.unwrap();
    inner.write_file("/tree/member", b"member").await.unwrap();
    let driver = Arc::new(OverflowBoundedDirectoryFs { inner });
    let session = WebdavSession::new(
        Arc::clone(&driver) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    );

    let copied = session
        .handle_request(
            WebdavRequestHead {
                method: "COPY".to_owned(),
                target: "/tree".to_owned(),
                headers: [("destination".to_owned(), "/copy".to_owned())]
                    .into_iter()
                    .collect(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(copied.status, 207);
    let copied_document = copied
        .body
        .expect("COPY overflow should return a multistatus body")
        .into_bytes()
        .await
        .expect("COPY multistatus body");
    let copied_document = String::from_utf8_lossy(&copied_document);
    assert!(copied_document.contains("/tree"));
    assert!(
        copied_document.contains("HTTP/1.1 500 Internal Server Error"),
        "COPY response: {copied_document}"
    );
    assert!(driver.inner.stat("/copy").await.unwrap().is_directory());

    let deleted = session
        .handle_request(
            WebdavRequestHead {
                method: "DELETE".to_owned(),
                target: "/tree".to_owned(),
                headers: Default::default(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(deleted.status, 207);
    let deleted_document = deleted
        .body
        .expect("DELETE overflow should return a multistatus body")
        .into_bytes()
        .await
        .expect("DELETE multistatus body");
    let deleted_document = String::from_utf8_lossy(&deleted_document);
    assert!(deleted_document.contains("/tree"));
    assert!(deleted_document.contains("HTTP/1.1 500 Internal Server Error"));
    assert!(driver.inner.stat("/tree").await.unwrap().is_directory());
}

#[tokio::test]
async fn injected_session_clock_controls_lock_expiry_deterministically() {
    let now = Arc::new(AtomicI64::new(1_000));
    let clock = Arc::clone(&now);
    let options = WebdavSessionOptions {
        now: Some(Arc::new(move || clock.load(Ordering::SeqCst))),
        locks: mount_rs_webdav::DavLockTableOptions {
            default_timeout_seconds: 1,
            max_timeout_seconds: 1,
            ..mount_rs_webdav::DavLockTableOptions::default()
        },
        ..WebdavSessionOptions::default()
    };

    let session = WebdavSession::new(Arc::new(MemoryFs::empty()), options);
    let lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/clocked".to_owned(),
                headers: [("timeout".to_owned(), "Second-1".to_owned())]
                    .into_iter()
                    .collect(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#
                .to_vec(),
        )
        .await;

    assert_eq!(lock.status, 201);
    assert_eq!(session.lock_count(), 1);
    assert_eq!(session.lock_records()[0].expires_at, 2_000);

    now.store(1_999, Ordering::SeqCst);
    assert_eq!(session.lock_count(), 1);
    now.store(2_000, Ordering::SeqCst);
    assert_eq!(session.lock_count(), 0);
    assert!(session.lock_records().is_empty());
}

#[tokio::test]
async fn zero_lock_timeout_maximum_does_not_panic_finite_requests() {
    let now = Arc::new(AtomicI64::new(10_000));
    let clock = Arc::clone(&now);
    let options = WebdavSessionOptions {
        now: Some(Arc::new(move || clock.load(Ordering::SeqCst))),
        locks: mount_rs_webdav::DavLockTableOptions {
            default_timeout_seconds: 5,
            max_timeout_seconds: 0,
            ..mount_rs_webdav::DavLockTableOptions::default()
        },
        ..WebdavSessionOptions::default()
    };
    let session = WebdavSession::new(Arc::new(MemoryFs::empty()), options);

    let response = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/zero-max-timeout".to_owned(),
                headers: [("timeout".to_owned(), "Second-30".to_owned())]
                    .into_iter()
                    .collect(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#
                .to_vec(),
        )
        .await;

    assert_eq!(response.status, 201);
    assert!(
        response
            .body
            .expect("finite timeout lock response body")
            .into_bytes()
            .await
            .expect("lock response bytes")
            .windows(b"Second-1".len())
            .any(|window| window == b"Second-1")
    );
    assert_eq!(session.lock_records()[0].timeout_seconds, 1);
}

async fn read_http_response(stream: &mut TcpStream) -> (u16, Vec<u8>) {
    let mut response = Vec::new();
    let (header_end, content_length) = loop {
        let mut chunk = [0_u8; 1024];
        let count = stream.read(&mut chunk).await.unwrap();
        assert_ne!(count, 0, "connection ended before the HTTP response");
        response.extend_from_slice(&chunk[..count]);
        let Some(header_end) = response.windows(4).position(|window| window == b"\r\n\r\n") else {
            continue;
        };
        let headers = String::from_utf8_lossy(&response[..header_end]);
        let content_length = headers
            .lines()
            .find_map(|line| {
                line.strip_prefix("content-length:")
                    .or_else(|| line.strip_prefix("Content-Length:"))
                    .and_then(|value| value.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        break (header_end, content_length);
    };
    let body_start = header_end + 4;
    while response.len() < body_start + content_length {
        let mut chunk = [0_u8; 1024];
        let count = stream.read(&mut chunk).await.unwrap();
        assert_ne!(count, 0, "connection ended before the HTTP body");
        response.extend_from_slice(&chunk[..count]);
    }
    let status = String::from_utf8_lossy(&response[..header_end])
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .expect("HTTP status line");
    (
        status,
        response[body_start..body_start + content_length].to_vec(),
    )
}

#[tokio::test]
async fn protocol_fixtures_match_mountx_path_and_header_rules() {
    assert_eq!(parse_target_path("/a%20b/c%C3%A9").unwrap(), "/a b/cé");
    assert_eq!(parse_target_path("/a?ignored=yes").unwrap(), "/a");
    assert_eq!(parse_target_path("/a/../../b").unwrap(), "/b");
    assert_eq!(href_of("/a b/c", false), "/a%20b/c");
    assert_eq!(href_of("/a?b", false), "/a%3Fb");
    assert_eq!(href_of("/a#b", false), "/a%23b");
    assert_eq!(href_of("/a%b", false), "/a%25b");
    assert_eq!(href_of("/a;b&c", false), "/a%3Bb%26c");
    assert_eq!(href_of("/dir", true), "/dir/");

    for target in ["/a%", "/a%zz", "/a%C3%28", "/a%00b", "relative"] {
        assert_eq!(
            parse_target_path(target).unwrap_err().status,
            400,
            "target {target}"
        );
    }
    assert_eq!(parse_depth(None, Depth::Infinity), Some(Depth::Infinity));
    assert_eq!(parse_depth(Some("0"), Depth::One), Some(Depth::Zero));
    assert_eq!(parse_depth(Some("1"), Depth::Zero), Some(Depth::One));
    assert_eq!(
        parse_depth(Some("Infinity"), Depth::Zero),
        Some(Depth::Infinity)
    );
    assert_eq!(parse_depth(Some("2"), Depth::Zero), None);
    assert_eq!(
        parse_range(Some("bytes=99-not-a-number"), 4),
        RangeSpec::Full
    );
    assert_eq!(
        parse_range(Some("bytes=99-101"), 4),
        RangeSpec::Unsatisfiable
    );
    assert_eq!(
        parse_range(Some("bytes=0-1,3-4"), 6),
        RangeSpec::Full,
        "mountx ignores multi-range requests rather than emitting multipart/byteranges"
    );
    assert_eq!(parse_overwrite(None), Some(true));
    assert_eq!(parse_overwrite(Some("f")), Some(false));
    assert_eq!(parse_overwrite(Some("yes")), None);
    assert_eq!(
        parse_destination(
            Some("http://dav.example:8080/a%20b"),
            Some("dav.example:8080")
        )
        .unwrap(),
        "/a b"
    );
    assert_eq!(
        parse_destination(Some("http://[::1]:8080/a%20b"), Some("[::1]:8080")).unwrap(),
        "/a b"
    );
    assert_eq!(
        parse_destination(Some("http://[::1]/a"), Some("[::1]")).unwrap(),
        "/a"
    );
    assert_eq!(
        parse_destination(Some("/a/b"), Some("dav.example")).unwrap(),
        "/a/b"
    );
    assert_eq!(
        parse_destination(Some("http://elsewhere/a"), Some("dav.example"))
            .unwrap_err()
            .status,
        502
    );
    let tagged = parse_if(
        "<http://[::1]:8080/a> (<urn:uuid:token>)",
        Some("[::1]:8080"),
    )
    .expect("IPv6 tagged If resource");
    assert_eq!(tagged[0].resource.as_deref(), Some("/a"));
    assert!(!tagged[0].foreign);

    let too_large = collect_body(b"12345", 4).unwrap_err();
    assert_eq!(status_of_error(&too_large), 413);
    assert_eq!(
        parse_lock_token(Some("<urn:uuid:token>")),
        Some("urn:uuid:token".to_owned())
    );
    assert_eq!(
        parse_lock_token(Some(" <urn:uuid:é> ")),
        Some("urn:uuid:é".to_owned())
    );
    assert_eq!(parse_lock_token(Some("<a><b>")), None);
    let mut xml = mount_rs_webdav::XmlNode::new("x");
    xml.ns = "urn:test\r\u{1}".to_owned();
    xml.text = "a\r\u{1}&<'\"".to_owned();
    assert_eq!(
        xml_document(&xml),
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><x xmlns=\"urn:test&#13;�\">a&#13;�&amp;&lt;&apos;&quot;</x>"
    );
    let lock_info = parse_lock_info(
        br#"<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype><D:owner><Z:name xmlns:Z="urn:test">A&amp;B&#x21;</Z:name></D:owner></D:lockinfo>"#,
        256 * 1024,
    )
    .expect("valid lockinfo")
    .expect("lockinfo body");
    assert_eq!(
        lock_info.owner.expect("lock owner").children[0].text,
        "A&B!"
    );
    assert_eq!(
        parse_xml(br#"<x>&quot;&apos;&#65;&#x42;</x>"#, 256)
            .unwrap()
            .text,
        "\"'AB"
    );
    assert_eq!(
        parse_xml(br#"<x>&unknown;</x>"#, 256).unwrap_err().status,
        400
    );

    let mut nested = String::new();
    for _ in 0..33 {
        nested.push_str("<x>");
    }
    for _ in 0..33 {
        nested.push_str("</x>");
    }
    assert_eq!(
        parse_xml(nested.as_bytes(), 256 * 1024).unwrap_err().status,
        400
    );
}

/// One start tag carrying `count` attributes, each rendered by `attribute`,
/// inside an otherwise valid PROPFIND body that fits the default XML budget.
fn propfind_with_attribute_flood(count: usize, attribute: impl Fn(usize) -> String) -> String {
    let mut body = String::from("<D:propfind xmlns:D=\"DAV:\"");
    for index in 0..count {
        body.push(' ');
        body.push_str(&attribute(index));
    }
    body.push_str("><D:allprop/></D:propfind>");
    assert!(
        body.len() <= mount_rs_webdav::MAX_XML_BYTES,
        "the flood must fit the default XML byte budget to reach the parser"
    );
    body
}

#[test]
fn xml_parser_rejects_attribute_floods_on_one_element_quickly() {
    // RUSTSEC-2026-0194: quick-xml before 0.41 compared every attribute name
    // on a start tag with every earlier one, so a single tag inside the
    // 256 KiB budget cost seconds of CPU. The parser now refuses the tag
    // after a small, fixed number of attributes.
    let floods = [
        (
            "distinct attributes",
            propfind_with_attribute_flood(20_000, |index| format!("a{index}=\"\"")),
        ),
        (
            "namespace declarations",
            propfind_with_attribute_flood(15_000, |index| format!("xmlns:p{index}=\"u\"")),
        ),
    ];
    for (label, body) in floods {
        let started = std::time::Instant::now();
        let fault = parse_xml(body.as_bytes(), mount_rs_webdav::MAX_XML_BYTES)
            .expect_err("an attribute flood must be refused");
        let elapsed = started.elapsed();
        assert_eq!(fault.status, 400, "{label}");
        assert!(
            elapsed < Duration::from_secs(1),
            "{label}: the refusal took {elapsed:?}"
        );
    }

    // A repeated attribute name stays a malformed-XML refusal.
    let duplicates = propfind_with_attribute_flood(20_000, |_| "a=\"\"".to_owned());
    assert_eq!(
        parse_xml(duplicates.as_bytes(), mount_rs_webdav::MAX_XML_BYTES)
            .unwrap_err()
            .status,
        400
    );
}

#[test]
fn xml_parser_accepts_the_attribute_limit_and_refuses_one_more() {
    // The namespace declaration on the root counts toward the limit.
    let at_limit =
        propfind_with_attribute_flood(mount_rs_webdav::MAX_XML_ATTRIBUTES - 1, |index| {
            format!("xmlns:p{index}=\"urn:p{index}\"")
        });
    let root = parse_xml(at_limit.as_bytes(), mount_rs_webdav::MAX_XML_BYTES)
        .expect("a tag at the attribute limit is accepted");
    assert_eq!((root.ns.as_str(), root.name.as_str()), (DAV_NS, "propfind"));

    let over_limit = propfind_with_attribute_flood(mount_rs_webdav::MAX_XML_ATTRIBUTES, |index| {
        format!("xmlns:p{index}=\"urn:p{index}\"")
    });
    let fault = parse_xml(over_limit.as_bytes(), mount_rs_webdav::MAX_XML_BYTES)
        .expect_err("one attribute over the limit is refused");
    assert_eq!(fault.status, 400);
    assert!(fault.message.contains("too many attributes"), "{fault:?}");

    // The limit is per element, not per document.
    let mut spread = String::from("<D:propfind xmlns:D=\"DAV:\"><D:prop>");
    for index in 0..200 {
        spread.push_str(&format!("<Z:p{index} xmlns:Z=\"urn:z\" a=\"1\" b=\"2\"/>"));
    }
    spread.push_str("</D:prop></D:propfind>");
    let root = parse_xml(spread.as_bytes(), mount_rs_webdav::MAX_XML_BYTES)
        .expect("many elements with few attributes each are accepted");
    assert_eq!(root.children[0].children.len(), 200);
}

#[test]
fn xml_parser_rejects_raw_invalid_characters() {
    assert_eq!(
        parse_xml(b"<x>\0</x>", 256).unwrap_err().status,
        400,
        "raw XML controls must not survive into the parsed tree"
    );
}

#[test]
fn if_parser_rejects_non_ascii_grammar_without_panicking() {
    let result = std::panic::catch_unwind(|| parse_if("(éé)", None));
    assert!(
        result.is_ok(),
        "invalid UTF-8 boundary must not panic the parser"
    );
    assert_eq!(result.expect("parser did not panic"), None);
}

#[test]
fn http_date_parser_accepts_rfc9110_wire_forms() {
    let expected = Some(784_111_777_000);
    for value in [
        "Sun, 06 Nov 1994 08:49:37 GMT",
        "Sunday, 06-Nov-94 08:49:37 GMT",
        "Sun Nov  6 08:49:37 1994",
    ] {
        assert_eq!(parse_http_date_ms(value), expected, "date form: {value}");
    }
    assert_eq!(
        parse_http_date_ms("Sun, 06 Nov 1994 08:49:60 GMT"),
        Some(784_111_799_000),
        "RFC 9110 leap seconds are read as the preceding second"
    );
    assert_eq!(
        parse_http_date_ms("Sun, 06 Nov 1994 08:60:60 GMT"),
        None,
        "an invalid minute must not be normalized as a leap second"
    );
}

#[test]
fn conditional_etags_preserve_invalid_weak_marker_spacing() {
    let stats = Stats {
        dev: 0,
        ino: 1,
        mode: mount_rs_core::S_IFREG,
        nlink: 1,
        uid: 0,
        gid: 0,
        rdev: 0,
        size: 1,
        blksize: 1,
        blocks: 1,
        atime_ms: 0,
        mtime_ms: 0,
        ctime_ms: 0,
        birthtime_ms: 0,
    };
    let etag = resource_etag(&stats);
    let mut headers = BTreeMap::from([(String::from("if-none-match"), format!("W/ {etag}"))]);
    assert_eq!(
        evaluate_conditionals(&headers, Some(&stats), "GET").status,
        200,
        "the pinned parser does not ignore whitespace between W/ and the quoted tag"
    );

    headers.insert(String::from("if-none-match"), format!(" W/{etag} "));
    assert_eq!(
        evaluate_conditionals(&headers, Some(&stats), "GET").status,
        304,
        "optional whitespace around a valid list member remains accepted"
    );
}

#[tokio::test]
async fn http_round_trip_covers_class_one_methods_and_properties() {
    let server = server().await;
    let client = reqwest::Client::new();
    let base = server.url();

    let options = client
        .request(method("OPTIONS"), format!("{base}/"))
        .send()
        .await
        .unwrap();
    assert_eq!(options.status(), 200);
    assert_eq!(options.headers()["dav"], "1, 2, 3");
    assert!(
        options.headers()["allow"]
            .to_str()
            .unwrap()
            .contains("PROPFIND")
    );

    let response = client
        .request(method("MKCOL"), format!("{base}/notes"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);

    let response = client
        .put(format!("{base}/notes/a%20b.txt"))
        .body("the body")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    assert!(
        response.headers()["etag"]
            .to_str()
            .unwrap()
            .starts_with('"')
    );

    let propfind = client
        .request(method("PROPFIND"), format!("{base}/notes"))
        .header("Depth", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(propfind.status(), 207);
    assert_eq!(
        propfind.headers()["content-type"],
        "application/xml; charset=\"utf-8\""
    );
    let listing = propfind.text().await.unwrap();
    assert!(listing.contains("<href>/notes/</href>"));
    assert!(listing.contains("<href>/notes/a%20b.txt</href>"));
    assert!(listing.contains("<getetag>"));

    let get = client
        .get(format!("{base}/notes/a%20b.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(get.status(), 200);
    assert_eq!(get.text().await.unwrap(), "the body");

    let head = client
        .head(format!("{base}/notes/a%20b.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), 200);
    assert_eq!(head.headers()["content-length"], "8");
    assert!(head.bytes().await.unwrap().is_empty());

    let copy = client
        .request(method("COPY"), format!("{base}/notes/a%20b.txt"))
        .header("Destination", format!("{base}/notes/copied.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(copy.status(), 201);
    assert_eq!(
        client
            .get(format!("{base}/notes/copied.txt"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "the body"
    );

    let move_response = client
        .request(method("MOVE"), format!("{base}/notes/copied.txt"))
        .header("Destination", format!("{base}/notes/renamed.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(move_response.status(), 201);

    let delete = client.delete(format!("{base}/notes")).send().await.unwrap();
    assert_eq!(delete.status(), 204);
    assert_eq!(
        client
            .get(format!("{base}/notes/renamed.txt"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn unsupported_dead_props_extended_mkcol_and_multi_range_match_mountx() {
    let server = server().await;
    let client = reqwest::Client::new();
    let base = server.url();

    let created = client
        .put(format!("{base}/resource"))
        .body("abcdef")
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);

    let unknown_propfind = client
        .request(method("PROPFIND"), format!("{base}/resource"))
        .header("Depth", "0")
        .body(
            r#"<D:propfind xmlns:D="DAV:" xmlns:Z="urn:example"><D:prop><Z:dead/></D:prop></D:propfind>"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(unknown_propfind.status(), 207);
    let unknown_body = unknown_propfind.text().await.unwrap();
    assert!(unknown_body.contains("HTTP/1.1 404 Not Found"));
    assert!(unknown_body.contains(r#"<dead xmlns="urn:example"></dead>"#));

    let dead_patch = client
        .request(method("PROPPATCH"), format!("{base}/resource"))
        .body(
            r#"<D:propertyupdate xmlns:D="DAV:" xmlns:Z="urn:example"><D:set><D:prop><Z:dead>value</Z:dead></D:prop></D:set></D:propertyupdate>"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(dead_patch.status(), 207);
    let dead_body = dead_patch.text().await.unwrap();
    assert!(dead_body.contains("HTTP/1.1 403 Forbidden"));
    assert!(dead_body.contains("cannot-modify-protected-property"));
    assert!(dead_body.contains(r#"<dead xmlns="urn:example"></dead>"#));

    let still_unknown = client
        .request(method("PROPFIND"), format!("{base}/resource"))
        .header("Depth", "0")
        .body(
            r#"<D:propfind xmlns:D="DAV:" xmlns:Z="urn:example"><D:prop><Z:dead/></D:prop></D:propfind>"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(still_unknown.status(), 207);
    assert!(
        still_unknown
            .text()
            .await
            .unwrap()
            .contains("HTTP/1.1 404 Not Found")
    );

    let extended_mkcol = client
        .request(method("MKCOL"), format!("{base}/extended"))
        .body(r#"<D:mkcol xmlns:D="DAV:"><D:set/></D:mkcol>"#)
        .send()
        .await
        .unwrap();
    assert_eq!(extended_mkcol.status(), 415);
    assert_eq!(
        client
            .get(format!("{base}/extended"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    let multi_range = client
        .get(format!("{base}/resource"))
        .header("Range", "bytes=0-1,3-4")
        .send()
        .await
        .unwrap();
    assert_eq!(multi_range.status(), 200);
    assert!(multi_range.headers().get("content-range").is_none());
    assert_eq!(multi_range.text().await.unwrap(), "abcdef");

    server.close().await.unwrap();
}

#[tokio::test]
async fn ranges_conditionals_auth_and_request_limits_are_real_http() {
    let fs = Arc::new(MemoryFs::empty());
    let options = WebdavServerOptions {
        max_request_bytes: 4,
        session: WebdavSessionOptions {
            max_body_bytes: Some(4),
            ..WebdavSessionOptions::default()
        },
        ..WebdavServerOptions::default()
    };
    let server = create_webdav_server(fs, options).unwrap();
    server.listen().await.unwrap();
    let client = reqwest::Client::new();
    let base = server.url();

    let oversized = client
        .put(format!("{base}/too-large"))
        .body("12345")
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), 413);

    let created = client
        .put(format!("{base}/range"))
        .body("abcd")
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let etag = created.headers()["etag"].to_str().unwrap().to_owned();
    let partial = client
        .get(format!("{base}/range"))
        .header("Range", "bytes=1-2")
        .send()
        .await
        .unwrap();
    assert_eq!(partial.status(), 206);
    assert_eq!(partial.headers()["content-range"], "bytes 1-2/4");
    assert_eq!(partial.text().await.unwrap(), "bc");

    let not_modified = client
        .get(format!("{base}/range"))
        .header("If-None-Match", etag)
        .send()
        .await
        .unwrap();
    assert_eq!(not_modified.status(), 304);
    assert!(not_modified.bytes().await.unwrap().is_empty());

    let current = client.get(format!("{base}/range")).send().await.unwrap();
    let current_etag = current.headers()["etag"].to_str().unwrap().to_owned();
    assert_eq!(
        client
            .get(format!("{base}/range"))
            .header("If-Match", &current_etag)
            .header("If-Unmodified-Since", "Thu, 01 Jan 1970 00:00:00 GMT")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        client
            .get(format!("{base}/range"))
            .header("If-None-Match", "\"not-the-current-etag\"")
            .header("If-Modified-Since", "Sun, 06 Nov 2094 08:49:37 GMT")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    server.close().await.unwrap();
}

#[tokio::test]
async fn declared_length_limit_reports_session_error_and_stats() {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let callback_reports = Arc::clone(&reports);
    let server = create_webdav_server_with_session_hooks(
        Arc::new(MemoryFs::empty()),
        WebdavServerOptions {
            max_request_bytes: 4,
            ..WebdavServerOptions::default()
        },
        WebdavServerHooks::default(),
        WebdavSessionHooks {
            on_error: Some(Arc::new(move |error, head| {
                callback_reports
                    .lock()
                    .expect("WebDAV declared-length report lock")
                    .push((error, head));
            })),
        },
    )
    .unwrap();
    server.listen().await.unwrap();

    let response = reqwest::Client::new()
        .put(format!("{}/declared-too-large", server.url()))
        .body("12345")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    assert!(response.headers().contains_key("connection"));

    {
        let reports = reports.lock().expect("WebDAV declared-length reports");
        assert_eq!(reports.len(), 1);
        assert!(matches!(
            &reports[0].0,
            WebdavError::Fault(fault) if fault.status == 413
        ));
        assert_eq!(reports[0].1.method, "PUT");
        assert_eq!(reports[0].1.target, "/declared-too-large");
    }

    let stats = server.session.stats();
    assert_eq!(stats.requests, 1);
    assert_eq!(stats.replies, 1);
    assert_eq!(stats.errors, 1);
    assert_eq!(stats.methods.get("PUT"), Some(&1));

    server.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_if_headers_are_preserved_at_the_http_boundary() {
    let server = server().await;
    let client = reqwest::Client::new();
    assert_eq!(
        client
            .put(format!("{}/if", server.url()))
            .body("body")
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    let mut stream = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .unwrap();
    stream
        .write_all(
            b"GET /if HTTP/1.1\r\nHost: 127.0.0.1\r\nIf: (Not <urn:uuid:missing>)\r\nIf: (<urn:uuid:missing>)\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
    let (status, body) = read_http_response(&mut stream).await;
    assert_eq!(status, 200);
    assert_eq!(body, b"body");

    server.close().await.unwrap();
}

#[tokio::test]
async fn basic_auth_is_required_when_configured() {
    let fs = Arc::new(MemoryFs::empty());
    let options = WebdavServerOptions::default().with_credentials("ada", "secret");
    let server = create_webdav_server(fs, options).unwrap();
    server.listen().await.unwrap();
    let client = reqwest::Client::new();
    let url = format!("{}/", server.url());

    let unauthorized = client
        .request(method("OPTIONS"), &url)
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), 401);
    assert!(
        unauthorized.headers()["www-authenticate"]
            .to_str()
            .unwrap()
            .starts_with("Basic realm=")
    );

    let missing_separator = client
        .request(method("OPTIONS"), &url)
        .header("authorization", "BasicYWRhOnNlY3JldA==")
        .send()
        .await
        .unwrap();
    assert_eq!(missing_separator.status(), 401);

    let authorized = client
        .request(method("OPTIONS"), url)
        .basic_auth("ada", Some("secret"))
        .send()
        .await
        .unwrap();
    assert_eq!(authorized.status(), 200);
    server.close().await.unwrap();
}

#[tokio::test]
async fn locks_and_proppatch_use_rfc_statuses_and_multistatus() {
    let server = server().await;
    let client = reqwest::Client::new();
    let base = server.url();
    let lock_body = r#"<?xml version="1.0" encoding="UTF-8"?>
        <lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope>
        <locktype><write/></locktype><owner><href>tester</href></owner></lockinfo>"#;
    let lock = client
        .request(method("LOCK"), format!("{base}/locked"))
        .header("Timeout", "Second-600")
        .body(lock_body)
        .send()
        .await
        .unwrap();
    assert_eq!(lock.status(), 201);
    let token = lock.headers()["lock-token"].to_str().unwrap().to_owned();

    let blocked = client
        .put(format!("{base}/locked"))
        .body("blocked")
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), 423);

    let allowed = client
        .put(format!("{base}/locked"))
        .header("If", format!("({token})"))
        .body("allowed")
        .send()
        .await
        .unwrap();
    assert_eq!(allowed.status(), 204);

    let patch = client
        .request(method("PROPPATCH"), format!("{base}/locked"))
        .header("If", format!("({token})"))
        .body(
            r#"<propertyupdate xmlns="DAV:"><set><prop><getdisplayname>new</getdisplayname></prop></set></propertyupdate>"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(patch.status(), 207);
    let patch_body = patch.text().await.unwrap();
    assert!(patch_body.contains("403"));
    assert!(patch_body.contains("cannot-modify-protected-property"));

    let unlock = client
        .request(method("UNLOCK"), format!("{base}/locked"))
        .header("Lock-Token", token)
        .send()
        .await
        .unwrap();
    assert_eq!(unlock.status(), 204);
    server.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_writes_without_a_submitted_lock_token_are_rejected() {
    let session = WebdavSession::new(Arc::new(MemoryFs::empty()), WebdavSessionOptions::default());
    let lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/concurrent-locked".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#,
        )
        .await;
    assert_eq!(lock.status, 201);

    let first = WebdavRequestHead {
        method: "PUT".to_owned(),
        target: "/concurrent-locked".to_owned(),
        headers: Default::default(),
    };
    let second = first.clone();
    let (first_response, second_response) = tokio::join!(
        session.handle_request(first, b"first".as_slice()),
        session.handle_request(second, b"second".as_slice()),
    );
    assert_eq!(first_response.status, 423);
    assert_eq!(second_response.status, 423);
    assert_eq!(session.lock_count(), 1);
}

#[tokio::test]
async fn recursive_delete_honors_submitted_member_lock_tokens() {
    let server = server().await;
    let client = reqwest::Client::new();
    let base = server.url();
    assert_eq!(
        client
            .request(method("MKCOL"), format!("{base}/tree"))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    assert_eq!(
        client
            .put(format!("{base}/tree/member"))
            .body("x")
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    let lock_body = r#"<lockinfo xmlns="DAV:"><lockscope><shared/></lockscope><locktype><write/></locktype></lockinfo>"#;
    let lock = client
        .request(method("LOCK"), format!("{base}/tree/member"))
        .body(lock_body)
        .send()
        .await
        .unwrap();
    assert_eq!(lock.status(), 200);
    let token = lock.headers()["lock-token"].to_str().unwrap().to_owned();

    let blocked = client.delete(format!("{base}/tree")).send().await.unwrap();
    assert_eq!(blocked.status(), 207);
    assert!(blocked.text().await.unwrap().contains("423"));

    let allowed = client
        .delete(format!("{base}/tree"))
        .header("If", format!("</tree/member> ({token})"))
        .send()
        .await
        .unwrap();
    assert_eq!(allowed.status(), 204);
    server.close().await.unwrap();
}

#[tokio::test]
async fn lock_cleanup_retains_lock_when_provider_stat_fails() {
    let driver = CleanupStatFaultFs::new();
    let session = WebdavSession::new(
        Arc::clone(&driver) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    );
    let lock = session
        .handle_request(
            WebdavRequestHead {
                method: "LOCK".to_owned(),
                target: "/locked".to_owned(),
                headers: Default::default(),
            },
            br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#
                .to_vec(),
        )
        .await;
    assert_eq!(lock.status, 201);
    let token = lock.headers.get("lock-token").cloned().expect("lock token");

    let deleted = session
        .handle_request(
            WebdavRequestHead {
                method: "DELETE".to_owned(),
                target: "/locked".to_owned(),
                headers: [("if".to_owned(), format!("({token})"))]
                    .into_iter()
                    .collect(),
            },
            &[] as &[u8],
        )
        .await;

    assert_eq!(deleted.status, 204);
    assert_eq!(session.lock_count(), 1);
    assert_eq!(session.lock_records()[0].path, "/locked");
}

fn bare(method: &str, target: &str) -> WebdavRequestHead {
    WebdavRequestHead {
        method: method.to_owned(),
        target: target.to_owned(),
        headers: Default::default(),
    }
}

const EXCLUSIVE_LOCK: &[u8] = br#"<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype></lockinfo>"#;

/// The lock table is a published value with no lock to abandon: a token
/// generator that panics takes down its own request and nothing else.
#[tokio::test]
async fn a_panicking_token_generator_leaves_the_lock_table_usable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let generator_calls = Arc::clone(&calls);
    let session = Arc::new(WebdavSession::new(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions {
            locks: DavLockTableOptions {
                new_token: Some(Arc::new(move || {
                    if generator_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        panic!("the first token is never produced");
                    }
                    "urn:uuid:second-token".to_owned()
                })),
                ..DavLockTableOptions::default()
            },
            ..WebdavSessionOptions::default()
        },
    ));
    let created = session
        .handle_request(bare("PUT", "/locked"), b"before".as_slice())
        .await;
    assert_eq!(created.status, 201);

    let panicking = Arc::clone(&session);
    let panicked = tokio::spawn(async move {
        panicking
            .handle_request(bare("LOCK", "/locked"), EXCLUSIVE_LOCK)
            .await
            .status
    })
    .await;
    assert!(panicked.expect_err("the generator panics").is_panic());
    assert_eq!(session.lock_count(), 0);

    let locked = session
        .handle_request(bare("LOCK", "/locked"), EXCLUSIVE_LOCK)
        .await;
    assert_eq!(locked.status, 200);
    assert_eq!(session.lock_count(), 1);

    let rejected = session
        .handle_request(bare("PUT", "/locked"), b"after".as_slice())
        .await;
    assert_eq!(rejected.status, 423);

    let unchanged = session
        .handle_request(bare("GET", "/locked"), &[] as &[u8])
        .await;
    assert_eq!(unchanged.status, 200);
    assert_eq!(
        unchanged
            .body
            .expect("GET body")
            .into_bytes()
            .await
            .expect("GET bytes"),
        b"before"
    );
}

/// Readers skip an expired lock without touching the published table; the
/// next change is what drops it.
#[tokio::test]
async fn reading_past_an_expiry_does_not_republish_the_lock_table() {
    let clock = Arc::new(AtomicI64::new(1_000));
    let now = Arc::clone(&clock);
    let session = WebdavSession::new(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions {
            now: Some(Arc::new(move || now.load(Ordering::SeqCst))),
            ..WebdavSessionOptions::default()
        },
    );
    for path in ["/a", "/b"] {
        let created = session
            .handle_request(bare("PUT", path), b"x".as_slice())
            .await;
        assert_eq!(created.status, 201);
    }
    let mut head = bare("LOCK", "/a");
    head.headers
        .insert("timeout".to_owned(), "Second-1".to_owned());
    let locked = session.handle_request(head, EXCLUSIVE_LOCK).await;
    assert_eq!(locked.status, 200);
    assert_eq!(session.lock_count(), 1);
    let published = session.locks.load_full();

    assert_eq!(
        session
            .handle_request(bare("PUT", "/a"), b"y".as_slice())
            .await
            .status,
        423
    );
    clock.store(10_000, Ordering::SeqCst);
    assert_eq!(session.lock_count(), 0);
    assert!(session.lock_records().is_empty());
    assert_eq!(
        session
            .handle_request(bare("PUT", "/a"), b"z".as_slice())
            .await
            .status,
        204
    );
    assert!(
        Arc::ptr_eq(&published, &session.locks.load_full()),
        "requests that only read the lock table must not replace it"
    );

    // A change publishes a table without the expired lock.
    let locked = session
        .handle_request(bare("LOCK", "/b"), EXCLUSIVE_LOCK)
        .await;
    assert_eq!(locked.status, 200);
    let mut table = DavLockTable::clone(&session.locks.load());
    assert_eq!(table.all(0).len(), 1, "the expired lock was dropped");
    assert_eq!(table.all(0)[0].path, "/b");
}

/// Many requests race to lock a few paths, write under their lock and unlock.
/// Each path is held by one request at a time, the configured generator runs
/// at most once per request however often publishing is retried, and the
/// table is empty at the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn racing_locks_grant_one_holder_and_generate_one_token_per_request() {
    const TASKS: usize = 16;
    const ROUNDS: usize = 40;
    const PATHS: usize = 3;

    let generated = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&generated);
    let session = Arc::new(WebdavSession::new(
        Arc::new(MemoryFs::empty()),
        WebdavSessionOptions {
            locks: DavLockTableOptions {
                new_token: Some(Arc::new(move || {
                    format!("urn:uuid:race-{}", counter.fetch_add(1, Ordering::SeqCst))
                })),
                max_locks: mount_rs_webdav::MAX_LOCKS,
                ..DavLockTableOptions::default()
            },
            ..WebdavSessionOptions::default()
        },
    ));
    for path in 0..PATHS {
        let created = session
            .handle_request(bare("PUT", &format!("/p{path}")), b"x".as_slice())
            .await;
        assert_eq!(created.status, 201);
    }
    let holders: Arc<Vec<AtomicUsize>> =
        Arc::new((0..PATHS).map(|_| AtomicUsize::new(0)).collect());
    let grants = Arc::new(AtomicUsize::new(0));
    let conflicts = Arc::new(AtomicUsize::new(0));
    let granted = Arc::new(Mutex::new(Vec::new()));
    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let session = Arc::clone(&session);
        let holders = Arc::clone(&holders);
        let grants = Arc::clone(&grants);
        let conflicts = Arc::clone(&conflicts);
        let granted = Arc::clone(&granted);
        tasks.push(tokio::spawn(async move {
            for round in 0..ROUNDS {
                let index = (task + round) % PATHS;
                let path = format!("/p{index}");
                let locked = session
                    .handle_request(bare("LOCK", &path), EXCLUSIVE_LOCK)
                    .await;
                if locked.status == 423 {
                    conflicts.fetch_add(1, Ordering::SeqCst);
                    // Readers run against whatever table is published.
                    assert!(session.lock_count() <= PATHS);
                    tokio::task::yield_now().await;
                    continue;
                }
                assert_eq!(locked.status, 200);
                grants.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    holders[index].fetch_add(1, Ordering::SeqCst),
                    0,
                    "two requests hold an exclusive lock on {path}"
                );
                let token = locked.headers.get("lock-token").cloned().expect("token");
                granted.lock().unwrap().push(token.clone());
                let mut put = bare("PUT", &path);
                put.headers.insert("if".to_owned(), format!("({token})"));
                assert_eq!(
                    session.handle_request(put, b"y".as_slice()).await.status,
                    204
                );
                assert_eq!(
                    session
                        .handle_request(bare("PUT", &path), b"n".as_slice())
                        .await
                        .status,
                    423
                );
                tokio::task::yield_now().await;
                holders[index].fetch_sub(1, Ordering::SeqCst);
                let mut unlock = bare("UNLOCK", &path);
                unlock.headers.insert("lock-token".to_owned(), token);
                assert_eq!(
                    session.handle_request(unlock, &[] as &[u8]).await.status,
                    204
                );
            }
        }));
    }
    for task in tasks {
        task.await.expect("lock task");
    }
    let grants = grants.load(Ordering::SeqCst);
    assert!(grants > 0);
    assert_eq!(grants + conflicts.load(Ordering::SeqCst), TASKS * ROUNDS);
    // A grant uses the one value its request generated: none was generated
    // twice for a retry, and none was replaced by the repeat fallback.
    let generated = generated.load(Ordering::SeqCst);
    assert!(
        (grants..=TASKS * ROUNDS).contains(&generated),
        "{generated} tokens generated for {grants} grants"
    );
    let mut granted = granted.lock().unwrap().clone();
    assert_eq!(granted.len(), grants);
    assert!(granted.iter().all(|token| token.contains("urn:uuid:race-")));
    granted.sort();
    granted.dedup();
    assert_eq!(granted.len(), grants, "a token was granted twice");
    assert_eq!(session.lock_count(), 0);
}

/// A shut-down server stays down: a `listen` racing the shutdown either came
/// up first and was closed by it, or is refused. Nothing is listening once
/// `shutdown` has returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_is_terminal_for_a_racing_listen() {
    for _ in 0..50 {
        let fs = Arc::new(MemoryFs::empty());
        fs.write_file("/marker", b"this server").await.unwrap();
        let server = Arc::new(
            create_webdav_server(fs, WebdavServerOptions::default()).expect("loopback bind"),
        );
        let listener = Arc::clone(&server);
        let listening = tokio::spawn(async move { listener.listen().await });
        let marked = AtomicBool::new(false);
        server
            .shutdown(|| marked.store(true, Ordering::SeqCst))
            .await
            .expect("shutdown");
        assert!(marked.load(Ordering::SeqCst));
        let listened = listening.await.expect("listen task");
        if let Err(error) = &listened {
            assert_eq!(error.to_string(), "server is closed");
        }
        // Whichever order they ran in, the accept loop is gone.
        let port = server.port();
        if port != 0 {
            // Another test's server may have been given the freed port, so a
            // refused connection is not required: only that this server is
            // not the one answering.
            if let Ok(response) = reqwest::get(format!("http://127.0.0.1:{port}/marker")).await {
                assert_ne!(
                    response.bytes().await.unwrap_or_default().as_ref(),
                    b"this server",
                    "a listener is up after shutdown returned"
                );
            }
        }
        let again = server.listen().await.expect_err("listen after shutdown");
        assert_eq!(again.to_string(), "server is closed");
        server.close().await.expect("close after shutdown");
    }
}

#[tokio::test]
async fn chunked_put_streams_request_body_over_a_real_connection() {
    let server = server().await;
    let mut stream = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .unwrap();
    stream
        .write_all(
            b"PUT /chunked HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n",
        )
        .await
        .unwrap();
    // The first chunk is deliberately split across writes: the body reaches
    // Hyper incrementally while the HTTP chunk framing remains valid.
    stream.write_all(b"4\r\n").await.unwrap();
    stream.write_all(b"abc").await.unwrap();
    stream.write_all(b"d\r\n3\r\n").await.unwrap();
    stream.write_all(b"ef").await.unwrap();
    stream.write_all(b"g\r\n0\r\n\r\n").await.unwrap();
    let (status, body) = read_http_response(&mut stream).await;
    assert_eq!(status, 201);
    assert!(body.is_empty());

    stream
        .write_all(b"GET /chunked HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let (status, body) = read_http_response(&mut stream).await;
    assert_eq!(status, 200);
    assert_eq!(body, b"abcdefg");
    drop(stream);
    server.close().await.unwrap();
}

#[tokio::test]
async fn chunked_request_limit_drains_and_keeps_http11_framing() {
    let fs = Arc::new(MemoryFs::empty());
    let server = create_webdav_server(
        fs,
        WebdavServerOptions {
            max_request_bytes: 4,
            ..WebdavServerOptions::default()
        },
    )
    .unwrap();
    server.listen().await.unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", server.port()))
        .await
        .unwrap();
    stream
        .write_all(
            b"PUT /too-large-chunked HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n",
        )
        .await
        .unwrap();
    stream
        .write_all(b"4\r\nabcd\r\n1\r\ne\r\n0\r\n\r\n")
        .await
        .unwrap();
    let (status, body) = read_http_response(&mut stream).await;
    assert_eq!(status, 413);
    assert!(body.is_empty());

    stream
        .write_all(b"OPTIONS * HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let (status, body) = read_http_response(&mut stream).await;
    assert_eq!(status, 200);
    assert!(body.is_empty());
    drop(stream);
    server.close().await.unwrap();
}

#[tokio::test]
async fn streaming_get_finishes_when_server_closes() {
    let fs = Arc::new(MemoryFs::empty());
    let server = create_webdav_server(
        fs,
        WebdavServerOptions {
            session: WebdavSessionOptions {
                read_chunk_bytes: 1024,
                ..WebdavSessionOptions::default()
            },
            ..WebdavServerOptions::default()
        },
    )
    .unwrap();
    server.listen().await.unwrap();
    let client = reqwest::Client::new();
    let base = server.url();
    let mut expected = vec![0_u8; 1024 * 1024];
    for (index, byte) in expected.iter_mut().enumerate() {
        *byte = (index as u8).wrapping_mul(31);
    }
    assert_eq!(
        client
            .put(format!("{base}/large"))
            .body(expected.clone())
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    let response = client.get(format!("{base}/large")).send().await.unwrap();
    let closing = server.close();
    let actual = response.bytes().await.unwrap();
    closing.await.unwrap();
    assert_eq!(actual.as_ref(), expected.as_slice());
    assert_eq!(server.connections(), 0);
}

#[tokio::test]
async fn server_close_cancels_stalled_response_and_closes_file_handle() {
    stalled_response_closes_file_handle(false).await;
}

#[tokio::test]
async fn disconnect_cancels_stalled_response_and_closes_file_handle() {
    stalled_response_closes_file_handle(true).await;
}

async fn stalled_response_closes_file_handle(disconnect: bool) {
    let inner = MemoryFs::empty();
    inner.write_file("/stalled", b"x").await.unwrap();
    let started = Arc::new(AtomicBool::new(false));
    let started_notify = Arc::new(Notify::new());
    let released = Arc::new(Notify::new());
    let closed = Arc::new(AtomicBool::new(false));
    let fs = Arc::new(StalledResponseFs {
        inner,
        handle: Arc::new(StalledReadHandle {
            started: Arc::clone(&started),
            started_notify: Arc::clone(&started_notify),
            released,
            closed: Arc::clone(&closed),
        }),
    });
    let server = create_webdav_server(
        fs,
        WebdavServerOptions {
            drain_timeout: Duration::from_secs(1),
            ..WebdavServerOptions::default()
        },
    )
    .unwrap();
    server.listen().await.unwrap();

    let response = reqwest::get(format!("{}/stalled", server.url()))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    timeout(Duration::from_secs(1), async {
        while !started.load(Ordering::SeqCst) {
            started_notify.notified().await;
        }
    })
    .await
    .expect("response read did not start");

    if disconnect {
        drop(response);
        timeout(Duration::from_secs(1), async {
            while !closed.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("disconnected client left a stalled read open");
    }
    timeout(Duration::from_secs(1), server.close())
        .await
        .expect("close did not complete")
        .expect("close");
    assert!(closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn cancelling_transport_neutral_response_body_closes_file_handle() {
    let inner = MemoryFs::empty();
    inner.write_file("/stalled", b"x").await.unwrap();
    let started = Arc::new(AtomicBool::new(false));
    let started_notify = Arc::new(Notify::new());
    let closed = Arc::new(AtomicBool::new(false));
    let fs = Arc::new(StalledResponseFs {
        inner,
        handle: Arc::new(StalledReadHandle {
            started: Arc::clone(&started),
            started_notify: Arc::clone(&started_notify),
            released: Arc::new(Notify::new()),
            closed: Arc::clone(&closed),
        }),
    });
    let session = WebdavSession::new(
        Arc::clone(&fs) as Arc<dyn FsDriver>,
        WebdavSessionOptions::default(),
    );
    let response = session
        .handle_request(
            WebdavRequestHead {
                method: "GET".to_owned(),
                target: "/stalled".to_owned(),
                headers: Default::default(),
            },
            &[] as &[u8],
        )
        .await;
    assert_eq!(response.status, 200);
    let body = response.body.expect("GET should have a file body");
    let reader = tokio::spawn(body.into_bytes());
    timeout(Duration::from_secs(1), async {
        while !started.load(Ordering::SeqCst) {
            started_notify.notified().await;
        }
    })
    .await
    .expect("response read did not start");

    reader.abort();
    assert!(reader.await.expect_err("cancelled reader").is_cancelled());
    timeout(Duration::from_secs(1), async {
        while !closed.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled response body did not close its file handle");
}

#[test]
fn unsupported_methods_are_explicit_and_bind_is_loopback_only_without_auth() {
    let error = parse_target_path("not/a/path").unwrap_err();
    assert_eq!(error.status, 400);
    assert!(matches!(error, DavFault { status: 400, .. }));
    assert!(mount_rs_webdav::bind_refusal("0.0.0.0", false).is_some());
    assert!(mount_rs_webdav::bind_refusal("127.0.0.1", false).is_none());
    assert!(mount_rs_webdav::is_loopback_host("::ffff:127.9.9.9"));
    assert!(!mount_rs_webdav::is_loopback_host("::1]"));

    let request = WebdavRequestHead {
        method: "TRACE".to_owned(),
        target: "/".to_owned(),
        headers: Default::default(),
    };
    assert_eq!(request.method, "TRACE");
}
