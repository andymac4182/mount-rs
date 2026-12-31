//! Allocator regression for request audit metadata. Counts only this thread.
use super::*;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};
thread_local! {static COUNTS: Cell<(bool,usize,usize)> = const {Cell::new((false,0,0))};}
struct Counter;
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let _ = COUNTS.try_with(|c| {
            let (on, n, b) = c.get();
            if on {
                c.set((true, n + 1, b + l.size()));
            }
        });
        unsafe { System.alloc(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let _ = COUNTS.try_with(|c| {
            let (on, a, b) = c.get();
            if on {
                c.set((true, a + 1, b + n));
            }
        });
        unsafe { System.realloc(p, l, n) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static ALLOCATOR: Counter = Counter;
pub(crate) fn count(work: impl FnOnce()) -> (usize, usize) {
    COUNTS.with(|c| c.set((true, 0, 0)));
    work();
    COUNTS.with(|c| {
        let (_, n, b) = c.get();
        c.set((false, 0, 0));
        (n, b)
    })
}

fn with_audit_records(grants: &[&str], mut check: impl FnMut(AuditRecord<'_>)) {
    use crate::catalog::{CatalogSnapshot, GrantDefinition, Permission};
    let identity = SessionIdentity {
        partition_id: "p\nwith\"escapes".into(),
        policy_id: "policy".into(),
        issuer: "https://issuer.example".into(),
        subject: "subject".into(),
        signing_algorithm: "RS256".into(),
        claims: serde_json::json!({"sub":"subject"}),
        expires_at: i64::MAX,
    };
    let mut catalog = CatalogSnapshot::empty();
    for &name in grants {
        catalog.grants.insert(
            name.into(),
            GrantDefinition {
                partition_id: identity.partition_id.clone(),
                policy_id: "policy".into(),
                drives: std::collections::BTreeMap::from([("d".into(), Permission::Write)]),
                claim_conditions: std::collections::BTreeMap::from([(
                    "/sub".into(),
                    "subject".into(),
                )]),
            },
        );
    }
    let catalog = Arc::new(catalog);
    let index = GrantIndex::new(&catalog);
    for candidates in [None, Some(index.candidates(&identity.partition_id, "d"))] {
        let record = AuditRecord {
            event: "remote_access",
            partition_id: &identity.partition_id,
            drive_id: "d",
            grant_ids: MatchingGrants {
                catalog: &catalog,
                policy_id: &identity.policy_id,
                claims: &identity.claims,
                partition_id: &identity.partition_id,
                drive_id: "d",
                candidates,
            },
            operation: OperationName::HandleWrite,
            request_id: 42,
            workspace_io: None,
            outcome: "ok",
        };
        check(record);
    }
}

#[test]
fn audit_metadata_has_zero_heap_allocations() {
    with_audit_records(&["first", "second"], |record| {
        let mut output = Vec::with_capacity(4096);
        let allocated = count(|| write_audit(&mut output, &record).unwrap());
        assert_eq!(allocated, (0, 0), "audit metadata allocates");
    });
}

#[test]
fn audit_line_preserves_json_with_bounded_writer_fragments() {
    #[derive(Default)]
    struct CountingWriter {
        output: Vec<u8>,
        fragments: usize,
    }

    impl std::io::Write for CountingWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            assert!(!bytes.is_empty() && bytes.len() <= 4096);
            self.fragments += 1;
            self.output.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // Count writes made by the service itself. The number of fragments
    // produced by serde_json's Display implementation is unspecified.
    let many: Vec<_> = (0..1024).map(|i| format!("grant-{i:04}")).collect();
    let many: Vec<_> = many.iter().map(String::as_str).collect();
    for grants in [&["first", "second"][..], many.as_slice()] {
        with_audit_records(grants, |mut record| {
            for outcome in ["ok", "EIO"] {
                record.outcome = outcome;
                let expected = serde_json::json!({
                    "event": "remote_access",
                    "partition_id": "p\nwith\"escapes",
                    "drive_id": "d",
                    "grant_ids": grants,
                    "operation": "handle_write",
                    "request_id": 42,
                    "outcome": outcome,
                });
                let mut writer = CountingWriter::default();
                write_audit(&mut writer, &record).unwrap();
                assert_eq!(writer.fragments, writer.output.len().div_ceil(4096));
                assert_eq!(writer.output.last(), Some(&b'\n'));
                assert_eq!(writer.output.iter().filter(|&&b| b == b'\n').count(), 1);
                assert_eq!(
                    serde_json::from_slice::<Value>(&writer.output).unwrap(),
                    expected
                );
            }
        });
    }
}

#[test]
fn borrowed_policy_matching_allocates_nothing_and_rejects_bad_shapes() {
    let identity = SessionIdentity {
        partition_id: "p".into(),
        policy_id: "policy".into(),
        issuer: "https://issuer.example".into(),
        subject: "subject".into(),
        signing_algorithm: "RS256".into(),
        claims: serde_json::json!({"aud":["other","mount"]}),
        expires_at: i64::MAX,
    };
    let policy = serde_json::json!({"issuer":"https://issuer.example","audiences":["mount"]});
    assert_eq!(
        count(|| assert!(policy_matches(&policy, &identity))),
        (0, 0)
    );
    for invalid in [
        serde_json::json!({"issuer":"https://issuer.example","audiences":["mount"],"algorithms":null}),
        serde_json::json!({"issuer":"https://issuer.example","audiences":[42,"mount"]}),
        serde_json::json!({"issuer":"https://issuer.example","audiences":["mount"],"unexpected":true}),
    ] {
        assert!(!policy_matches(&invalid, &identity));
    }
}

#[test]
fn claim_pointer_matches_reference_and_allocates_nothing() {
    use crate::request_metadata::claim_pointer;
    let claims = serde_json::json!({"":true,"plain":"value","a/b":{"~key":"escaped","~1":"nested","~2":"literal","café":"utf8"},"array":["zero",{"deep":"one"}]});
    for pointer in [
        "",
        "/",
        "/plain",
        "/a~1b/~0key",
        "/a~1b/~01",
        "/a~1b/~2",
        "/a~1b/café",
        "/array/0",
        "/array/1/deep",
        "/array/01",
        "/array/+1",
        "/array/-1",
        "/array/99999999999999999999999",
        "/missing",
        "invalid",
    ] {
        let expected = claims.pointer(pointer);
        assert_eq!(
            count(|| assert_eq!(claim_pointer(&claims, pointer), expected)),
            (0, 0)
        );
    }
}
