//! Different processes open their own catalogs and pack publishers. There
//! is deliberately no retry around an individual CLI command.
use super::{Value, invoke};
use std::collections::BTreeMap;

const WORKERS: usize = 8;
const WRITES: usize = 100;

fn parallel<T: Send>(run: impl Fn(usize) -> T + Sync) -> Vec<T> {
    std::thread::scope(|scope| {
        let run = &run;
        let workers = (0..WORKERS)
            .map(|i| scope.spawn(move || run(i)))
            .collect::<Vec<_>>();
        workers
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect()
    })
}

fn item(worker: usize, index: usize) -> (String, [u8; 4000]) {
    let mut bytes = [b'x'; 4000];
    bytes[0] = worker as u8;
    bytes[1] = index as u8;
    (format!("/w{worker}-{index}"), bytes)
}

#[test]
#[ignore = "runs over 3,200 branch CLI processes on disposable local storage"]
fn parallel_branch_publication_and_reopen() {
    for packed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("catalog");
        let packs = dir.path().join("packs");
        let run = |args: &[&str], bytes: &[u8]| {
            let mut options = Vec::new();
            if packed {
                options.extend(["--packed-dir", packs.to_str().unwrap()]);
            }
            options.extend_from_slice(args);
            invoke(&repo, &options, bytes, 0).stdout
        };
        let json = |args: &[&str]| serde_json::from_slice::<Value>(&run(args, b"")).unwrap();
        if packed {
            json(&["init", "--fastcdc"]);
        } else {
            json(&["init"]);
        }
        run(&["put", "main", "/shared"], b"base");
        let base = json(&["snapshot", "main", "baseline"])["revision"]
            .as_u64()
            .unwrap();
        let sources = parallel(|worker| {
            let branch = format!("worker-{worker}");
            let journal = dir.path().join(format!("journal-{worker}"));
            assert_eq!(json(&["fork", "baseline", &branch])["revision"], base);
            for index in 0..WRITES {
                let (path, data) = item(worker, index);
                let mut args = vec!["put", &branch, &path];
                let journaled = index.is_multiple_of(10);
                if journaled {
                    args.extend([
                        "--writeback",
                        "journal",
                        "--journal",
                        journal.to_str().unwrap(),
                    ]);
                }
                let published = run(&args, &data);
                if journaled {
                    let status: Value = serde_json::from_slice(&published).unwrap();
                    assert_eq!(status["writeback"]["pending_bytes"], 0);
                }
            }
            assert_eq!(json(&["ls", &branch]).as_array().unwrap().len(), WRITES + 1);
            json(&["status", &branch])["head"]["revision"]
                .as_u64()
                .unwrap()
        });
        assert_eq!(json(&["ls", "main"]).as_array().unwrap().len(), 1);
        let merges = parallel(|worker| {
            let result = json(&["merge", "main", &format!("worker-{worker}")]);
            assert!(result["conflicts"].as_array().unwrap().is_empty());
            let rev = &result["revision"];
            assert_eq!(rev["parents"][1], sources[worker]);
            (
                rev["id"].as_u64().unwrap(),
                rev["parents"][0].as_u64().unwrap(),
            )
        });
        // Every source must land exactly once along the target's parent chain.
        let mut remaining = merges.into_iter().collect::<BTreeMap<_, _>>();
        assert_eq!(remaining.len(), WORKERS);
        let mut head = json(&["status", "main"])["head"]["revision"]
            .as_u64()
            .unwrap();
        while head != base {
            head = remaining.remove(&head).unwrap();
        }
        assert!(remaining.is_empty());
        for worker in 0..WORKERS {
            json(&["delete", &format!("worker-{worker}")]);
        }
        assert_eq!(json(&["gc"])["live_blocks"], WORKERS * WRITES + 1);
        parallel(|worker| {
            for index in 0..WRITES {
                let (path, bytes) = item(worker, index);
                assert_eq!(run(&["cat", "main", &path], b""), bytes, "{path}");
            }
        });
        assert_eq!(json(&["ls", "baseline"]).as_array().unwrap().len(), 1);
        assert_eq!(run(&["cat", "baseline", "/shared"], b""), b"base");
        assert_eq!(run(&["cat", "main", "/shared"], b""), b"base");
        eprintln!("packed={packed} verified {WORKERS} branches with {WRITES} writes each");
    }
}
