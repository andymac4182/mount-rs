use super::*;
use std::future::Future;
use std::sync::Barrier;
use std::task::{Context, Poll, Waker};

fn run<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("MemoryFs operation required an async runtime"),
    }
}

#[test]
fn walks_borrow_canonical_paths_and_preserve_rewritten_errors() {
    let fs = MemoryFs::empty();
    run(fs.mkdir("/β", MkdirOptions::default())).unwrap();
    run(fs.mkdir("/β/dir", MkdirOptions::default())).unwrap();
    run(fs.write_file("/β/dir/é", b"file")).unwrap();
    run(fs.symlink("β", "/root-link")).unwrap();
    run(fs.symlink("../β/dir/", "/β/🦀")).unwrap();
    run(fs.symlink("/β/🦀", "/β/absolute")).unwrap();
    run(fs.symlink("cycle", "/β/cycle")).unwrap();
    run(fs.symlink("bad\0target", "/nul")).unwrap();
    let id = run(fs.stat("/β/dir/é")).unwrap().ino;
    for path in ["/root-link/🦀/é", "//β/absolute/./é", "/β/🦀/é"] {
        assert_eq!(run(fs.stat(path)).unwrap().ino, id, "{path}");
    }
    assert!(run(fs.lstat("/β/🦀")).unwrap().is_symbolic_link());
    run(fs.write_file("/root-link/absolute/new", b"new")).unwrap();
    assert!(run(fs.stat("/β/dir/new")).unwrap().is_file());
    for (query, code, path) in [
        ("/β/cycle/é", ErrorCode::Eloop, "/β/cycle/é"),
        ("/root-link/🦀/absent", ErrorCode::Enoent, "/β/dir/absent"),
        ("/β/absolute/é/x", ErrorCode::Enotdir, "/β/dir/é/x"),
        ("/nul/x", ErrorCode::Einval, "//bad\0target/x"),
    ] {
        let err = run(fs.stat(query)).unwrap_err();
        assert_eq!(err.code, code, "{query}");
        assert_eq!(err.path.as_deref(), Some(path), "{query}");
    }
    let state = fs.lock().unwrap();
    for (path, name) in [("/", ""), ("/β/dir/é", "é"), ("/β/missing", "missing")] {
        let result = MemoryFs::walk(&state, path, true, "stat", 0).unwrap();
        assert_eq!(result.name(), name);
        assert!(matches!(result.path, Cow::Borrowed(_)));
    }
}

#[test]
fn repeatedly_replacing_and_deleting_files_keeps_only_live_nodes() {
    let fs = MemoryFs::empty();
    for i in 0..1_000 {
        run(fs.write_file("/a", &[i as u8; 4096])).unwrap();
        run(fs.write_file("/b", &[8; 4096])).unwrap();
        run(fs.rename("/a", "/b")).unwrap();
        run(fs.unlink("/b")).unwrap();
    }
    run(fs.mkdir("/dir", MkdirOptions::default())).unwrap();
    run(fs.rmdir("/dir")).unwrap();
    let state = fs.lock().unwrap();
    assert_eq!(state.node_count, 1);
    assert_eq!(state.nodes.len(), 1);
    assert_eq!(state.used_blocks, state.nodes[&state.root].blocks());
}

#[test]
fn unlink_preserves_handles_and_hard_links_until_both_counts_reach_zero() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"original")).unwrap();
    let first = run(fs.open("/a", "r+", 0)).unwrap();
    let second = run(fs.open("/a", "r", 0)).unwrap();
    run(fs.link("/a", "/b")).unwrap();
    run(fs.unlink("/a")).unwrap();
    let ino = run(fs.stat("/b")).unwrap().ino;
    assert_eq!(fs.lock().unwrap().nodes[&ino].opens, 2);
    run(fs.unlink("/b")).unwrap();
    run(fs.write_file("/a", b"replacement")).unwrap();
    assert_eq!(run(first.stat()).unwrap().nlink, 0);
    run(first.truncate(4)).unwrap();
    run(first.write(b"new!", Some(0))).unwrap();
    run(first.close()).unwrap();
    run(first.close()).unwrap();
    drop(first);
    assert_eq!(fs.lock().unwrap().nodes[&ino].opens, 1);
    let mut bytes = [0; 8];
    assert_eq!(run(second.read(&mut bytes, None)).unwrap(), 4);
    assert_eq!(&bytes[..4], b"new!");
    let restored = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
    assert_eq!(restored.lock().unwrap().nodes.len(), 2);
    assert_eq!(run(restored.stat("/a")).unwrap().size, 11);
    drop(second);
    assert!(!fs.lock().unwrap().nodes.contains_key(&ino));
}

#[test]
fn owned_replacement_reuses_exact_buffers_and_preserves_pinned_reads() {
    let fs = MemoryFs::empty();
    let data = vec![42; 8192];
    let allocation = data.as_ptr();
    run(fs.write_file_owned("/file", data)).unwrap();
    let pinned = run(fs.open("/file", "r", 0)).unwrap();
    let ino = run(pinned.pin_read_version()).unwrap().unwrap().ino;
    assert_eq!(
        fs.lock().unwrap().nodes[&ino].data.bytes.as_ptr(),
        allocation
    );

    let mut small = Vec::with_capacity(65536);
    small.extend_from_slice(b"new");
    run(fs.write_file_owned("/./file", small)).unwrap();
    assert_eq!(run(fs.read_file("/file")).unwrap(), b"new");
    {
        let state = fs.lock().unwrap();
        let bytes = &state.nodes[&ino].data.bytes;
        assert_eq!(bytes.capacity(), bytes.len());
        assert_eq!(state.used_blocks, state.nodes[&state.root].blocks() + 1);
    }
    let mut tail = [0; 2];
    assert_eq!(run(pinned.read(&mut tail, Some(8190))).unwrap(), 2);
    assert_eq!(tail, [42; 2]);
    run(pinned.close()).unwrap();
}

#[test]
fn file_tags_follow_the_bytes_in_each_handle_even_when_timestamps_match() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"first")).unwrap();
    run(fs.link("/a", "/hard")).unwrap();
    run(fs.symlink("/a", "/soft")).unwrap();
    let pinned = run(fs.open("/a", "r", 0)).unwrap();
    let stats = run(pinned.pin_read_version()).unwrap().unwrap();
    let first = run(fs.content_tag("/soft")).unwrap().unwrap();
    assert_eq!(run(fs.content_tag("/hard")).unwrap().as_ref(), Some(&first));
    assert_eq!(run(fs.content_tag("/")).unwrap(), None);

    let live = run(fs.open("/hard", "r+", 0)).unwrap();
    run(live.write(b"other", Some(0))).unwrap();
    // Force the same times even if the test crossed a clock tick.
    {
        let mut state = fs.lock().unwrap();
        let node = state.nodes.get_mut(&stats.ino).unwrap();
        node.mtime_ms = stats.mtime_ms;
        node.ctime_ms = stats.ctime_ms;
    }
    let (updated, tag) = run(fs.stat_with_content_tag("/soft")).unwrap();
    assert_eq!(updated.size, stats.size);
    let second = tag.unwrap();
    assert_ne!(first, second);
    assert_eq!(run(pinned.content_tag()).unwrap().as_ref(), Some(&first));
    assert_eq!(run(live.content_tag()).unwrap().as_ref(), Some(&second));

    // The current buffer is private. An in-place change must invalidate
    // its cached digest just as a whole-file replacement would.
    run(live.write(b"first", Some(0))).unwrap();
    assert_eq!(run(live.content_tag()).unwrap().as_ref(), Some(&first));
    run(live.truncate(2)).unwrap();
    let short = run(fs.content_tag("/a")).unwrap().unwrap();
    assert_ne!(short, first);
    run(fs.write_file("/a", b"other")).unwrap();
    assert_eq!(run(fs.content_tag("/hard")).unwrap(), Some(second));
    run(fs.unlink("/a")).unwrap();
    run(fs.unlink("/hard")).unwrap();
    assert_eq!(run(pinned.content_tag()).unwrap(), Some(first));
    run(pinned.close()).unwrap();
    assert_eq!(
        run(pinned.content_tag()).unwrap_err().code,
        ErrorCode::Ebadf
    );
}

#[test]
fn download_survives_partial_writes_resize_and_unlink_while_ordinary_reads_stay_live() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", b"original")).unwrap();
    let pinned = run(fs.open("/file", "r", 0)).unwrap();
    let first = run(pinned.pin_read_version()).unwrap().unwrap();
    let live = run(fs.open("/file", "r+", 0)).unwrap();
    assert!(run(live.pin_read_version()).unwrap().is_none());
    let mut bytes = [0; 8];
    assert_eq!(run(pinned.read(&mut bytes[..3], None)).unwrap(), 3);
    run(live.write(b"fin", Some(3))).unwrap();
    assert_eq!(run(live.read(&mut bytes, Some(0))).unwrap(), 8);
    assert_eq!(&bytes, b"orifinal");
    let resized = run(fs.open("/file", "r", 0)).unwrap();
    run(resized.pin_read_version()).unwrap().unwrap();
    run(live.truncate(3)).unwrap();
    assert_eq!(run(live.stat()).unwrap().size, 3);
    let restored = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
    assert_eq!(run(restored.read_file("/file")).unwrap(), b"ori");
    run(fs.unlink("/file")).unwrap();
    assert_eq!(run(resized.read(&mut bytes, None)).unwrap(), 8);
    assert_eq!(&bytes, b"orifinal");
    run(resized.close()).unwrap();
    run(live.close()).unwrap();
    assert_eq!(run(pinned.pin_read_version()).unwrap().unwrap(), first);
    assert_eq!(run(pinned.stat()).unwrap().size, 8);
    assert_eq!(run(pinned.read(&mut bytes[..2], Some(1))).unwrap(), 2);
    assert_eq!(&bytes[..2], b"ri");
    assert_eq!(run(pinned.read(&mut bytes, None)).unwrap(), 5);
    assert_eq!(&bytes[..5], b"ginal");
    assert_eq!(run(pinned.read(&mut bytes, None)).unwrap(), 0);
    run(pinned.close()).unwrap();
    assert_eq!(
        run(pinned.pin_read_version()).unwrap_err().code,
        ErrorCode::Ebadf
    );
    assert_eq!(
        run(pinned.read(&mut bytes, None)).unwrap_err().code,
        ErrorCode::Ebadf
    );
    assert!(!fs.lock().unwrap().nodes.contains_key(&first.ino));
}

#[test]
fn download_descriptor_exhaustion_cannot_truncate_or_create_a_file() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", b"preserve")).unwrap();
    let inode = run(fs.stat("/file")).unwrap().ino;
    fs.lock().unwrap().next_fd = u64::MAX - 1;
    let last = run(fs.open("/file", "r", 0)).unwrap();
    assert_eq!(last.fd(), Some(u64::MAX - 1));
    for path in ["/file", "/new"] {
        let err = run(fs.open(path, "w", 0o644)).err().expect("exhausted");
        assert_eq!(err.code, ErrorCode::Emfile);
    }
    let mut bytes = [0; 8];
    assert_eq!(run(last.read(&mut bytes, None)).unwrap(), 8);
    assert_eq!(&bytes, b"preserve");
    assert_eq!(run(fs.stat("/new")).unwrap_err().code, ErrorCode::Enoent);
    run(last.close()).unwrap();
    assert_eq!(fs.lock().unwrap().nodes[&inode].opens, 0);
}

#[test]
fn closing_a_download_releases_its_previous_allocation_immediately() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", b"first")).unwrap();
    let file = run(fs.open("/file", "r", 0)).unwrap();
    let id = run(file.pin_read_version()).unwrap().unwrap().ino;
    let data = Arc::downgrade(&fs.lock().unwrap().nodes[&id].data);
    run(fs.write_file("/file", b"next")).unwrap();
    assert!(data.upgrade().is_some());
    run(file.close()).unwrap();
    assert!(data.upgrade().is_none());
    assert_eq!(run(file.stat()).unwrap_err().code, ErrorCode::Ebadf);
}

#[test]
fn only_the_final_clone_releases_an_open_file_or_directory() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", b"still linked")).unwrap();
    let file = run(fs.open("/file", "r", 0)).unwrap();
    let ino = run(file.stat()).unwrap().ino;
    let duplicate = file.clone();
    drop(file);
    assert_eq!(fs.lock().unwrap().nodes[&ino].opens, 1);
    drop(duplicate);
    assert_eq!(fs.lock().unwrap().nodes[&ino].opens, 0);
    assert_eq!(run(fs.stat("/file")).unwrap().size, 12);
    run(fs.unlink("/file")).unwrap();
    assert!(!fs.lock().unwrap().nodes.contains_key(&ino));

    run(fs.mkdir("/dir", MkdirOptions::default())).unwrap();
    let directory = run(fs.open("/dir", "r", 0)).unwrap();
    let ino = run(directory.stat()).unwrap().ino;
    run(fs.rmdir("/dir")).unwrap();
    assert_eq!(run(directory.stat()).unwrap().ino, ino);
    drop(directory);
    assert!(!fs.lock().unwrap().nodes.contains_key(&ino));
}

#[test]
fn rename_over_an_open_file_and_racing_close_release_each_handle_once() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/src", b"after")).unwrap();
    run(fs.write_file("/dst", b"before")).unwrap();
    let handle = run(fs.open("/dst", "r", 0)).unwrap();
    let other = run(fs.open("/dst", "r", 0)).unwrap();
    let ino = run(handle.stat()).unwrap().ino;
    run(fs.rename("/src", "/dst")).unwrap();
    let start = Barrier::new(8);
    std::thread::scope(|scope| {
        for i in 0..8 {
            let (start, handle) = (&start, handle.clone());
            scope.spawn(move || {
                start.wait();
                if i % 2 == 0 {
                    run(handle.close()).unwrap();
                } else {
                    match run(handle.stat()) {
                        Ok(stat) => assert_eq!(stat.size, 6),
                        Err(error) => assert!(error.is(ErrorCode::Ebadf)),
                    }
                }
            });
        }
    });
    assert_eq!(run(other.stat()).unwrap().size, 6);
    assert_eq!(run(fs.stat("/dst")).unwrap().size, 5);
    assert!(run(handle.stat()).unwrap_err().is(ErrorCode::Ebadf));
    run(other.close()).unwrap();
    assert!(!fs.lock().unwrap().nodes.contains_key(&ino));
}
