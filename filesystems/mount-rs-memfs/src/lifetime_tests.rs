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
fn live_handle_visits_are_bounded_and_do_not_advance_the_cursor() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/data", b"abcdef")).unwrap();
    let handle = run(fs.open("/data", "r", 0)).unwrap();
    assert!(fs.supports_live_handle_attributes());
    run(fs.utimes("/data", 1, 2)).unwrap();
    run(fs.lstat("/data")).unwrap();
    let before = run(fs.lstat("/data")).unwrap();
    assert_eq!(handle.try_live_stat("/data"), Some(before.clone()));
    for (offset, limit, expected) in [
        (4, 9, &b"ef"[..]),
        (u64::MAX, 3, b""),
        (0, 0, b""),
        (1, 2, b"bc"),
    ] {
        let mut observed = None;
        handle.try_visit_read_at("/data", offset, limit, &mut |data, stats| {
            assert_eq!(data, expected);
            assert!(observed.replace(stats.clone()).is_none());
        });
        let observed = observed.unwrap();
        assert_eq!(observed.size, 6);
        assert_ne!(observed.atime_ms, before.atime_ms);
        assert_eq!(observed, run(fs.lstat("/data")).unwrap());
    }
    let mut first = [0; 4];
    assert_eq!(run(handle.read(&mut first, None)).unwrap(), 4);
    assert_eq!(&first, b"abcd");

    // The callback holds immutable bytes only. Retirement, replacement
    // and a fresh observation must not change or block the current slice.
    run(fs.lstat("/data")).unwrap();
    run(fs.lstat("/data")).unwrap();
    let mut calls = 0;
    handle.try_visit_read_at("/data", 0, 4096, &mut |bytes, stats| {
        run(fs.write_file("/data", b"next")).unwrap();
        assert_eq!(bytes, b"abcdef");
        assert_eq!(stats.size, 6);
        calls += 1;
    });
    assert_eq!(calls, 1);
    assert_eq!(run(fs.lstat("/data")).unwrap().size, 4);
}

#[test]
fn live_handle_misses_do_not_cross_inode_or_pin_boundaries() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/source", b"old")).unwrap();
    run(fs.symlink("/source", "/link")).unwrap();
    let file = run(fs.open("/source", "r", 0)).unwrap();
    let pinned = run(fs.open("/source", "r", 0)).unwrap();
    let assert_miss = |h: &dyn FileHandle, path: &str| {
        assert!(h.try_live_stat(path).is_none());
        h.try_visit_read_at(path, 0, 4, &mut |_, _| panic!("unexpected live read"));
    };
    run(fs.stat("/link")).unwrap();
    run(fs.stat("/link")).unwrap();
    assert_miss(file.as_ref(), "/link");
    run(pinned.pin_read_version()).unwrap().unwrap();
    run(fs.write_file("/source", b"new")).unwrap();
    run(fs.lstat("/source")).unwrap();
    run(fs.lstat("/source")).unwrap();
    assert_miss(pinned.as_ref(), "/source");
    let mut original = [0; 3];
    run(pinned.read(&mut original, Some(0))).unwrap();
    assert_eq!(&original, b"old");
    run(fs.rename("/source", "/other")).unwrap();
    run(fs.write_file("/source", b"replacement")).unwrap();
    run(fs.lstat("/source")).unwrap();
    run(fs.lstat("/source")).unwrap();
    assert_miss(file.as_ref(), "/source");
    run(file.close()).unwrap();
    run(fs.lstat("/other")).unwrap();
    run(fs.lstat("/other")).unwrap();
    assert_miss(file.as_ref(), "/other");
}

#[test]
fn live_handle_shared_range_survives_replacement_close_and_retirement() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/data", &[7; 4096])).unwrap();
    let handle = run(fs.open("/data", "r+", 0)).unwrap();
    run(fs.utimes("/data", 1, 2)).unwrap();
    run(fs.lstat("/data")).unwrap();
    let before = run(fs.lstat("/data")).unwrap();
    let address = {
        let state = fs.state_guard().unwrap();
        state.nodes[&before.ino].data.bytes.as_ptr()
    };
    let (range, observed) = handle
        .try_read_range_at_with_stat("/data", 1, 4096)
        .unwrap();
    assert_eq!(range.as_ptr(), address.wrapping_add(1));
    assert_eq!(range.len(), 4095);
    assert_eq!(range.retained_bytes(), 4096);
    assert_ne!(observed.atime_ms, before.atime_ms);
    assert_eq!(observed, run(fs.lstat("/data")).unwrap());
    let other = range.clone();
    assert_eq!(other.as_ptr(), range.as_ptr());
    assert_eq!(run(handle.write(b"x", Some(3))).unwrap(), 1);
    run(fs.unlink("/data")).unwrap();
    run(fs.write_file("/data", b"replacement")).unwrap();
    run(handle.close()).unwrap();
    assert!(
        handle
            .try_read_range_at_with_stat("/data", 0, 4096)
            .is_none()
    );
    drop(range);
    assert_eq!(other.as_ref(), &[7; 4095]);
}

#[test]
fn live_handle_shared_range_does_not_pin_large_backing_for_short_reads() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/data", &[7; 4096])).unwrap();
    let handle = run(fs.open("/data", "r", 0)).unwrap();
    run(fs.utimes("/data", 1, 2)).unwrap();
    run(fs.lstat("/data")).unwrap();
    let before = run(fs.lstat("/data")).unwrap();
    for (position, limit) in [(0, 1), (4095, 4096), (0, 0), (u64::MAX, 4096)] {
        assert!(
            handle
                .try_read_range_at_with_stat("/data", position, limit)
                .is_none()
        );
    }
    assert_eq!(run(fs.lstat("/data")).unwrap(), before);
    run(fs.truncate("/data", 4)).unwrap();
    run(fs.lstat("/data")).unwrap();
    let small = run(fs.lstat("/data")).unwrap();
    assert_eq!(small.size, 4);
    let allocated = fs.state_guard().unwrap().nodes[&small.ino]
        .data
        .bytes
        .capacity();
    assert!(allocated > 4 + 128);
    assert!(
        handle
            .try_read_range_at_with_stat("/data", 0, 4096)
            .is_none()
    );
    assert_eq!(run(fs.lstat("/data")).unwrap(), small);
}

#[test]
fn live_handle_read_range_checks_lengths_and_spare_capacity() {
    let mut bytes = Vec::with_capacity(1024);
    bytes.extend_from_slice(b"abcdefgh");
    let capacity = bytes.capacity();
    let owner = Arc::new(bytes);
    let slice = mount_rs_core::ReadRange::new(owner.clone(), 3, 4).unwrap();
    assert_eq!(slice.as_ref(), b"defg");
    assert_eq!(slice.retained_bytes(), capacity);
    assert!(mount_rs_core::ReadRange::new(owner.clone(), 5, 4).is_none());
    assert!(mount_rs_core::ReadRange::new(owner.clone(), usize::MAX, 3).is_none());
    assert!(mount_rs_core::ReadRange::from_shared(owner, 0, 3, 4).is_none());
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
fn inspecting_handles_keeps_live_clocks_aliases_and_pins_distinct() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"old")).unwrap();
    run(fs.link("/a", "/alias")).unwrap();
    let reader = run(fs.open("/a", "r", 0)).unwrap();
    let alias = run(fs.open("/alias", "r", 0)).unwrap();
    let pinned = run(fs.open("/alias", "r", 0)).unwrap();
    let before = run(pinned.pin_read_version()).unwrap().unwrap();
    let old_tag = run(pinned.content_tag()).unwrap();
    run(fs.write_file("/a", b"new bytes")).unwrap();
    run(fs.utimes("/a", -1, 10)).unwrap();
    let ino = run(fs.lstat("/a")).unwrap().ino;
    let initial = view_of(&fs, ino).unwrap();
    let (_, seen) = reader.try_read_range_at_with_stat("/a", 0, 9).unwrap();
    assert_ne!(seen.atime_ms, -1);
    assert!(alias.try_live_stat("/alias").is_none());
    assert_eq!(run(alias.stat()).unwrap(), seen);
    assert_eq!(run(pinned.stat()).unwrap(), before);
    assert_eq!(run(pinned.content_tag()).unwrap(), old_tag);
    assert_ne!(run(alias.content_tag()).unwrap(), old_tag);
    assert!(Arc::ptr_eq(&initial, &view_of(&fs, ino).unwrap()));
    run(fs.unlink("/alias")).unwrap();
    run(fs.write_file("/alias", b"replacement")).unwrap();
    let replacement = run(fs.lstat("/alias")).unwrap();
    let live = run(fs.lstat("/a")).unwrap();
    assert_ne!(live.ino, replacement.ino);
    assert_eq!(run(alias.stat()).unwrap(), live);
    assert!(alias.try_live_stat("/alias").is_none());
    assert_eq!(run(pinned.stat()).unwrap(), before);
    run(alias.close()).unwrap();
    run(fs.lstat("/a")).unwrap();
    assert_eq!(run(alias.stat()).unwrap_err().code, ErrorCode::Ebadf);
    assert_eq!(run(alias.content_tag()).unwrap_err().code, ErrorCode::Ebadf);
    assert_eq!(reader.try_live_stat("/a"), Some(live));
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
fn dropping_another_descriptor_preserves_live_reads_until_the_last_drop() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"abc")).unwrap();
    run(fs.link("/a", "/alias")).unwrap();
    run(fs.utimes("/a", -1, 2)).unwrap();
    let reader = run(fs.open("/a", "r", 0)).unwrap();
    let temp = run(fs.open("/alias", "r+", 0)).unwrap();
    let clone = Arc::clone(&temp);
    let ino = run(fs.lstat("/a")).unwrap().ino;
    let warm = view_of(&fs, ino).unwrap();
    let (queued, seen) = reader.try_read_range_at_with_stat("/a", 0, 3).unwrap();
    drop(temp);
    assert_eq!(fs.state_guard().unwrap().nodes[&ino].opens, 2);
    drop(clone);
    assert_eq!(fs.state_guard().unwrap().nodes[&ino].opens, 1);
    assert!(Arc::ptr_eq(&warm, &view_of(&fs, ino).unwrap()));
    assert_eq!(reader.try_live_stat("/a"), Some(seen.clone()));
    drop(reader);
    assert!(warm.stats().is_none());
    assert_eq!(fs.state_guard().unwrap().nodes[&ino].opens, 0);
    assert_eq!(run(fs.lstat("/alias")).unwrap(), seen);
    assert_eq!(queued.as_ref(), b"abc");
}

#[test]
fn dropping_a_pinned_descriptor_releases_old_bytes_and_keeps_the_new_view() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"old")).unwrap();
    let reader = run(fs.open("/a", "r", 0)).unwrap();
    let pinned = run(fs.open("/a", "r", 0)).unwrap();
    let ino = run(pinned.pin_read_version()).unwrap().unwrap().ino;
    let old = Arc::downgrade(&fs.state_guard().unwrap().nodes[&ino].data);
    run(fs.write_file("/a", b"new")).unwrap();
    let current = run(fs.lstat("/a")).unwrap();
    assert!(old.upgrade().is_some());
    drop(pinned);
    assert!(old.upgrade().is_none());
    assert_eq!(reader.try_live_stat("/a"), Some(current));
    let closing = run(fs.open("/a", "r", 0)).unwrap();
    run(closing.close()).unwrap();
    assert!(reader.try_live_stat("/a").is_none());
    drop(closing);
    assert_eq!(fs.state_guard().unwrap().nodes[&ino].opens, 1);
    run(fs.unlink("/a")).unwrap();
    drop(reader);
    assert!(!fs.state_guard().unwrap().nodes.contains_key(&ino));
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

fn only_view(fs: &MemoryFs) -> Option<Arc<ReadView>> {
    fs.inner
        .1
        .get()?
        .slots
        .iter()
        .find_map(|slot| slot.load_full())
}

fn view_of(fs: &MemoryFs, ino: u64) -> Option<Arc<ReadView>> {
    fs.inner.1.get()?.slots[view_index(ino)]
        .load_full()
        .filter(|v| v.stats.ino == ino)
}

#[test]
fn nofollow_observation_promotes_a_following_view_and_keeps_its_atime() {
    for initial in ["/file", "/link"] {
        let fs = MemoryFs::empty();
        run(fs.write_file("/file", b"contents")).unwrap();
        run(fs.symlink("/file", "/link")).unwrap();
        let handle = run(fs.open("/file", "r", 0)).unwrap();
        run(fs.utimes("/file", -11, 2)).unwrap();
        let before = run(fs.stat(initial)).unwrap();
        let old = view_of(&fs, before.ino).unwrap();
        assert!(old.followed);
        assert!(handle.try_live_stat("/file").is_none());
        let mut buf = [0; 4];
        assert_eq!(run(handle.read(&mut buf, Some(0))).unwrap(), 4);
        assert_eq!(&buf, b"cont");
        let accessed = old.stats().unwrap();
        assert_ne!(accessed.atime_ms, before.atime_ms);
        assert!(run(fs.lstat("/link")).unwrap().is_symbolic_link());
        assert!(handle.try_live_stat("/link").is_none());
        assert_eq!(run(fs.lstat("/file")).unwrap(), accessed);
        assert!(old.stats().is_none());
        assert_eq!(handle.try_live_stat("/file"), Some(accessed.clone()));
        assert!(handle.try_live_stat("/link").is_none());
        let current = view_of(&fs, before.ino).unwrap();
        assert!(!current.followed);
        assert_eq!(run(fs.stat("/link")).unwrap(), accessed);
        assert!(Arc::ptr_eq(&current, &view_of(&fs, before.ino).unwrap()));
        assert_eq!(handle.try_live_stat("/file"), Some(accessed));
    }
}
#[test]
fn shared_view_for_positioned_reads_reconciles_atime_before_snapshot() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/data", b"abcdef")).unwrap();
    let handle = run(fs.open("/data", "r", 0)).unwrap();
    run(fs.utimes("/data", -5, 17)).unwrap();
    assert_eq!(run(fs.lstat("/data")).unwrap().atime_ms, -5);
    let view = only_view(&fs).expect("warm after open");
    let mut out = [0; 3];
    assert_eq!(run(handle.read(&mut out, Some(2))).unwrap(), 3);
    assert_eq!(&out, b"cde");
    assert_eq!(run(handle.read(&mut out, Some(u64::MAX))).unwrap(), 0);
    let stats = run(fs.lstat("/data")).unwrap();
    assert!(stats.atime_ms >= 0);
    assert_eq!(stats.mtime_ms, 17);
    assert_eq!(run(handle.stat()).unwrap(), stats);
    assert!(Arc::ptr_eq(&view, &only_view(&fs).unwrap()));
    let snapshot = fs.snapshot_bytes().unwrap();
    assert!(view.stats().is_none());
    out.fill(9);
    assert!(view.read(&mut out, 0).is_none());
    assert_eq!(out, [9; 3]);
    let restored = MemoryFs::from_snapshot(&snapshot).unwrap();
    assert_eq!(run(restored.stat("/data")).unwrap(), stats);
    assert_eq!(run(handle.read(&mut out, None)).unwrap(), 3);
    assert_eq!(&out, b"abc");
}

#[test]
fn views_do_not_cross_pins_rebinds_symlinks_or_close() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"initial")).unwrap();
    run(fs.symlink("/a", "/alias")).unwrap();
    let pinned = run(fs.open("/a", "r", 0)).unwrap();
    let live = run(fs.open("/a", "r", 0)).unwrap();
    let original = run(fs.lstat("/a")).unwrap();
    let old = only_view(&fs).unwrap();
    assert_eq!(run(pinned.pin_read_version()).unwrap().unwrap(), original);
    run(fs.write_file("/a", b"changed")).unwrap();
    assert!(old.stats().is_none());
    assert_eq!(run(fs.stat("/alias")).unwrap().ino, original.ino);
    assert!(run(fs.lstat("/alias")).unwrap().is_symbolic_link());
    assert_eq!(run(fs.lstat("/a")).unwrap().ino, original.ino);
    let mut out = [0; 7];
    assert_eq!(run(pinned.read(&mut out, Some(0))).unwrap(), 7);
    assert_eq!(&out, b"initial");
    assert_eq!(run(pinned.stat()).unwrap(), original);
    assert_eq!(run(live.read(&mut out, Some(0))).unwrap(), 7);
    assert_eq!(&out, b"changed");
    run(fs.unlink("/a")).unwrap();
    run(fs.write_file("/a", b"rebound")).unwrap();
    let replacement = run(fs.open("/a", "r", 0)).unwrap();
    assert_ne!(run(fs.lstat("/a")).unwrap().ino, original.ino);
    assert_eq!(run(live.read(&mut out, Some(0))).unwrap(), 7);
    assert_eq!(&out, b"changed");
    run(live.close()).unwrap();
    run(fs.lstat("/a")).unwrap();
    assert_eq!(
        run(live.read(&mut out, Some(0))).unwrap_err().code,
        ErrorCode::Ebadf
    );
    assert_eq!(run(replacement.read(&mut out, Some(0))).unwrap(), 7);
    assert_eq!(&out, b"rebound");
}

#[test]
fn views_bound_file_capacity_keep_full_timestamp_range_and_release_before_write() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", &vec![1; VIEW_BYTES + 1])).unwrap();
    let handle = run(fs.open("/file", "r+", 0)).unwrap();
    run(fs.lstat("/file")).unwrap();
    assert!(only_view(&fs).as_ref().unwrap().data.is_none());
    run(handle.truncate(1)).unwrap();
    run(fs.lstat("/file")).unwrap();
    assert!(only_view(&fs).as_ref().unwrap().data.is_none());
    run(fs.utimes("/file", i64::MIN, 42)).unwrap();
    assert_eq!(run(fs.lstat("/file")).unwrap().atime_ms, i64::MIN);
    assert!(only_view(&fs).is_none());
    run(fs.utimes("/file", 1, 42)).unwrap();
    run(fs.write_file("/file", b"small")).unwrap();
    let inode = run(fs.lstat("/file")).unwrap().ino;
    let data = only_view(&fs)
        .as_ref()
        .unwrap()
        .data
        .as_ref()
        .unwrap()
        .bytes
        .as_ptr();
    run(handle.write(b"S", Some(0))).unwrap();
    assert_eq!(fs.lock().unwrap().nodes[&inode].data.bytes.as_ptr(), data);
    let path = format!("/{}", "a".repeat(VIEW_PATH));
    run(fs.write_file(&path, b"ok")).unwrap();
    for _ in 0..2 {
        assert_eq!(run(fs.lstat(&path)).unwrap().size, 2);
    }
    assert!(only_view(&fs).is_none());
}

#[test]
fn direct_output_copies_once_and_preserves_unused_bytes_and_cursor() {
    for size in [4096, VIEW_BYTES + 1] {
        let fs = MemoryFs::empty();
        let source = (0..size).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        run(fs.write_file("/file", &source)).unwrap();
        let handle = run(fs.open("/file", "r", 0)).unwrap();
        run(fs.utimes("/file", -18, 34)).unwrap();
        let initial = run(fs.lstat("/file")).unwrap();
        let mut out = [0xff; 4096];
        for (offset, count) in [
            (0, 4096),
            ((size - 257) as u64, 257),
            (size as u64, 0),
            (u64::MAX, 0),
        ] {
            out.fill(0xff);
            let (n, observed) = handle
                .try_read_into_at_with_stat("/file", offset, &mut out)
                .unwrap();
            assert_eq!(n, count);
            let start = usize::try_from(offset).unwrap_or(usize::MAX).min(size);
            assert_eq!(&out[..n], &source[start..start + n]);
            assert!(out[n..].iter().all(|&b| b == 0xff));
            assert_ne!(observed.atime_ms, initial.atime_ms);
            assert_eq!(observed, run(fs.lstat("/file")).unwrap());
        }
        assert_eq!(
            handle
                .try_read_into_at_with_stat("/file", 0, &mut [])
                .unwrap()
                .0,
            0
        );
        assert_eq!(run(handle.read(&mut out, None)).unwrap(), out.len());
        assert_eq!(&out[..], &source[..out.len()]);
    }
}

#[test]
fn direct_output_declines_busy_data_and_invalid_names_without_work() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", &vec![6; VIEW_BYTES + 1])).unwrap();
    run(fs.symlink("/file", "/link")).unwrap();
    let handle = run(fs.open("/file", "r", 0)).unwrap();
    let pinned = run(fs.open("/file", "r", 0)).unwrap();
    run(pinned.pin_read_version()).unwrap().unwrap();
    run(fs.utimes("/file", -19, 42)).unwrap();
    let initial = run(fs.lstat("/file")).unwrap();
    let mut out = [0xee; 4];
    let guard = fs.state_guard().unwrap();
    for (h, path) in [(&handle, "/file"), (&handle, "/link"), (&pinned, "/file")] {
        assert!(h.try_read_into_at_with_stat(path, 0, &mut out).is_none());
    }
    assert_eq!(out, [0xee; 4]);
    assert_eq!(handle.try_live_stat("/file").unwrap(), initial);
    // No access to the data allocation is needed at EOF.
    let (n, observed) = handle
        .try_read_into_at_with_stat("/file", initial.size, &mut out)
        .unwrap();
    assert_eq!(n, 0);
    assert_ne!(observed.atime_ms, initial.atime_ms);
    drop(guard);
    run(fs.rename("/file", "/old")).unwrap();
    run(fs.write_file("/file", b"new")).unwrap();
    run(fs.lstat("/file")).unwrap();
    assert!(
        handle
            .try_read_into_at_with_stat("/file", 0, &mut out)
            .is_none()
    );
    run(handle.close()).unwrap();
    run(fs.lstat("/old")).unwrap();
    assert!(
        handle
            .try_read_into_at_with_stat("/old", 0, &mut out)
            .is_none()
    );
    assert_eq!(out, [0xee; 4]);
}
#[test]
fn large_positioned_reads_keep_the_metadata_view_and_fold_atime() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", &vec![3; VIEW_BYTES + 1])).unwrap();
    let handle = run(fs.open("/file", "r", 0)).unwrap();
    run(fs.utimes("/file", -23, 1)).unwrap();
    let initial = run(fs.lstat("/file")).unwrap();
    let view = view_of(&fs, initial.ino).unwrap();
    assert!(view.data.is_none());
    let mut out = [0xff; 4096];
    for (offset, count) in [(2, 4096), (VIEW_BYTES as u64, 1), (u64::MAX, 0)] {
        out.fill(0xff);
        assert_eq!(run(handle.read(&mut out, Some(offset))).unwrap(), count);
        assert!(out[..count].iter().all(|&b| b == 3));
        assert!(out[count..].iter().all(|&b| b == 0xff));
        assert!(Arc::ptr_eq(&view, &view_of(&fs, initial.ino).unwrap()));
        assert_eq!(fs.state_guard().unwrap().history.shared_bytes, 0);
    }
    let after = run(fs.lstat("/file")).unwrap();
    assert_ne!(after.atime_ms, initial.atime_ms);
    assert_eq!(view.stats(), Some(after.clone()));
    let restored = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
    assert!(view.stats().is_none());
    assert_eq!(run(restored.lstat("/file")).unwrap(), after);
}

#[test]
fn metadata_only_read_admits_data_after_capacity_returns() {
    let fs = MemoryFs::empty();
    let limit = VIEW_TOTAL / VIEW_BYTES;
    let paths = (0..=limit).map(|i| format!("/f{i}")).collect::<Vec<_>>();
    let handles = paths
        .iter()
        .map(|path| {
            run(fs.write_file(path, &vec![4; VIEW_BYTES])).unwrap();
            run(fs.open(path, "r+", 0)).unwrap()
        })
        .collect::<Vec<_>>();
    let ids = paths
        .iter()
        .map(|path| run(fs.lstat(path)).unwrap().ino)
        .collect::<Vec<_>>();
    let full = view_of(&fs, ids[limit]).unwrap();
    assert!(full.data.is_none());
    assert_eq!(fs.state_guard().unwrap().history.shared_bytes, VIEW_TOTAL);
    let mut out = [0; 4];
    assert_eq!(run(handles[limit].read(&mut out, Some(0))).unwrap(), 4);
    assert_eq!(out, [4; 4]);
    assert!(Arc::ptr_eq(&full, &view_of(&fs, ids[limit]).unwrap()));
    assert_eq!(run(handles[0].write(b"y", Some(0))).unwrap(), 1);
    assert_eq!(run(handles[limit].read(&mut out, Some(0))).unwrap(), 4);
    assert_eq!(out, [4; 4]);
    assert!(full.stats().is_none());
    run(fs.lstat(&paths[limit])).unwrap();
    assert!(view_of(&fs, ids[limit]).unwrap().data.is_some());
    assert_eq!(fs.state_guard().unwrap().history.shared_bytes, VIEW_TOTAL);
}

#[test]
fn large_ordinary_reads_do_not_cross_replacements_or_pins() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", &vec![5; VIEW_BYTES + 1])).unwrap();
    let current = run(fs.open("/file", "r", 0)).unwrap();
    let pinned = run(fs.open("/file", "r", 0)).unwrap();
    run(pinned.pin_read_version()).unwrap().unwrap();
    let initial = run(fs.lstat("/file")).unwrap();
    let view = view_of(&fs, initial.ino).unwrap();
    run(fs.write_file("/file", &vec![7; VIEW_BYTES + 1])).unwrap();
    assert!(view.stats().is_none());
    let mut out = [0; 4096];
    for (h, expected) in [(&current, 7), (&pinned, 5)] {
        run(fs.lstat("/file")).unwrap();
        assert_eq!(run(h.read(&mut out, Some(1))).unwrap(), 4096);
        assert_eq!(out, [expected; 4096]);
    }
    run(current.close()).unwrap();
    run(fs.lstat("/file")).unwrap();
    assert!(
        run(current.read(&mut out, Some(0)))
            .unwrap_err()
            .is(ErrorCode::Ebadf)
    );
}
#[test]
fn published_views_do_not_tear_during_concurrent_replacements() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", &[3; 4096])).unwrap();
    let handle = run(fs.open("/file", "r", 0)).unwrap();
    let initial = run(fs.lstat("/file")).unwrap();
    let start = Barrier::new(4);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let mut out = [0; 4096];
                start.wait();
                for _ in 0..128 {
                    assert_eq!(run(handle.read(&mut out, Some(0))).unwrap(), out.len());
                    assert!(matches!(out[0], 3 | 4));
                    assert!(out.iter().all(|&b| b == out[0]));
                    assert_eq!(run(fs.lstat("/file")).unwrap().ino, initial.ino);
                }
            });
        }
        start.wait();
        for i in 0..128 {
            run(fs.write_file("/file", &[3 + i % 2; 4096])).unwrap();
        }
    });
    let mut out = [0; 4096];
    assert_eq!(run(handle.read(&mut out, Some(0))).unwrap(), out.len());
    assert_eq!(out, [4; 4096]);
}

#[test]
fn distinct_file_views_remain_warm_past_the_slot_limit() {
    for width in [4usize, 32, 128, 192] {
        let fs = MemoryFs::empty();
        let paths = (0..width).map(|i| format!("/d{i:03}")).collect::<Vec<_>>();
        let files = paths
            .iter()
            .enumerate()
            .map(|(i, path)| {
                run(fs.write_file(path, &[i as u8; 4096])).unwrap();
                run(fs.open(path, "r", 0)).unwrap()
            })
            .collect::<Vec<_>>();
        let ids = paths
            .iter()
            .map(|p| run(fs.lstat(p)).unwrap().ino)
            .collect::<Vec<_>>();
        let warm = width.min(VIEW_COUNT);
        let views = ids
            .iter()
            .take(warm)
            .map(|&ino| view_of(&fs, ino).unwrap())
            .collect::<Vec<_>>();
        for _ in 0..3 {
            for i in (0..width).rev() {
                let mut out = [0; 4096];
                assert_eq!(run(files[i].read(&mut out, Some(0))).unwrap(), 4096);
                assert_eq!(out, [i as u8; 4096]);
                assert_eq!(run(fs.lstat(&paths[i])).unwrap().ino, ids[i]);
            }
        }
        for (i, &ino) in ids.iter().enumerate() {
            if i < warm {
                assert!(Arc::ptr_eq(&views[i], &view_of(&fs, ino).unwrap()));
            } else {
                assert!(view_of(&fs, ino).is_none());
            }
        }
        let state = fs.state_guard().unwrap();
        assert_eq!(state.history.active.count_ones() as usize, warm);
        assert_eq!(state.history.shared_bytes, warm * 4096);
    }
}

#[test]
fn alias_observes_access_and_partial_writes_only_retire_their_own_view() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"abc")).unwrap();
    run(fs.write_file("/b", b"other")).unwrap();
    run(fs.link("/a", "/alias")).unwrap();
    run(fs.utimes("/a", -2, 17)).unwrap();
    let first = run(fs.open("/a", "r+", 0)).unwrap();
    let second = run(fs.open("/b", "r", 0)).unwrap();
    let a = run(fs.lstat("/a")).unwrap().ino;
    let b = run(fs.lstat("/b")).unwrap().ino;
    let old = view_of(&fs, a).unwrap();
    let other = view_of(&fs, b).unwrap();
    let mut buf = [0; 3];
    assert_eq!(run(first.read(&mut buf, Some(0))).unwrap(), 3);
    let alias = run(fs.lstat("/alias")).unwrap();
    assert_eq!(alias, run(fs.lstat("/a")).unwrap());
    assert!(alias.atime_ms >= 0);
    assert!(Arc::ptr_eq(&old, &view_of(&fs, a).unwrap()));
    run(first.write(b"!", Some(1))).unwrap();
    assert!(old.stats().is_none());
    assert_eq!(&old.data.as_ref().unwrap().bytes, b"abc");
    assert!(Arc::ptr_eq(&other, &view_of(&fs, b).unwrap()));
    assert_eq!(run(second.read(&mut buf, Some(0))).unwrap(), 3);
    assert_eq!(&buf, b"oth");
    let live = run(fs.lstat("/alias")).unwrap();
    let after = run(fs.lstat("/b")).unwrap();
    let snapshot = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
    assert!(other.stats().is_none());
    assert_eq!(run(snapshot.lstat("/a")).unwrap(), live);
    assert_eq!(run(snapshot.lstat("/b")).unwrap(), after);
    assert_eq!(run(snapshot.read_file("/alias")).unwrap(), b"a!c");
    run(fs.rename("/b", "/a")).unwrap();
    assert_eq!(run(fs.lstat("/a")).unwrap().ino, b);
    assert_eq!(run(fs.lstat("/alias")).unwrap().ino, a);
    assert_eq!(run(first.read(&mut buf, Some(0))).unwrap(), 3);
    assert_eq!(&buf, b"a!c");
}

#[test]
fn view_budget_charges_real_capacity_and_recycles_empty_spares() {
    let fs = MemoryFs::empty();
    let count = VIEW_TOTAL / VIEW_BYTES;
    let mut paths = Vec::new();
    let mut handles = Vec::new();
    for i in 0..=count {
        let path = format!("/p{i}");
        run(fs.write_file(&path, &vec![i as u8; VIEW_BYTES])).unwrap();
        handles.push(run(fs.open(&path, "r", 0)).unwrap());
        paths.push(path);
    }
    for (i, path) in paths.iter().enumerate() {
        let ino = run(fs.lstat(path)).unwrap().ino;
        assert_eq!(view_of(&fs, ino).unwrap().data.is_some(), i < count);
    }
    assert_eq!(fs.state_guard().unwrap().history.shared_bytes, VIEW_TOTAL);
    let mut buf = [0; 1];
    assert_eq!(run(handles[count].read(&mut buf, Some(0))).unwrap(), 1);
    assert_eq!(buf, [count as u8]);
    let state = fs.lock().unwrap();
    assert_eq!(state.history.shared_bytes, 0);
    assert_eq!(state.history.active, 0);
    assert!(state.history.spare.len() <= VIEW_COUNT);
    assert!(state.history.spare.iter().all(|v| v.data.is_none()));
}

#[test]
fn large_direct_reads_never_mix_bytes_and_attributes_across_replacements() {
    let fs = MemoryFs::empty();
    let small = VIEW_BYTES + 257;
    let large = VIEW_BYTES + 4096;
    run(fs.write_file_owned("/file", vec![0x21; small])).unwrap();
    let handle = run(fs.open("/file", "r", 0)).unwrap();
    let inode = run(fs.lstat("/file")).unwrap().ino;
    let observe = |offset: usize| {
        let mut out = [0xfc; 4096];
        let observed = handle.try_read_into_at_with_stat("/file", offset as u64, &mut out);
        let Some((n, stats)) = observed else {
            assert_eq!(out, [0xfc; 4096]);
            return false;
        };
        assert_eq!(stats.ino, inode);
        let (size, expected) = if stats.size == small as u64 {
            (small, 0x21)
        } else {
            assert_eq!(stats.size, large as u64);
            (large, 0x8c)
        };
        assert_eq!(n, (size - offset).min(out.len()));
        assert!(out[..n].iter().all(|&byte| byte == expected));
        assert!(out[n..].iter().all(|&byte| byte == 0xfc));
        true
    };
    assert!(observe(0));
    assert!(observe(0));
    let start = Barrier::new(4);
    std::thread::scope(|threads| {
        for _ in 0..3 {
            threads.spawn(|| {
                start.wait();
                for i in 0..256 {
                    observe(if i % 4 < 2 { 0 } else { VIEW_BYTES });
                }
            });
        }
        start.wait();
        for i in 0..128 {
            let (size, byte) = if i % 2 == 0 {
                (small, 0x21)
            } else {
                (large, 0x8c)
            };
            run(fs.write_file_owned("/file", vec![byte; size])).unwrap();
            let stat = run(fs.lstat("/file")).unwrap();
            assert_eq!(stat.ino, inode);
            assert_eq!(stat.size, size as u64);
        }
    });
    assert!(observe(VIEW_BYTES));
    assert!(observe(VIEW_BYTES));
    let expected = run(fs.lstat("/file")).unwrap();
    let restored = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
    assert_eq!(run(restored.lstat("/file")).unwrap(), expected);
}

#[test]
fn range_view_inode_collision_cannot_route_an_old_handle_to_the_replacement() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"old!")).unwrap();
    let first = run(fs.lstat("/a")).unwrap().ino;
    // Skip unused IDs just as a create/unlink loop would.
    fs.lock().unwrap().next_ino = first + VIEW_COUNT as u64;
    run(fs.write_file("/b", b"next")).unwrap();
    let old = run(fs.open("/a", "r+", 0)).unwrap();
    let new = run(fs.open("/b", "r+", 0)).unwrap();
    run(fs.utimes("/a", -11, 1)).unwrap();
    run(fs.utimes("/b", -12, 2)).unwrap();
    let a = run(fs.lstat("/a")).unwrap();
    let b = run(fs.lstat("/b")).unwrap();
    assert_ne!(a.ino, b.ino);
    assert_eq!(view_index(a.ino), view_index(b.ino));
    assert_eq!(a.atime_ms, -11);
    assert_eq!(b.atime_ms, -12);
    assert!(new.try_live_stat("/a").is_none());
    assert!(new.try_read_range_at_with_stat("/a", 0, 4).is_none());
    new.try_visit_read_at("/a", 0, 4, &mut |_, _| panic!("wrong inode"));
    assert_eq!(run(new.write(b"N", Some(0))).unwrap(), 1);
    assert_eq!(old.try_live_stat("/a"), Some(a));
    run(fs.rename("/b", "/a")).unwrap();
    let current = run(fs.lstat("/a")).unwrap();
    assert_eq!(current.ino, b.ino);
    assert_eq!(current.atime_ms, -12);
    assert!(old.try_live_stat("/a").is_none());
    assert!(old.try_read_range_at_with_stat("/a", 0, 4).is_none());
    let mut buffer = [0; 4];
    assert_eq!(run(old.read(&mut buffer, Some(0))).unwrap(), 4);
    assert_eq!(&buffer, b"old!");
    run(old.close()).unwrap();
    assert_eq!(new.try_live_stat("/a"), Some(current));
    let (range, stats) = new.try_read_range_at_with_stat("/a", 0, 4).unwrap();
    assert_eq!(range.as_ref(), b"Next");
    assert_eq!(stats.ino, b.ino);
}

#[test]
fn range_view_late_visitor_cannot_undo_a_snapshot_or_an_explicit_alias_time() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", b"abc")).unwrap();
    run(fs.link("/file", "/alias")).unwrap();
    let handle = run(fs.open("/file", "r", 0)).unwrap();
    run(fs.utimes("/alias", -1, 42)).unwrap();
    let initial = run(fs.lstat("/file")).unwrap();
    let old = view_of(&fs, initial.ino).unwrap();
    let mut called = false;
    handle.try_visit_read_at("/file", 0, 3, &mut |bytes, stats| {
        assert!(!std::mem::replace(&mut called, true));
        assert_ne!(stats.atime_ms, -1);
        let snapshot = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
        assert_eq!(&run(snapshot.lstat("/alias")).unwrap(), stats);
        run(fs.utimes("/alias", -55, 99)).unwrap();
        let replacement = run(fs.lstat("/file")).unwrap();
        assert_eq!((replacement.atime_ms, replacement.mtime_ms), (-55, 99));
        assert!(old.range_at(0, 1).is_none());
        assert_eq!(bytes, b"abc");
    });
    assert!(called);
    let current = handle.try_live_stat("/file").unwrap();
    assert_eq!((current.atime_ms, current.mtime_ms), (-55, 99));
    let snapshot = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
    assert_eq!(run(snapshot.lstat("/alias")).unwrap(), current);
}

#[test]
fn range_view_retention_boundary_and_last_queued_owner_release() {
    let fs = MemoryFs::empty();
    run(fs.write_file_owned("/data", vec![7; 4096])).unwrap();
    let handle = run(fs.open("/data", "r", 0)).unwrap();
    run(fs.utimes("/data", -33, 17)).unwrap();
    let initial = run(fs.lstat("/data")).unwrap();
    let old = Arc::downgrade(&fs.state_guard().unwrap().nodes[&initial.ino].data);
    assert!(
        handle
            .try_read_range_at_with_stat("/data", 129, 4096)
            .is_none()
    );
    assert_eq!(handle.try_live_stat("/data"), Some(initial));
    let (range, accessed) = handle
        .try_read_range_at_with_stat("/data", 128, 4096)
        .unwrap();
    assert_eq!(range.len(), 3968);
    assert_eq!(range.retained_bytes(), 4096);
    assert_ne!(accessed.atime_ms, -33);
    let queued = range.clone();
    run(fs.write_file("/data", b"replacement")).unwrap();
    drop(range);
    assert_eq!(fs.state_guard().unwrap().history.shared_bytes, 0);
    assert!(old.upgrade().is_some());
    assert_eq!(queued.as_ref(), &[7; 3968]);
    drop(queued);
    assert!(
        old.upgrade().is_none(),
        "retired cache held the old allocation"
    );
}

fn guarded_path(fs: &MemoryFs, path: &str) -> PathGuard {
    PathGuard {
        path: path.into(),
        identity: PathIdentity::from_stats(&run(fs.lstat(path)).unwrap()).unwrap(),
    }
}

#[test]
fn read_only_namespace_queries_keep_views_and_observe_live_access_times() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/file", b"original")).unwrap();
    run(fs.symlink("/file", "/link")).unwrap();
    run(fs.utimes("/file", -1, 7)).unwrap();
    run(fs.utimes("/", -2, 9)).unwrap();
    let reader = run(fs.open("/file", "r", 0)).unwrap();
    let target = guarded_path(&fs, "/file");
    let view = view_of(&fs, target.identity.ino).unwrap();
    let (_, observed) = reader.try_read_range_at_with_stat("/file", 0, 8).unwrap();
    assert_ne!(observed.atime_ms, -1);
    assert_eq!(fs.state_guard().unwrap().nodes[&observed.ino].atime_ms, -1);

    run(fs.statfs("/link")).unwrap();
    assert_eq!(run(fs.readlink("/link")).unwrap(), "/file");
    assert_eq!(run(fs.readdir("/")).unwrap().len(), 2);
    let page = DirectoryPage {
        after: None,
        exclude_prefix: None,
        limit: 1,
    };
    let (entries, more) = run(fs.readdir_page_bounded("/", 2, page)).unwrap();
    assert_eq!(entries.len(), 1);
    assert!(more);
    assert_ne!(run(fs.lstat("/")).unwrap().atime_ms, -2);
    let (stats, tag) = run(fs.stat_with_content_tag("/link")).unwrap();
    assert_eq!(observed, stats);
    assert!(tag.is_some());
    let GuardedReadResult::Stat(stats) =
        run(fs.guarded_read(GuardedRead::Stat { target })).unwrap()
    else {
        panic!("expected guarded stat")
    };
    assert_eq!(stats, observed);
    let GuardedReadResult::Lookup { child, .. } = run(fs.guarded_read(GuardedRead::Lookup {
        parent: guarded_path(&fs, "/"),
        name: "file".into(),
    }))
    .unwrap() else {
        panic!("expected guarded lookup")
    };
    assert_eq!(child, observed);
    assert!(Arc::ptr_eq(&view, &view_of(&fs, observed.ino).unwrap()));
    let restored = MemoryFs::from_snapshot(&fs.snapshot_bytes().unwrap()).unwrap();
    assert_eq!(run(restored.stat("/link")).unwrap(), observed);
}

#[test]
fn guarded_listing_freezes_only_its_children_and_preserves_colliding_slots() {
    let fs = MemoryFs::empty();
    run(fs.mkdir("/d", MkdirOptions::default())).unwrap();
    run(fs.write_file("/d/file", b"inside")).unwrap();
    run(fs.link("/d/file", "/d/alias")).unwrap();
    run(fs.write_file("/other", b"outside")).unwrap();
    let other_id = run(fs.lstat("/other")).unwrap().ino;
    fs.lock().unwrap().next_ino = other_id + VIEW_COUNT as u64;
    run(fs.write_file("/d/collision", b"cold")).unwrap();
    run(fs.utimes("/d/file", -1, 5)).unwrap();
    let inside = run(fs.open("/d/file", "r", 0)).unwrap();
    let other = run(fs.open("/other", "r", 0)).unwrap();
    let initial = run(fs.lstat("/other")).unwrap();
    let warm = view_of(&fs, other_id).unwrap();
    let collision = run(fs.lstat("/d/collision")).unwrap();
    assert_eq!(view_index(collision.ino), view_index(other_id));
    assert_eq!(
        run(fs.stat_with_content_tag("/d/collision")).unwrap().0,
        collision
    );
    run(fs.lstat("/d/file")).unwrap();
    let (_, accessed) = inside.try_read_range_at_with_stat("/d/file", 0, 6).unwrap();
    assert_ne!(accessed.atime_ms, -1);
    let list = |max_entries| {
        run(fs.guarded_read(GuardedRead::Readdir {
            directory: guarded_path(&fs, "/d"),
            max_entries,
        }))
    };
    assert_eq!(list(2).unwrap_err().code, ErrorCode::Eoverflow);
    assert!(inside.try_live_stat("/d/file").is_some());
    let GuardedReadResult::Directory { entries, .. } = list(3).unwrap() else {
        panic!("expected guarded listing")
    };
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].stats, accessed);
    assert_eq!(entries[1].stats, accessed);
    assert_eq!(entries[2].stats, collision);
    assert_eq!(run(fs.lstat("/d/alias")).unwrap(), accessed);
    assert_eq!(other.try_live_stat("/other"), Some(initial));
    assert!(Arc::ptr_eq(&warm, &view_of(&fs, other_id).unwrap()));
}

#[test]
fn path_mutations_retire_aliases_but_preserve_unrelated_views() {
    for operation in [
        "replace", "truncate", "open", "setattr", "chmod", "chown", "utimes",
    ] {
        let fs = MemoryFs::empty();
        run(fs.write_file("/hot", b"hot")).unwrap();
        run(fs.write_file("/target", b"old")).unwrap();
        run(fs.link("/target", "/alias")).unwrap();
        run(fs.symlink("/alias", "/link")).unwrap();
        run(fs.utimes("/target", -1, 20)).unwrap();
        let hot = run(fs.open("/hot", "r", 0)).unwrap();
        let target = run(fs.open("/target", "r", 0)).unwrap();
        let initial = run(fs.lstat("/hot")).unwrap();
        let warm = view_of(&fs, initial.ino).unwrap();
        let before = run(fs.lstat("/target")).unwrap();
        let old = view_of(&fs, before.ino).unwrap();
        let guard = guarded_path(&fs, "/alias");
        let (queued, accessed) = target.try_read_range_at_with_stat("/target", 0, 3).unwrap();
        assert_ne!(accessed.atime_ms, -1);
        match operation {
            "replace" => run(fs.write_file("/link", b"newer")).unwrap(),
            "truncate" => run(fs.truncate("/alias", 1)).unwrap(),
            "open" => {
                let _ = run(fs.open("/link", "w", 0)).unwrap();
            }
            "setattr" => {
                run(fs.guarded_mutation(GuardedMutation::Setattr {
                    target: guard,
                    change: GuardedSetattr {
                        size: Some(2),
                        ..Default::default()
                    },
                }))
                .unwrap();
            }
            "chmod" => run(fs.chmod("/link", 0o620)).unwrap(),
            "chown" => run(fs.chown("/alias", 19, 21)).unwrap(),
            "utimes" => run(fs.utimes("/link", -7, 22)).unwrap(),
            _ => unreachable!(),
        }
        assert_eq!(queued.as_ref(), b"old");
        assert!(old.stats().is_none(), "{operation}");
        assert_eq!(
            hot.try_live_stat("/hot").as_ref(),
            Some(&initial),
            "{operation}"
        );
        assert!(Arc::ptr_eq(&warm, &view_of(&fs, initial.ino).unwrap()));
        let after = run(fs.lstat("/target")).unwrap();
        assert_eq!(after.ino, before.ino);
        assert_eq!(
            after.atime_ms,
            if operation == "utimes" {
                -7
            } else {
                accessed.atime_ms
            }
        );
        match operation {
            "replace" => assert_eq!(after.size, 5),
            "truncate" => assert_eq!(after.size, 1),
            "open" => assert_eq!(after.size, 0),
            "setattr" => assert_eq!(after.size, 2),
            "chmod" => assert_eq!(after.mode & 0o777, 0o620),
            "chown" => assert_eq!((after.uid, after.gid), (19, 21)),
            "utimes" => assert_eq!(after.mtime_ms, 22),
            _ => unreachable!(),
        }
    }
}

#[test]
fn path_mutations_check_exact_inode_even_when_slots_collide() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/hot", b"hot")).unwrap();
    let ino = run(fs.lstat("/hot")).unwrap().ino;
    fs.lock().unwrap().next_ino = ino + VIEW_COUNT as u64;
    run(fs.write_file("/other", b"other")).unwrap();
    let hot = run(fs.open("/hot", "r", 0)).unwrap();
    run(fs.lstat("/hot")).unwrap();
    let warm = view_of(&fs, ino).unwrap();
    let guard = guarded_path(&fs, "/other");
    assert_eq!(view_index(guard.identity.ino), view_index(ino));
    let (_, accessed) = hot.try_read_range_at_with_stat("/hot", 0, 3).unwrap();
    run(fs.write_file("/other", b"cold")).unwrap();
    run(fs.truncate("/other", 1)).unwrap();
    run(fs.guarded_mutation(GuardedMutation::Setattr {
        target: guard,
        change: GuardedSetattr {
            mode: Some(0o610),
            ..Default::default()
        },
    }))
    .unwrap();
    assert!(Arc::ptr_eq(&warm, &view_of(&fs, ino).unwrap()));
    assert_eq!(hot.try_live_stat("/hot"), Some(accessed.clone()));
    run(fs.write_file("/created", b"new")).unwrap();
    assert!(warm.stats().is_none());
    assert_eq!(run(fs.lstat("/hot")).unwrap(), accessed);
}

#[test]
fn open_defers_retirement_until_pin_write_or_truncate() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/a", b"old")).unwrap();
    run(fs.write_file("/b", b"other")).unwrap();
    run(fs.utimes("/a", -1, 2)).unwrap();
    let live = run(fs.open("/a", "r", 0)).unwrap();
    let other = run(fs.open("/b", "r", 0)).unwrap();
    let b = run(fs.lstat("/b")).unwrap();
    let target = guarded_path(&fs, "/a");
    let (_, accessed) = live.try_read_range_at_with_stat("/a", 0, 3).unwrap();
    let writer = run(fs.open("/a", "r+", 0)).unwrap();
    let open = |flags| {
        let GuardedMutationResult::Opened { handle, .. } =
            run(fs.guarded_mutation(GuardedMutation::Open {
                parent: guarded_path(&fs, "/"),
                name: "a".into(),
                observed: ObservedEntry::Identity(target.identity),
                flags,
                mode: 0,
            }))
            .unwrap()
        else {
            panic!("expected guarded open")
        };
        handle
    };
    let pinned = open(OpenFlags::READ_ONLY);
    assert_eq!(pinned.try_live_stat("/a"), Some(accessed.clone()));
    assert_eq!(run(pinned.pin_read_version()).unwrap(), Some(accessed));
    run(fs.lstat("/a")).unwrap();
    assert_eq!(run(writer.write(b"new", Some(0))).unwrap(), 3);
    assert!(live.try_live_stat("/a").is_none());
    assert_eq!(other.try_live_stat("/b"), Some(b));
    run(fs.lstat("/a")).unwrap();
    let (queued, _) = live.try_read_range_at_with_stat("/a", 0, 3).unwrap();
    let truncated = open(OpenFlags {
        write: true,
        truncate: true,
        ..OpenFlags::READ_ONLY
    });
    assert!(live.try_live_stat("/a").is_none());
    assert_eq!(run(truncated.stat()).unwrap().size, 0);
    assert_eq!(queued.as_ref(), b"new");
    let mut out = [0; 3];
    assert_eq!(run(pinned.read(&mut out, Some(0))).unwrap(), 3);
    assert_eq!(&out, b"old");
}

#[test]
fn create_capable_open_retires_only_when_it_changes_a_file_or_name() {
    let fs = MemoryFs::empty();
    run(fs.write_file("/existing", b"old")).unwrap();
    run(fs.symlink("/existing", "/link")).unwrap();
    run(fs.utimes("/existing", -13, 7)).unwrap();
    let live = run(fs.open("/existing", "r", 0)).unwrap();
    let target = guarded_path(&fs, "/existing");
    let (_, observed) = live.try_read_range_at_with_stat("/existing", 0, 3).unwrap();
    let read_create = OpenFlags {
        create: true,
        ..OpenFlags::READ_ONLY
    };
    let maybe = run(fs.try_open_with_create_owner("/link", read_create, 0o644, 47, 63))
        .unwrap()
        .unwrap();
    let GuardedMutationResult::Opened { handle: append, .. } =
        run(fs.guarded_mutation(GuardedMutation::Open {
            parent: guarded_path(&fs, "/"),
            name: "existing".into(),
            observed: ObservedEntry::Identity(target.identity),
            flags: OpenFlags::parse("a", "/existing").unwrap(),
            mode: 0o600,
        }))
        .unwrap()
    else {
        panic!("expected guarded open")
    };
    // Exclusive create fails before mutation and leaves the same clock live.
    assert!(matches!(run(fs.open("/existing", "wx", 0)), Err(e) if e.code == ErrorCode::Eexist));
    assert_eq!(live.try_live_stat("/existing"), Some(observed.clone()));
    assert_eq!(maybe.try_live_stat("/existing"), Some(observed.clone()));
    assert_eq!(append.try_live_stat("/existing"), Some(observed.clone()));
    let created = run(fs.try_open_with_create_owner("/new", read_create, 0o644, 47, 63))
        .unwrap()
        .unwrap();
    let owner = run(created.stat()).unwrap();
    assert_eq!((owner.uid, owner.gid), (47, 63));
    assert!(live.try_live_stat("/existing").is_none());
    assert_eq!(run(fs.lstat("/existing")).unwrap(), observed);
    let truncated = run(fs.open("/link", "w", 0)).unwrap();
    assert!(live.try_live_stat("/existing").is_none());
    assert_eq!(run(truncated.stat()).unwrap().size, 0);
    assert_eq!(
        run(fs.lstat("/existing")).unwrap().atime_ms,
        observed.atime_ms
    );
}
