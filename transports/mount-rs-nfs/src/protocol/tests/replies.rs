use super::*;

#[test]
fn short_responses_fit_the_shared_slot_and_match_every_framing_path() {
    use std::sync::Arc;
    // Compare against the actual prior variant shapes so this works
    // regardless of the target's enum discriminant placement.
    #[allow(dead_code)]
    enum BeforeShort {
        Inline([u8; 4 + GETATTR_REPLY_SIZE]),
        Heap(Vec<u8>),
        Page(ReadFrame),
        Shared {
            header: [u8; 4 + ReadReply::DATA],
            data: mount_rs_core::ReadRange,
        },
    }
    assert_eq!(
        std::mem::size_of::<ReplyBytes>(),
        std::mem::size_of::<BeforeShort>()
    );
    let attr = fattr_of(&sample_stats(), 0x7fff_ffff_ffff_fff0);
    for n in 0..=SHORT_MAX + 4 {
        let payload = (0..n).map(|i| (i * 3) as u8).collect::<Vec<_>>();
        for eof in [false, true] {
            let mut held = Vec::with_capacity(512);
            held.extend_from_slice(&payload);
            let owner = Arc::new(held);
            let weak = Arc::downgrade(&owner);
            let range = mount_rs_core::ReadRange::new(owner, 0, n).unwrap();
            let mut page = ReadFrame::for_read(READ_PAGE).unwrap();
            page.payload_mut().fill(0xff);
            page.payload_mut()[..n].copy_from_slice(&payload);
            let expected = ReadReply::from_slice(7, &payload, &attr, eof);
            let wire = crate::rpc::frame_record(&expected).unwrap();
            for mut reply in [
                ReplyBytes::read_slice(7, &payload, &attr, eof),
                ReplyBytes::read_range(7, &attr, eof, range),
                page.finish(7, n, &attr, eof),
            ] {
                assert!(weak.upgrade().is_none());
                assert_eq!(matches!(reply, ReplyBytes::Short { .. }), n <= SHORT_MAX);
                assert_eq!(reply.len(), expected.len());
                assert_eq!(reply.parts(), (expected.as_slice(), &[][..]));
                assert_eq!(reply.framed().unwrap(), wire);
                let mark = reply.prepare_vectored().unwrap();
                let (head, tail) = reply.vectored_parts(&mark);
                assert_eq!([head, tail].concat(), wire);
                if n <= SHORT_MAX {
                    assert!(tail.is_empty());
                    assert_eq!(head.len(), 4 + ReadReply::DATA + xdr_align(n));
                }
            }
        }
    }
}

#[test]
fn directly_filled_pages_hide_the_unused_suffix_and_zero_xdr_padding() {
    let attr = fattr_of(&sample_stats(), 0x9345_abcd);
    for n in [0, 1, 257, 4095, 4097, 16384] {
        assert!(ReadFrame::for_read(n).is_none());
    }
    for n in [0, 1, 2, 3, 4, 257, 3968, 4093, 4094, 4095, 4096] {
        let mut page = ReadFrame::for_read(READ_PAGE).unwrap();
        let original = page.payload_mut().as_ptr();
        let payload = vec![0x83; n];
        page.payload_mut().fill(0xfc);
        page.payload_mut()[..n].copy_from_slice(&payload);
        let mut reply = page.finish(28, n, &attr, true);
        let expected = ReadReply::from_slice(28, &payload, &attr, true);
        assert_eq!(reply.parts().0, expected.as_slice());
        let wire = crate::rpc::frame_record(&expected).unwrap();
        let mark = reply.prepare_vectored().unwrap();
        let (head, tail) = reply.vectored_parts(&mark);
        assert_eq!([head, tail].concat(), wire);
        if n == READ_PAGE {
            assert_eq!(head[4 + ReadReply::DATA..].as_ptr(), original);
            assert!(tail.is_empty());
        } else if n <= SHORT_MAX {
            assert!(matches!(&reply, ReplyBytes::Short { .. }));
            assert!(tail.is_empty());
        } else {
            assert!(
                matches!(&reply,ReplyBytes::Tail(v) if v.0.capacity()>=wire.len() && v.0.capacity()<wire.len()+TAIL_STEP)
            );
            assert!(tail.is_empty());
            if n > READ_PAGE - TAIL_STEP {
                assert_eq!(head[TAIL_PREFIX..].as_ptr(), original);
            }
        }
    }
}

#[test]
fn two_consecutive_ready_groups_reuse_every_full_page() {
    std::thread::spawn(|| {
        let count = || READ_FRAMES.with(|pool| pool.len.get());
        let group = || {
            (0..64)
                .map(|_| ReadFrame::for_read(READ_PAGE).unwrap())
                .collect::<Vec<_>>()
        };
        let addresses = |frames: &[ReadFrame]| {
            let mut ptrs = frames
                .iter()
                .map(|frame| frame.0.as_ptr())
                .collect::<Vec<_>>();
            ptrs.sort_unstable();
            ptrs
        };
        assert_eq!(count(), 0);
        let first = group();
        let warm = addresses(&first);
        assert!(warm.windows(2).all(|two| two[0] != two[1]));
        drop(first);
        assert_eq!(count(), 64);
        let second = group();
        assert_eq!(count(), 0);
        assert_eq!(addresses(&second), warm);
        // Live pages belong to the socket, even if the free pool overflows.
        let other = group();
        assert!(
            addresses(&other)
                .iter()
                .all(|p| warm.binary_search(p).is_err())
        );
        drop(other);
        drop(second);
        assert_eq!(count(), 64);
    })
    .join()
    .unwrap();
}

#[test]
fn page_frames_recycle_only_when_released_and_overwrite_every_byte() {
    std::thread::spawn(|| {
        let size = || READ_FRAMES.with(|pool| pool.len.get());
        assert_eq!(size(), 0);
        let mut attr = fattr_of(&sample_stats(), 0x1234_5678);
        let make = |n: u8, attr: &Fattr3| {
            ReplyBytes::read_slice(u32::from(n), &[n; READ_PAGE], attr, n.is_multiple_of(2))
        };
        let mut held = make(17, &attr);
        let mark = held.prepare_vectored().unwrap();
        let ptr = held.vectored_parts(&mark).0.as_ptr();
        let second = make(8, &attr);
        assert_ne!(second.parts().0.as_ptr(), held.parts().0.as_ptr());
        drop(second);
        assert_eq!(size(), 1);
        drop(held);
        assert_eq!(size(), 2);
        attr.uid = 0xdead_beef;
        let mut reused = make(26, &attr);
        let expected = ReadReply::from_slice(26, &[26; READ_PAGE], &attr, true);
        let wire = crate::rpc::frame_record(&expected).unwrap();
        assert_eq!(reused.parts(), (expected.as_slice(), &[][..]));
        assert_eq!(reused.len(), expected.len());
        assert_eq!(reused.framed().unwrap(), wire);
        let mark = reused.prepare_vectored().unwrap();
        let (head, tail) = reused.vectored_parts(&mark);
        assert_eq!(head.as_ptr(), ptr);
        assert_eq!(head, wire.as_slice());
        assert!(tail.is_empty());
        // A task may move between workers before the socket flush.
        std::thread::spawn(move || {
            drop(reused);
            assert_eq!(READ_FRAMES.with(|pool| pool.len.get()), 1);
        })
        .join()
        .unwrap();
        assert_eq!(size(), 1);
        let all = (0..FRAME_SLOTS + 3)
            .map(|i| make(i as u8, &attr))
            .collect::<Vec<_>>();
        assert_eq!(size(), 0);
        drop(all);
        assert_eq!(size(), FRAME_SLOTS);
        for n in [0, 1, 257, 4095, 4097, 16384] {
            let bytes = vec![0xee; n];
            let reply = ReplyBytes::read_slice(7, &bytes, &attr, true);
            assert_eq!(matches!(reply, ReplyBytes::Heap(_)), n > READ_PAGE);
            assert_eq!(
                matches!(reply, ReplyBytes::Tail(_)),
                n > SHORT_MAX && n < READ_PAGE
            );
            assert_eq!(
                reply.parts().0,
                ReadReply::from_slice(7, &bytes, &attr, true).as_slice()
            );
            if n > READ_PAGE - TAIL_STEP && n < READ_PAGE {
                assert_eq!(size(), FRAME_SLOTS - 1);
            }
            drop(reply);
            assert_eq!(size(), FRAME_SLOTS);
        }
    })
    .join()
    .unwrap();
}

#[test]
fn retained_read_replies_preserve_the_slice_and_match_the_wire_codec() {
    use std::sync::Arc;
    let mut attr = fattr_of(&sample_stats(), 0x9034_5678_ffff_ffff);
    attr.size = 0x1_0000_007d;
    attr.used = 0x2_1001_00ae;
    for (offset, len, spare) in [
        (0usize, 0usize, 0usize),
        (1, 0, 1),
        (2, 1, 3),
        (3, 2, 5),
        (4, 3, 4),
        (5, 4, 5),
        (7, 4093, 0),
        (0, 4096, 0),
        (64, 4096, 64),
        (64, 4096, 65),
        (1, 4096, 1 << 20),
        (1, 4097, 1 << 20),
        (7, 8192, 1 << 20),
        (0, 16 * 1024, 0),
    ] {
        for eof in [false, true] {
            let xid = 0x7123_4567;
            let mut bytes = Vec::with_capacity(offset + len + spare);
            bytes.extend((0..offset + len).map(|i| (i % 251) as u8));
            let owner = Arc::new(bytes);
            let weak = Arc::downgrade(&owner);
            let ptr = owner[offset..].as_ptr();
            let expected = Read3res {
                status: NFS3_OK,
                attributes: Some(attr.clone()),
                count: len as u32,
                eof,
                data: owner[offset..].to_vec(),
            };
            let range = mount_rs_core::ReadRange::new(owner, offset, len).unwrap();
            let can_share = len.is_multiple_of(4) && range.retained_bytes() <= len + 128;
            let reply = ReplyBytes::read_range(xid, &attr, eof, range);
            let (head, part) = reply.parts();
            if can_share {
                assert!(matches!(reply, ReplyBytes::Shared { .. }));
                assert_eq!(head.len(), 128);
                assert_eq!(part.as_ptr(), ptr);
                assert!(weak.upgrade().is_some());
            } else {
                assert!(part.is_empty());
                assert!(weak.upgrade().is_none());
                if len == READ_PAGE {
                    assert!(
                        matches!(&reply,ReplyBytes::Page(page) if page.0.capacity()==PAGE_FRAME)
                    );
                } else if len <= SHORT_MAX {
                    assert!(matches!(reply, ReplyBytes::Short { .. }));
                } else if len < READ_PAGE {
                    assert!(
                        matches!(&reply,ReplyBytes::Tail(v) if v.0.capacity() < v.0.len()+TAIL_STEP)
                    );
                } else {
                    assert!(matches!(&reply,ReplyBytes::Heap(v) if v.capacity()==v.len()));
                }
            }
            let mut writer = XdrWriter::new();
            crate::rpc::write_accepted_reply_header(&mut writer, xid);
            write_read_res(&mut writer, &expected);
            let direct = writer.into_bytes();
            assert_eq!(reply.len(), direct.len());
            assert_eq!([head, part].concat(), direct);
            assert_eq!(
                reply.framed().unwrap(),
                crate::rpc::frame_record(&direct).unwrap()
            );
            drop(reply);
            assert!(weak.upgrade().is_none());
        }
    }
}

#[test]
fn inline_getattr_matches_the_encoder_and_leaves_heap_replies_in_place() {
    let mut attr = fattr_of(&sample_stats(), 0x8899_aabb_ccdd_eeff);
    attr.size = 0xdead_beef_0123_4567;
    attr.used = u64::MAX;
    attr.fsid = 0x8899_1212_3434_5656;
    for xid in [0, 0x1234_5678, u32::MAX] {
        let reply = ReplyBytes::getattr(xid, &attr);
        let mut w = XdrWriter::new();
        crate::rpc::write_accepted_reply_header(&mut w, xid);
        write_getattr_res(
            &mut w,
            &Getattr3res {
                status: NFS3_OK,
                attributes: Some(attr.clone()),
            },
        );
        let expected = w.into_bytes();
        assert_eq!(reply.len(), 112);
        assert_eq!(reply.parts(), (expected.as_slice(), &[][..]));
    }
    let large = vec![0x7c; 4224];
    let ptr = large.as_ptr();
    let reply = ReplyBytes::from(large);
    assert_eq!(reply.parts().0.as_ptr(), ptr);
    assert_eq!(reply.len(), 4224);
}

#[test]
fn read_packet_matches_public_codec_for_every_padding_and_metadata_form() {
    let xid = 0x9137_5a94;
    let mut attr = fattr_of(&sample_stats(), 0xdead_beef_1122_3344);
    attr.size = 0xaabb_ccdd_1122_3344;
    attr.used = 0x1234_5678_9101_1121;
    attr.fsid = 0x7945_ab23_8910_ff01;
    attr.rdev = SpecData3 {
        major: 19,
        minor: 11,
    };
    for metadata in [None, Some(&attr)] {
        for (count, len) in [
            (0, 0),
            (1, 1),
            (2, 2),
            (3, 3),
            (4, 4),
            (31, 19),
            (4096, 4093),
            (4096, 4096),
            (1 << 20, 0),
            (1 << 20, 7),
        ] {
            for eof in [false, true] {
                let mut packet = ReadReply::new(count);
                assert_eq!(packet.payload_mut().len(), count);
                packet.payload_mut().fill(0xac);
                let desired = Read3res {
                    status: NFS3_OK,
                    attributes: metadata.cloned(),
                    count: len as u32,
                    eof,
                    data: vec![0x39; len],
                };
                packet.payload_mut()[..len].copy_from_slice(&desired.data);
                let reply = packet.finish(xid, len, metadata, eof);
                let mut w = XdrWriter::new();
                crate::rpc::write_accepted_reply_header(&mut w, xid);
                write_read_res(&mut w, &desired);
                assert_eq!(reply, w.into_bytes());
                let (_, mut r) = crate::rpc::decode_reply(&reply).unwrap();
                assert_eq!(read_read_res(&mut r, count).unwrap(), desired);
                r.end("read reply").unwrap();
                if count == 1 << 20 {
                    assert_eq!(reply.capacity(), reply.len());
                }
            }
        }
        let reply = ReadReply::failure(xid, NFS3ERR_IO, metadata.cloned());
        let (_, mut reader) = crate::rpc::decode_reply(&reply).unwrap();
        let parsed = read_read_res(&mut reader, 0).unwrap();
        assert_eq!(parsed.status, NFS3ERR_IO);
        assert_eq!(parsed.attributes.as_ref(), metadata);
        reader.end("read failure").unwrap();
    }
}

#[test]
fn resident_read_uses_only_the_returned_length_and_matches_the_public_codec() {
    let attr = fattr_of(&sample_stats(), 42);
    for len in [0, 1, 2, 3, 4, 31, 257, 4093, 4094, 4095, 4096, 4097, 16384] {
        for eof in [false, true] {
            let data = vec![0x4d; len];
            let resident = ReadReply::from_slice(7, &data, &attr, eof);
            assert_eq!(resident.len(), ReadReply::DATA + xdr_align(len));
            assert_eq!(resident.capacity(), resident.len());
            let requested = len.max(4096);
            let mut packet = ReadReply::new(requested);
            packet.payload_mut()[..len].copy_from_slice(&data);
            assert_eq!(resident, packet.finish(7, len, Some(&attr), eof));
            let (_, mut body) = crate::rpc::decode_reply(&resident).unwrap();
            let actual = read_read_res(&mut body, requested).unwrap();
            assert_eq!(actual.data, data);
            assert_eq!(actual.eof, eof);
            assert_eq!(actual.attributes.as_ref(), Some(&attr));
            body.end("resident read").unwrap();
        }
    }
}

#[test]
fn tail_reuse_tracks_the_allocation_across_a_short_completion() {
    std::thread::spawn(|| {
        let attr = fattr_of(&sample_stats(), 9);
        let free = || READ_FRAMES.with(|pool| pool.tail_bytes.get());
        let mut frame = PartialFrame::for_read(257).unwrap();
        let original = frame.payload_mut(257).as_ptr();
        frame.payload_mut(257).fill(0xe2);
        let actual = frame.finish(1, 240, &attr, true);
        assert_eq!(actual.parts().0[ReadReply::DATA..].as_ptr(), original);
        assert_eq!(free(), 0);
        drop(actual);
        assert_eq!(free(), TAIL_PREFIX + 260);
        let mut again = PartialFrame::for_read(257).unwrap();
        assert_eq!(again.payload_mut(257).as_ptr(), original);
        assert_eq!(free(), 0);
        // A much shorter completion goes back to inline storage.
        let tiny = again.finish(2, 1, &attr, true);
        assert!(matches!(tiny, ReplyBytes::Short { .. }));
        assert_eq!(free(), TAIL_PREFIX + 260);
    })
    .join()
    .unwrap();
}

#[test]
fn partial_frames_hide_provider_suffixes_and_bound_held_bytes() {
    let attr = fattr_of(&sample_stats(), 991);
    for count in [
        0,
        1,
        SHORT_MAX,
        SHORT_MAX + 1,
        65,
        256,
        257,
        320,
        511,
        512,
        513,
        4032,
        4033,
        4095,
    ] {
        for n in [0, 1, 17, 33, 257, count.saturating_sub(1), count] {
            if n > count {
                continue;
            }
            let mut partial = PartialFrame::for_read(count).unwrap();
            let out = partial.payload_mut(count);
            assert_eq!(out.len(), count);
            out.fill(0xea);
            out[..n].fill(0x98);
            let original = out.as_ptr();
            let expected = ReadReply::from_slice(7, &vec![0x98; n], &attr, true);
            let mut reply = partial.finish(7, n, &attr, true);
            let mark = reply.prepare_vectored().unwrap();
            let (head, tail) = reply.vectored_parts(&mark);
            assert_eq!(head, crate::rpc::frame_record(&expected).unwrap());
            assert!(tail.is_empty());
            if n <= SHORT_MAX {
                assert!(matches!(reply, ReplyBytes::Short { .. }));
            } else {
                let ReplyBytes::Tail(ref frame) = reply else {
                    panic!("expected compact frame")
                };
                assert!(frame.0.capacity() < TAIL_PREFIX + n + TAIL_STEP);
                if count == n {
                    assert_eq!(head[TAIL_PREFIX..].as_ptr(), original);
                }
            }
        }
    }
    for n in [4096, 32769, usize::MAX] {
        assert!(PartialFrame::for_read(n).is_none());
    }
}

#[test]
fn elastic_tail_classes_account_for_all_free_bytes_and_recover_after_a_scan() {
    std::thread::spawn(|| {
        let attr = fattr_of(&sample_stats(), 42);
        let pages = || {
            (0..FRAME_SLOTS)
                .map(|_| ReadFrame::for_read(READ_PAGE).unwrap())
                .collect::<Vec<_>>()
        };
        let group = |n: usize| {
            (0..TAIL_SLOTS)
                .map(|i| {
                    let mut frame = ReadFrame::for_read(READ_PAGE).unwrap();
                    frame.payload_mut().fill(i as u8);
                    frame.finish(i as u32, n, &attr, true)
                })
                .collect::<Vec<_>>()
        };
        let addresses = |v: &[ReplyBytes]| {
            let mut ids = v
                .iter()
                .map(|r| r.parts().0.as_ptr() as usize)
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids
        };
        let audit = || {
            READ_FRAMES.with(|pool| {
                let pages = pool.len.get();
                let mut sum = 0;
                for (i, slot) in pool.slots.iter().enumerate() {
                    let bytes = slot.take();
                    assert_eq!(bytes.capacity(), if i < pages { PAGE_FRAME } else { 0 });
                    sum += bytes.capacity();
                    slot.set(bytes);
                }
                let mut bins = [0_u64; TAIL_CLASSES];
                let mut available = 0_u64;
                let mut tail_bytes = 0;
                for (i, slot) in pool.tail_frames.iter().enumerate() {
                    let bytes = slot.take();
                    let cap = bytes.capacity();
                    if cap == 0 {
                        available |= 1_u64 << i;
                    } else {
                        assert!(cap >= bytes.len() && cap <= TAIL_PREFIX + TAIL_CACHE);
                        let class = (cap - TAIL_PREFIX).div_ceil(TAIL_STEP) - 1;
                        bins[class] |= 1_u64 << i;
                        tail_bytes += cap;
                    }
                    slot.set(bytes);
                }
                for (actual, expected) in pool.tails.classes.iter().zip(bins) {
                    assert_eq!(actual.get(), expected);
                }
                assert_eq!(pool.tails.available.get(), available);
                assert_eq!(pool.tail_bytes.get(), tail_bytes);
                assert_eq!(
                    pool.limit.get(),
                    ((FREE_PAYLOAD - tail_bytes) / PAGE_FRAME).min(FRAME_SLOTS)
                );
                assert!(pages <= pool.limit.get());
                assert!(sum + tail_bytes + std::mem::size_of::<FreeFrames>() <= 272 * 1024);
                (pages, tail_bytes)
            })
        };
        drop(pages());
        assert_eq!(audit(), (FRAME_SLOTS, 0));
        let first = group(257);
        let ids = addresses(&first);
        drop(first);
        let expected = TAIL_SLOTS * (TAIL_PREFIX + xdr_align(257));
        let retained = (FREE_PAYLOAD - expected) / PAGE_FRAME;
        assert!(retained >= FRAME_SLOTS - 6);
        for _ in 0..5 {
            assert_eq!(audit(), (retained, expected));
            drop(pages());
            assert_eq!(audit(), (retained, expected));
            let again = group(257);
            assert_eq!(addresses(&again), ids);
            drop(again);
        }
        // A larger observation in the same class may grow its allocation.
        drop(group(320));
        assert_eq!(audit().1, TAIL_SLOTS * (TAIL_PREFIX + 320));
        drop(pages());
        drop(pages());
        assert_eq!(audit().0, FRAME_SLOTS);
        // Fill every size class in arbitrary release order and force repeated
        // replacements, including when a formerly cold size returns.
        let mut held = Vec::new();
        for i in 0..2048usize {
            let n = (i * 977) % (READ_PAGE + 1);
            let mut frame = ReadFrame::for_read(READ_PAGE).unwrap();
            frame.payload_mut().fill(i as u8);
            held.push((frame.finish(i as u32, n, &attr, true), i as u8, n));
            if held.len() > 117 {
                let (r, value, count) = held.swap_remove((i * 37) % held.len());
                let bytes = &r.parts().0[ReadReply::DATA..];
                assert!(bytes[..count].iter().all(|&b| b == value));
                assert!(bytes[count..].iter().all(|&b| b == 0));
            }
            audit();
        }
        drop(held);
        audit();
    })
    .join()
    .unwrap();
}

#[test]
fn full_read_uses_the_backend_buffer_without_reallocation() {
    let attr = fattr_of(&sample_stats(), 42);
    let mut packet = ReadReply::new(4096);
    let pointer = packet.payload_mut().as_ptr();
    let bytes = packet.finish(7, 4096, Some(&attr), false);
    assert_eq!(bytes.len(), 4224);
    assert_eq!(bytes[ReadReply::DATA..].as_ptr(), pointer);
}

#[test]
fn tail_frames_keep_exact_wire_bytes_for_every_length_and_path() {
    use std::sync::Arc;
    let bytes = (0..READ_PAGE)
        .map(|i| (i % 251 + 1) as u8)
        .collect::<Vec<_>>();
    let mut attr = fattr_of(&sample_stats(), 42);
    for n in (0..=READ_PAGE).rev() {
        let xid = 0x4000_0000 | n as u32;
        attr.uid = xid;
        let data = &bytes[..n];
        let eof = n % 2 == 1;
        let mut page = ReadFrame::for_read(READ_PAGE).unwrap();
        page.payload_mut().fill(0xe7);
        page.payload_mut()[..n].copy_from_slice(data);
        // Force copying even for aligned positions. The oversized owner
        // must be released before the frame is queued.
        let mut backing = Vec::with_capacity(READ_PAGE + 256);
        backing.extend_from_slice(data);
        let owner = Arc::new(backing);
        let weak = Arc::downgrade(&owner);
        let range = mount_rs_core::ReadRange::new(owner, 0, n).unwrap();
        let expected = ReadReply::from_slice(xid, data, &attr, eof);
        let wire = crate::rpc::frame_record(&expected).unwrap();
        for mut reply in [
            page.finish(xid, n, &attr, eof),
            ReplyBytes::read_slice(xid, data, &attr, eof),
            ReplyBytes::read_range(xid, &attr, eof, range),
        ] {
            assert!(weak.upgrade().is_none());
            assert_eq!(reply.parts(), (expected.as_slice(), &[][..]));
            assert_eq!(reply.len(), expected.len());
            if n <= SHORT_MAX {
                assert!(matches!(reply, ReplyBytes::Short { .. }));
            } else if n < READ_PAGE {
                let ReplyBytes::Tail(ref frame) = reply else {
                    panic!("expected a compact framed reply")
                };
                assert!(frame.0.capacity() >= wire.len());
                assert!(frame.0.capacity() < TAIL_PREFIX + n + TAIL_STEP);
                assert!(frame.0[TAIL_PREFIX + n..].iter().all(|b| *b == 0));
            }
            let mark = reply.prepare_vectored().unwrap();
            let (head, tail) = reply.vectored_parts(&mark);
            assert_eq!(head, wire.as_slice());
            assert!(tail.is_empty());
        }
    }
}

#[test]
fn tail_frames_reuse_mixed_groups_then_rebuild_every_full_slot() {
    for mix in [false, true] {
        std::thread::spawn(move || {
            let attr = fattr_of(&sample_stats(), 7);
            let pages = || {
                (0..FRAME_SLOTS)
                    .map(|_| ReadFrame::for_read(READ_PAGE).unwrap())
                    .collect::<Vec<_>>()
            };
            let full_count = || READ_FRAMES.with(|pool| pool.len.get());
            let group = |mix: bool| {
                (0..TAIL_SLOTS)
                    .map(|i| {
                        let n = if mix {
                            [33, 65, 129, 193, 257, 360, 400, 511][i % 8]
                        } else {
                            257
                        };
                        let mut frame = ReadFrame::for_read(READ_PAGE).unwrap();
                        frame.payload_mut().fill(i as u8);
                        let reply = frame.finish(i as u32, n, &attr, true);
                        assert_eq!(
                            reply.parts().0[ReadReply::DATA..ReadReply::DATA + n],
                            vec![i as u8; n]
                        );
                        reply
                    })
                    .collect::<Vec<_>>()
            };
            let pointers = |set: &[ReplyBytes]| {
                let mut addresses = set
                    .iter()
                    .map(|r| r.parts().0.as_ptr() as usize)
                    .collect::<Vec<_>>();
                addresses.sort_unstable();
                addresses.dedup();
                assert_eq!(addresses.len(), set.len());
                addresses
            };
            {
                drop(pages());
                assert_eq!(full_count(), FRAME_SLOTS);
                // One complete warm group is sufficient on a fresh worker.
                let first = group(mix);
                let ids = pointers(&first);
                drop(first);
                let second = group(mix);
                assert_eq!(pointers(&second), ids);
                let overflow = group(mix);
                assert!(
                    pointers(&overflow)
                        .iter()
                        .all(|pos| ids.binary_search(pos).is_err())
                );
                drop(overflow);
                drop(second);
                for phase in [!mix, mix, !mix] {
                    drop(group(phase));
                }
                // First spill group preserves the current tail cache.
                drop(pages());
                drop(pages());
                assert_eq!(full_count(), FRAME_SLOTS);
                let full = pages();
                assert!(full.iter().all(|v| v.0.capacity() == PAGE_FRAME));
                assert_eq!(full_count(), 0);
                drop(full);
            }
        })
        .join()
        .unwrap();
    }
}

#[test]
fn tail_frames_recycle_on_the_thread_that_releases_the_last_owner() {
    let attr = fattr_of(&sample_stats(), 8);
    let mut reply = ReplyBytes::read_slice(1, &[0xb5; 320], &attr, true);
    let marker = reply.prepare_vectored().unwrap();
    let original = reply.vectored_parts(&marker).0.as_ptr() as usize;
    std::thread::spawn(move || {
        drop(reply);
        let mut new = ReplyBytes::read_slice(3, &[0x91; 257], &attr, true);
        let mark = new.prepare_vectored().unwrap();
        let (head, tail) = new.vectored_parts(&mark);
        assert!(tail.is_empty());
        assert_eq!(head.as_ptr() as usize, original);
        assert_eq!(&head[TAIL_PREFIX + 257..], &[0, 0, 0]);
    })
    .join()
    .unwrap();
}

#[test]
fn wide_reads_keep_full_fills_and_release_short_or_failed_storage() {
    let attr = fattr_of(&sample_stats(), 991);
    let free = || READ_FRAMES.with(|pool| (pool.len.get(), pool.tail_bytes.get()));
    for count in [4097usize, 8192, 16384, 32767, 32768] {
        let before = free();
        drop(PartialFrame::for_read(count).unwrap());
        assert_eq!(free(), before, "provider miss retained a wide frame");
        for n in [0, 1, 257, 4096, 4097, count - 64, count - 1, count] {
            let before = free();
            let mut frame = PartialFrame::for_read(count).unwrap();
            let bytes = frame.payload_mut(count);
            assert_eq!(bytes.len(), count);
            bytes.fill(0xea);
            bytes[..n].fill(0x98);
            let dest = bytes.as_ptr();
            let expected = ReadReply::from_slice(7, &vec![0x98; n], &attr, true);
            let mut reply = frame.finish(7, n, &attr, true);
            assert_eq!(reply.parts(), (expected.as_slice(), &[][..]));
            if n == count {
                let mark = reply.prepare_vectored().unwrap();
                let (head, tail) = reply.vectored_parts(&mark);
                assert!(tail.is_empty());
                assert_eq!(head[TAIL_PREFIX..].as_ptr(), dest);
                assert_eq!(head, crate::rpc::frame_record(&expected).unwrap());
            }
            let capacity = match &reply {
                ReplyBytes::Short { .. } => 0,
                ReplyBytes::Tail(frame) => frame.0.capacity(),
                ReplyBytes::Page(frame) => frame.0.capacity(),
                ReplyBytes::Heap(bytes) => 4 + bytes.capacity(),
                _ => panic!("unexpected direct frame"),
            };
            assert!(capacity < TAIL_PREFIX + n + TAIL_STEP);
            drop(reply);
            if n == count {
                assert_eq!(free(), before, "completed wide read grew the pool");
            }
        }
    }
}
