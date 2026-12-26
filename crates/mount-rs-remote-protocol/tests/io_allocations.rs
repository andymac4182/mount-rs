use mount_rs_remote_protocol::binary::{self, Header, IoRequest};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};
use tokio::io::AsyncWrite;
thread_local! { static COUNT: Cell<Option<usize>> = const { Cell::new(None) }; }
struct Counting;
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        COUNT.with(|c| {
            if let Some(n) = c.get() {
                c.set(Some(n + 1));
            }
        });
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) }
    }
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        COUNT.with(|c| {
            if let Some(n) = c.get() {
                c.set(Some(n + 1));
            }
        });
        unsafe { System.realloc(p, layout, size) }
    }
}
#[global_allocator]
static ALLOCATOR: Counting = Counting;
#[derive(Default)]
struct Sink {
    writes: usize,
    last: usize,
}
impl AsyncWrite for Sink {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        b: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.writes += 1;
        self.last = std::hint::black_box(b).as_ptr() as usize;
        Poll::Ready(Ok(b.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
fn ready<F: Future>(f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("in-memory codec must be ready"),
    }
}
fn count<T>(f: impl FnOnce() -> T) -> (T, usize) {
    COUNT.with(|c| c.set(Some(0)));
    let result = f();
    let n = COUNT.with(|c| c.replace(None).unwrap());
    (result, n)
}
#[test]
fn io_metadata_encode_and_read_body_allocate_nothing() {
    let request = IoRequest {
        drive_id: "data",
        handle: 17,
        position: Some(0),
    };
    let mut encoded = Vec::new();
    ready(binary::write_request(&mut encoded, 7, &request, 1024, None)).unwrap();
    let mut input = encoded.as_slice();
    let header = ready(Header::read(&mut input)).unwrap();
    let mut sink = Sink::default();
    let (result, encode) =
        count(|| ready(binary::write_request(&mut sink, 7, &request, 1024, None)));
    result.unwrap();
    assert_eq!(sink.writes, 1);
    let (result, decode) = count(|| ready(binary::read_body(&mut input, header)));
    result.unwrap();
    assert_eq!(
        (encode, decode),
        (0, 0),
        "metadata encode/decode allocations"
    );
}

#[test]
fn write_metadata_helper_allocates_nothing_and_leaves_raw_payload_unread() {
    let request = IoRequest {
        drive_id: "drive",
        handle: u64::MAX,
        position: None,
    };
    let payload = [23; 4096];
    let mut sink = Sink::default();
    let (result, encode) = count(|| {
        ready(binary::write_request(
            &mut sink,
            1,
            &request,
            0,
            Some(&payload),
        ))
    });
    result.unwrap();
    assert_eq!((encode, sink.writes), (0, 2));
    assert_eq!(sink.last, payload.as_ptr() as usize);
    let mut bytes = Vec::new();
    ready(binary::write_request(
        &mut bytes,
        1,
        &request,
        0,
        Some(&payload),
    ))
    .unwrap();
    let mut reader = bytes.as_slice();
    let h = ready(Header::read(&mut reader)).unwrap();
    let (result, allocations) = count(|| ready(binary::read_io_metadata(&mut reader, h)));
    let metadata = result.unwrap();
    assert_eq!(allocations, 0);
    assert_eq!(metadata.drive_id.as_ref(), "drive");
    assert_eq!(reader, payload);
    let mut reader = &bytes[binary::HEADER_BYTES..];
    let (result, allocations) = count(|| ready(binary::read_body(&mut reader, h)));
    result.unwrap();
    assert_eq!(allocations, 1, "only the owned raw payload allocates");
}

#[test]
fn controls_keep_the_json_wire_bytes_in_a_single_write() {
    use mount_rs_remote_protocol::{Message, Operation, OperationName, inline};
    let stat = Operation {
        name: OperationName::Stat,
        body: serde_json::json!({"path":"/one"}),
    };
    let write = Operation {
        name: OperationName::Write,
        body: serde_json::json!({"path":"/one","data_base64": inline::encode(&[0x75; inline::MAX_BYTES]).unwrap()}),
    };
    for (operation, max_allocations) in [(stat, 1), (write, 2)] {
        let message = Message::Request {
            request_id: 3,
            drive_id: "drive".into(),
            operation,
        };
        let mut sink = Sink::default();
        let (result, allocations) = count(|| ready(binary::write_control(&mut sink, &message)));
        result.unwrap();
        assert_eq!(sink.writes, 1);
        assert!(allocations <= max_allocations, "{allocations} allocations");
        let mut frame = Vec::new();
        ready(binary::write_control(&mut frame, &message)).unwrap();
        let mut input = frame.as_slice();
        let header = ready(Header::read(&mut input)).unwrap();
        assert_eq!(
            header,
            Header::new(binary::Kind::Control, 0, input.len(), 0, 0).unwrap()
        );
        assert_eq!(input, serde_json::to_vec(&message).unwrap());
    }
}

#[test]
fn header_does_not_count_against_control_body_limit() {
    use mount_rs_remote_protocol::Message;
    let message = |size: usize| Message::Response {
        request_id: 1,
        result: Ok(serde_json::Value::String("a".repeat(size))),
    };
    let room = binary::MAX_CONTROL_BYTES - serde_json::to_vec(&message(0)).unwrap().len();
    let mut sink = Sink::default();
    ready(binary::write_control(&mut sink, &message(room))).unwrap();
    assert_eq!(sink.writes, 1);
    assert!(ready(binary::write_control(&mut sink, &message(room + 1))).is_err());
    assert_eq!(sink.writes, 1, "oversized frame reached the writer");
}
