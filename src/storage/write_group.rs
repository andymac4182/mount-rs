//! Let independent writes that are already being polled together share
//! one submission to a storage worker. No timer, global queue or task.
//! A scope lasts for one synchronous poll, never across a suspension.

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::task::Context;

/// A provider with its own bounded queue of accepted writes. Starting
/// the worker must be nonblocking and must settle all queued requests
/// on a submission error. A provider still owns completion and durability.
pub trait WriteQueue: Send + Sync + 'static {
    fn submit(self: Arc<Self>);
}

struct Scope {
    // Identity only, never dereferenced. The scope ends before the
    // borrow of this poll's Context ends. A cloned Waker can have a
    // different vtable even when it belongs to the same task.
    context: *const (),
    queue: Option<Arc<dyn WriteQueue>>,
}

thread_local! {
    static CURRENT: RefCell<Option<Scope>> = const { RefCell::new(None) };
}

struct Finish(Option<Scope>);

impl Drop for Finish {
    fn drop(&mut self) {
        // Restore the outer scope and release the borrow before calling
        // provider code. This also submits accepted writes on unwind.
        if let Some(scope) = CURRENT.replace(self.0.take())
            && let Some(queue) = scope.queue
        {
            queue.submit();
        }
    }
}

/// Poll a set of independent writes together. An idle queue can post
/// its first worker after all immediately ready siblings have run.
/// Each poll submits its own work before returning to the executor,
/// even when the caller subsequently drops the future. The grouped
/// futures must return Pending while waiting for the queue. Blocking
/// synchronously on it within the poll would prevent submission.
pub async fn run<F: Future>(writes: F) -> F::Output {
    let mut writes = pin!(writes);
    poll_fn(|cx| {
        let _finish = Finish(CURRENT.replace(Some(Scope {
            context: std::ptr::from_ref(cx).cast(),
            queue: None,
        })));
        writes.as_mut().poll(cx)
    })
    .await
}

/// Try to submit one idle queue at the end of this task's current poll.
/// On false the caller must submit immediately. Limit each scope to a
/// single queue. Only siblings polled with the same Context can join.
/// A nested poll using a new Context submits its own idle queue.
pub fn defer<Q: WriteQueue>(queue: &Arc<Q>, cx: &Context<'_>) -> bool {
    CURRENT
        .try_with(|slot| {
            let mut current = slot.borrow_mut();
            let Some(scope) = current.as_mut() else {
                return false;
            };
            if scope.queue.is_some() || scope.context != std::ptr::from_ref(cx).cast() {
                return false;
            }
            scope.queue = Some(queue.clone());
            true
        })
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Poll, Wake, Waker};

    #[derive(Default)]
    struct Queue(AtomicUsize);

    impl WriteQueue for Queue {
        fn submit(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Wake for Queue {
        fn wake(self: Arc<Self>) {}
    }

    #[test]
    fn scope_submits_before_pending_and_on_each_poll() {
        let queue = Arc::new(Queue::default());
        let other = Arc::new(Queue::default());
        let task = Waker::from(queue.clone());
        let mut cx = Context::from_waker(&task);
        let nested = Waker::from(other.clone());
        assert!(!defer(&queue, &cx));
        {
            let mut never = pin!(run(poll_fn(|cx| {
                assert!(!defer(&other, &Context::from_waker(&nested)));
                assert!(defer(&queue, cx));
                assert!(!defer(&other, cx));
                Poll::<()>::Pending
            })));
            for n in 1..=3 {
                assert!(never.as_mut().poll(&mut cx).is_pending());
                assert_eq!(queue.0.load(Ordering::Relaxed), n);
                assert!(!defer(&other, &cx));
            }
        }
        assert_eq!(queue.0.load(Ordering::Relaxed), 3);
        assert_eq!(other.0.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_different_context_cannot_join_even_with_the_same_waker() {
        let queue = Arc::new(Queue::default());
        let waker = Waker::from(queue.clone());
        let mut cx = Context::from_waker(&waker);
        let mut task = pin!(run(poll_fn(|cx| {
            let other = Context::from_waker(cx.waker());
            assert!(!defer(&queue, &other));
            assert!(defer(&queue, cx));
            Poll::Ready(())
        })));
        assert!(task.as_mut().poll(&mut cx).is_ready());
        assert_eq!(queue.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn nested_poll_restores_the_outer_queue_even_on_unwind() {
        let outer = Arc::new(Queue::default());
        let inner = Arc::new(Queue::default());
        let mut cx = Context::from_waker(Waker::noop());
        let mut task = pin!(run(poll_fn(|cx| {
            assert!(defer(&outer, cx));
            let panic = std::panic::catch_unwind(|| {
                let mut nested = pin!(run(poll_fn(|cx| -> Poll<()> {
                    assert!(defer(&inner, cx));
                    panic!("abandon the group");
                })));
                let _ = nested
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()));
            });
            assert!(panic.is_err());
            assert_eq!(inner.0.load(Ordering::Relaxed), 1);
            assert_eq!(outer.0.load(Ordering::Relaxed), 0);
            assert!(!defer(&inner, cx));
            Poll::Ready(())
        })));
        assert!(task.as_mut().poll(&mut cx).is_ready());
        assert_eq!(outer.0.load(Ordering::Relaxed), 1);
        assert!(!defer(&outer, &cx));
    }
}
