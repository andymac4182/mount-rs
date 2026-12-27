use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::oneshot;

async fn ready(work: Arc<AtomicUsize>) {
    work.fetch_add(1, Ordering::Relaxed);
}

#[tokio::test]
async fn ready_calls_reuse_one_slot_and_never_enter_the_join_set() {
    let mut workers = JoinSet::new();
    let mut first = FirstPoll(None);
    let work = Arc::new(AtomicUsize::new(0));
    let mut previous = None;
    for _ in 0..512 {
        first.set(ready(work.clone()));
        first.dispatch(&mut workers, |task| task).await.unwrap();
        let ptr = std::ptr::from_ref(first.0.as_deref().unwrap()) as usize;
        assert_eq!(*previous.get_or_insert(ptr), ptr);
    }
    assert!(workers.is_empty());
    assert_eq!(work.load(Ordering::Relaxed), 512);
    assert_eq!(Arc::strong_count(&work), 1);
}

async fn gated(
    entered: Arc<AtomicUsize>,
    gate: Option<oneshot::Receiver<()>>,
    done: oneshot::Sender<()>,
) {
    entered.fetch_add(1, Ordering::Relaxed);
    if let Some(gate) = gate {
        gate.await.unwrap();
    }
    done.send(()).unwrap();
}

#[tokio::test]
async fn a_ready_sibling_bypasses_an_unresolved_request_without_restarting_it() {
    let mut workers = JoinSet::new();
    let mut first = FirstPoll(None);
    let entered = Arc::new(AtomicUsize::new(0));
    let (release, gate) = oneshot::channel();
    let (slow, mut slow_result) = oneshot::channel();
    first.set(gated(entered.clone(), Some(gate), slow));
    first.dispatch(&mut workers, |task| task).await.unwrap();
    assert_eq!(workers.len(), 1);
    assert!(first.0.is_none());

    let (fast, mut fast_result) = oneshot::channel();
    first.set(gated(entered.clone(), None, fast));
    first.dispatch(&mut workers, |task| task).await.unwrap();
    assert_eq!(fast_result.try_recv(), Ok(()));
    assert!(slow_result.try_recv().is_err());
    // Complete before the worker is first polled. Its first wake can
    // still name the parent and must not strand the transfer.
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), slow_result)
        .await
        .unwrap()
        .unwrap();
    workers.join_next().await.unwrap().unwrap();
    assert_eq!(entered.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn pending_worker_replaces_the_connections_waker_and_shutdown_drops_permit() {
    let mut workers = JoinSet::new();
    let mut first = FirstPoll(None);
    let polls = Arc::new(AtomicUsize::new(0));
    let seen = polls.clone();
    let permits = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = permits.clone().acquire_owned().await.unwrap();
    let (changed, wait) = oneshot::channel();
    first.set(async move {
        let _permit = permit;
        let mut previous = None::<std::task::Waker>;
        let mut changed = Some(changed);
        std::future::poll_fn(|cx| {
            seen.fetch_add(1, Ordering::Relaxed);
            if let Some(old) = &previous {
                if !old.will_wake(cx.waker())
                    && let Some(changed) = changed.take()
                {
                    changed.send(()).unwrap();
                }
            } else {
                previous = Some(cx.waker().clone());
            }
            Poll::<()>::Pending
        })
        .await;
    });
    first.dispatch(&mut workers, |task| task).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), wait)
        .await
        .unwrap()
        .unwrap();
    assert!(polls.load(Ordering::Relaxed) >= 2);
    assert_eq!(permits.available_permits(), 0);
    workers.shutdown().await;
    assert_eq!(permits.available_permits(), 1);
}

#[tokio::test]
async fn panics_on_either_poll_are_isolated_and_do_not_drop_other_workers() {
    async fn job(pause: bool) {
        if pause {
            tokio::task::yield_now().await;
        }
        panic!("test RPC");
    }
    let mut workers = JoinSet::new();
    let mut first = FirstPoll(None);
    first.set(job(true));
    first.dispatch(&mut workers, |task| task).await.unwrap();
    first.set(job(false));
    assert!(first.dispatch(&mut workers, |task| task).await.is_err());
    assert!(first.0.is_none());
    assert_eq!(workers.len(), 1);
    let failure = tokio::time::timeout(Duration::from_secs(2), workers.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(failure.is_panic());
}
