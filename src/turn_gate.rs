//! Asynchronous mutual exclusion with no lock inside it.
//!
//! General-purpose async mutexes keep their waiters in a list behind an
//! ordinary mutex, which every release takes. Here the gate is one atomic
//! flag and a lock-free queue of waiters. Taking a free gate is a single
//! compare-and-swap. Only gates that have seen a waiter have a queue.
//!
//! A release hands the gate straight to the oldest waiter that is still
//! waiting, so waiters are served in arrival order. A caller that finds the
//! gate free takes it without queueing. The future is cancellation-safe: a
//! waiter dropped after it was handed the gate passes it on.
use crate::drain_gate::{Interest, Readers};
use atomic_waker::AtomicWaker;
use crossbeam_queue::SegQueue;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

const WAITING: u8 = 0;
const GRANTED: u8 = 1;
const CANCELLED: u8 = 2;

struct Waiter {
    state: AtomicU8,
    waker: AtomicWaker,
}

// A drive can have hundreds of gates and most never see a waiter.
// Publish storage on first use and keep it until the gate is dropped.
// Racing publishers need not wait for another thread to allocate.
pub(crate) struct OnDemand<T> {
    ptr: AtomicPtr<T>,
    // A shared reference can initialize on one thread and leave
    // destruction to another. As with Arc, sharing requires both
    // Send and Sync. The pointer itself owns a single Box.
    _value: std::marker::PhantomData<Arc<T>>,
}

impl<T> Default for OnDemand<T> {
    fn default() -> Self {
        Self {
            ptr: AtomicPtr::default(),
            _value: std::marker::PhantomData,
        }
    }
}

impl<T> OnDemand<T> {
    pub(crate) fn get(&self) -> Option<&T> {
        // Keep the first publication and the check after a gate
        // reopens in the same order as the gate's state changes.
        let ptr = self.ptr.load(Ordering::SeqCst);
        // SAFETY: once non-null, this pointer names a fully initialized
        // value. It never changes or gets freed while borrowed.
        unsafe { ptr.as_ref() }
    }

    #[cold]
    fn initialize(&self) -> &T
    where
        T: Default,
    {
        let fresh = Box::into_raw(Box::<T>::default());
        let ptr = match self.ptr.compare_exchange(
            std::ptr::null_mut(),
            fresh,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) => fresh,
            Err(installed) => {
                // SAFETY: the losing allocation was never published.
                unsafe { drop(Box::from_raw(fresh)) };
                installed
            }
        };
        // SAFETY: a strong CAS against null either published fresh or
        // observed the winner. Both stay valid until exclusive drop.
        unsafe { &*ptr }
    }

    pub(crate) fn get_or_init(&self) -> &T
    where
        T: Default,
    {
        self.get().unwrap_or_else(|| self.initialize())
    }
}

pub(crate) type Waiters<T> = OnDemand<SegQueue<T>>;

impl<T> OnDemand<SegQueue<T>> {
    pub(crate) fn pop(&self) -> Option<T> {
        self.get().and_then(SegQueue::pop)
    }

    fn is_empty(&self) -> bool {
        self.get().is_none_or(SegQueue::is_empty)
    }

    pub(crate) fn push(&self, waiter: T) {
        self.get_or_init().push(waiter);
    }
}

impl<T> Drop for OnDemand<T> {
    fn drop(&mut self) {
        let ptr = *self.ptr.get_mut();
        if !ptr.is_null() {
            // SAFETY: the one published Box belongs to this slot.
            // Exclusive access excludes outstanding references.
            unsafe { drop(Box::from_raw(ptr)) };
        }
    }
}

#[derive(Default)]
pub struct TurnGate {
    held: AtomicBool,
    waiters: Waiters<Arc<Waiter>>,
}

/// Exclusive admission; released on drop.
pub struct Turn<'a>(&'a TurnGate);

impl TurnGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take the gate, waiting for whoever holds it.
    pub fn lock(&self) -> TurnWait<'_> {
        TurnWait {
            gate: self,
            waiter: None,
            done: false,
        }
    }

    /// Take the gate only if it is free.
    pub fn try_lock(&self) -> Option<Turn<'_>> {
        self.try_acquire().then(|| Turn(self))
    }

    pub(crate) fn try_acquire(&self) -> bool {
        self.held
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Give up the gate. For a holder that took it with `acquire_raw` or
    /// forgot its `Turn`; everyone else releases by dropping the guard.
    pub(crate) fn release(&self) {
        loop {
            // Hand the gate, still held, to the oldest waiter left waiting.
            while let Some(waiter) = self.waiters.pop() {
                if waiter
                    .state
                    .compare_exchange(WAITING, GRANTED, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    waiter.waker.wake();
                    return;
                }
            }
            self.held.store(false, Ordering::SeqCst);
            // A waiter queues and then tries the gate; this side frees the
            // gate and then looks at the queue. One of the two sees the
            // other, so a waiter that queued in between is not stranded.
            if self.waiters.is_empty() || !self.try_acquire() {
                return;
            }
        }
    }
}

pub struct TurnWait<'a> {
    gate: &'a TurnGate,
    waiter: Option<Arc<Waiter>>,
    done: bool,
}

impl<'a> Future for TurnWait<'a> {
    type Output = Turn<'a>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        assert!(!self.done, "polled a completed turn");
        let gate = self.gate;
        let waiter = match &self.waiter {
            Some(waiter) => {
                // A transfer can have completed before this poll. Only
                // replace the scheduled task if we may still suspend.
                if waiter.state.load(Ordering::SeqCst) != GRANTED {
                    // Cancel on a callback panic even when the outer
                    // future is kept alive after an unsuccessful poll.
                    let mut pending = TurnWait {
                        gate,
                        waiter: self.waiter.take(),
                        done: false,
                    };
                    let entry = pending.waiter.as_ref().unwrap();
                    drop(entry.waker.take());
                    entry.waker.register(context.waker());
                    self.waiter = pending.waiter.take();
                }
                self.waiter.as_ref().unwrap()
            }
            None => {
                if gate.try_acquire() {
                    self.done = true;
                    return Poll::Ready(Turn(gate));
                }
                let waiter = Arc::new(Waiter {
                    state: AtomicU8::new(WAITING),
                    waker: AtomicWaker::new(),
                });
                waiter.waker.register(context.waker());
                gate.waiters.push(Arc::clone(&waiter));
                // The future and the queue each need one reference. Poll
                // borrows the future's reference, including on re-polls.
                let waiter = self.waiter.insert(waiter);
                // The holder may have released between the attempt above and
                // the push. Holding the gate now, nobody can grant this
                // waiter, so withdrawing it cannot fail.
                if gate.try_acquire() {
                    let withdrawn = waiter.state.compare_exchange(
                        WAITING,
                        CANCELLED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    );
                    debug_assert!(withdrawn.is_ok());
                    // The canceled queue entry can outlive this future.
                    let old_waker = waiter.waker.take();
                    self.done = true;
                    let turn = Turn(gate);
                    drop(old_waker);
                    return Poll::Ready(turn);
                }
                waiter
            }
        };
        // The waker is in place: a grant from here on wakes this task, and
        // one made before it is seen now.
        if waiter.state.load(Ordering::SeqCst) == GRANTED {
            self.done = true;
            let turn = Turn(gate);
            // If the grant raced re-registration, the notifier may already
            // have detached the old waker. Release our reference now, even
            // when a caller retains this completed future.
            drop(self.waiter.take());
            return Poll::Ready(turn);
        }
        Poll::Pending
    }
}

impl Drop for TurnWait<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let Some(waiter) = &self.waiter else { return };
        if waiter
            .state
            .compare_exchange(WAITING, CANCELLED, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            // Handed the gate and never took it: pass it on.
            self.gate.release();
        } else {
            // The holder may stay busy long after this task is gone.
            drop(waiter.waker.take());
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// A value behind a `TurnGate`: an asynchronous mutex with no lock inside
/// it. The guard may be held across an await; waiters hold no thread and are
/// served in arrival order.
pub struct TurnLock<T> {
    gate: TurnGate,
    value: std::cell::UnsafeCell<T>,
}

// SAFETY: `value` is only reached through `TurnLockGuard`, and the gate
// admits one guard at a time.
unsafe impl<T: Send> Send for TurnLock<T> {}
unsafe impl<T: Send> Sync for TurnLock<T> {}

pub struct TurnLockGuard<'a, T> {
    lock: &'a TurnLock<T>,
    _turn: Turn<'a>,
}

// SAFETY: the guard is exclusive access to a `T`, like `&mut T`.
unsafe impl<T: Send> Send for TurnLockGuard<'_, T> {}
unsafe impl<T: Send + Sync> Sync for TurnLockGuard<'_, T> {}

impl<T> std::fmt::Debug for TurnLock<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("TurnLock").finish_non_exhaustive()
    }
}

impl<T: Default> Default for TurnLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> TurnLock<T> {
    pub fn new(value: T) -> Self {
        Self {
            gate: TurnGate::new(),
            value: std::cell::UnsafeCell::new(value),
        }
    }

    pub async fn lock(&self) -> TurnLockGuard<'_, T> {
        let turn = self.gate.lock().await;
        TurnLockGuard {
            lock: self,
            _turn: turn,
        }
    }

    pub fn try_lock(&self) -> Option<TurnLockGuard<'_, T>> {
        self.gate.try_lock().map(|turn| TurnLockGuard {
            lock: self,
            _turn: turn,
        })
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.value.get_mut()
    }

    /// `lock` from a thread that may block, such as a blocking worker: the
    /// thread parks until its turn, in arrival order with everyone else.
    /// For exclusion that is held across blocking work, where a caller with
    /// no runtime to wait on would otherwise need a mutex.
    pub fn lock_blocking(&self) -> TurnLockGuard<'_, T> {
        struct Unpark(std::thread::Thread);
        impl std::task::Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut context = std::task::Context::from_waker(&waker);
        let mut waiting = std::pin::pin!(self.lock());
        loop {
            if let std::task::Poll::Ready(guard) =
                std::future::Future::poll(waiting.as_mut(), &mut context)
            {
                return guard;
            }
            // A wake that arrived before this makes `park` return at once.
            std::thread::park();
        }
    }

    /// `lock`, with a guard that owns its share of the lock and can move to
    /// another thread, such as a blocking worker.
    pub async fn lock_owned(self: Arc<Self>) -> OwnedTurnLockGuard<T> {
        std::mem::forget(self.gate.lock().await);
        OwnedTurnLockGuard(self)
    }
}

/// Holds the gate, which it gives up on drop.
pub struct OwnedTurnLockGuard<T>(Arc<TurnLock<T>>);

// SAFETY: the guard is exclusive access to a `T`, like `&mut T`.
unsafe impl<T: Send> Send for OwnedTurnLockGuard<T> {}
unsafe impl<T: Send + Sync> Sync for OwnedTurnLockGuard<T> {}

impl<T> std::ops::Deref for OwnedTurnLockGuard<T> {
    type Target = T;
    fn deref(&self) -> &T {
        // SAFETY: this guard holds the gate, so it is the only one.
        unsafe { &*self.0.value.get() }
    }
}

impl<T> std::ops::DerefMut for OwnedTurnLockGuard<T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: as in `deref`, and `&mut self` excludes other borrows.
        unsafe { &mut *self.0.value.get() }
    }
}

impl<T> Drop for OwnedTurnLockGuard<T> {
    fn drop(&mut self) {
        self.0.gate.release();
    }
}

impl<T> std::ops::Deref for TurnLockGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        // SAFETY: this guard holds the gate, so it is the only one.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T> std::ops::DerefMut for TurnLockGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: as in `deref`, and `&mut self` excludes other borrows.
        unsafe { &mut *self.lock.value.get() }
    }
}

/// Set once by whoever did a waiter's work for it. A single mark can
/// finish several concurrent waits. See [`TurnGate::lock_unless`].
pub struct Served {
    unmarked: AtomicUsize,
    listeners: Readers,
}

impl Default for Served {
    fn default() -> Self {
        Self {
            unmarked: AtomicUsize::new(1),
            listeners: Readers::default(),
        }
    }
}

impl Served {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mark(&self) {
        if self.unmarked.swap(0, Ordering::SeqCst) != 0 {
            self.listeners.wake(&self.unmarked);
        }
    }

    pub fn is_marked(&self) -> bool {
        self.unmarked.load(Ordering::SeqCst) == 0
    }
}

impl TurnGate {
    /// Take the gate, or stop waiting as soon as `served` is marked. A
    /// result of `None` means it was marked and the gate was not taken.
    pub fn lock_unless<'a>(&'a self, served: &'a Served) -> TurnUnless<'a> {
        TurnUnless {
            wait: Some(self.lock()),
            served,
            interest: Interest::default(),
        }
    }
}

pub struct TurnUnless<'a> {
    wait: Option<TurnWait<'a>>,
    served: &'a Served,
    interest: Interest,
}

// A caller can catch a panic from a waker and retain its future.
// Cancel on unwind without moving the entire future on every poll.
#[inline]
pub(crate) fn cancel_on_unwind<T, R>(
    value: &mut T,
    cancel: fn(&mut T),
    poll: impl FnOnce(&mut T) -> R,
) -> R {
    struct Guard<'a, T>(&'a mut T, fn(&mut T));
    impl<T> Drop for Guard<'_, T> {
        fn drop(&mut self) {
            (self.1)(self.0);
        }
    }
    let guard = Guard(value, cancel);
    let result = poll(guard.0);
    std::mem::forget(guard);
    result
}

impl TurnUnless<'_> {
    fn cancel(&mut self) {
        // A listener destructor may itself unwind. Move the queued
        // turn onto the stack before withdrawing it.
        let wait = self.wait.take();
        self.served.listeners.withdraw(&mut self.interest);
        drop(wait);
    }
}

impl<'a> Future for TurnUnless<'a> {
    type Output = Option<Turn<'a>>;
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        cancel_on_unwind(self.get_mut(), Self::cancel, |this| {
            let wait = this.wait.as_mut().expect("polled a completed turn");
            let result = if this.served.is_marked() {
                None
            } else if let Poll::Ready(turn) = Pin::new(wait).poll(context) {
                Some(turn)
            } else {
                // Register only when the gate is busy. A simultaneous mark
                // either observes this registration or is visible here.
                this.served.listeners.register(&mut this.interest, context);
                if !this.served.is_marked() {
                    return Poll::Pending;
                }
                None
            };
            this.cancel();
            Poll::Ready(result)
        })
    }
}

impl Drop for TurnUnless<'_> {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Wake, Waker};

    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn poll<F: Future + Unpin>(future: &mut F, wakes: &Arc<Count>) -> Poll<F::Output> {
        let waker = Waker::from(Arc::clone(wakes));
        Pin::new(future).poll(&mut Context::from_waker(&waker))
    }

    fn wakes() -> Arc<Count> {
        Arc::new(Count(AtomicUsize::new(0)))
    }

    #[test]
    fn withdrawing_a_blocked_turn_releases_its_waker_before_unlock() {
        let gate = TurnGate::new();
        let owner = gate.try_lock().unwrap();
        let flag = wakes();
        let mut next = gate.lock();
        assert!(poll(&mut next, &flag).is_pending());
        assert_eq!(Arc::strong_count(&flag), 2);
        drop(next);
        assert_eq!(
            Arc::strong_count(&flag),
            1,
            "canceled turn retained its task"
        );
        drop(owner);
        assert_eq!(flag.0.load(Ordering::SeqCst), 0);
        assert!(gate.try_lock().is_some());
    }

    #[test]
    fn blocked_threads_take_the_turn_lock_one_at_a_time() {
        let lock = Arc::new(TurnLock::new(0_u64));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let lock = Arc::clone(&lock);
                std::thread::spawn(move || {
                    for _ in 0..2_000 {
                        let mut value = lock.lock_blocking();
                        let seen = *value;
                        // Long enough that others find it taken and park.
                        std::thread::yield_now();
                        *value = seen + 1;
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(*lock.lock_blocking(), 16_000);
    }

    #[test]
    fn a_turn_lock_gives_one_holder_at_a_time_the_value() {
        let lock = TurnLock::new(1_u32);
        let mut held = lock.try_lock().unwrap();
        *held += 1;
        assert!(lock.try_lock().is_none());
        let waiting_wakes = wakes();
        let mut waiting = Box::pin(lock.lock());
        assert!(poll(&mut waiting, &waiting_wakes).is_pending());
        drop(held);
        assert_eq!(waiting_wakes.0.load(Ordering::SeqCst), 1);
        let Poll::Ready(mut next) = poll(&mut waiting, &waiting_wakes) else {
            panic!("the waiter gets the value");
        };
        assert_eq!(*next, 2);
        *next = 5;
        drop(next);
        assert_eq!(*lock.try_lock().unwrap(), 5);

        // An owned guard holds the gate wherever it goes.
        let lock = Arc::new(TurnLock::new(1_u32));
        let mut owned = Box::pin(Arc::clone(&lock).lock_owned());
        let Poll::Ready(mut owned) = poll(&mut owned, &wakes()) else {
            panic!("the lock is free");
        };
        assert!(lock.try_lock().is_none());
        std::thread::spawn(move || *owned = 9).join().unwrap();
        assert_eq!(*lock.try_lock().unwrap(), 9);
    }

    #[test]
    fn a_served_waiter_stops_waiting_and_passes_the_gate_on() {
        let gate = TurnGate::new();
        let held = gate.try_lock().unwrap();
        let (served, unserved) = (Served::new(), Served::new());
        let (first_wakes, second_wakes) = (wakes(), wakes());
        let mut first = gate.lock_unless(&served);
        let mut second = gate.lock_unless(&unserved);
        assert!(poll(&mut first, &first_wakes).is_pending());
        assert!(poll(&mut second, &second_wakes).is_pending());
        served.mark();
        assert_eq!(first_wakes.0.load(Ordering::SeqCst), 1);
        assert!(matches!(poll(&mut first, &first_wakes), Poll::Ready(None)));
        drop(first);
        drop(held);
        // The served waiter's place went to the next one.
        assert_eq!(second_wakes.0.load(Ordering::SeqCst), 1);
        let Poll::Ready(Some(turn)) = poll(&mut second, &second_wakes) else {
            panic!("the second waiter gets the gate");
        };
        drop(turn);
        assert!(gate.try_lock().is_some());
        // Marked after being handed the gate: the gate is passed on.
        let held = gate.try_lock().unwrap();
        let late = Served::new();
        let mut waiting = gate.lock_unless(&late);
        assert!(poll(&mut waiting, &first_wakes).is_pending());
        drop(held);
        late.mark();
        assert!(matches!(
            poll(&mut waiting, &first_wakes),
            Poll::Ready(None)
        ));
        drop(waiting);
        assert!(gate.try_lock().is_some());
    }

    #[test]
    fn a_completed_unless_releases_its_turn_while_the_future_is_retained() {
        for mark_late in [false, true] {
            let gate = TurnGate::new();
            let holder = gate.try_lock().unwrap();
            let served = Served::new();
            let mut cancelled = gate.lock_unless(&served);
            let mut successor = gate.lock();
            let signal = wakes();
            assert!(poll(&mut cancelled, &wakes()).is_pending());
            assert!(poll(&mut successor, &signal).is_pending());
            let mut holder = Some(holder);
            if mark_late {
                drop(holder.take());
            }
            served.mark();
            assert!(matches!(poll(&mut cancelled, &wakes()), Poll::Ready(None)));
            drop(holder);
            assert_eq!(
                signal.0.load(Ordering::SeqCst),
                1,
                "retained completed future blocked its successor"
            );
            let Poll::Ready(turn) = poll(&mut successor, &signal) else {
                panic!("missing grant")
            };
            drop(turn);
            assert!(gate.try_lock().is_some());
            drop(cancelled);
        }
    }
    #[test]
    fn a_shared_mark_wakes_every_waiter_and_forgets_cancelled_tasks() {
        let gate = TurnGate::new();
        let holder = gate.try_lock().unwrap();
        let served = Served::new();
        let mut waiting = (0..96)
            .map(|_| {
                let signal = wakes();
                let mut wait = gate.lock_unless(&served);
                assert!(poll(&mut wait, &signal).is_pending());
                (Some(wait), signal)
            })
            .collect::<Vec<_>>();
        for (wait, _) in waiting.iter_mut().step_by(3) {
            drop(wait.take());
        }
        served.mark();
        served.mark();
        for (wait, signal) in &mut waiting {
            if let Some(wait) = wait {
                assert_eq!(signal.0.load(Ordering::SeqCst), 1);
                assert!(matches!(poll(wait, signal), Poll::Ready(None)));
            } else {
                assert_eq!(signal.0.load(Ordering::SeqCst), 0);
            }
            assert_eq!(Arc::strong_count(signal), 1);
        }
        drop(holder);
        assert!(gate.try_lock().is_some());
    }

    #[test]
    fn a_completed_or_abandoned_watch_does_not_retain_its_task() {
        let gate = TurnGate::new();
        let served = Served::new();
        let caller = wakes();
        let mut first = gate.lock_unless(&served);
        let Poll::Ready(Some(held)) = poll(&mut first, &caller) else {
            panic!("free turn");
        };
        assert_eq!(Arc::strong_count(&caller), 1);
        let mut queued = gate.lock_unless(&served);
        assert!(poll(&mut queued, &caller).is_pending());
        drop(queued);
        assert_eq!(Arc::strong_count(&caller), 1);
        served.mark();
        let mut late = gate.lock_unless(&served);
        assert!(matches!(poll(&mut late, &caller), Poll::Ready(None)));
        assert_eq!(Arc::strong_count(&caller), 1);
        assert_eq!(caller.0.load(Ordering::SeqCst), 0);
        drop(held);
    }

    #[test]
    fn retained_failed_served_listener_replacement_cannot_hold_a_turn() {
        struct Old;
        impl Wake for Old {
            fn wake(self: Arc<Self>) {}
        }
        impl Drop for Old {
            fn drop(&mut self) {
                panic!("last listener dropped")
            }
        }
        let gate = TurnGate::new();
        let served = Served::new();
        let owner = gate.try_lock().unwrap();
        let mut failed = gate.lock_unless(&served);
        let original = Waker::from(Arc::new(Old));
        assert!(
            Pin::new(&mut failed)
                .poll(&mut Context::from_waker(&original))
                .is_pending()
        );
        drop(original);
        let mut next = gate.lock();
        let signal = wakes();
        assert!(poll(&mut next, &signal).is_pending());
        let replacement = wakes();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(poll(&mut failed, &replacement));
        }));
        assert!(result.is_err());
        drop(owner);
        assert_eq!(
            signal.0.load(Ordering::SeqCst),
            1,
            "failed waiter kept a grant"
        );
        assert_eq!(
            Arc::strong_count(&replacement),
            1,
            "listener retained replacement task"
        );
        let Poll::Ready(turn) = poll(&mut next, &signal) else {
            panic!("next grant missing")
        };
        drop(turn);
        assert!(gate.try_lock().is_some());
        drop(failed);
        served.mark();
        assert_eq!(replacement.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_retained_panicked_repoll_must_not_strand_its_successor() {
        struct Old {
            gate: Arc<TurnGate>,
            hand_off: bool,
        }
        impl Wake for Old {
            fn wake(self: Arc<Self>) {}
        }
        impl Drop for Old {
            fn drop(&mut self) {
                if self.hand_off {
                    self.gate.release();
                }
                panic!("simulated old waker drop")
            }
        }
        for hand_off in [false, true] {
            let gate = Arc::new(TurnGate::new());
            assert!(gate.try_acquire());
            let mut broken = gate.lock();
            let owner = Waker::from(Arc::new(Old {
                gate: gate.clone(),
                hand_off,
            }));
            assert!(
                Pin::new(&mut broken)
                    .poll(&mut Context::from_waker(&owner))
                    .is_pending()
            );
            drop(owner);
            let mut next = gate.lock();
            let signal = wakes();
            assert!(poll(&mut next, &signal).is_pending());
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(poll(&mut broken, &wakes()));
            }));
            assert!(result.is_err());
            if !hand_off {
                gate.release();
            }
            assert_eq!(
                signal.0.load(Ordering::SeqCst),
                1,
                "retained failed poll blocked the next turn"
            );
            let Poll::Ready(turn) = poll(&mut next, &signal) else {
                panic!("next grant missing")
            };
            drop(turn);
            assert!(gate.try_lock().is_some());
            drop(broken);
            assert!(gate.try_lock().is_some());
        }
    }
    #[test]
    fn a_queue_is_allocated_only_on_contention() {
        let gate = TurnGate::new();
        let w = wakes();
        for _ in 0..4 {
            let mut wait = gate.lock();
            assert!(poll(&mut wait, &w).is_ready());
            let _held = gate.try_lock().unwrap();
            assert!(gate.try_lock().is_none());
        }
        assert!(gate.waiters.get().is_none());
        let held = gate.try_lock().unwrap();
        let mut first = gate.lock();
        assert!(poll(&mut first, &w).is_pending());
        assert_eq!(gate.waiters.get().unwrap().len(), 1);
        drop(held);
        assert_eq!(w.0.load(Ordering::SeqCst), 1);
        drop(first);
        assert!(gate.try_lock().is_some());
        assert!(gate.waiters.get().unwrap().is_empty());
    }

    #[test]
    fn racing_initializers_share_a_queue_and_release_all_waiters() {
        let weak = {
            let waiters = Waiters::default();
            let barrier = std::sync::Barrier::new(8);
            std::thread::scope(|s| {
                let threads: Vec<_> = (0..8)
                    .map(|_| {
                        s.spawn(|| {
                            let waiter = Arc::new(Waiter {
                                state: AtomicU8::new(WAITING),
                                waker: AtomicWaker::new(),
                            });
                            let weak = Arc::downgrade(&waiter);
                            barrier.wait();
                            // Force the compare-exchange even if someone has won.
                            let queue = waiters.initialize();
                            queue.push(waiter);
                            assert!(std::ptr::eq(queue, waiters.get().unwrap()));
                            weak
                        })
                    })
                    .collect();
                let weak: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
                assert_eq!(waiters.get().unwrap().len(), 8);
                assert!(weak.iter().all(|w| w.strong_count() == 1));
                weak
            })
        };
        assert!(weak.iter().all(|w| w.upgrade().is_none()));
    }

    #[test]
    fn release_races_the_first_waiter_on_fresh_gates() {
        // Exercise initialization on every handoff. A persistent
        // queue would only see the race once in the stress test.
        let gates: Vec<_> = (0..512).map(|_| TurnGate::new()).collect();
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let mut stranded = 0;
                for gate in &gates {
                    let w = wakes();
                    let mut wait = gate.lock();
                    barrier.wait();
                    let turn = poll(&mut wait, &w);
                    barrier.wait();
                    // Do not panic while the main thread needs the barrier.
                    if turn.is_pending()
                        && (w.0.load(Ordering::SeqCst) != 1 || poll(&mut wait, &w).is_pending())
                    {
                        stranded += 1;
                    }
                }
                stranded
            });
            for gate in &gates {
                let held = gate.try_lock().unwrap();
                barrier.wait();
                drop(held);
                barrier.wait();
            }
            assert_eq!(worker.join().unwrap(), 0);
        });
        assert!(gates.iter().all(|gate| gate.try_lock().is_some()));
    }

    #[test]
    fn waiters_take_turns_in_arrival_order() {
        let gate = TurnGate::new();
        let held = gate.try_lock().unwrap();
        assert!(gate.try_lock().is_none());
        let (first_wakes, second_wakes) = (wakes(), wakes());
        let mut first = gate.lock();
        let mut second = gate.lock();
        assert!(poll(&mut first, &first_wakes).is_pending());
        assert!(poll(&mut second, &second_wakes).is_pending());
        drop(held);
        assert_eq!(first_wakes.0.load(Ordering::SeqCst), 1);
        assert_eq!(second_wakes.0.load(Ordering::SeqCst), 0);
        // The gate went straight to the first waiter: nobody can barge in.
        assert!(gate.try_lock().is_none());
        assert!(poll(&mut second, &second_wakes).is_pending());
        let Poll::Ready(turn) = poll(&mut first, &first_wakes) else {
            panic!("the first waiter was handed the gate");
        };
        drop(turn);
        assert_eq!(second_wakes.0.load(Ordering::SeqCst), 1);
        let Poll::Ready(turn) = poll(&mut second, &second_wakes) else {
            panic!("the second waiter was handed the gate");
        };
        drop(turn);
        assert!(gate.try_lock().is_some());
    }

    #[test]
    fn a_ready_turn_does_not_register_or_retain_a_new_task() {
        let gate = TurnGate::new();
        let held = gate.try_lock().unwrap();
        let mut wait = gate.lock();
        let earlier = wakes();
        assert!(poll(&mut wait, &earlier).is_pending());
        drop(held);
        assert_eq!(earlier.0.load(Ordering::SeqCst), 1);
        let complete = wakes();
        let Poll::Ready(turn) = poll(&mut wait, &complete) else {
            panic!("grant missing")
        };
        assert_eq!(
            Arc::strong_count(&complete),
            1,
            "completed wait retained its caller"
        );
        assert_eq!(Arc::strong_count(&earlier), 1);
        drop(turn);
        assert!(gate.try_lock().is_some());
        drop(wait);
        assert_eq!(complete.0.load(Ordering::SeqCst), 0);
    }
    #[test]
    fn cancelled_waiters_are_skipped_or_pass_the_gate_on() {
        let gate = TurnGate::new();
        let held = gate.try_lock().unwrap();
        let (first_wakes, second_wakes, third_wakes) = (wakes(), wakes(), wakes());
        let mut first = gate.lock();
        let mut second = gate.lock();
        let mut third = gate.lock();
        assert!(poll(&mut first, &first_wakes).is_pending());
        assert!(poll(&mut second, &second_wakes).is_pending());
        assert!(poll(&mut third, &third_wakes).is_pending());
        // Cancelled while waiting: skipped.
        drop(first);
        drop(held);
        assert_eq!(second_wakes.0.load(Ordering::SeqCst), 1);
        // Cancelled after being handed the gate: it goes to the next one.
        drop(second);
        assert_eq!(third_wakes.0.load(Ordering::SeqCst), 1);
        let Poll::Ready(turn) = poll(&mut third, &third_wakes) else {
            panic!("the third waiter was handed the gate");
        };
        drop(turn);
        assert!(gate.try_lock().is_some());
    }

    #[test]
    fn concurrent_holders_never_overlap_and_none_is_stranded() {
        struct Park(std::thread::Thread);
        impl Wake for Park {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let gate = Arc::new(TurnGate::new());
        let inside = Arc::new(AtomicUsize::new(0));
        let total = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let (gate, inside, total) = (gate.clone(), inside.clone(), total.clone());
                std::thread::spawn(move || {
                    let waker = Waker::from(Arc::new(Park(std::thread::current())));
                    let mut context = Context::from_waker(&waker);
                    for _ in 0..2000 {
                        let mut wait = gate.lock();
                        let turn = loop {
                            match Pin::new(&mut wait).poll(&mut context) {
                                Poll::Ready(turn) => break turn,
                                Poll::Pending => std::thread::park(),
                            }
                        };
                        assert_eq!(inside.fetch_add(1, Ordering::SeqCst), 0);
                        total.fetch_add(1, Ordering::SeqCst);
                        inside.fetch_sub(1, Ordering::SeqCst);
                        drop(turn);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(total.load(Ordering::SeqCst), 16000);
        assert!(gate.try_lock().is_some());
    }
}
