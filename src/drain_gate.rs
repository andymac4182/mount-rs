//! Reader-writer exclusion with no lock inside it.
//!
//! Ordinary operations enter shared; the rare transitions that must drain
//! them (shutdown, close, cursor moves, flushes) enter exclusive.
//! General-purpose async reader-writer locks keep their state behind an
//! internal mutex, which a lock shared by every operation turns into a
//! contention point on every core. Here shared entry and exit are an atomic
//! increment and decrement while no transition is queued or running, and a
//! transition is a turn at a lock-free queue followed by a wait for the
//! shared holders to leave. Nothing in the gate blocks a thread.
//!
//! A gate that every core enters on every operation can spread its counter
//! over `N` stripes (`DrainGate<N>`), each on cache lines of its own. A
//! thread always uses the same stripe, so cores stop passing one counter's
//! cache line between them; a transition waits for every stripe to empty.
//! The default is one stripe, which suits a gate with few concurrent users.
//!
//! Exclusive entry is first-come-first-served and takes priority: once a
//! transition is queued, new shared entries wait until every queued
//! transition has finished. Both futures are cancellation-safe.
use crate::turn_gate::{OnDemand, TurnGate, TurnWait, Waiters, cancel_on_unwind};
use atomic_waker::AtomicWaker;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

/// Every shared entry and exit writes this counter. Keeping it on cache lines
/// of its own stops those writes invalidating whatever the gate's owner
/// stores next to it, which readers on other cores are loading.
#[derive(Default)]
#[repr(align(128))]
struct Active(AtomicUsize);

static NEXT_THREAD: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    /// Which stripe this thread counts itself in, on every striped gate.
    static THREAD: usize = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
}

pub struct DrainGate<const N: usize = 1> {
    /// Shared holders admitted and not yet finished, by stripe. A holder
    /// leaves through the stripe it entered, so no stripe goes negative.
    active: [Active; N],
    /// Transitions queued or owning the gate. Shared entry waits while this
    /// is not zero.
    draining: AtomicUsize,
    /// Transitions take the gate one at a time, in arrival order.
    turn: TurnGate,
    /// The transition that has its turn, waiting for shared holders to leave.
    drain: AtomicWaker,
    // Created only after a failed clone inside AtomicWaker.
    fallback: OnDemand<WriterSlot>,
    /// Shared entries waiting for the transitions to finish.
    shared: Readers,
}

/// Shared admission; released on drop.
pub struct DrainShared<'a, const N: usize = 1>(&'a DrainGate<N>, usize);

/// Exclusive admission; released on drop.
pub struct DrainExclusive<'a, const N: usize = 1>(&'a DrainGate<N>);

/// Exclusive admission that keeps its gate alive; released on drop.
pub struct OwnedDrainExclusive<const N: usize = 1>(Arc<DrainGate<N>>);

/// Shared admission that keeps its gate alive; released on drop.
pub struct OwnedDrainShared<const N: usize = 1>(Arc<DrainGate<N>>, usize);

impl<const N: usize> Default for DrainGate<N> {
    fn default() -> Self {
        Self {
            active: std::array::from_fn(|_| Active::default()),
            draining: AtomicUsize::new(0),
            turn: TurnGate::new(),
            drain: AtomicWaker::new(),
            fallback: OnDemand::default(),
            shared: Readers::default(),
        }
    }
}

impl DrainGate {
    /// A gate with one counter.
    pub fn new() -> Self {
        Self::default()
    }
}

impl<const N: usize> DrainGate<N> {
    /// A gate with `N` counters, for one that every core enters constantly.
    pub fn striped() -> Self {
        Self::default()
    }

    #[inline]
    fn stripe() -> usize {
        if N == 1 {
            0
        } else {
            THREAD.with(|thread| *thread) % N
        }
    }

    /// Whether any shared holder remains. Only meaningful while `draining`
    /// is set, which stops new holders from staying in a stripe already
    /// seen empty.
    fn occupied(&self) -> bool {
        self.active
            .iter()
            .any(|stripe| stripe.0.load(Ordering::SeqCst) != 0)
    }

    /// Enter shared. Resolves immediately unless a transition is in progress.
    #[inline]
    pub fn read(&self) -> DrainRead<'_, N> {
        DrainRead {
            gate: self,
            waiter: Interest::default(),
        }
    }

    /// Enter shared only if that needs no waiting.
    #[inline]
    pub fn try_read(&self) -> Option<DrainShared<'_, N>> {
        self.try_shared().map(|stripe| DrainShared(self, stripe))
    }

    /// Enter exclusive once earlier transitions and all shared holders are done.
    pub fn write(&self) -> DrainWrite<'_, N> {
        DrainWrite {
            gate: self,
            stage: Stage::New,
        }
    }

    /// Enter exclusive only if nothing holds or awaits the gate.
    pub fn try_write(&self) -> Option<DrainExclusive<'_, N>> {
        // Lazily: an unused guard would release a gate it never held.
        self.try_acquire().then(|| DrainExclusive(self))
    }

    /// `read` for a guard that must outlive the borrow, such as one moved
    /// into a blocking worker.
    pub async fn read_owned(self: Arc<Self>) -> OwnedDrainShared<N> {
        let shared = self.read().await;
        let stripe = shared.1;
        // The owned guard takes over the admission.
        std::mem::forget(shared);
        OwnedDrainShared(self, stripe)
    }

    /// `write` for a guard that must outlive the borrow.
    pub async fn write_owned(self: Arc<Self>) -> OwnedDrainExclusive<N> {
        std::mem::forget(self.write().await);
        OwnedDrainExclusive(self)
    }

    /// `try_write` for a gate that must outlive the borrow.
    pub fn try_write_owned(self: &Arc<Self>) -> Option<OwnedDrainExclusive<N>> {
        self.try_acquire()
            .then(|| OwnedDrainExclusive(Arc::clone(self)))
    }

    fn try_acquire(&self) -> bool {
        // The turn is free only when no transition holds or awaits the gate.
        if !self.turn.try_acquire() {
            return false;
        }
        self.draining.fetch_add(1, Ordering::SeqCst);
        if self.occupied() {
            self.release();
            return false;
        }
        true
    }

    #[inline]
    fn try_shared(&self) -> Option<usize> {
        // Announce before checking: a transition raises `draining` and then
        // reads every stripe, so one side always observes the other.
        let stripe = Self::stripe();
        self.active[stripe].0.fetch_add(1, Ordering::SeqCst);
        if self.draining.load(Ordering::SeqCst) == 0 {
            return Some(stripe);
        }
        self.leave(stripe);
        None
    }

    #[inline]
    fn leave(&self, stripe: usize) {
        // The last holder of each stripe wakes the transition, which looks
        // at all of them again.
        if self.active[stripe].0.fetch_sub(1, Ordering::SeqCst) == 1
            && self.draining.load(Ordering::SeqCst) != 0
        {
            self.wake_drain();
        }
    }

    #[cold]
    fn wake_drain(&self) {
        // A synchronous re-poll may immediately register again while
        // a second stripe is busy. Consume only one notification.
        if let Some(task) = self.take_drain() {
            task.wake();
        }
    }

    fn take_drain(&self) -> Option<std::task::Waker> {
        match self.fallback.get() {
            Some(slot) => slot.0.pop(),
            None => self.drain.take(),
        }
    }

    /// One transition fewer is queued or running. The last one re-opens
    /// shared entry.
    fn settle(&self) {
        if self.draining.fetch_sub(1, Ordering::SeqCst) == 1 {
            // Readers register before rechecking draining. A reader
            // missed by this wake must see the reopening or a new
            // transition, which is responsible for the next wake.
            self.shared.wake(&self.draining);
        }
    }

    /// Leave exclusive: the next queued transition gets its turn, or shared
    /// entry re-opens.
    fn release(&self) {
        let _settle = Settle(self);
        self.turn.release();
    }
}

// Only the writer holding the turn can register. Keep the latest
// task in one slot, running clone, drop and wake outside the queue.
struct WriterSlot(crossbeam_queue::ArrayQueue<std::task::Waker>);
impl Default for WriterSlot {
    fn default() -> Self {
        Self(crossbeam_queue::ArrayQueue::new(1))
    }
}

// A failed clone can leave AtomicWaker permanently registering.
struct Fallback<'a>(&'a OnDemand<WriterSlot>);
impl Drop for Fallback<'_> {
    fn drop(&mut self) {
        self.0.get_or_init();
    }
}

// Return the writer count even if removing a queued waiter or notifying
// the next one drops a caller-supplied task that unwinds.
struct Settle<'a, const N: usize>(&'a DrainGate<N>);
impl<const N: usize> Drop for Settle<'_, N> {
    fn drop(&mut self) {
        self.0.settle();
    }
}

// Reuse a slot until its future completes or is canceled. The first
// fits beside the gate counters. Allocate the rest only when multiple
// readers actually wait, and queue any overflow separately so a burst
// never leaves a permanently enlarged table to scan on every release.
#[derive(Default)]
pub(crate) struct Readers {
    claimed: AtomicU32,
    pending: AtomicU32,
    first: AtomicWaker,
    more: OnDemand<[AtomicWaker; 31]>,
    overflow: Waiters<Weak<SharedWaiter>>,
    // A cancelled registration can still own an entry in overflow.
    // Reuse that entry until the gate opens, then release the cache.
    spare: OnDemand<Reuse>,
}

// Keep the first cancelled calls in a fixed, reusable ring. A larger
// group can spill into the segmented queue. Neither queue holds a waker.
struct Reuse {
    ring: crossbeam_queue::ArrayQueue<Arc<SharedWaiter>>,
    extra: Waiters<Arc<SharedWaiter>>,
}

impl Default for Reuse {
    fn default() -> Self {
        Self {
            ring: crossbeam_queue::ArrayQueue::new(32),
            extra: Waiters::default(),
        }
    }
}

impl Reuse {
    fn push(&self, node: Arc<SharedWaiter>) {
        if let Err(node) = self.ring.push(node) {
            self.extra.push(node);
        }
    }

    fn pop(&self) -> Option<Arc<SharedWaiter>> {
        self.ring.pop().or_else(|| self.extra.pop())
    }
}

// A registration stays with its future, including between polls. The
// gate and the one-shot Served notification share the same slot pool.
#[derive(Default)]
pub(crate) struct Interest(Option<Registration>);

enum Registration {
    Slot(u32),
    Overflow(Arc<SharedWaiter>),
}

struct SharedWaiter {
    queued: AtomicBool,
    waker: AtomicWaker,
}

impl Readers {
    fn claim(&self) -> Registration {
        let mut claimed = self.claimed.load(Ordering::Relaxed);
        while claimed != u32::MAX {
            let bit = 1 << claimed.trailing_ones();
            match self.claimed.compare_exchange_weak(
                claimed,
                claimed | bit,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Registration::Slot(bit),
                Err(actual) => claimed = actual,
            }
        }
        if let Some(waiter) = self.spare.get().and_then(Reuse::pop) {
            return Registration::Overflow(waiter);
        }
        Registration::Overflow(Arc::new(SharedWaiter {
            queued: AtomicBool::new(false),
            waker: AtomicWaker::new(),
        }))
    }

    fn waker(&self, bit: u32) -> &AtomicWaker {
        if bit == 1 {
            &self.first
        } else {
            &self.more.get_or_init()[bit.trailing_zeros() as usize - 1]
        }
    }

    pub(crate) fn register(&self, interest: &mut Interest, context: &Context<'_>) {
        // User-supplied wakers can run arbitrary code on clone and drop.
        // Take a previous waker out before replacing it, and restore slot
        // ownership before dropping it. If registration itself unwinds,
        // never reuse that potentially incomplete AtomicWaker.
        let previous = interest
            .0
            .as_ref()
            .and_then(|registration| match registration {
                Registration::Slot(bit) => self.waker(*bit).take(),
                Registration::Overflow(waiter) => waiter.waker.take(),
            });
        let registration = interest.0.take().unwrap_or_else(|| self.claim());
        match &registration {
            Registration::Slot(bit) => {
                self.waker(*bit).register(context.waker());
                self.pending.fetch_or(*bit, Ordering::SeqCst);
            }
            Registration::Overflow(waiter) => {
                waiter.waker.register(context.waker());
                if !waiter.queued.swap(true, Ordering::SeqCst) {
                    self.overflow.push(Arc::downgrade(waiter));
                }
            }
        }
        interest.0 = Some(registration);
        drop(previous);
    }

    pub(crate) fn withdraw(&self, interest: &mut Interest) {
        match interest.0.take() {
            Some(Registration::Slot(bit)) => self.release(bit),
            Some(Registration::Overflow(waiter)) => self.recycle(waiter),
            None => {}
        }
    }

    fn release(&self, bit: u32) {
        self.pending.fetch_and(!bit, Ordering::SeqCst);
        let old = self.waker(bit).take();
        // A new owner may register only after we have stopped touching
        // the slot. A wake already in progress may be spurious.
        self.claimed.fetch_and(!bit, Ordering::Release);
        drop(old);
    }

    fn recycle(&self, waiter: Arc<SharedWaiter>) {
        // Detach the previous task before allowing reuse. The old queue
        // position remains valid until the waker clears queued. A racing
        // notification can be spurious, just like one for an inline slot.
        drop(waiter.waker.take());
        if waiter.queued.load(Ordering::SeqCst) {
            self.spare.get_or_init().push(waiter);
        }
    }

    pub(crate) fn wake(&self, draining: &AtomicUsize) {
        // Finish this snapshot even if another transition starts. Every
        // re-registration sets a new bit for the next reopening.
        let mut bits = if self.pending.load(Ordering::SeqCst) == 0 {
            0
        } else {
            self.pending.swap(0, Ordering::SeqCst)
        };
        while bits != 0 {
            let bit = 1 << bits.trailing_zeros();
            bits &= !bit;
            self.waker(bit).wake();
        }
        if self.overflow.get().is_none() {
            return;
        }
        while draining.load(Ordering::SeqCst) == 0 {
            let Some(entry) = self.overflow.pop() else {
                break;
            };
            if let Some(waiter) = entry.upgrade() {
                waiter.queued.store(false, Ordering::SeqCst);
                waiter.waker.wake();
            }
        }
        // Drop only nodes whose queue positions have been consumed. A new
        // transition may have stopped the drain, or a reader may have
        // registered in the meantime. Keep those positions reusable. A
        // late cancellation gets picked up on the next claim or reopening.
        while let Some(waiter) = self.spare.get().and_then(Reuse::pop) {
            if waiter.queued.load(Ordering::SeqCst) {
                self.spare.get_or_init().push(waiter);
                break;
            }
        }
    }
}

pub struct DrainRead<'a, const N: usize = 1> {
    gate: &'a DrainGate<N>,
    waiter: Interest,
}

impl<const N: usize> Drop for DrainRead<'_, N> {
    fn drop(&mut self) {
        self.gate.shared.withdraw(&mut self.waiter);
    }
}

impl<'a, const N: usize> Future for DrainRead<'a, N> {
    type Output = DrainShared<'a, N>;

    #[inline]
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let gate = this.gate;
        let result = if let Some(stripe) = gate.try_shared() {
            Poll::Ready(DrainShared(gate, stripe))
        } else {
            gate.poll_shared_slow(context, &mut this.waiter)
        };
        if result.is_ready() {
            gate.shared.withdraw(&mut this.waiter);
        }
        result
    }
}

impl<const N: usize> DrainGate<N> {
    #[cold]
    fn poll_shared_slow<'a>(
        &'a self,
        context: &mut Context<'_>,
        slot: &mut Interest,
    ) -> Poll<DrainShared<'a, N>> {
        loop {
            self.shared.register(slot, context);
            if self.draining.load(Ordering::SeqCst) != 0 {
                return Poll::Pending;
            }
            if let Some(stripe) = self.try_shared() {
                return Poll::Ready(DrainShared(self, stripe));
            }
        }
    }
}

enum Stage<'a> {
    New,
    /// Counted in `draining`, waiting for the turn.
    Queued(TurnWait<'a>),
    /// Has the turn, waiting for shared holders to leave.
    Draining,
    Done,
}

pub struct DrainWrite<'a, const N: usize = 1> {
    gate: &'a DrainGate<N>,
    stage: Stage<'a>,
}

impl<'a, const N: usize> Future for DrainWrite<'a, N> {
    type Output = DrainExclusive<'a, N>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        cancel_on_unwind(self.get_mut(), Self::cancel, |writer| {
            writer.poll_stage(context)
        })
    }
}

impl<'a, const N: usize> DrainWrite<'a, N> {
    fn poll_stage(&mut self, context: &mut Context<'_>) -> Poll<DrainExclusive<'a, N>> {
        let gate = self.gate;
        if matches!(self.stage, Stage::New) {
            // From here shared entry waits, so this transition cannot starve.
            gate.draining.fetch_add(1, Ordering::SeqCst);
            self.stage = Stage::Queued(gate.turn.lock());
        }
        let replacing = matches!(self.stage, Stage::Draining);
        if let Stage::Queued(wait) = &mut self.stage {
            match Pin::new(wait).poll(context) {
                // The turn is given back by `release`, not by a guard.
                Poll::Ready(turn) => std::mem::forget(turn),
                Poll::Pending => return Poll::Pending,
            }
            self.stage = Stage::Draining;
        } else if !replacing {
            panic!("polled a completed writer");
        }
        // Recheck after publication so that a racing last reader either
        // takes the current task or is already visible to this poll.
        if gate.occupied() {
            if let Some(slot) = gate.fallback.get() {
                drop(slot.0.force_push(context.waker().clone()));
            } else {
                if replacing {
                    drop(gate.drain.take());
                }
                let quarantine = Fallback(&gate.fallback);
                gate.drain.register(context.waker());
                std::mem::forget(quarantine);
            }
            if gate.occupied() {
                return Poll::Pending;
            }
            drop(gate.take_drain());
        } else if replacing {
            drop(gate.take_drain());
        }
        self.stage = Stage::Done;
        Poll::Ready(DrainExclusive(gate))
    }
}

impl<const N: usize> Drop for DrainWrite<'_, N> {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl<const N: usize> DrainWrite<'_, N> {
    fn cancel(&mut self) {
        match std::mem::replace(&mut self.stage, Stage::Done) {
            Stage::New | Stage::Done => {}
            Stage::Draining => {
                let _owner = DrainExclusive(self.gate);
                drop(self.gate.take_drain());
            }
            Stage::Queued(wait) => {
                // Dropping the wait leaves the queue, or passes the turn on
                // if it was already handed over.
                let _settle = Settle(self.gate);
                drop(wait);
            }
        }
    }
}

impl<const N: usize> Drop for DrainShared<'_, N> {
    #[inline]
    fn drop(&mut self) {
        self.0.leave(self.1);
    }
}

impl<const N: usize> Drop for DrainExclusive<'_, N> {
    fn drop(&mut self) {
        self.0.release();
    }
}

impl<const N: usize> std::fmt::Debug for OwnedDrainShared<N> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OwnedDrainShared")
    }
}

impl<const N: usize> std::fmt::Debug for OwnedDrainExclusive<N> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OwnedDrainExclusive")
    }
}

impl<const N: usize> Drop for OwnedDrainShared<N> {
    fn drop(&mut self) {
        self.0.leave(self.1);
    }
}

impl<const N: usize> Drop for OwnedDrainExclusive<N> {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, atomic::AtomicBool};
    use std::task::{Wake, Waker};

    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn poll<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        let waker = Waker::from(Arc::new(Flag(AtomicBool::new(false))));
        Pin::new(future).poll(&mut Context::from_waker(&waker))
    }

    fn ready<F: Future + Unpin>(mut future: F) -> F::Output {
        match poll(&mut future) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("future must be ready"),
        }
    }

    #[test]
    fn writer_task_replacement_and_last_reader_release_do_not_miss_a_wake() {
        fn verify(gate: &DrainGate) {
            for racing in [false, true] {
                for n in 0..96 {
                    let reader = gate.try_read().expect("writer count leaked");
                    let first = Arc::new(Flag(AtomicBool::new(false)));
                    let latest = Arc::new(Flag(AtomicBool::new(false)));
                    let mut call = gate.write();
                    for _ in 0..4 {
                        let waker = Waker::from(Arc::clone(&first));
                        assert!(
                            Pin::new(&mut call)
                                .poll(&mut Context::from_waker(&waker))
                                .is_pending()
                        );
                    }
                    assert_eq!(Arc::strong_count(&first), 2);
                    if !racing {
                        let replacement = Waker::from(Arc::clone(&latest));
                        assert!(
                            Pin::new(&mut call)
                                .poll(&mut Context::from_waker(&replacement))
                                .is_pending()
                        );
                        drop(replacement);
                        assert_eq!(Arc::strong_count(&first), 1);
                        assert_eq!(Arc::strong_count(&latest), 2);
                        if n % 2 == 0 {
                            drop(call);
                            assert_eq!(Arc::strong_count(&latest), 1);
                            drop(reader);
                            assert!(!latest.0.load(Ordering::SeqCst));
                        } else {
                            drop(reader);
                            assert!(latest.0.load(Ordering::SeqCst));
                            drop(ready(call));
                        }
                        assert!(!first.0.load(Ordering::SeqCst));
                    } else {
                        let go = std::sync::Barrier::new(2);
                        std::thread::scope(|scope| {
                            let go = &go;
                            let release = scope.spawn(move || {
                                go.wait();
                                drop(reader);
                            });
                            let waker = Waker::from(Arc::clone(&latest));
                            go.wait();
                            let state = Pin::new(&mut call).poll(&mut Context::from_waker(&waker));
                            release.join().unwrap();
                            match state {
                                Poll::Ready(guard) => drop(guard),
                                Poll::Pending => {
                                    assert!(
                                        latest.0.load(Ordering::SeqCst),
                                        "lost wake on replacement {n}"
                                    );
                                    drop(ready(&mut call));
                                }
                            }
                        });
                        drop(call);
                    }
                    assert_eq!(Arc::strong_count(&first), 1);
                    assert_eq!(Arc::strong_count(&latest), 1);
                }
            }
            assert!(gate.try_write().is_some());
        }
        let gate = DrainGate::new();
        verify(&gate);
        gate.fallback.get_or_init();
        verify(&gate);
    }
    #[test]
    fn a_synchronous_writer_repoll_can_wait_for_the_other_stripe() {
        type Writer = Pin<Box<dyn Future<Output = OwnedDrainExclusive<2>> + Send>>;
        struct Immediate {
            calls: AtomicUsize,
            work: crossbeam_queue::ArrayQueue<Writer>,
        }
        impl Wake for Immediate {
            fn wake(self: Arc<Self>) {
                // Bound the callback so a broken implementation reports a
                // second premature wake instead of hanging the test.
                if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    let mut waiting = self.work.pop().unwrap();
                    let waker = Waker::from(self.clone());
                    assert!(
                        waiting
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    assert!(self.work.push(waiting).is_ok());
                }
            }
        }
        let gate = Arc::new(DrainGate::<2>::striped());
        // Simulate a failed task clone on an earlier transition.
        gate.fallback.get_or_init();
        for stripe in &gate.active {
            stripe.0.store(1, Ordering::SeqCst);
        }
        let left = DrainShared(&gate, 0);
        let right = DrainShared(&gate, 1);
        let signal = Arc::new(Immediate {
            calls: AtomicUsize::new(0),
            work: crossbeam_queue::ArrayQueue::new(1),
        });
        let waker = Waker::from(signal.clone());
        let mut writer: Writer = Box::pin(Arc::clone(&gate).write_owned());
        assert!(
            writer
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(signal.work.push(writer).is_ok());
        drop(left);
        let early = signal.calls.load(Ordering::SeqCst);
        drop(right);
        let mut writer = signal.work.pop().unwrap();
        let Poll::Ready(owner) = writer.as_mut().poll(&mut Context::from_waker(&waker)) else {
            panic!("writer stalled")
        };
        drop(owner);
        assert_eq!(early, 1, "one release re-consumed its own re-registration");
        assert_eq!(signal.calls.load(Ordering::SeqCst), 2);
        assert!(gate.try_read().is_some());
    }

    #[test]
    fn later_writers_are_woken_after_repeated_clone_failures() {
        use std::task::{RawWaker, RawWakerVTable};
        unsafe fn fail(_: *const ()) -> RawWaker {
            panic!("clone rejected")
        }
        unsafe fn noop(_: *const ()) {}
        static OPS: RawWakerVTable = RawWakerVTable::new(fail, noop, noop, noop);
        // SAFETY: no callback touches the pointer or owns any data.
        // The only nontrivial callback is clone, which always unwinds.
        let bad = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &OPS)) };
        let gate = DrainGate::new();
        let mut failed = Vec::new();
        for n in 0..40 {
            let reader = gate.try_read().unwrap();
            let mut candidate = gate.write();
            if n % 2 == 1 {
                assert!(poll(&mut candidate).is_pending());
            }
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(Pin::new(&mut candidate).poll(&mut Context::from_waker(&bad)));
            }));
            assert!(result.is_err());
            failed.push(candidate);
            let mut waiting = gate.write();
            let task = Arc::new(Flag(AtomicBool::new(false)));
            let waker = Waker::from(task.clone());
            assert!(
                Pin::new(&mut waiting)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(reader);
            assert!(task.0.load(Ordering::SeqCst), "lost next writer at {n}");
            drop(ready(waiting));
            assert!(gate.try_read().is_some());
        }
        drop(failed);
        assert!(gate.try_write().is_some());
    }

    struct PanicsOnDrop;
    impl Wake for PanicsOnDrop {
        fn wake(self: Arc<Self>) {}
    }

    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("old writer task dropped")
        }
    }

    fn pending_writer(gate: &DrainGate) -> DrainWrite<'_> {
        let mut failed = gate.write();
        let old = Waker::from(Arc::new(PanicsOnDrop));
        assert!(
            Pin::new(&mut failed)
                .poll(&mut Context::from_waker(&old))
                .is_pending()
        );
        failed
    }

    #[test]
    fn retained_failed_queued_writer_does_not_keep_shared_entry_closed() {
        let gate = DrainGate::new();
        let owner = gate.try_write().unwrap();
        let mut failed = pending_writer(&gate);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(poll(&mut failed));
        }));
        assert!(result.is_err());
        drop(owner);
        assert!(
            gate.try_read().is_some(),
            "failed queued writer retained draining"
        );
        drop(failed);
        assert!(gate.try_write().is_some());
    }

    #[test]
    fn retained_failed_draining_writer_does_not_disable_future_notifications() {
        for retain in [false, true] {
            let gate = DrainGate::new();
            let reader = gate.try_read().unwrap();
            let mut failed = pending_writer(&gate);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(poll(&mut failed));
            }));
            assert!(result.is_err());
            let kept = retain.then_some(failed);
            let mut next = gate.write();
            let signal = Arc::new(Flag(AtomicBool::new(false)));
            let waker = Waker::from(signal.clone());
            assert!(
                Pin::new(&mut next)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(reader);
            assert!(
                signal.0.load(Ordering::SeqCst),
                "next writer missed wake with retained={retain}"
            );
            drop(ready(next));
            assert!(gate.try_read().is_some());
            drop(kept);
        }
    }

    #[test]
    fn retained_failed_cancellation_removes_queued_writer_and_draining_count() {
        for queued in [false, true] {
            let gate = DrainGate::new();
            let reader = gate.try_read().unwrap();
            let mut before = queued.then(|| gate.write());
            if let Some(wait) = before.as_mut() {
                assert!(poll(wait).is_pending());
            }
            let failed = pending_writer(&gate);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(failed)));
            assert!(result.is_err());
            drop(before);
            drop(reader);
            assert!(
                gate.try_read().is_some(),
                "failed cancellation retained draining, queued={queued}"
            );
            assert!(gate.try_write().is_some());
        }
    }

    #[test]
    fn a_replaced_task_panicking_on_drop_cannot_disable_the_next_reader() {
        struct Old;
        impl Wake for Old {
            fn wake(self: Arc<Self>) {}
        }
        impl Drop for Old {
            fn drop(&mut self) {
                panic!("old task dropped");
            }
        }

        let gate = DrainGate::new();
        let writer = gate.try_write().unwrap();
        let mut old = gate.read();
        let old_waker = Waker::from(Arc::new(Old));
        assert!(
            Pin::new(&mut old)
                .poll(&mut Context::from_waker(&old_waker))
                .is_pending()
        );
        drop(old_waker);
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(poll(&mut old));
        }));
        assert!(failure.is_err());
        drop(old);

        let flag = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(flag.clone());
        let mut next = gate.read();
        assert!(
            Pin::new(&mut next)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(writer);
        assert!(flag.0.load(Ordering::SeqCst));
        assert!(poll(&mut next).is_ready());
    }

    #[test]
    fn releasing_the_first_transition_wakes_a_racing_reader() {
        let gates: Vec<_> = (0..512).map(|_| DrainGate::new()).collect();
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|s| {
            let reader = s.spawn(|| {
                let mut stranded = 0;
                for gate in &gates {
                    let flag = Arc::new(Flag(AtomicBool::new(false)));
                    let waker = Waker::from(Arc::clone(&flag));
                    let mut read = gate.read();
                    barrier.wait();
                    let shared = Pin::new(&mut read).poll(&mut Context::from_waker(&waker));
                    barrier.wait();
                    if shared.is_pending()
                        && (!flag.0.load(Ordering::SeqCst) || poll(&mut read).is_pending())
                    {
                        stranded += 1;
                    }
                }
                stranded
            });
            for gate in &gates {
                let held = gate.try_write().unwrap();
                barrier.wait();
                drop(held);
                barrier.wait();
            }
            assert_eq!(reader.join().unwrap(), 0);
        });
        assert!(gates.iter().all(|g| g.try_write().is_some()));
    }

    #[test]
    fn repolling_a_blocked_reader_keeps_only_its_current_waker() {
        let gate = DrainGate::new();
        let writer = gate.try_write().unwrap();
        let first = Arc::new(Flag(AtomicBool::new(false)));
        let second = Arc::new(Flag(AtomicBool::new(false)));
        let mut reader = gate.read();
        let watch = |reader: &mut DrainRead<'_>, flag: &Arc<Flag>| {
            let w = Waker::from(Arc::clone(flag));
            assert!(
                Pin::new(reader)
                    .poll(&mut Context::from_waker(&w))
                    .is_pending()
            );
        };
        for _ in 0..4096 {
            watch(&mut reader, &first);
        }
        assert_eq!(
            Arc::strong_count(&first),
            2,
            "each poll retained another waker"
        );
        watch(&mut reader, &second);
        assert_eq!(Arc::strong_count(&first), 1);
        drop(writer);
        assert!(!first.0.load(Ordering::SeqCst));
        assert!(second.0.swap(false, Ordering::SeqCst));

        // The task was woken but a new transition started before it ran.
        // It still needs one notification at the next reopening.
        let later = gate.try_write().unwrap();
        watch(&mut reader, &second);
        drop(later);
        assert!(second.0.load(Ordering::SeqCst));
        drop(ready(&mut reader));
        assert_eq!(Arc::strong_count(&second), 1);
    }

    #[test]
    fn canceling_a_blocked_reader_releases_its_waker_before_the_transition_ends() {
        let gate = DrainGate::new();
        let held = gate.try_write().unwrap();
        let flag = Arc::new(Flag(AtomicBool::new(false)));
        {
            let w = Waker::from(Arc::clone(&flag));
            let mut read = gate.read();
            assert!(
                Pin::new(&mut read)
                    .poll(&mut Context::from_waker(&w))
                    .is_pending()
            );
        }
        assert_eq!(
            Arc::strong_count(&flag),
            1,
            "canceled reader retained its task"
        );
        drop(held);
        assert!(!flag.0.load(Ordering::SeqCst));
    }

    #[test]
    fn reopening_readers_leaves_the_next_transitions_queue_alone() {
        use std::{sync::mpsc, time::Duration};
        let gate = DrainGate::new();
        let first = gate.try_write().unwrap();
        let mut reader = gate.read();
        struct Pause(mpsc::Sender<()>, Mutex<mpsc::Receiver<()>>);
        impl Wake for Pause {
            fn wake(self: Arc<Self>) {
                self.0.send(()).unwrap();
                self.1
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
        }
        let (started, to_start) = mpsc::channel();
        let (finish, finished) = mpsc::channel();
        let pause = Waker::from(Arc::new(Pause(started, Mutex::new(finished))));
        assert!(
            Pin::new(&mut reader)
                .poll(&mut Context::from_waker(&pause))
                .is_pending()
        );
        std::thread::scope(|scope| {
            let releasing = scope.spawn(move || drop(first));
            to_start.recv_timeout(Duration::from_secs(5)).unwrap();
            let next = gate.try_write().unwrap();
            let mut new_reader = gate.read();
            let flag = Arc::new(Flag(AtomicBool::new(false)));
            let w = Waker::from(Arc::clone(&flag));
            let mut cx = Context::from_waker(&w);
            assert!(Pin::new(&mut new_reader).poll(&mut cx).is_pending());
            finish.send(()).unwrap();
            releasing.join().unwrap();
            assert!(
                !flag.0.load(Ordering::SeqCst),
                "a previous transition drained the next reader"
            );
            drop(next);
            assert!(flag.0.load(Ordering::SeqCst));
            drop(ready(&mut new_reader));
        });
        drop(ready(&mut reader));
    }

    #[test]
    fn cancelled_overflow_does_not_grow_with_the_number_of_retries() {
        let gate = DrainGate::new();
        let transition = gate.try_write().unwrap();
        let mut held = std::array::from_fn::<_, 32, _>(|_| gate.read());
        for read in &mut held {
            assert!(poll(read).is_pending());
        }
        let old = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&old));
        let cx = &mut Context::from_waker(&waker);
        for _ in 0..32_768 {
            let mut read = gate.read();
            assert!(Pin::new(&mut read).poll(cx).is_pending());
        }
        drop(waker);
        assert_eq!(Arc::strong_count(&old), 1);
        let overflow = gate.shared.overflow.get().unwrap();
        assert_eq!(overflow.len(), 1);
        let mut live = gate.read();
        let new = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&new));
        assert!(
            Pin::new(&mut live)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(overflow.len(), 1);
        drop(transition);
        assert!(!old.0.load(Ordering::SeqCst));
        assert!(new.0.load(Ordering::SeqCst));
        assert!(overflow.is_empty());
        drop(ready(live));
        drop(held);
        assert!(gate.try_write().is_some());
    }

    #[test]
    fn cancelling_during_reopen_and_immediately_reclosing_reuses_the_queued_reader() {
        // Use an inline wake to interleave a cancellation and the next
        // exclusive admission between the last transition's decrement and
        // the overflow scan. This needs neither timing nor private hooks.
        struct Reclose {
            gate: Arc<DrainGate>,
            pending: Waiters<Pin<Box<dyn Future<Output = OwnedDrainShared> + Send>>>,
            next: Waiters<OwnedDrainExclusive>,
        }
        impl Wake for Reclose {
            fn wake(self: Arc<Self>) {
                assert_eq!(self.gate.draining.load(Ordering::SeqCst), 0);
                drop(self.pending.pop().unwrap());
                self.next.push(self.gate.try_write_owned().unwrap());
            }
        }
        let gate = Arc::new(DrainGate::new());
        let hook = Arc::new(Reclose {
            gate: Arc::clone(&gate),
            pending: Waiters::default(),
            next: Waiters::default(),
        });
        let hook_waker = Waker::from(Arc::clone(&hook));
        let mut exclusive = gate.try_write_owned().unwrap();
        let mut held = std::array::from_fn::<_, 32, _>(|_| gate.read());
        for read in &mut held {
            assert!(poll(read).is_pending());
        }
        for _ in 0..64 {
            assert!(
                Pin::new(&mut held[0])
                    .poll(&mut Context::from_waker(&hook_waker))
                    .is_pending()
            );
            let mut gone = Box::pin(Arc::clone(&gate).read_owned());
            assert!(poll(&mut gone).is_pending());
            hook.pending.push(gone);
            drop(exclusive);
            exclusive = hook.next.pop().unwrap();
        }
        let overflow = gate.shared.overflow.get().unwrap();
        assert_eq!(
            overflow.len(),
            1,
            "cancelled entries survived each brief reopening"
        );
        let mut live = gate.read();
        let flag = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&flag));
        assert!(
            Pin::new(&mut live)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(exclusive);
        assert!(flag.0.load(Ordering::SeqCst));
        assert!(overflow.is_empty());
        drop(ready(live));
        drop(held);
        assert!(gate.try_write().is_some());
    }

    #[test]
    fn blocked_readers_reuse_slots_and_cancel_overflow_without_losing_wakes() {
        let gate = DrainGate::new();
        let owner = gate.try_write().unwrap();
        let retired = Arc::new(Flag(AtomicBool::new(false)));
        let poll_with = |reader: &mut DrainRead<'_>, flag: &Arc<Flag>| {
            let w = Waker::from(Arc::clone(flag));
            assert!(
                Pin::new(reader)
                    .poll(&mut Context::from_waker(&w))
                    .is_pending()
            );
        };
        // Each cancellation hands the inline slot back immediately.
        for _ in 0..128 {
            poll_with(&mut gate.read(), &retired);
        }
        assert!(gate.shared.more.get().is_none());
        assert_eq!(gate.shared.claimed.load(Ordering::Acquire), 0);
        let mut waiting = Vec::new();
        for _ in 0..96 {
            let mut reader = gate.read();
            for _ in 0..16 {
                poll_with(&mut reader, &retired);
            }
            waiting.push(reader);
        }
        assert_eq!(gate.shared.claimed.load(Ordering::Acquire), u32::MAX);
        assert_eq!(Arc::strong_count(&retired), 97);
        let mut current = Vec::new();
        for (i, mut reader) in waiting.into_iter().enumerate() {
            if i % 2 == 0 {
                continue;
            }
            let flag = Arc::new(Flag(AtomicBool::new(false)));
            poll_with(&mut reader, &flag);
            current.push((reader, flag));
        }
        assert_eq!(Arc::strong_count(&retired), 1);
        for _ in 0..40 {
            let mut reader = gate.read();
            let flag = Arc::new(Flag(AtomicBool::new(false)));
            poll_with(&mut reader, &flag);
            current.push((reader, flag));
        }
        drop(owner);
        assert!(!retired.0.load(Ordering::SeqCst));
        let second = gate.try_write().unwrap();
        for (reader, flag) in &mut current {
            assert!(flag.0.swap(false, Ordering::SeqCst));
            poll_with(reader, flag);
        }
        drop(second);
        for (reader, flag) in &mut current {
            assert!(flag.0.swap(false, Ordering::SeqCst));
            drop(ready(reader));
        }
        assert_eq!(gate.shared.claimed.load(Ordering::Acquire), 0);
        assert_eq!(gate.shared.pending.load(Ordering::SeqCst), 0);
        assert!(gate.try_write().is_some());
    }

    #[test]
    fn transitions_drain_shared_holders_and_queue_new_ones() {
        let gate = DrainGate::new();
        let admitted = ready(gate.read());
        let overlapping = ready(gate.read());
        let mut transition = gate.write();
        assert!(poll(&mut transition).is_pending());
        // Shared entry arriving during the drain waits for the transition.
        let mut late = gate.read();
        assert!(poll(&mut late).is_pending());
        assert!(gate.try_write().is_none());
        drop(admitted);
        assert!(poll(&mut transition).is_pending());
        drop(overlapping);
        let exclusive = ready(&mut transition);
        assert!(poll(&mut late).is_pending());
        drop(exclusive);
        drop(ready(&mut late));
        drop(transition);
        assert_eq!(gate.active[0].0.load(Ordering::SeqCst), 0);
        assert_eq!(gate.draining.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn transitions_run_in_arrival_order_and_wake_their_successors() {
        let gate = DrainGate::new();
        let first = ready(gate.write());
        let woken = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(woken.clone());
        let mut second = gate.write();
        assert!(
            Pin::new(&mut second)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let mut third = gate.write();
        assert!(poll(&mut third).is_pending());
        let mut reader = gate.read();
        assert!(poll(&mut reader).is_pending());
        drop(first);
        assert!(woken.0.load(Ordering::SeqCst));
        // Readers stay behind every queued transition.
        assert!(poll(&mut reader).is_pending());
        assert!(poll(&mut third).is_pending());
        drop(ready(&mut second));
        drop(ready(&mut third));
        drop(ready(&mut reader));
    }

    #[test]
    fn cancelled_transitions_release_their_place() {
        let gate = Arc::new(DrainGate::new());
        let admitted = ready(gate.read());
        // Cancelled while draining.
        let mut draining = gate.write();
        assert!(poll(&mut draining).is_pending());
        drop(draining);
        drop(ready(gate.read()));
        // Cancelled while queued behind another transition.
        drop(admitted);
        let owner = gate.try_write_owned().unwrap();
        let mut queued = gate.write();
        assert!(poll(&mut queued).is_pending());
        let mut reader = gate.read();
        assert!(poll(&mut reader).is_pending());
        drop(queued);
        assert!(poll(&mut reader).is_pending());
        drop(owner);
        drop(ready(&mut reader));
        // Cancelled at the head of the queue after the owner left.
        let owner = gate.try_write().unwrap();
        let mut head = gate.write();
        assert!(poll(&mut head).is_pending());
        let mut next = gate.write();
        assert!(poll(&mut next).is_pending());
        drop(owner);
        drop(head);
        drop(ready(&mut next));
        drop(ready(gate.read()));
        assert_eq!(gate.draining.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn concurrent_shared_and_exclusive_holders_never_overlap() {
        let gate = Arc::new(DrainGate::new());
        let inside = Arc::new(AtomicUsize::new(0));
        let exclusive = Arc::new(AtomicBool::new(false));
        let threads: Vec<_> = (0..8)
            .map(|index| {
                let gate = gate.clone();
                let inside = inside.clone();
                let exclusive = exclusive.clone();
                std::thread::spawn(move || {
                    for round in 0..20_000 {
                        if index == 0 && round % 16 == 0 {
                            let mut write = gate.write();
                            let guard = loop {
                                if let Poll::Ready(guard) = poll(&mut write) {
                                    break guard;
                                }
                                std::thread::yield_now();
                            };
                            exclusive.store(true, Ordering::SeqCst);
                            assert_eq!(inside.load(Ordering::SeqCst), 0);
                            exclusive.store(false, Ordering::SeqCst);
                            drop(guard);
                        } else {
                            let mut read = gate.read();
                            let guard = loop {
                                if let Poll::Ready(guard) = poll(&mut read) {
                                    break guard;
                                }
                                std::thread::yield_now();
                            };
                            inside.fetch_add(1, Ordering::SeqCst);
                            assert!(!exclusive.load(Ordering::SeqCst));
                            inside.fetch_sub(1, Ordering::SeqCst);
                            drop(guard);
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(gate.active[0].0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn striped_gate_drains_holders_from_every_thread() {
        let gate = Arc::new(DrainGate::<4>::striped());
        let (entered, wait) = std::sync::mpsc::channel();
        let (leave, left) = std::sync::mpsc::channel::<()>();
        let left = Arc::new(Mutex::new(left));
        let holders: Vec<_> = (0..6)
            .map(|_| {
                let gate = Arc::clone(&gate);
                let entered = entered.clone();
                let left = Arc::clone(&left);
                std::thread::spawn(move || {
                    let held = gate.try_read().unwrap();
                    entered.send(()).unwrap();
                    let _ = left.lock().unwrap().recv();
                    drop(held);
                })
            })
            .collect();
        for _ in 0..6 {
            wait.recv().unwrap();
        }
        // Holders sit in several stripes; the transition waits for all.
        let flag = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&flag));
        let mut context = Context::from_waker(&waker);
        let mut write = Box::pin(gate.write());
        assert!(write.as_mut().poll(&mut context).is_pending());
        assert!(gate.try_read().is_none());
        for remaining in (0..6).rev() {
            leave.send(()).unwrap();
            while gate
                .active
                .iter()
                .map(|s| s.0.load(Ordering::SeqCst))
                .sum::<usize>()
                != remaining
            {
                std::thread::yield_now();
            }
            if remaining != 0 {
                assert!(write.as_mut().poll(&mut context).is_pending());
            }
        }
        for holder in holders {
            holder.join().unwrap();
        }
        let exclusive = match write.as_mut().poll(&mut context) {
            Poll::Ready(exclusive) => exclusive,
            Poll::Pending => panic!("every stripe is empty"),
        };
        assert!(gate.try_read().is_none());
        drop(exclusive);
        assert!(gate.try_read().is_some());
    }

    #[test]
    fn owned_guards_hold_the_gate_until_dropped() {
        let gate = Arc::new(DrainGate::new());
        let shared = ready(Box::pin(Arc::clone(&gate).read_owned()));
        assert!(gate.try_read().is_some());
        assert!(gate.try_write().is_none());
        drop(shared);
        let exclusive = ready(Box::pin(Arc::clone(&gate).write_owned()));
        assert!(gate.try_read().is_none());
        drop(exclusive);
        assert!(gate.try_write().is_some());
    }
}
