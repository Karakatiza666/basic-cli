//! Waiting on a thread that runs Roc.
//!
//! Every wait of a hosted function has to end for three reasons: what it waits
//! for, the caller's deadline, and the caller being told to stop
//! (`signals::cancelled`). Waits that need no I/O driver are futures polled by
//! [`block_on`], which parks the calling thread; those on sockets use the
//! runtimes' own `block_on`.
use std::cell::Cell;
use std::future::{poll_fn, Future};
use std::io;
use std::ops::{Deref, DerefMut};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::Thread;
use std::time::Instant;

struct Unpark {
    thread: Thread,
    woken: AtomicBool,
}

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

/// Poll `future` on this thread until it is done, or until `deadline`: `None`.
pub(crate) fn block_on<F: Future>(deadline: Option<Instant>, future: F) -> Option<F::Output> {
    // One waker for each thread, so that a `Wakers` can tell that it has it.
    thread_local! {
        static UNPARK: Arc<Unpark> = Arc::new(Unpark {
            thread: std::thread::current(),
            woken: AtomicBool::new(false),
        });
    }
    let unpark = UNPARK.with(Arc::clone);
    let waker = Waker::from(unpark.clone());
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        unpark.woken.store(false, Ordering::Release);
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return Some(output);
        }
        while !unpark.woken.load(Ordering::Acquire) {
            match deadline.map(|deadline| deadline.saturating_duration_since(Instant::now())) {
                Some(left) if left.is_zero() => return None,
                Some(left) => std::thread::park_timeout(left),
                None => std::thread::park(),
            }
        }
    }
}

/// Tasks to wake at the next change of something. `wait` checks after it has
/// registered, so a change between the two is not lost.
///
/// Some changes never come, such as the cancellation of `main!`. So a wait that
/// ends for another reason takes its waker out again.
#[derive(Default)]
pub(crate) struct Wakers(Mutex<Vec<(u64, Waker)>>);

/// The place of one `wait` among the wakers.
struct Place<'a> {
    wakers: &'a Wakers,
    /// `POLLED` until it has registered.
    id: u64,
}

/// Marks a waker of `Wakers::poll`, which has no end that could remove it.
const POLLED: u64 = 0;

impl Wakers {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    fn lock(&self) -> MutexGuard<'_, Vec<(u64, Waker)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn register(&self, waker: &Waker) {
        let mut wakers = self.lock();
        let known = |(id, known): &(u64, Waker)| *id == POLLED && known.will_wake(waker);
        if !wakers.iter().any(known) {
            wakers.push((POLLED, waker.clone()));
        }
    }

    pub(crate) fn wake(&self) {
        let wakers = std::mem::take(&mut *self.lock());
        for (_, waker) in wakers {
            waker.wake();
        }
    }

    /// Poll `check`, and have `cx` woken at the next change if it is pending.
    pub(crate) fn poll<T>(
        &self,
        cx: &mut Context<'_>,
        mut check: impl FnMut() -> Poll<T>,
    ) -> Poll<T> {
        // Most checks succeed at once and need no registration.
        if let Poll::Ready(value) = check() {
            return Poll::Ready(value);
        }
        self.register(cx.waker());
        check()
    }

    pub(crate) async fn wait<T>(&self, mut check: impl FnMut() -> Poll<T>) -> T {
        let mut place = Place {
            wakers: self,
            id: POLLED,
        };
        poll_fn(|cx| {
            if let Poll::Ready(value) = check() {
                return Poll::Ready(value);
            }
            place.register(cx.waker());
            check()
        })
        .await
    }
}

impl Place<'_> {
    fn register(&mut self, waker: &Waker) {
        static NEXT: AtomicU64 = AtomicU64::new(POLLED + 1);
        if self.id == POLLED {
            self.id = NEXT.fetch_add(1, Ordering::Relaxed);
        }
        let mut wakers = self.wakers.lock();
        let former = match wakers.iter_mut().find(|(id, _)| *id == self.id) {
            Some((_, known)) => Some(std::mem::replace(known, waker.clone())),
            None => {
                wakers.push((self.id, waker.clone()));
                None
            }
        };
        // Dropping a waker can run the code of others.
        drop(wakers);
        drop(former);
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        if self.id == POLLED {
            return;
        }
        let mut wakers = self.wakers.lock();
        let index = wakers.iter().position(|(id, _)| *id == self.id);
        let waker = index.map(|index| wakers.swap_remove(index));
        drop(wakers);
        drop(waker);
    }
}

/// A value that one call at a time may use, however long the call waits.
///
/// Calls take turns in the order they came. Waiting for a turn ends like any
/// other wait of the caller: at its deadline, or when it has to stop.
pub(crate) struct Turn<T> {
    value: tokio::sync::Mutex<T>,
    freed: Wakers,
}

pub(crate) struct Taken<'a, T> {
    /// `None` only while it is dropped.
    value: Option<tokio::sync::MutexGuard<'a, T>>,
    freed: &'a Wakers,
}

impl<T> Turn<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            value: tokio::sync::Mutex::new(value),
            freed: Wakers::new(),
        }
    }

    fn taken<'a>(&'a self, value: tokio::sync::MutexGuard<'a, T>) -> Taken<'a, T> {
        Taken {
            value: Some(value),
            freed: &self.freed,
        }
    }

    /// Fails with `TimedOut` or `Interrupted`. A turn that is free is given
    /// without looking at either, which the operation itself does.
    pub(crate) fn take(&self, deadline: Option<Instant>) -> io::Result<Taken<'_, T>> {
        if let Some(taken) = self.try_take() {
            return Ok(taken);
        }
        let turn = async {
            tokio::select! {
                biased;
                _ = crate::signals::cancelled() => Err(io::ErrorKind::Interrupted.into()),
                value = self.value.lock() => Ok(self.taken(value)),
            }
        };
        let turn = block_on(deadline, turn).unwrap_or_else(|| Err(io::ErrorKind::TimedOut.into()));
        if turn.is_err() {
            // The turn may have come just as the wait ended, and been free
            // again unnoticed by those who wait in `poll_take`.
            self.freed.wake();
        }
        turn
    }

    /// For cleanup, and for operations that a canceled caller still completes.
    pub(crate) fn take_always(&self) -> Taken<'_, T> {
        match self.try_take() {
            Some(taken) => taken,
            None => self.taken(block_on(None, self.value.lock()).expect("no deadline")),
        }
    }

    pub(crate) fn try_take(&self) -> Option<Taken<'_, T>> {
        self.value.try_lock().ok().map(|value| self.taken(value))
    }

    /// For a readiness check, which must not keep others from their turn.
    pub(crate) fn poll_take(&self, cx: &mut Context<'_>) -> Poll<Taken<'_, T>> {
        self.freed.poll(cx, || match self.try_take() {
            Some(taken) => Poll::Ready(taken),
            None => Poll::Pending,
        })
    }
}

impl<T> Deref for Taken<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.value.as_ref().expect("only `drop` takes it")
    }
}

impl<T> DerefMut for Taken<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.value.as_mut().expect("only `drop` takes it")
    }
}

impl<T> Drop for Taken<'_, T> {
    fn drop(&mut self) {
        self.value = None;
        self.freed.wake();
    }
}

/// Run `f` with a value in a thread local, and restore the former one.
pub(crate) fn with_local<T, R>(
    local: &'static std::thread::LocalKey<Cell<Option<T>>>,
    value: T,
    f: impl FnOnce() -> R,
) -> R {
    let former = local.replace(Some(value));
    let result = f();
    local.set(former);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    #[test]
    fn a_change_between_the_check_and_the_wait_is_not_lost() {
        let turns = 20_000;
        let (value, changed) = (AtomicUsize::new(0), Wakers::new());
        let play = |mine: usize| {
            for turn in (mine..turns).step_by(2) {
                let ours = changed.wait(|| match value.load(Ordering::Acquire) == turn {
                    true => Poll::Ready(()),
                    false => Poll::Pending,
                });
                block_on(Some(Instant::now() + Duration::from_secs(20)), ours).unwrap();
                value.store(turn + 1, Ordering::Release);
                changed.wake();
            }
        };
        std::thread::scope(|scope| {
            scope.spawn(|| play(0));
            scope.spawn(|| play(1));
        });
        assert_eq!(value.into_inner(), turns);
    }

    #[test]
    fn a_wait_that_is_given_up_leaves_no_waker_behind() {
        let never = Wakers::new();
        // Each would otherwise stay, as every one has another waker.
        for _ in 0..3 {
            let waiting = Arc::new(Unpark {
                thread: std::thread::current(),
                woken: AtomicBool::new(false),
            });
            let waker = Waker::from(waiting);
            let mut wait = Box::pin(never.wait(|| Poll::<()>::Pending));
            let mut context = Context::from_waker(&waker);
            assert!(wait.as_mut().poll(&mut context).is_pending());
            assert!(wait.as_mut().poll(&mut context).is_pending());
            assert_eq!(never.lock().len(), 1);
        }
        assert_eq!(never.lock().len(), 0);
    }

    #[test]
    fn a_turn_ends_at_the_deadline_or_when_the_caller_has_to_stop() {
        let turn = Turn::new(0);
        let mut held = turn.take(None).unwrap();
        *held = 1;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let soon = Instant::now() + Duration::from_millis(20);
                let late = turn.take(Some(soon)).map(|_| ()).unwrap_err();
                assert_eq!(late.kind(), io::ErrorKind::TimedOut);
                assert!(Instant::now() >= soon);

                let token = crate::signals::Token::new();
                crate::signals::with_token(token.clone(), || {
                    std::thread::scope(|scope| {
                        scope.spawn(|| {
                            std::thread::sleep(Duration::from_millis(20));
                            token.mark();
                            token.wake();
                        });
                        let stopped = turn.take(None).map(|_| ()).unwrap_err();
                        assert_eq!(stopped.kind(), io::ErrorKind::Interrupted);
                    });
                });
            });
        });
        drop(held);
        assert_eq!(*turn.take_always(), 1);
    }

    #[test]
    fn a_readiness_check_wakes_when_the_turn_is_free() {
        let turn = Turn::new(());
        let held = turn.take(None).unwrap();
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| {
                let deadline = Some(Instant::now() + Duration::from_secs(20));
                block_on(deadline, poll_fn(|cx| turn.poll_take(cx).map(|_| ()))).unwrap();
            });
            std::thread::sleep(Duration::from_millis(20));
            drop(held);
            waiting.join().unwrap();
        });
    }

    #[test]
    fn a_turn_that_nobody_wanted_any_more_wakes_a_readiness_check() {
        // The one that waits is told to stop just as its turn comes.
        for _ in 0..500 {
            let turn = Turn::new(());
            let held = turn.take(None).unwrap();
            let token = crate::signals::Token::new();
            std::thread::scope(|scope| {
                scope.spawn(|| crate::signals::with_token(token.clone(), || drop(turn.take(None))));
                let checking = scope.spawn(|| {
                    let deadline = Some(Instant::now() + Duration::from_secs(5));
                    block_on(deadline, poll_fn(|cx| turn.poll_take(cx).map(|_| ())))
                });
                std::thread::sleep(Duration::from_micros(200));
                token.mark();
                drop(held);
                token.wake();
                assert!(checking.join().unwrap().is_some());
            });
        }
    }
}
