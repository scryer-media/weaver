// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One poll of a connection's futures for each wake from outside it.
//!
//! A connection's futures wake one another as they run: a block the reader
//! takes frees a request slot, which wakes the requester, whose request
//! wakes the writer. Woken through the task's own waker, each such wake puts
//! the task back on the run queue while it is being polled, and the runtime
//! polls it again, after waking another worker to look for work. A
//! [`LinkPoll`] gives each of its futures a waker of its own instead. A wake
//! that comes while the futures are being polled marks its future and is
//! handled in the same poll; one that comes from outside, from the socket, a
//! timer or another task, wakes the task.
//!
//! The futures are polled in the order the caller polls them, and only when
//! woken. A poll goes round at most [`ROUNDS`] times, and stops sooner once
//! the task has used its cooperative budget: it then wakes the task and
//! returns, so a connection whose futures keep waking one another cannot
//! hold its worker.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

use futures::task::AtomicWaker;

/// The times one poll goes round the futures woken while it runs.
pub(crate) const ROUNDS: u32 = 8;

// The futures a poll is running; the bits below it are those woken.
const IN_POLL: usize = 1 << (usize::BITS - 1);

struct Shared {
    // The woken futures, a bit each, and IN_POLL.
    state: AtomicUsize,
    // The waker of whatever polls the link: the task, or another LinkPoll.
    outer: AtomicWaker,
    #[cfg(test)]
    outer_wakes: AtomicUsize,
}

struct Branch {
    shared: Arc<Shared>,
    bit: usize,
}

impl Wake for Branch {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let before = self.shared.state.fetch_or(self.bit, Ordering::AcqRel);
        if before & IN_POLL == 0 {
            #[cfg(test)]
            self.shared.outer_wakes.fetch_add(1, Ordering::Relaxed);
            self.shared.outer.wake();
        }
    }
}

/// `N` futures polled together, each with a waker of its own.
pub(crate) struct LinkPoll<const N: usize> {
    shared: Arc<Shared>,
    wakers: [Waker; N],
    #[cfg(test)]
    rounds: u64,
}

impl<const N: usize> LinkPoll<N> {
    /// Every future woken, so the first poll polls each.
    pub(crate) fn new() -> Self {
        const { assert!(N > 0 && N < usize::BITS as usize) };
        let all = (1usize << N) - 1;
        let shared = Arc::new(Shared {
            state: AtomicUsize::new(all),
            outer: AtomicWaker::new(),
            #[cfg(test)]
            outer_wakes: AtomicUsize::new(0),
        });
        let wakers = std::array::from_fn(|i| {
            Waker::from(Arc::new(Branch {
                shared: shared.clone(),
                bit: 1 << i,
            }))
        });
        Self {
            shared,
            wakers,
            #[cfg(test)]
            rounds: 0,
        }
    }

    /// Runs `turn` over the futures woken since the last poll, then again
    /// over those woken meanwhile, until none is, `turn` is ready, the
    /// rounds run out or the budget does.
    pub(crate) fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        mut turn: impl FnMut(&mut Turn<'_, N>) -> Poll<T>,
    ) -> Poll<T> {
        self.shared.outer.register(cx.waker());
        let mut woken = self.shared.state.swap(IN_POLL, Ordering::AcqRel) & !IN_POLL;
        let mut rounds = 0;
        loop {
            rounds += 1;
            #[cfg(test)]
            {
                self.rounds += 1;
            }
            let ready = turn(&mut Turn {
                woken,
                wakers: &self.wakers,
            });
            if ready.is_ready() {
                self.shared.state.fetch_and(!IN_POLL, Ordering::AcqRel);
                return ready;
            }
            if self
                .shared
                .state
                .compare_exchange(IN_POLL, 0, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Poll::Pending;
            }
            // Woken while polled. The futures woken stay marked for the next
            // poll when this one stops here.
            if rounds == ROUNDS || !tokio::task::coop::has_budget_remaining() {
                self.shared.state.fetch_and(!IN_POLL, Ordering::AcqRel);
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            woken = self.shared.state.swap(IN_POLL, Ordering::AcqRel) & !IN_POLL;
        }
    }

    /// The rounds every poll went so far.
    #[cfg(test)]
    pub(crate) fn rounds(&self) -> u64 {
        self.rounds
    }

    /// The wakes that came from outside a poll.
    #[cfg(test)]
    pub(crate) fn outer_wakes(&self) -> usize {
        self.shared.outer_wakes.load(Ordering::Relaxed)
    }
}

/// One round of a [`LinkPoll`]'s poll.
pub(crate) struct Turn<'a, const N: usize> {
    woken: usize,
    wakers: &'a [Waker; N],
}

impl<const N: usize> Turn<'_, N> {
    /// Polls future `i`, `fut`, when it was woken; pending otherwise.
    pub(crate) fn poll<F: Future + ?Sized>(
        &mut self,
        i: usize,
        fut: Pin<&mut F>,
    ) -> Poll<F::Output> {
        if self.woken & (1 << i) == 0 {
            return Poll::Pending;
        }
        fut.poll(&mut Context::from_waker(&self.wakers[i]))
    }
}

/// Which of three futures ended first, and with what.
pub(crate) enum First<A, B, C> {
    A(A),
    B(B),
    C(C),
}

/// Runs `a`, `b` and `c` until one ends, with a waker each: the first of
/// them ready, in that order, once woken.
pub(crate) async fn first_of<A, B, C>(
    mut a: Pin<&mut A>,
    mut b: Pin<&mut B>,
    mut c: Pin<&mut C>,
) -> First<A::Output, B::Output, C::Output>
where
    A: Future + ?Sized,
    B: Future + ?Sized,
    C: Future + ?Sized,
{
    let mut links = LinkPoll::<3>::new();
    std::future::poll_fn(|cx| {
        links.poll(cx, |turn| {
            if let Poll::Ready(v) = turn.poll(0, a.as_mut()) {
                return Poll::Ready(First::A(v));
            }
            if let Poll::Ready(v) = turn.poll(1, b.as_mut()) {
                return Poll::Ready(First::B(v));
            }
            if let Poll::Ready(v) = turn.poll(2, c.as_mut()) {
                return Poll::Ready(First::C(v));
            }
            Poll::Pending
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// A waker that counts its wakes.
    #[derive(Default)]
    struct Counting(AtomicUsize);

    impl Wake for Counting {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A future that is pending until a test lets it go, and keeps the
    /// waker of its last poll.
    #[derive(Default)]
    struct Gate {
        open: std::sync::atomic::AtomicBool,
        waker: Mutex<Option<Waker>>,
        polls: AtomicUsize,
    }

    impl Gate {
        fn wait(&self) -> impl Future<Output = ()> + '_ {
            std::future::poll_fn(|cx| {
                self.polls.fetch_add(1, Ordering::Relaxed);
                if self.open.load(Ordering::Relaxed) {
                    return Poll::Ready(());
                }
                *self.waker.lock().unwrap() = Some(cx.waker().clone());
                Poll::Pending
            })
        }
        fn open(&self) {
            self.open.store(true, Ordering::Relaxed);
            if let Some(waker) = self.waker.lock().unwrap().take() {
                waker.wake();
            }
        }
        fn polls(&self) -> usize {
            self.polls.load(Ordering::Relaxed)
        }
    }

    // A future woken by another while the poll runs is polled again in the
    // same poll, and the outer waker is not woken.
    #[test]
    fn a_wake_inside_a_poll_polls_again_in_the_same_poll() {
        let gate = Gate::default();
        let outer = Arc::new(Counting::default());
        let waker = Waker::from(outer.clone());
        let mut cx = Context::from_waker(&waker);
        let mut links = LinkPoll::<2>::new();
        let mut waiting = std::pin::pin!(gate.wait());
        let mut opener_ran = false;
        let mut opener = std::pin::pin!(std::future::poll_fn(|_| {
            if !opener_ran {
                opener_ran = true;
                gate.open();
            }
            Poll::<()>::Pending
        }));

        let ready = links.poll(&mut cx, |turn| {
            if turn.poll(0, waiting.as_mut()).is_ready() {
                return Poll::Ready(());
            }
            let _ = turn.poll(1, opener.as_mut());
            Poll::Pending
        });
        assert!(ready.is_ready());
        assert_eq!(gate.polls(), 2);
        assert_eq!(links.rounds(), 2);
        assert_eq!(outer.0.load(Ordering::Relaxed), 0);
        assert_eq!(links.outer_wakes(), 0);
    }

    // A wake from outside a poll reaches the outer waker, and the next poll
    // polls only the future it woke.
    #[test]
    fn a_wake_from_outside_reaches_the_outer_waker() {
        let first = Gate::default();
        let second = Gate::default();
        let outer = Arc::new(Counting::default());
        let waker = Waker::from(outer.clone());
        let mut cx = Context::from_waker(&waker);
        let mut links = LinkPoll::<2>::new();
        let mut a = std::pin::pin!(first.wait());
        let mut b = std::pin::pin!(second.wait());
        let mut poll = |links: &mut LinkPoll<2>, cx: &mut Context<'_>| {
            links.poll(cx, |turn| {
                let a = turn.poll(0, a.as_mut());
                let b = turn.poll(1, b.as_mut());
                if a.is_ready() || b.is_ready() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        };
        assert!(poll(&mut links, &mut cx).is_pending());
        assert_eq!((first.polls(), second.polls()), (1, 1));
        assert_eq!(outer.0.load(Ordering::Relaxed), 0);

        second.open();
        assert_eq!(outer.0.load(Ordering::Relaxed), 1);
        assert!(poll(&mut links, &mut cx).is_ready());
        assert_eq!((first.polls(), second.polls()), (1, 2));
        assert_eq!(links.rounds(), 2);
    }

    // Futures that keep waking one another are polled ROUNDS times, then
    // the poll wakes the outer waker once and returns.
    #[test]
    fn the_rounds_run_out_and_the_poll_yields() {
        let outer = Arc::new(Counting::default());
        let waker = Waker::from(outer.clone());
        let mut cx = Context::from_waker(&waker);
        let mut links = LinkPoll::<1>::new();
        let polls = std::cell::Cell::new(0u32);
        let mut busy = std::pin::pin!(std::future::poll_fn(|cx| {
            polls.set(polls.get() + 1);
            cx.waker().wake_by_ref();
            Poll::<()>::Pending
        }));
        let ready = links.poll(&mut cx, |turn| turn.poll(0, busy.as_mut()));
        assert!(ready.is_pending());
        assert_eq!(polls.get(), ROUNDS);
        assert_eq!(outer.0.load(Ordering::Relaxed), 1);

        // It is still marked woken: the next poll polls it.
        let ready = links.poll(&mut cx, |turn| turn.poll(0, busy.as_mut()));
        assert!(ready.is_pending());
        assert_eq!(polls.get(), 2 * ROUNDS);
        assert_eq!(outer.0.load(Ordering::Relaxed), 2);
    }

    // With the task's budget used, a future woken in the poll is left for
    // the next poll of the task.
    #[tokio::test]
    async fn a_poll_with_no_budget_left_yields() {
        let mut links = LinkPoll::<1>::new();
        let polls = std::cell::Cell::new(0u32);
        let mut busy = std::pin::pin!(std::future::poll_fn(|cx| {
            polls.set(polls.get() + 1);
            cx.waker().wake_by_ref();
            Poll::<()>::Pending
        }));
        let outer = Arc::new(Counting::default());
        let waker = Waker::from(outer.clone());
        let mut cx = Context::from_waker(&waker);
        // Spend the budget: consume_budget is pending once it is spent.
        loop {
            let spend = std::pin::pin!(tokio::task::coop::consume_budget());
            if spend.poll(&mut cx).is_pending() {
                break;
            }
        }
        let woken = outer.0.load(Ordering::Relaxed);
        let ready = links.poll(&mut cx, |turn| turn.poll(0, busy.as_mut()));
        assert!(ready.is_pending());
        assert_eq!(polls.get(), 1);
        assert_eq!(outer.0.load(Ordering::Relaxed), woken + 1);
    }
}
