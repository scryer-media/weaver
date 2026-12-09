// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How a posting job is told to end: the caller's cancel, and the stop a job
// gives the waits it hands to its lanes.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use weaver_nntp::upload::UploadStop;

type Wake = Arc<dyn Fn() + Send + Sync>;

// The caller's cancel of a posting job. Cancelled, the job starts nothing
// new, lets an article being sent finish unless it waits for its egress's
// upload rate, and ends every wait at once. An article cut short in that
// wait is not counted as sent: it goes out whole in a later run.
#[derive(Default)]
pub struct PostCancel {
    cancelled: AtomicBool,
    next: AtomicU64,
    wakes: Mutex<Vec<(u64, Wake)>>,
}

impl PostCancel {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        let wakes: Vec<Wake> = self.wakes().iter().map(|(_, wake)| wake.clone()).collect();
        for wake in wakes {
            wake();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    // Ring `wake` on cancel while the returned guard lives.
    pub(crate) fn on_cancel(&self, wake: Wake) -> OnCancel<'_> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.wakes().push((id, wake));
        OnCancel { cancel: self, id }
    }

    fn wakes(&self) -> MutexGuard<'_, Vec<(u64, Wake)>> {
        self.wakes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) struct OnCancel<'a> {
    cancel: &'a PostCancel,
    id: u64,
}

impl Drop for OnCancel<'_> {
    fn drop(&mut self) {
        self.cancel.wakes().retain(|(id, _)| *id != self.id);
    }
}

// A job's stop, set once when it is cancelled or stopped. A lane waiting
// for room ends its wait on it, and so does an article write waiting for its
// egress's upload rate. A child stop is set with it, and may be set alone.
#[derive(Default)]
pub struct StopSignal {
    state: Mutex<StopState>,
    upload: UploadStop,
}

#[derive(Default)]
struct StopState {
    stopped: bool,
    wakers: Vec<Waker>,
    children: Vec<Weak<StopSignal>>,
}

impl StopSignal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn stop(&self) {
        let (wakers, children) = {
            let mut state = self.state();
            state.stopped = true;
            (
                std::mem::take(&mut state.wakers),
                std::mem::take(&mut state.children),
            )
        };
        self.upload.stop();
        for waker in wakers {
            waker.wake();
        }
        for child in children.iter().filter_map(Weak::upgrade) {
            child.stop();
        }
    }

    // A stop that is set when this one is, or on its own: stopped at once
    // when this one already is.
    pub(crate) fn child(&self) -> Arc<StopSignal> {
        let child = Arc::new(StopSignal::new());
        let mut state = self.state();
        if state.stopped {
            drop(state);
            child.stop();
            return child;
        }
        state.children.retain(|child| child.strong_count() > 0);
        state.children.push(Arc::downgrade(&child));
        child
    }

    pub fn is_stopped(&self) -> bool {
        self.state().stopped
    }

    // The stop as a lane's paced article writes see it.
    pub fn upload(&self) -> &UploadStop {
        &self.upload
    }

    // Ready once the job is stopped.
    pub fn stopped(&self) -> Stopped<'_> {
        Stopped { signal: self }
    }

    fn state(&self) -> MutexGuard<'_, StopState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct Stopped<'a> {
    signal: &'a StopSignal,
}

impl Future for Stopped<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.signal.state();
        if state.stopped {
            return Poll::Ready(());
        }
        if !state.wakers.iter().any(|waker| waker.will_wake(cx.waker())) {
            state.wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cancel_rings_its_wakes_until_their_guard_drops() {
        let cancel = PostCancel::new();
        let rung = Arc::new(AtomicU64::new(0));
        let counted = rung.clone();
        let guard = cancel.on_cancel(Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        }));
        cancel.cancel();
        assert!(cancel.is_cancelled());
        assert_eq!(rung.load(Ordering::SeqCst), 1);
        drop(guard);
        cancel.cancel();
        assert_eq!(rung.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_stop_wakes_a_pending_wait() {
        let signal = StopSignal::new();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut stopped = Box::pin(signal.stopped());
        assert_eq!(stopped.as_mut().poll(&mut cx), Poll::Pending);
        signal.stop();
        assert!(signal.is_stopped());
        assert_eq!(stopped.as_mut().poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn a_child_stops_with_its_parent_and_alone() {
        let parent = StopSignal::new();
        let alone = parent.child();
        alone.stop();
        assert!(alone.is_stopped());
        assert!(!parent.is_stopped());
        let child = parent.child();
        assert!(!child.is_stopped());
        parent.stop();
        assert!(child.is_stopped());
        assert!(parent.child().is_stopped());
    }
}
