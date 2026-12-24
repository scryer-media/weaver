// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// Lifted from librqbit-utp 0.7.0 (Apache-2.0), Copyright (c) the librqbit authors.
// Modified by the Weaver authors, 2026-11-10.

/// The user-facing writer side for uTP stream (UtpStreamWriteHalf).
/// The user calls AsyncWrite on it to write the data to the stream.
use std::{
    num::NonZeroUsize,
    sync::Arc,
    task::{Poll, Waker},
};

use parking_lot::{Mutex, RwLock};
use tokio::io::AsyncWrite;
use tracing::trace;

use crate::{Error, byte_ring::ByteRing, utils::update_optional_waker};

pub struct UserTxLocked {
    // Set when stream dies abruptly for writer to know about it.
    vsock_closed: bool,
    // When the writer drops this is set to true.
    writer_dropped: bool,

    // When the writer calls shutdown, this is set to true.
    writer_shutdown: bool,

    // Woken by by writer
    pub dispatcher_waker: Option<Waker>,
    pub writer_waker: Option<Waker>,

    // Bytes the stream's window allowed the ring when it last had data. A
    // write that does not fit grows the ring to it.
    pub allowed: usize,
}

impl UserTxLocked {
    fn mark_vsock_closed(&mut self) {
        self.vsock_closed = true;
        if let Some(waker) = self.writer_waker.take() {
            waker.wake();
        }
    }

    fn mark_writer_dropped(&mut self) -> bool {
        if !self.writer_dropped {
            trace!("closing writer");
            self.writer_dropped = true;
            if let Some(w) = self.dispatcher_waker.take() {
                w.wake();
            }
            true
        } else {
            false
        }
    }
}

/// The shared data between dispatcher and UtpStreamWriteHalf.
pub struct UserTx {
    pub locked: RwLock<UserTxLocked>,

    // The bytes written and not yet acknowledged. The writer appends; the
    // dispatcher sends from it in place and drops what was acknowledged.
    pub(crate) ring: Mutex<ByteRing>,
    max_capacity: NonZeroUsize,
}

impl UserTx {
    pub fn new(capacity: NonZeroUsize, max_capacity: NonZeroUsize) -> Arc<Self> {
        Arc::new(UserTx {
            locked: RwLock::new(UserTxLocked {
                dispatcher_waker: None,
                writer_waker: None,
                vsock_closed: false,
                writer_dropped: false,
                writer_shutdown: false,
                allowed: capacity.get(),
            }),
            ring: Mutex::new(ByteRing::new(capacity)),
            max_capacity,
        })
    }

    pub fn truncate_front(&self, count: usize) -> crate::Result<()> {
        let skipped = self.ring.lock().skip(count);
        if skipped != count {
            return Err(Error::BugTruncateFront {
                skipped: try_shrink_or_neg!(skipped),
                count: try_shrink_or_neg!(count),
            });
        }
        Ok(())
    }

    /// Drops every byte past the first `keep`, the newest first.
    pub fn keep_front(&self, keep: usize) {
        let mut ring = self.ring.lock();
        let len = ring.len();
        ring.truncate_back(len.saturating_sub(keep));
    }

    /// Grows the ring at once to what doubling takes to hold `wanted` bytes,
    /// or to its largest size where that is less.
    pub fn grow(&self, wanted: usize) -> Option<usize> {
        self.grow_ring(&mut self.ring.lock(), wanted)
    }

    fn grow_ring(&self, ring: &mut ByteRing, wanted: usize) -> Option<usize> {
        let max = self.max_capacity.get();
        let mut new_cap = ring.capacity();
        while new_cap < wanted.min(max) {
            new_cap = (new_cap * 2).min(max);
        }
        if new_cap <= ring.capacity() {
            return None;
        }

        *ring = ring.resized(NonZeroUsize::new(new_cap)?)?;
        Some(new_cap)
    }

    /// Gives back what an empty ring holds past `capacity`.
    pub fn shrink_empty(&self, capacity: NonZeroUsize) {
        let mut ring = self.ring.lock();
        if ring.is_empty() && ring.capacity() > capacity.get() {
            *ring = ByteRing::new(capacity);
        }
    }

    pub fn is_writer_dropped(&self) -> bool {
        self.locked.read().writer_dropped
    }

    pub fn is_writer_shutdown(&self) -> bool {
        self.locked.read().writer_shutdown
    }

    pub fn mark_vsock_closed(&self) {
        self.locked.write().mark_vsock_closed();
    }
}

pub struct UtpStreamWriteHalf {
    user_tx: Arc<UserTx>,
    written_without_yield: u64,
}

impl UtpStreamWriteHalf {
    pub fn new(user_tx: Arc<UserTx>) -> Self {
        Self {
            user_tx,
            written_without_yield: 0,
        }
    }
}

impl Drop for UtpStreamWriteHalf {
    fn drop(&mut self) {
        self.user_tx.locked.write().mark_writer_dropped();
    }
}

impl AsyncWrite for UtpStreamWriteHalf {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        let this = &mut *self;

        // Yield sometimes to cooperate. 8192 is just an arbitrary number.
        const YIELD_EVERY: u64 = 8192;
        if this.written_without_yield > YIELD_EVERY {
            this.written_without_yield = 0;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        let mut g = this.user_tx.locked.write();

        if g.vsock_closed {
            return Poll::Ready(Err(std::io::Error::other("socket closed")));
        }

        if g.writer_shutdown {
            return Poll::Ready(Err(std::io::Error::other("no writing after shutdown")));
        }

        if g.writer_dropped {
            return Poll::Ready(Err(std::io::Error::other(
                "shutdown was initiated, can't write",
            )));
        }

        let mut ring = this.user_tx.ring.lock();
        if buf.len() > ring.capacity() - ring.len() {
            this.user_tx.grow_ring(&mut ring, g.allowed);
        }
        let count = ring.push_slice(buf);
        drop(ring);
        this.written_without_yield += count as u64;
        if count == 0 {
            update_optional_waker(&mut g.writer_waker, cx);
            this.written_without_yield = 0;
            return Poll::Pending;
        }

        if let Some(w) = g.dispatcher_waker.take() {
            drop(g);
            w.wake()
        }

        Poll::Ready(Ok(count))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        let mut g = self.user_tx.locked.write();

        if self.user_tx.ring.lock().is_empty() {
            return Poll::Ready(Ok(()));
        }

        if g.vsock_closed {
            return Poll::Ready(Err(std::io::Error::other("socket died")));
        }

        update_optional_waker(&mut g.writer_waker, cx);

        Poll::Pending
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        let mut g = self.user_tx.locked.write();
        if !self.user_tx.ring.lock().is_empty() {
            if g.vsock_closed {
                return Poll::Ready(Err(std::io::Error::other("socket died")));
            }

            update_optional_waker(&mut g.writer_waker, cx);
            return Poll::Pending;
        }

        if g.vsock_closed {
            return Poll::Ready(Ok(()));
        }

        // The dispatcher sends the FIN: an idle one has nothing else to wake
        // it.
        let first = !std::mem::replace(&mut g.writer_shutdown, true);
        update_optional_waker(&mut g.writer_waker, cx);
        let dispatcher = g.dispatcher_waker.take_if(|_| first);
        drop(g);
        if let Some(w) = dispatcher {
            w.wake();
        }
        Poll::Pending
    }
}
