// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! An SCTP stream has one receive window and one send window. The halves
//! borrow those windows directly, including during the initial handshake.
use crate::{
    network::AsyncReadVectoredIntoCompat,
    peer_handle::PeerHandle,
    rtc::Offer,
    stream_connect::{ConnectionKind, Link},
};
use bytes::{Buf, Bytes};
use futures::task::AtomicWaker;
use parking_lot::Mutex;
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, atomic::Ordering::Relaxed},
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::Notify,
};
use tokio_util::sync::CancellationToken;
use weaver_webrtc::connection::{Connection, State};

pub(super) struct Channel {
    pub core: Mutex<Connection>,
    metrics: Arc<super::driver::Metrics>,
    pub changed: Notify,
    pub shutdown: CancellationToken,
    read: AtomicWaker,
    write: AtomicWaker,
}

impl Channel {
    pub fn new(core: Connection, metrics: Arc<super::driver::Metrics>) -> Arc<Self> {
        Arc::new(Self {
            core: Mutex::new(core),
            metrics,
            changed: Notify::new(),
            shutdown: CancellationToken::new(),
            read: AtomicWaker::new(),
            write: AtomicWaker::new(),
        })
    }

    pub fn link(self: &Arc<Self>, addr: SocketAddr, offer: Offer) -> Link {
        let reader = Reader(self.clone(), Bytes::new());
        let mut link = Link::new(
            ConnectionKind::Rtc,
            PeerHandle::Rtc(addr.into()),
            Box::new(reader.into_vectored_compat()),
            Box::new(Writer(self.clone())),
            Some(tokio::runtime::Handle::current()),
        );
        link.rtc = Some(offer);
        link
    }

    pub fn wake(&self) {
        // A consent exchange can advance the driver without delivering
        // stream data. Leave a pending read registered for the next payload.
        let core = self.core.lock();
        let readable = core.read_ready();
        let writable = core.state() != State::Open || core.write_room() != 0;
        drop(core);
        if self.shutdown.is_cancelled() || readable {
            self.read.wake();
        }
        if self.shutdown.is_cancelled() || writable {
            self.write.wake();
        }
    }
}

struct Reader(Arc<Channel>, Bytes);
impl AsyncRead for Reader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let Self(ch, rest) = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if rest.is_empty() {
            ch.read.register(cx.waker());
            let mut core = ch.core.lock();
            match core.read() {
                Some(data) => *rest = data,
                None if matches!(core.state(), State::Closed(_)) || ch.shutdown.is_cancelled() => {
                    return Poll::Ready(Ok(()));
                }
                None => return Poll::Pending,
            }
            ch.changed.notify_one();
        }
        let n = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..n]);
        rest.advance(n);
        ch.metrics.stream_received.fetch_add(n as u64, Relaxed);
        Poll::Ready(Ok(()))
    }
}

struct Writer(Arc<Channel>);
impl AsyncWrite for Writer {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let ch = &self.0;
        let mut core = ch.core.lock();
        if core.state() != State::Open || ch.shutdown.is_cancelled() {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let n = data.len().min(16 * 1024).min(core.write_room());
        if n == 0 {
            // The lock excludes a concurrent grant change. Cancellation
            // is independent, so check it again after registering.
            ch.metrics.events.stream_write_blocked.fetch_add(1, Relaxed);
            ch.write.register(cx.waker());
            if ch.shutdown.is_cancelled() {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            return Poll::Pending;
        }
        let suffix = core.write(Bytes::copy_from_slice(&data[..n]));
        debug_assert!(suffix.is_none());
        ch.metrics.stream_sent.fetch_add(n as u64, Relaxed);
        ch.changed.notify_one();
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.shutdown.cancel();
        Poll::Ready(Ok(()))
    }
}
impl Drop for Writer {
    fn drop(&mut self) {
        self.0.shutdown.cancel()
    }
}

#[cfg(test)]
mod tests;
