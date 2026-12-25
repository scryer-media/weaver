// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bounded, in-memory TCP. Read and write may be polled by different
//! tasks, so each needs its own wakeup on a change to either route.

use std::{
    io::{self, ErrorKind},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, ready},
};

use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf, duplex},
    sync::watch,
};

use crate::{Capabilities, Stream};

pub(super) const CAPACITY: usize = 16 * 1024;

type Route = watch::Receiver<Capabilities>;
type Change = Pin<Box<dyn Future<Output = ()> + Send + Sync>>;

struct Link {
    pipe: DuplexStream,
    read: Option<Change>,
    write: Option<Change>,
    /// Writes still to be sent twice, shared with the writer's node.
    twice: Arc<AtomicUsize>,
    /// The copy of a duplicated write not yet in the pipe.
    copy: Vec<u8>,
}

impl Link {
    fn drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.copy.is_empty() {
            let n = ready!(Pin::new(&mut self.pipe).poll_write(cx, &self.copy))?;
            self.copy.drain(..n);
        }
        Poll::Ready(Ok(()))
    }
}

/// `echo` holds the duplicate-write switch of the connecting node and
/// of the accepting node, in that order.
pub(super) fn pair(
    source: Route,
    target: Route,
    echo: (Arc<AtomicUsize>, Arc<AtomicUsize>),
) -> (Stream, Stream) {
    let change = || -> Option<Change> {
        let mut a = source.clone();
        let mut b = target.clone();
        Some(Box::pin(async move {
            tokio::select! {
                biased;
                _ = a.changed() => (),
                _ = b.changed() => (),
            }
        }))
    };
    let wrap = |pipe, twice| -> Stream {
        Box::new(Link {
            pipe,
            read: change(),
            write: change(),
            twice,
            copy: Vec::new(),
        })
    };
    let (a, b) = duplex(CAPACITY);
    (wrap(a, echo.0), wrap(b, echo.1))
}

fn check(cx: &mut Context<'_>, change: &mut Option<Change>) -> io::Result<()> {
    if let Some(future) = change
        && future.as_mut().poll(cx).is_pending()
    {
        return Ok(());
    }
    *change = None;
    Err(ErrorKind::ConnectionAborted.into())
}

impl AsyncRead for Link {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        check(cx, &mut self.read)?;
        Pin::new(&mut self.pipe).poll_read(cx, buf)
    }
}

impl AsyncWrite for Link {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        check(cx, &mut self.write)?;
        ready!(self.drain(cx))?;
        let n = ready!(Pin::new(&mut self.pipe).poll_write(cx, buf))?;
        let twice = self
            .twice
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1));
        if twice.is_ok() {
            self.copy.extend_from_slice(&buf[..n]);
            // The rest goes out with the next write or flush.
            _ = self.drain(cx)?;
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        check(cx, &mut self.write)?;
        ready!(self.drain(cx))?;
        Pin::new(&mut self.pipe).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        check(cx, &mut self.write)?;
        ready!(self.drain(cx))?;
        Pin::new(&mut self.pipe).poll_shutdown(cx)
    }
}
