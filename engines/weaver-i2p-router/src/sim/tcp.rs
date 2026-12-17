// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bounded, in-memory TCP. Read and write may be polled by different
//! tasks, so each needs its own wakeup on a change to either route.

use std::{
    io::{self, ErrorKind},
    pin::Pin,
    task::{Context, Poll},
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
}

pub(super) fn pair(source: Route, target: Route) -> (Stream, Stream) {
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
    let wrap = |pipe| -> Stream {
        Box::new(Link {
            pipe,
            read: change(),
            write: change(),
        })
    };
    let (a, b) = duplex(CAPACITY);
    (wrap(a), wrap(b))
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
        Pin::new(&mut self.pipe).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        check(cx, &mut self.write)?;
        Pin::new(&mut self.pipe).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        check(cx, &mut self.write)?;
        Pin::new(&mut self.pipe).poll_shutdown(cx)
    }
}
