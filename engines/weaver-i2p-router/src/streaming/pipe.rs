// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The application owns one handle. Only the address driver mutates
//! protocol state. Neither side holds a lock while doing I/O.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    io::{self, ErrorKind},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Waker},
};

use bytes::Bytes;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::Notify,
};
use weaver_i2p_proto::streaming::MTU;

use crate::{
    BoxFuture, Stream,
    budget::{Budget, Charge, Class, Error},
};

pub(super) const CHUNKS: usize = 32;
pub(super) const PACKET_BYTES: usize = MTU + 224;

pub(super) struct Chunk {
    pub bytes: Bytes,
    pub charge: Arc<Charge>,
}

#[derive(Default)]
pub(super) struct Ready {
    ordered: Mutex<Order>,
    pub notify: Arc<Notify>,
}

#[derive(Default)]
struct Order {
    next: u64,
    by_id: HashMap<u32, u64>,
    pending: BTreeMap<u64, u32>,
}

impl Ready {
    pub fn push(&self, id: u32) {
        let mut order = self.ordered.lock().unwrap();
        if order.by_id.contains_key(&id) {
            return;
        }
        let n = order.next;
        order.next += 1;
        order.by_id.insert(id, n);
        order.pending.insert(n, id);
        drop(order);
        self.notify.notify_one();
    }

    pub fn pop(&self) -> Option<u32> {
        let mut order = self.ordered.lock().unwrap();
        let (_, id) = order.pending.pop_first()?;
        order.by_id.remove(&id);
        Some(id)
    }

    pub fn remove(&self, id: u32) {
        let mut order = self.ordered.lock().unwrap();
        if let Some(n) = order.by_id.remove(&id) {
            order.pending.remove(&n);
        }
    }
}

#[derive(Default)]
pub(super) struct Buffers {
    pub incoming: VecDeque<Chunk>,
    pub outgoing: VecDeque<Chunk>,
    pub eof: bool,
    pub shutdown: bool,
    pub fin_sent: bool,
    pub dropped: bool,
    pub mtu: usize,
    pub reader: Option<Waker>,
    pub writer: Option<Waker>,
    wait: Option<Permit>,
    error: Option<ErrorKind>,
    retired: bool,
}

impl Buffers {
    fn writable(&mut self, cx: &Context<'_>) -> Poll<io::Result<()>> {
        if let Some(error) = self.error {
            return Poll::Ready(Err(error.into()));
        }
        if self.shutdown || self.retired {
            return Poll::Ready(Err(ErrorKind::BrokenPipe.into()));
        }
        if self.mtu == 0 || self.outgoing.len() == CHUNKS {
            self.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }
}

pub(super) struct Mail {
    id: u32,
    budget: Budget,
    ready: Arc<Ready>,
    buffers: Mutex<Buffers>,
    _charge: Charge,
}

impl Mail {
    pub fn new(id: u32, budget: Budget, ready: Arc<Ready>) -> Result<Arc<Self>, Error> {
        let charge = budget.charge(Class::Streams, 4096)?;
        Ok(Arc::new(Self {
            id,
            budget,
            ready,
            buffers: Mutex::default(),
            _charge: charge,
        }))
    }

    pub fn handle(self: &Arc<Self>) -> Stream {
        Box::new(Handle { mail: self.clone() })
    }

    pub fn lock(&self) -> MutexGuard<'_, Buffers> {
        self.buffers.lock().unwrap()
    }

    pub fn retire(&self, error: Option<ErrorKind>) {
        let mut io = self.lock();
        io.retired = true;
        io.wait = None;
        io.error = error;
        io.eof = true;
        io.outgoing.clear();
        if error.is_some() {
            io.incoming.clear();
        }
        let waking = [io.reader.take(), io.writer.take()];
        self.ready.remove(self.id);
        drop(io);
        for waker in waking.into_iter().flatten() {
            waker.wake();
        }
    }

    fn schedule(&self, io: &Buffers) {
        if !io.retired {
            self.ready.push(self.id);
        }
    }
}

type Permit = BoxFuture<'static, Result<Charge, Error>>;

struct Handle {
    mail: Arc<Mail>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        let mut io = self.mail.lock();
        io.dropped = true;
        io.wait = None;
        io.incoming.clear();
        self.mail.schedule(&io);
    }
}

impl AsyncRead for Handle {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        into: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut io = self.mail.lock();
        if let Some(error) = io.error {
            return Poll::Ready(Err(error.into()));
        }
        let before = into.remaining();
        while into.remaining() > 0 {
            let Some(front) = io.incoming.front_mut() else {
                break;
            };
            let n = into.remaining().min(front.bytes.len());
            into.put_slice(&front.bytes.split_to(n));
            if front.bytes.is_empty() {
                io.incoming.pop_front();
                self.mail.schedule(&io);
            }
        }
        if before == 0 || into.remaining() != before || io.eof {
            return Poll::Ready(Ok(()));
        }
        io.reader = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for Handle {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut io = self.mail.lock();
        std::task::ready!(io.writable(cx))?;
        let future = io.wait.get_or_insert_with(|| {
            let budget = self.mail.budget.clone();
            Box::pin(async move { budget.wait(Class::Streams, PACKET_BYTES).await })
        });
        let charge = match future.as_mut().poll(cx) {
            Poll::Pending => {
                io.writer = Some(cx.waker().clone());
                return Poll::Pending;
            }
            Poll::Ready(result) => {
                io.wait = None;
                result.map_err(io::Error::other)?
            }
        };
        let n = bytes.len().min(io.mtu);
        io.outgoing.push_back(Chunk {
            bytes: Bytes::copy_from_slice(&bytes[..n]),
            charge: Arc::new(charge),
        });
        self.mail.schedule(&io);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut io = self.mail.lock();
        if let Some(error) = io.error {
            return Poll::Ready(Err(error.into()));
        }
        if io.outgoing.is_empty() {
            return Poll::Ready(Ok(()));
        }
        io.writer = Some(cx.waker().clone());
        Poll::Pending
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut io = self.mail.lock();
        if let Some(error) = io.error {
            return Poll::Ready(Err(error.into()));
        }
        if io.fin_sent {
            return Poll::Ready(Ok(()));
        }
        io.shutdown = true;
        io.wait = None;
        io.writer = Some(cx.waker().clone());
        self.mail.schedule(&io);
        Poll::Pending
    }
}
