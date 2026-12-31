// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The application owns one handle. Only the address driver mutates
//! protocol state. Neither side holds a lock while doing I/O.

use std::{
    collections::{HashMap, VecDeque},
    io::{self, ErrorKind},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, Weak},
    task::{Context, Poll, Waker},
};

use bytes::Bytes;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::Notify,
};

use super::{MTU, window::send_bytes};
use crate::{
    BoxFuture, Stream,
    budget::{Budget, Charge, Class, Error},
};

pub(super) const CHUNKS: usize = 32;
// A held read wakes at half the receive queue, well before the full queue
// chokes the sender, so a reader that keeps up never shows the sender a
// choke or an early ACK whatever its mark.
pub(super) const HOLD_CHUNKS: usize = CHUNKS / 2;
// The highest read mark: every held chunk a full packet. A 16 KiB mark
// wakes at 10 full packets; small chunks wake the reader at 16.
pub(super) const MOST_MARK: usize = HOLD_CHUNKS * MTU;

pub(super) struct Chunk {
    pub bytes: Bytes,
    pub charge: Arc<Charge>,
    // Held by the receive window's packet taken next in order.
    pub _progress: Option<Arc<()>>,
}

#[derive(Default)]
pub(super) struct Ready {
    ordered: Mutex<Order>,
    pub notify: Arc<Notify>,
}

#[derive(Default)]
pub(super) struct Order {
    first: Option<u32>,
    last: Option<u32>,
    by_id: HashMap<u32, Neighbors>,
}

// A stream can have at most one ready entry. Unlink it on cancellation
// so neither stale wakeups nor a reused stream id can jump the queue.
struct Neighbors {
    prev: Option<u32>,
    next: Option<u32>,
}

impl Order {
    #[cfg(test)]
    pub(super) fn room(&self) -> usize {
        self.by_id.capacity()
    }

    pub(super) fn remove(&mut self, id: u32) {
        let Some(Neighbors { prev, next }) = self.by_id.remove(&id) else {
            return;
        };
        super::shrink::trim(&mut self.by_id);
        if let Some(before) = prev {
            self.by_id.get_mut(&before).unwrap().next = next;
        } else {
            self.first = next;
        }
        if let Some(after) = next {
            self.by_id.get_mut(&after).unwrap().prev = prev;
        } else {
            self.last = prev;
        }
    }

    pub(super) fn push(&mut self, id: u32) -> bool {
        if self.by_id.contains_key(&id) {
            return false;
        }
        let prev = self.last.replace(id);
        if let Some(last) = prev {
            self.by_id.get_mut(&last).unwrap().next = Some(id);
        } else {
            self.first = Some(id);
        }
        self.by_id.insert(id, Neighbors { prev, next: None });
        true
    }

    pub(super) fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    pub(super) fn pop(&mut self) -> Option<u32> {
        let id = self.first?;
        self.remove(id);
        Some(id)
    }
}

impl Ready {
    pub fn push(&self, id: u32) {
        if self.ordered.lock().unwrap().push(id) {
            self.notify.notify_one();
        }
    }

    pub fn pop(&self) -> Option<u32> {
        self.ordered.lock().unwrap().pop()
    }

    pub fn remove(&self, id: u32) {
        self.ordered.lock().unwrap().remove(id);
    }

    #[cfg(test)]
    pub(super) fn room(&self) -> usize {
        self.ordered.lock().unwrap().room()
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
    // Bytes in `incoming`, the bytes a read waits for, and the space the
    // parked read has.
    queued: usize,
    // A packet could not be charged while held chunks keep the stream's
    // reserved packet: the reader takes what is queued, whatever the mark.
    pressed: bool,
    pub mark: usize,
    room: usize,
}

impl Buffers {
    pub fn push(&mut self, chunk: Chunk) {
        self.queued += chunk.bytes.len();
        self.incoming.push_back(chunk);
    }

    /// Payload bytes queued for the reader.
    pub fn queued(&self) -> usize {
        self.queued
    }

    /// The front chunk to send went out.
    pub fn sent(&mut self) {
        self.outgoing.pop_front();
        super::shrink::trim(&mut self.outgoing);
    }

    fn read(&mut self) {
        self.incoming.pop_front();
        super::shrink::trim(&mut self.incoming);
    }

    fn clear_incoming(&mut self) {
        self.incoming.clear();
        super::shrink::trim(&mut self.incoming);
        self.queued = 0;
        self.pressed = false;
    }

    // A read with `room` bytes of space waits while the open stream has
    // fewer than the mark queued, fewer than `HOLD_CHUNKS` chunks, and no
    // packet refused for memory behind what is queued.
    fn holds(&self, room: usize) -> bool {
        self.error.is_none()
            && !self.eof
            && !(self.pressed && self.queued > 0)
            && self.queued < self.mark.min(room)
            && self.incoming.len() < HOLD_CHUNKS
    }

    // The parked reader, once the queue no longer holds its read.
    pub fn readable(&mut self) -> Option<Waker> {
        if self.holds(self.room) {
            return None;
        }
        self.reader.take()
    }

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
    pub(super) budget: Budget,
    ready: Arc<Ready>,
    buffers: Mutex<Buffers>,
    _charge: Charge,
}

/// A mailbox and its allocation header. Queued chunks charge their own
/// entries.
pub(super) const MAIL_BYTES: usize = size_of::<Mail>() + 64;

impl Mail {
    pub fn new(id: u32, budget: Budget, ready: Arc<Ready>) -> Result<Arc<Self>, Error> {
        let charge = budget.charge(Class::Streams, MAIL_BYTES)?;
        Ok(Arc::new(Self {
            id,
            budget,
            ready,
            buffers: Mutex::new(Buffers {
                mark: 1,
                ..Buffers::default()
            }),
            _charge: charge,
        }))
    }

    /// Holds reads until `bytes` are queued, the queue is full, or the
    /// stream ends or fails. The mark is at least 1 and at most
    /// [`MOST_MARK`]. A lower mark wakes a reader it no longer holds.
    pub fn set_read_mark(&self, bytes: usize) {
        let mut io = self.lock();
        io.mark = bytes.clamp(1, MOST_MARK);
        let reader = io.readable();
        drop(io);
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    /// A packet of this stream could not be charged. Queued chunks may hold
    /// the stream's reserved packet, so the reader takes them now: once it
    /// has, the reserve admits the packet when the peer resends it.
    pub fn press(&self) {
        let mut io = self.lock();
        if io.queued == 0 {
            return;
        }
        io.pressed = true;
        let reader = io.readable();
        drop(io);
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    pub fn open(self: &Arc<Self>) -> Opened {
        Opened {
            stream: Box::new(Handle { mail: self.clone() }),
            read_mark: ReadMark(Arc::downgrade(self)),
        }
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
        super::shrink::trim(&mut io.outgoing);
        if error.is_some() {
            io.clear_incoming();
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

/// A new stream and the handle that sets its read mark.
pub struct Opened {
    pub stream: Stream,
    pub read_mark: ReadMark,
}

/// Sets the read mark of one stream from outside its reader. It does not
/// keep the stream open; once the stream is gone, [`ReadMark::set`] does
/// nothing. The default handle belongs to no stream.
#[derive(Clone, Default)]
pub struct ReadMark(Weak<Mail>);

impl ReadMark {
    /// Wakes the stream's reader only once `bytes` are buffered, the
    /// buffer is full, or the stream ends or fails.
    pub fn set(&self, bytes: usize) {
        if let Some(mail) = self.0.upgrade() {
            mail.set_read_mark(bytes);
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
        io.clear_incoming();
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
        if io.holds(before) {
            io.room = before;
            io.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        while into.remaining() > 0 {
            let Some(front) = io.incoming.front_mut() else {
                break;
            };
            let n = into.remaining().min(front.bytes.len());
            into.put_slice(&front.bytes.split_to(n));
            let drained = front.bytes.is_empty();
            io.queued -= n;
            io.pressed &= io.queued > 0;
            if drained {
                io.read();
                self.mail.schedule(&io);
            }
        }
        if before == 0 || into.remaining() != before || io.eof {
            return Poll::Ready(Ok(()));
        }
        io.room = before;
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
            Box::pin(async move { budget.wait(Class::Streams, send_bytes()).await })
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
            _progress: None,
        });
        self.mail.schedule(&io);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut io = self.mail.lock();
        // A cancelled write may hold the class's turn in its pending waiter.
        io.wait = None;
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

#[test]
fn keyed_ready_queue_matches_sequence_order_through_cancellation_and_reuse() {
    use std::collections::BTreeMap;
    let queue = Ready::default();
    let mut pending = BTreeMap::new();
    let mut index = HashMap::new();
    let mut state = 0x9e37_79b9_u32;
    for n in 0..65_536 {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let id = (state >> 20).wrapping_mul(0x0101_0101);
        match state & 7 {
            0 | 1 => {
                let expected = pending.pop_first().map(|(_, id)| {
                    index.remove(&id);
                    id
                });
                assert_eq!(queue.pop(), expected);
            }
            2 | 3 => {
                if let Some(old) = index.remove(&id) {
                    pending.remove(&old);
                }
                queue.remove(id);
            }
            _ => {
                index.entry(id).or_insert_with(|| {
                    pending.insert(n, id);
                    n
                });
                queue.push(id);
            }
        }
        assert_eq!(queue.ordered.lock().unwrap().by_id.len(), pending.len());
    }
    for id in pending.into_values() {
        assert_eq!(queue.pop(), Some(id));
    }
    assert!(queue.pop().is_none());
    for id in [u32::MAX, 0, 1] {
        queue.push(id);
        queue.remove(id);
        assert_eq!(queue.pop(), None);
    }
}

#[tokio::test]
async fn a_drained_mailbox_gives_back_its_queues() {
    use tokio::io::AsyncReadExt;
    let budget = Budget::new(64).unwrap();
    let mail = Mail::new(1, budget.clone(), Arc::default()).unwrap();
    let chunk = || Chunk {
        bytes: Bytes::from_static(b"x"),
        charge: Arc::new(budget.charge(Class::Streams, 1).unwrap()),
        _progress: None,
    };
    {
        let mut io = mail.lock();
        for _ in 0..CHUNKS {
            io.push(chunk());
            io.outgoing.push_back(chunk());
        }
        assert!(io.incoming.capacity() >= CHUNKS && io.outgoing.capacity() >= CHUNKS);
        for _ in 0..CHUNKS {
            io.sent();
        }
        assert!(io.outgoing.capacity() <= super::shrink::FLOOR);
    }
    let mut stream = mail.open().stream;
    stream.read_exact(&mut [0; CHUNKS]).await.unwrap();
    assert!(mail.lock().incoming.capacity() <= super::shrink::FLOOR);
}
