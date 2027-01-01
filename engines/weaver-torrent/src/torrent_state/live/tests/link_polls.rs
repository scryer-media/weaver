// SPDX-License-Identifier: GPL-3.0-or-later

//! A connection's requester and link, as its task runs them, over an
//! in-memory stream and polled by hand: how often a delivered block polls
//! the task, and what times the connection out.

use super::*;
use crate::link_poll::{First, first_of};
use crate::peer_connection::PeerConnection;
use std::collections::VecDeque;
use std::task::{Context, Poll, Wake, Waker};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const LINK_PIECES: u32 = 256;

/// The task's waker: it counts its wakes.
#[derive(Default)]
struct TaskWaker(AtomicUsize);

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl TaskWaker {
    fn wakes(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

type Link<'a> = Pin<Box<dyn Future<Output = crate::Result<()>> + 'a>>;

/// What our side wrote that the peer has not parsed yet, our handshake
/// first.
struct Wire {
    pending: Vec<u8>,
    greeted: bool,
}

impl Wire {
    fn new() -> Self {
        Self {
            pending: Vec::new(),
            greeted: false,
        }
    }
}

/// The frames our side wrote that the peer has not read yet, as (id,
/// payload); a keepalive as id 255.
fn frames_sent(theirs: &mut tokio::io::DuplexStream, wire: &mut Wire) -> Vec<(u8, Vec<u8>)> {
    let Wire { pending, greeted } = wire;
    let mut buf = [0u8; 1 << 16];
    while let Some(Ok(n)) = theirs.read(&mut buf).now_or_never() {
        if n == 0 {
            break;
        }
        pending.extend_from_slice(&buf[..n]);
    }
    let mut frames = Vec::new();
    if !*greeted {
        if pending.len() < 68 {
            return frames;
        }
        pending.drain(..68);
        *greeted = true;
    }
    loop {
        if pending.len() < 4 {
            break;
        }
        let len = u32::from_be_bytes(pending[..4].try_into().unwrap()) as usize;
        if pending.len() < 4 + len {
            break;
        }
        let frame: Vec<u8> = pending.drain(..4 + len).skip(4).collect();
        match frame.split_first() {
            Some((id, payload)) => frames.push((*id, payload.to_vec())),
            None => frames.push((255, Vec::new())),
        }
    }
    frames
}

/// The peer's bitfield: it has every piece.
fn bitfield_frame() -> Vec<u8> {
    let bytes = LINK_PIECES.div_ceil(8);
    let mut frame = (1 + bytes).to_be_bytes().to_vec();
    frame.push(5);
    frame.extend(std::iter::repeat_n(0xff, bytes as usize));
    frame
}

fn requests_in(frames: &[(u8, Vec<u8>)]) -> Vec<(u32, u32)> {
    frames
        .iter()
        .filter(|(id, _)| *id == 6)
        .map(|(_, p)| {
            (
                u32::from_be_bytes(p[..4].try_into().unwrap()),
                u32::from_be_bytes(p[4..8].try_into().unwrap()),
            )
        })
        .collect()
}

impl Harness {
    /// A torrent of LINK_PIECES pieces, none had.
    async fn for_link(name: &str) -> Self {
        let add = AddTorrentOptions {
            storage_factory: Some(MemoryStorageFactory::default().clone_box()),
            ..Default::default()
        };
        let out = TempDir::with_prefix(name).unwrap();
        let session = Session::new_with_opts(out.path().into(), isolated_session_opts(false))
            .await
            .unwrap();
        let have = vec![0u8; LINK_PIECES.div_ceil(8) as usize];
        Self::added_to(session, out, name, LINK_PIECES, &have, add).await
    }

    /// [`Harness::incoming`], its halves metered as a socket's are: what
    /// the peer's reads take of the download quota is what crossed.
    fn metered_incoming(
        &self,
        addr: &str,
    ) -> (
        CheckedIncomingConnection,
        crate::connection_slots::ConnectionSlot,
        tokio::io::DuplexStream,
    ) {
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        let (reader, writer) = crate::peer_info_reader::tests::halves(ours);
        let (meter, reader, writer) = crate::meter::Meter::wrap(reader, writer);
        let checked = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: PeerHandle::from(sock(addr)),
            reader,
            writer: writer.into(),
            read_buf: crate::read_buf::ReadBuf::new(),
            handshake: Handshake::new(self.shared.info_hash, client_id(sock(addr))),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let slot = self._session.connection_slots.try_accept().unwrap();
        (checked, slot, theirs)
    }

    /// [`Harness::metered_incoming`] with the peer's bytes coming through
    /// a [`Marked`] stream, which wakes its reader only at its read mark,
    /// and ours going into a stream of `capacity` bytes.
    fn marked_incoming(
        &self,
        addr: &str,
        capacity: usize,
    ) -> (
        CheckedIncomingConnection,
        crate::connection_slots::ConnectionSlot,
        Marked,
        tokio::io::DuplexStream,
    ) {
        let (ours, theirs) = tokio::io::duplex(capacity);
        let (_, writer) = tokio::io::split(ours);
        let marked = Marked::default();
        let (meter, reader, writer) =
            crate::meter::Meter::wrap(Box::new(marked.clone()), Box::new(writer));
        let checked = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: PeerHandle::from(sock(addr)),
            reader,
            writer: writer.into(),
            read_buf: crate::read_buf::ReadBuf::new(),
            handshake: Handshake::new(self.shared.info_hash, client_id(sock(addr))),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let slot = self._session.connection_slots.try_accept().unwrap();
        (checked, slot, marked, theirs)
    }

    /// The block at (piece, offset) as the peer frames it.
    fn piece_frame(&self, (index, begin): (u32, u32)) -> Vec<u8> {
        let start = (index * PIECE_LENGTH + begin) as usize;
        let mut frame = (9 + CHUNK_SIZE).to_be_bytes().to_vec();
        frame.push(7);
        frame.extend(index.to_be_bytes());
        frame.extend(begin.to_be_bytes());
        frame.extend(&self.content[start..start + CHUNK_SIZE as usize]);
        frame
    }
}

/// The bytes the peer sent that our end has not read, and the read mark
/// our end gave: a socket with `SO_RCVLOWAT` set, in memory.
struct Feed {
    buf: VecDeque<u8>,
    mark: usize,
    ended: bool,
    waker: Option<Waker>,
}

/// The reading half of a stream that wakes its reader once its read mark
/// is buffered, or when it ends, and not before; a read takes what is
/// buffered.
#[derive(Clone)]
struct Marked(Arc<parking_lot::Mutex<Feed>>);

impl Default for Marked {
    fn default() -> Self {
        Self(Arc::new(parking_lot::Mutex::new(Feed {
            buf: VecDeque::new(),
            mark: 1,
            ended: false,
            waker: None,
        })))
    }
}

impl Marked {
    /// The peer writes `bytes`.
    fn push(&self, bytes: &[u8]) {
        let mut feed = self.0.lock();
        feed.buf.extend(bytes);
        if feed.buf.len() >= feed.mark
            && let Some(waker) = feed.waker.take()
        {
            waker.wake();
        }
    }

    /// The peer closes the stream.
    fn end(&self) {
        let mut feed = self.0.lock();
        feed.ended = true;
        if let Some(waker) = feed.waker.take() {
            waker.wake();
        }
    }

    fn mark(&self) -> usize {
        self.0.lock().mark
    }

    fn buffered(&self) -> usize {
        self.0.lock().buf.len()
    }

    fn poll_take(&self, cx: &mut Context<'_>, out: &mut [std::io::IoSliceMut<'_>]) -> Poll<usize> {
        let mut feed = self.0.lock();
        if feed.buf.is_empty() {
            if feed.ended {
                return Poll::Ready(0);
            }
            feed.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let mut taken = 0;
        for slice in out {
            let n = slice.len().min(feed.buf.len());
            for (to, from) in slice.iter_mut().zip(feed.buf.drain(..n)) {
                *to = from;
            }
            taken += n;
        }
        Poll::Ready(taken)
    }
}

impl tokio::io::AsyncRead for Marked {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let mut slices = [std::io::IoSliceMut::new(buf.initialize_unfilled())];
        let n = std::task::ready!(self.poll_take(cx, &mut slices));
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl crate::vectored_traits::AsyncReadVectored for Marked {
    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [std::io::IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>> {
        self.poll_take(cx, vec).map(Ok)
    }

    fn set_read_mark(&mut self, bytes: usize) {
        self.0.lock().mark = bytes;
    }
}

/// The connection's requester and link at `addr` as its task runs them,
/// and the peer's end of the stream.
fn link<'a>(
    handler: &'a PeerHandler,
    rx: PeerRx,
    checked: CheckedIncomingConnection,
    connection: &'a PeerConnection<&'a PeerHandler>,
) -> Link<'a> {
    Box::pin(async move {
        let replaced = std::pin::pin!(std::future::pending::<()>());
        let requester = std::pin::pin!(handler.task_peer_chunk_requester());
        let managed = std::pin::pin!(connection.manage_peer_resumed(rx, checked, None));
        match first_of(replaced, requester, managed).await {
            First::A(()) => Ok(()),
            First::B(r) => r,
            First::C(r) => r.map(drop),
        }
    })
}

fn connection_of<'a>(
    h: &Harness,
    handler: &'a PeerHandler,
    peer: PeerHandle,
) -> PeerConnection<&'a PeerHandler> {
    PeerConnection::new(
        peer,
        h.shared.info_hashes,
        h.shared.peer_id,
        handler,
        Some(h.shared.options.peer_opts),
        h.shared.spawner.clone(),
        h.shared.connector.clone(),
    )
}

/// Polls `task` once, as the runtime polls a task: in a turn of its own,
/// with a whole budget, the wakes the last turn deferred given.
async fn poll_once(task: &mut Link<'_>, waker: &Arc<TaskWaker>) -> Poll<crate::Result<()>> {
    tokio::task::yield_now().await;
    let w = Waker::from(waker.clone());
    task.as_mut().poll(&mut Context::from_waker(&w))
}

/// Polls `task` while it is woken; the polls it took.
async fn run(task: &mut Link<'_>, waker: &Arc<TaskWaker>, seen: &mut usize) -> usize {
    let mut polls = 0;
    loop {
        tokio::task::yield_now().await;
        if waker.wakes() == *seen {
            return polls;
        }
        *seen = waker.wakes();
        polls += 1;
        assert!(polls < 1000, "the task keeps waking itself");
        if let Poll::Ready(r) = poll_once(task, waker).await {
            panic!("the connection ended: {r:?}");
        }
    }
}

// A block the peer delivers is read, frees a request slot, and the request
// that takes the slot is written, in one poll of the connection's task: the
// reader's wake of the requester and the requester's of the writer are
// handled inside that poll. The one wake from outside is the stream's, as
// the block arrives; nothing wakes the task from inside its own poll, so a
// second poll would be one too many.
#[tokio::test]
async fn a_delivered_block_and_the_request_after_it_take_one_poll() {
    let h = Harness::for_link("one_poll_per_block").await;
    let (checked, _slot, mut theirs) = h.metered_incoming("192.0.2.1:6881");
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    h.live
        .peers
        .add_incoming(
            addr,
            client_id(sock("192.0.2.1:6881")),
            tx.clone(),
            ConnectionKind::Tcp,
            6881,
        )
        .unwrap();
    let handler = h.handler_of(addr, tx.clone(), true);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let mut task = link(&handler, rx, checked, &connection);
    let waker = Arc::new(TaskWaker::default());
    let mut seen = usize::MAX;
    let mut wire = Wire::new();
    tokio::time::pause();

    // The peer has every piece and unchokes us: we ask for blocks.
    run(&mut task, &waker, &mut seen).await;
    let mut hello = bitfield_frame();
    hello.extend([0, 0, 0, 1, 1]);
    theirs.write_all(&hello).await.unwrap();
    let mut asked: VecDeque<(u32, u32)> = VecDeque::new();
    for turn in 0.. {
        assert!(turn < 1000, "no request after the unchoke");
        if !asked.is_empty() {
            break;
        }
        run(&mut task, &waker, &mut seen).await;
        asked.extend(requests_in(&frames_sent(&mut theirs, &mut wire)));
        tokio::task::yield_now().await;
    }

    // Each block delivered, but the last of a piece, so no piece completes
    // and no check on the disk threads wakes the task.
    let mut delivered = 0;
    while delivered < 24 {
        let Some(block) = asked.pop_front() else {
            panic!("no request left to answer after {delivered} blocks");
        };
        if block.1 / CHUNK_SIZE == CHUNKS_PER_PIECE - 1 {
            continue;
        }
        theirs.write_all(&h.piece_frame(block)).await.unwrap();
        assert_eq!(waker.wakes(), seen + 1, "the block wakes the task once");
        let polls = run(&mut task, &waker, &mut seen).await;
        let sent = requests_in(&frames_sent(&mut theirs, &mut wire));
        assert_eq!(polls, 1, "block {delivered} {block:?} took {polls} polls");
        assert!(
            !sent.is_empty(),
            "block {delivered} {block:?}: no request written, {} asked before",
            asked.len()
        );
        asked.extend(sent);
        delivered += 1;
        // A new turn of the test's task, with a budget of its own.
        tokio::task::yield_now().await;
    }
}

// No read and no request of a connection sets a timer: the reads wait on
// the requester's second tick, which has one interval, and the keepalives
// on one timer of the writer's.
#[tokio::test]
async fn delivered_blocks_set_no_timer() {
    let h = Harness::for_link("no_timer_per_block").await;
    let (checked, _slot, mut theirs) = h.metered_incoming("192.0.2.1:6881");
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    h.live
        .peers
        .add_incoming(
            addr,
            client_id(sock("192.0.2.1:6881")),
            tx.clone(),
            ConnectionKind::Tcp,
            6881,
        )
        .unwrap();
    let handler = h.handler_of(addr, tx.clone(), true);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let mut task = link(&handler, rx, checked, &connection);
    let waker = Arc::new(TaskWaker::default());
    let mut seen = usize::MAX;
    let mut wire = Wire::new();
    tokio::time::pause();

    run(&mut task, &waker, &mut seen).await;
    let mut hello = bitfield_frame();
    hello.extend([0, 0, 0, 1, 1]);
    theirs.write_all(&hello).await.unwrap();
    let mut asked: VecDeque<(u32, u32)> = VecDeque::new();
    for turn in 0.. {
        assert!(turn < 1000, "no request after the unchoke");
        if !asked.is_empty() {
            break;
        }
        run(&mut task, &waker, &mut seen).await;
        asked.extend(requests_in(&frames_sent(&mut theirs, &mut wire)));
        tokio::task::yield_now().await;
    }
    let before = crate::peer_connection::timers_set();
    let made = crate::peer_connection::timeouts_made();
    let mut delivered = 0;
    while delivered < 24 {
        let block = asked.pop_front().expect("a request to answer");
        if block.1 / CHUNK_SIZE == CHUNKS_PER_PIECE - 1 {
            continue;
        }
        theirs.write_all(&h.piece_frame(block)).await.unwrap();
        run(&mut task, &waker, &mut seen).await;
        asked.extend(requests_in(&frames_sent(&mut theirs, &mut wire)));
        delivered += 1;
        tokio::task::yield_now().await;
    }
    assert_eq!(crate::peer_connection::timers_set() - before, 0);
    assert_eq!(
        crate::peer_connection::timeouts_made() - made,
        0,
        "timeouts made for {delivered} blocks and their requests"
    );
}

// The requests of a download count as no answers: nothing waits to be
// written but our Interested, however many blocks bring requests about.
#[tokio::test]
async fn delivered_blocks_and_their_requests_leave_the_backlog_empty() {
    let h = Harness::for_link("no_backlog_per_block").await;
    let (checked, _slot, mut theirs) = h.metered_incoming("192.0.2.1:6881");
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    h.live
        .peers
        .add_incoming(
            addr,
            client_id(sock("192.0.2.1:6881")),
            tx.clone(),
            ConnectionKind::Tcp,
            6881,
        )
        .unwrap();
    let handler = h.handler_of(addr, tx.clone(), true);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let mut task = link(&handler, rx, checked, &connection);
    let waker = Arc::new(TaskWaker::default());
    let mut seen = usize::MAX;
    let mut wire = Wire::new();
    tokio::time::pause();

    run(&mut task, &waker, &mut seen).await;
    let mut hello = bitfield_frame();
    hello.extend([0, 0, 0, 1, 1]);
    theirs.write_all(&hello).await.unwrap();
    let mut asked: VecDeque<(u32, u32)> = VecDeque::new();
    while asked.is_empty() {
        run(&mut task, &waker, &mut seen).await;
        asked.extend(requests_in(&frames_sent(&mut theirs, &mut wire)));
        tokio::task::yield_now().await;
    }
    let mut requests = asked.len();
    let mut delivered = 0;
    while delivered < 24 {
        let block = asked.pop_front().expect("a request to answer");
        if block.1 / CHUNK_SIZE == CHUNKS_PER_PIECE - 1 {
            continue;
        }
        theirs.write_all(&h.piece_frame(block)).await.unwrap();
        run(&mut task, &waker, &mut seen).await;
        let sent = requests_in(&frames_sent(&mut theirs, &mut wire));
        requests += sent.len();
        asked.extend(sent);
        assert_eq!(tx.answers().held(), 0, "after {delivered} blocks");
        delivered += 1;
        tokio::task::yield_now().await;
    }
    assert!(requests > delivered, "{requests}");
    // Not one request was counted, however briefly.
    let most = tx.answers().most();
    assert!(most < 17, "{most} bytes waited");
}

// libtorrent `peer_connection::second_tick` ends a connection whose peer
// sent nothing for `timeout()`: a read that waits past the read timeout
// ends the connection, with the timeout of a read, on the tick after its
// deadline and not before.
#[tokio::test]
async fn a_read_that_waits_past_the_timeout_ends_the_connection_on_the_next_tick() {
    let h = Harness::for_link("read_times_out_on_tick").await;
    let timeout = h
        .shared
        .options
        .peer_opts
        .read_write_timeout_over(ConnectionKind::Tcp);
    let (checked, _slot, mut theirs) = h.metered_incoming("192.0.2.1:6881");
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    h.live
        .peers
        .add_incoming(
            addr,
            client_id(sock("192.0.2.1:6881")),
            tx.clone(),
            ConnectionKind::Tcp,
            6881,
        )
        .unwrap();
    let handler = h.handler_of(addr, tx.clone(), true);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let mut task = link(&handler, rx, checked, &connection);
    let waker = Arc::new(TaskWaker::default());
    tokio::time::pause();

    // The peer sends its bitfield, then nothing: the read after it waits.
    theirs.write_all(&bitfield_frame()).await.unwrap();
    let mut wire = Wire::new();
    // The bitfield is read once we tell the peer we are interested.
    for turn in 0.. {
        assert!(turn < 1000, "we never said we were interested");
        assert!(poll_once(&mut task, &waker).await.is_pending());
        if frames_sent(&mut theirs, &mut wire)
            .iter()
            .any(|(id, _)| *id == 2)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    let waiting_from = tokio::time::Instant::now();

    // Not before its deadline.
    tokio::time::advance(timeout - Duration::from_millis(1)).await;
    assert!(poll_once(&mut task, &waker).await.is_pending());
    // By the tick after it: a second after it at most, and a millisecond,
    // as timers go off on the millisecond after their deadline.
    tokio::time::advance(Duration::from_secs(1) + Duration::from_millis(1)).await;
    assert!(tokio::time::Instant::now() <= waiting_from + timeout + Duration::from_secs(1));
    let Poll::Ready(ended) = poll_once(&mut task, &waker).await else {
        panic!(
            "the connection did not time out by the tick after its deadline: overdue {:?} at {:?} of {timeout:?}",
            handler.reads.overdue(tokio::time::Instant::now()),
            tokio::time::Instant::now() - waiting_from
        );
    };
    assert!(
        matches!(ended, Err(Error::Timeout(crate::IoStep::Reading))),
        "{ended:?}"
    );
    drop(theirs);
}

/// A connection at 192.0.2.1:6881 that the peer has unchoked, and the
/// requests it made.
struct Unchoked<'a> {
    task: Link<'a>,
    waker: Arc<TaskWaker>,
    seen: usize,
    wire: Wire,
    asked: VecDeque<(u32, u32)>,
}

async fn unchoked<'a>(
    handler: &'a PeerHandler,
    rx: PeerRx,
    checked: CheckedIncomingConnection,
    connection: &'a PeerConnection<&'a PeerHandler>,
    feed: &Marked,
    theirs: &mut tokio::io::DuplexStream,
) -> Unchoked<'a> {
    let mut task = link(handler, rx, checked, connection);
    let waker = Arc::new(TaskWaker::default());
    let mut seen = usize::MAX;
    let mut wire = Wire::new();
    tokio::time::pause();
    run(&mut task, &waker, &mut seen).await;
    let mut hello = bitfield_frame();
    hello.extend([0, 0, 0, 1, 1]);
    feed.push(&hello);
    let mut asked = VecDeque::new();
    for turn in 0.. {
        assert!(turn < 1000, "no request after the unchoke");
        if !asked.is_empty() {
            break;
        }
        run(&mut task, &waker, &mut seen).await;
        asked.extend(requests_in(&frames_sent(theirs, &mut wire)));
        tokio::task::yield_now().await;
    }
    Unchoked {
        task,
        waker,
        seen,
        wire,
        asked,
    }
}

impl Harness {
    fn marked_handler(&self, tx: &PeerTx) -> PeerHandler {
        let addr = PeerHandle::from(sock("192.0.2.1:6881"));
        self.live
            .peers
            .add_incoming(
                addr,
                client_id(sock("192.0.2.1:6881")),
                tx.clone(),
                ConnectionKind::Tcp,
                6881,
            )
            .unwrap();
        self.handler_of(addr, tx.clone(), true)
    }
}

/// What i2pd's SAM bridge writes a peer's stream in: one streaming packet's
/// payload at a time.
const PACED_WRITE: usize = 1812;

// A block that arrives in small writes wakes the connection once, when its
// last byte is in: the reader's mark is the rest of the frame it reads, and
// a smaller write is of no use to it. A peer that sends blocks back to back
// puts the head of the next block in the write that ends the one before, so
// every block but the first takes one poll; the first, after a quiet
// stream, takes two, as the reader learns its length from its first write.
// No write ends a block in the first 13 bytes of the next (a block's frame
// is 89 bytes past a multiple of the write), so every head carries its
// whole piece header. The request that takes the freed slot is on the wire
// when the poll that read the block returns.
#[tokio::test]
async fn a_block_in_small_writes_wakes_the_connection_once() {
    let h = Harness::for_link("marked_block_polls").await;
    let (checked, _slot, feed, mut theirs) = h.marked_incoming("192.0.2.1:6881", 1 << 16);
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    let handler = h.marked_handler(&tx);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let Unchoked {
        mut task,
        waker,
        mut seen,
        mut wire,
        mut asked,
    } = unchoked(&handler, rx, checked, &connection, &feed, &mut theirs).await;

    const BLOCKS: usize = 24;
    let first_asked = asked.len();
    let mut total_asked = first_asked;
    let mut stream: VecDeque<u8> = VecDeque::new();
    // Where each block's frame ends in the peer's stream.
    let mut ends: VecDeque<usize> = VecDeque::new();
    let (mut pushed, mut answered, mut completed, mut polls) = (0, 0, 0, 0);
    while completed < BLOCKS {
        while answered < BLOCKS {
            let Some(block) = asked.pop_front() else {
                break;
            };
            // The last block of a piece completes it, and its check wakes
            // the connection from the disk threads.
            if block.1 / CHUNK_SIZE == CHUNKS_PER_PIECE - 1 {
                continue;
            }
            stream.extend(h.piece_frame(block));
            ends.push_back(pushed + stream.len());
            answered += 1;
        }
        assert!(
            !stream.is_empty(),
            "the peer has nothing to send after {completed} blocks"
        );
        let n = PACED_WRITE.min(stream.len());
        let write: Vec<u8> = stream.drain(..n).collect();
        feed.push(&write);
        pushed += n;
        if waker.wakes() == seen {
            continue;
        }
        polls += run(&mut task, &waker, &mut seen).await;
        assert_eq!(feed.buffered(), 0, "the poll left bytes unread");
        while ends.front().is_some_and(|&end| end <= pushed) {
            ends.pop_front();
            completed += 1;
        }
        let sent = requests_in(&frames_sent(&mut theirs, &mut wire));
        total_asked += sent.len();
        asked.extend(sent);
        assert!(
            total_asked >= first_asked + completed,
            "{completed} blocks read, {} requests after the first {first_asked}",
            total_asked - first_asked
        );
        tokio::task::yield_now().await;
    }
    assert!(
        stream.len() + ends.len() > 0 || answered == BLOCKS,
        "the peer's stream went quiet between blocks"
    );
    assert_eq!(
        polls,
        completed + 1,
        "{completed} blocks took {polls} polls"
    );
}

// A message far smaller than a block wakes the connection as it arrives:
// between frames the reader's mark is a length prefix, which every message
// has, a keepalive whole.
#[tokio::test]
async fn small_messages_alone_wake_the_connection_at_once() {
    let h = Harness::for_link("marked_small_messages").await;
    let (checked, _slot, feed, mut theirs) = h.marked_incoming("192.0.2.1:6881", 1 << 16);
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    let handler = h.marked_handler(&tx);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let Unchoked {
        mut task,
        waker,
        mut seen,
        mut wire,
        mut asked,
    } = unchoked(&handler, rx, checked, &connection, &feed, &mut theirs).await;

    // A block first, so the mark has been the rest of a frame.
    let block = loop {
        let block = asked.pop_front().expect("a request to answer");
        if block.1 / CHUNK_SIZE != CHUNKS_PER_PIECE - 1 {
            break block;
        }
    };
    for write in h.piece_frame(block).chunks(PACED_WRITE) {
        feed.push(write);
        if waker.wakes() != seen {
            run(&mut task, &waker, &mut seen).await;
        }
    }
    assert_eq!(feed.buffered(), 0);
    frames_sent(&mut theirs, &mut wire);

    let have = [0, 0, 0, 5, 4, 0, 0, 0, 3];
    let keepalive = [0, 0, 0, 0];
    let mut request = vec![0, 0, 0, 13, 6];
    request.extend(0u32.to_be_bytes());
    request.extend(0u32.to_be_bytes());
    request.extend(CHUNK_SIZE.to_be_bytes());
    for (name, message) in [
        ("have", &have[..]),
        ("keepalive", &keepalive[..]),
        ("request", &request[..]),
    ] {
        assert_eq!(feed.mark(), 4, "the mark before a {name}");
        feed.push(message);
        assert_eq!(waker.wakes(), seen + 1, "a {name} wakes the connection");
        run(&mut task, &waker, &mut seen).await;
        assert_eq!(feed.buffered(), 0, "the {name} was read");
        tokio::task::yield_now().await;
    }
}

// The end of the stream wakes the connection while it waits on the rest of
// a block, and the connection ends on that poll.
#[tokio::test]
async fn the_end_of_the_stream_below_the_mark_ends_the_connection_at_once() {
    let h = Harness::for_link("marked_end").await;
    let (checked, _slot, feed, mut theirs) = h.marked_incoming("192.0.2.1:6881", 1 << 16);
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    let handler = h.marked_handler(&tx);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let Unchoked {
        mut task,
        waker,
        mut seen,
        mut asked,
        ..
    } = unchoked(&handler, rx, checked, &connection, &feed, &mut theirs).await;

    let block = loop {
        let block = asked.pop_front().expect("a request to answer");
        if block.1 / CHUNK_SIZE != CHUNKS_PER_PIECE - 1 {
            break block;
        }
    };
    let frame = h.piece_frame(block);
    feed.push(&frame[..PACED_WRITE]);
    run(&mut task, &waker, &mut seen).await;
    assert_eq!(feed.mark(), frame.len() - PACED_WRITE);
    feed.push(&frame[PACED_WRITE..2 * PACED_WRITE]);
    assert_eq!(
        waker.wakes(),
        seen,
        "a write short of the mark wakes nothing"
    );
    feed.end();
    assert_eq!(waker.wakes(), seen + 1, "the end wakes the connection");
    let Poll::Ready(ended) = poll_once(&mut task, &waker).await else {
        panic!("the connection runs on past the end of its stream");
    };
    assert!(ended.is_err(), "{ended:?}");
}

// A write that waits past the timeout ends the connection on the tick after
// its deadline, with the timeout of a write, as a read that waits does: the
// write sets no timer of its own. The peer keeps sending, so its reads do
// not time out; it reads nothing of ours, so our writes stop.
#[tokio::test]
async fn a_write_that_waits_past_the_timeout_ends_the_connection_on_the_next_tick() {
    let h = Harness::for_link("write_times_out_on_tick").await;
    let timeout = h
        .shared
        .options
        .peer_opts
        .read_write_timeout_over(ConnectionKind::Tcp);
    let (checked, _slot, feed, mut theirs) = h.marked_incoming("192.0.2.1:6881", 32);
    let addr = checked.peer;
    let (tx, rx) = PeerTx::channel();
    let handler = h.marked_handler(&tx);
    let _held = h.hold(addr, &tx);
    let connection = connection_of(&h, &handler, addr);
    let Unchoked {
        mut task,
        waker,
        mut seen,
        mut asked,
        ..
    } = unchoked(&handler, rx, checked, &connection, &feed, &mut theirs).await;

    // Our stream holds 32 bytes, which the peer no longer reads: the
    // requests still to write, and the one each block delivered frees a
    // slot for, fill it until a write waits.
    let waits = |handler: &PeerHandler| {
        handler
            .writes
            .overdue(tokio::time::Instant::now() + Duration::from_secs(1 << 20))
    };
    for delivered in 0.. {
        // A write that waits once the connection has run all it was woken
        // for waits on the stream, not on its turn.
        run(&mut task, &waker, &mut seen).await;
        if waits(&handler).is_some() {
            break;
        }
        let block = asked.pop_front().unwrap_or_else(|| {
            panic!("no write waits after {delivered} blocks, and no request is left")
        });
        if block.1 / CHUNK_SIZE == CHUNKS_PER_PIECE - 1 {
            continue;
        }
        feed.push(&h.piece_frame(block));
    }
    assert_eq!(waits(&handler), Some(crate::read_buf::IoWait::Writing));
    let waiting_from = tokio::time::Instant::now();

    // Halfway, the peer sends a keepalive: its reads wait anew.
    tokio::time::advance(timeout / 2).await;
    feed.push(&[0, 0, 0, 0]);
    run(&mut task, &waker, &mut seen).await;
    // Not before the write's deadline.
    tokio::time::advance(timeout - timeout / 2 - Duration::from_millis(1)).await;
    assert!(poll_once(&mut task, &waker).await.is_pending());
    // By the tick after it.
    tokio::time::advance(Duration::from_secs(1) + Duration::from_millis(1)).await;
    assert!(tokio::time::Instant::now() <= waiting_from + timeout + Duration::from_secs(1));
    let Poll::Ready(ended) = poll_once(&mut task, &waker).await else {
        panic!(
            "the connection did not time out by the tick after the write's deadline: {:?}",
            waits(&handler)
        );
    };
    assert!(
        matches!(ended, Err(Error::Timeout(crate::IoStep::Writing))),
        "{ended:?}"
    );
    drop(theirs);
}
