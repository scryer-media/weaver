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
    let (tx, rx) = unbounded_channel();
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
    let (tx, rx) = unbounded_channel();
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
    let (tx, rx) = unbounded_channel();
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
            "the connection did not time out by the tick after its deadline: overdue {} at {:?} of {timeout:?}",
            handler.reads.overdue(tokio::time::Instant::now()),
            tokio::time::Instant::now() - waiting_from
        );
    };
    assert!(matches!(ended, Err(Error::Timeout("reading"))), "{ended:?}");
    drop(theirs);
}
