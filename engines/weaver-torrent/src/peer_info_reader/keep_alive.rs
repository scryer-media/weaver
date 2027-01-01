// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//

//! The connections a metadata fetch kept, held for the torrent while it
//! checks its files, read from and written keepalives so their peers do not
//! time them out. libtorrent keeps a checking torrent's connections, reads
//! them whatever the torrent's state (`peer_connection::can_read`), and each
//! sends a keepalive once nothing has gone out for half the peer timeout
//! (`peer_connection::second_tick`, `keep_alive`); once the files are checked
//! each is initialized and sent what the torrent has
//! (`torrent::files_checked`, `bt_peer_connection::on_metadata`).

use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures::{StreamExt, stream::FuturesUnordered};
use parking_lot::Mutex;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};
use tracing::debug;

use super::KeptConnection;
use crate::peer_handle::PeerHandle;
use crate::{
    peer_connection::{HandedOver, KEEPALIVE, PeerConnectionOptions},
    peer_protocol::{Message, extended::ExtendedMessage},
    read_buf::Unlimited,
    session_stats::swarm::{ByteKind, CloseReason, Direction, MessageKind},
};

/// Where the peer of a connection held, which opened it, said it listens:
/// called with the address the connection came from and the one the peer
/// listens at. See [`KeptWhileChecking::listened_by`].
pub(crate) type ListensAt = Arc<dyn Fn(SocketAddr, SocketAddr) + Send + Sync>;

#[derive(Default)]
struct Listening {
    to: Option<ListensAt>,
    // What peers said before `to` was given: the latest of each
    // connection's, one for each connection held at most.
    waiting: HashMap<SocketAddr, SocketAddr>,
    // The torrent's run speaks PEX: a PEX message held for it is one it
    // reads as such. See [`KeptWhileChecking::speaks_pex`].
    pex: bool,
}

impl Listening {
    fn said(this: &Mutex<Self>, from: SocketAddr, listen: SocketAddr) {
        let to = {
            let mut this = this.lock();
            match &this.to {
                Some(to) => to.clone(),
                None => {
                    this.waiting.insert(from, listen);
                    return;
                }
            }
        };
        to(from, listen);
    }
}

/// The kept connections of a torrent, from its add to the end of its first
/// check, those its fetch finishes opening meanwhile among them: held as
/// they are, or read and written keepalives by one task of the torrent's,
/// which owns them until it is stopped.
pub(crate) struct KeptWhileChecking {
    state: Mutex<State>,
    // The addresses of the connections held, as the task last left them.
    members: Arc<Mutex<Members>>,
    listening: Arc<Mutex<Listening>>,
    // The block payload of the Piece messages read from the connections
    // held, none of it asked for: see [`KeptWhileChecking::unasked_bytes`].
    unasked: Arc<AtomicU64>,
}

struct State {
    keeping: Keeping,
    // A check runs: a fetch connection that finishes opening is kept
    // ([`KeptWhileChecking::keep`]).
    open: bool,
}

enum Keeping {
    /// No task runs.
    Held(Vec<KeptConnection>),
    /// The task owns the connections, and gives them back when `stop` is
    /// sent or dropped.
    Kept {
        stop: oneshot::Sender<()>,
        // Where a connection kept later joins those the task holds.
        join: mpsc::UnboundedSender<KeptConnection>,
        task: JoinHandle<Vec<KeptConnection>>,
    },
    /// [`KeptWhileChecking::stop`] waits for the task, holding those that
    /// come meanwhile; the connections come back to [`Keeping::Stopped`]
    /// unless they were let go meanwhile.
    Stopping(Vec<KeptConnection>),
    /// Stopped, for whoever takes them next.
    Stopped(Vec<KeptConnection>),
}

/// Why [`KeptWhileChecking::keep`] did not keep a connection: one the torrent
/// may still take comes back.
pub(crate) enum NotKept {
    /// No check runs: the torrent went live, or stopped.
    NotChecking(Box<KeptConnection>),
    /// As many connections are held as the torrent may have.
    Full,
    /// A connection to its peer's address is held.
    Already,
}

// The peers held, and how many at each host. A peer with no host of its
// own is one peer at its handle.
#[derive(Default)]
struct Members {
    addrs: HashSet<PeerHandle>,
    ips: HashMap<IpAddr, usize>,
}

impl Members {
    fn insert(&mut self, addr: PeerHandle) {
        if self.addrs.insert(addr)
            && let Some(ip) = addr.ip()
        {
            *self.ips.entry(ip).or_default() += 1;
        }
    }

    fn remove(&mut self, addr: PeerHandle) {
        if self.addrs.remove(&addr)
            && let Some(ip) = addr.ip()
            && let Some(count) = self.ips.get_mut(&ip)
        {
            *count -= 1;
            if *count == 0 {
                self.ips.remove(&ip);
            }
        }
    }

    fn holds(&self, addr: PeerHandle, many_per_ip: bool) -> bool {
        match addr.ip() {
            Some(ip) if !many_per_ip => self.ips.contains_key(&ip),
            _ => self.addrs.contains(&addr),
        }
    }

    fn of(kept: &[KeptConnection]) -> Self {
        let mut members = Self::default();
        for kept in kept {
            members.insert(kept.handed.checked.peer);
        }
        members
    }
}

impl KeptWhileChecking {
    /// Holds no connection.
    pub(crate) fn none() -> Self {
        Self::holding(Keeping::Held(Vec::new()), Members::default())
    }

    fn holding(keeping: Keeping, members: Members) -> Self {
        Self {
            state: Mutex::new(State {
                keeping,
                open: false,
            }),
            members: Arc::new(Mutex::new(members)),
            listening: Arc::default(),
            unasked: Arc::default(),
        }
    }

    /// The block payload of the Piece messages read from the connections
    /// held and not yet taken ([`Self::take_unasked_bytes`]), each at its
    /// block's whole length. Nothing was asked of a peer while the torrent
    /// checks, so each block is received and unused: the torrent counts
    /// these bytes as payload received and as redundant, as libtorrent
    /// counts a block that is not in its request queue
    /// (`peer_connection::incoming_piece`: `add_redundant_bytes(p.length,
    /// waste_reason::piece_unknown)`, after `bt_peer_connection::on_piece`
    /// counted it in `received_bytes`).
    pub(crate) fn unasked_bytes(&self) -> u64 {
        self.unasked.load(Ordering::Relaxed)
    }

    /// [`Self::unasked_bytes`], from now counted by whoever takes them.
    pub(crate) fn take_unasked_bytes(&self) -> u64 {
        self.unasked.swap(0, Ordering::Relaxed)
    }

    /// From now `to` is told where the peer of each connection held that
    /// opened it says it listens, as its extended handshake's `p` says, and
    /// told at once what such peers said before. Nothing else read from a
    /// connection held is acted on: its frames are replayed, as they came,
    /// to the connection's next handler.
    pub(crate) fn listened_by(&self, to: ListensAt) {
        let waiting = {
            let mut listening = self.listening.lock();
            listening.to = Some(to.clone());
            std::mem::take(&mut listening.waiting)
        };
        for (from, listen) in waiting {
            to(from, listen);
        }
    }

    /// Whether the torrent's run speaks PEX. The fetch offered none, so a
    /// PEX message read meanwhile is under an id it did not offer; the run
    /// offers it again and reads the message replayed as PEX when `pex`, so
    /// it is counted as one then.
    pub(crate) fn speaks_pex(&self, pex: bool) {
        self.listening.lock().pex = pex;
    }

    /// Holds `kept`, keeping them alive on the schedule a live connection
    /// under `opts` uses; with none to hold, no task runs.
    pub(crate) fn keeping(kept: Vec<KeptConnection>, opts: &PeerConnectionOptions) -> Self {
        if kept.is_empty() {
            return Self::none();
        }
        Self::alive(kept, opts)
    }

    /// [`Self::keeping`], its task running however few it holds, so a
    /// connection kept later ([`Self::add`]) is kept alive with them.
    pub(crate) fn alive(kept: Vec<KeptConnection>, opts: &PeerConnectionOptions) -> Self {
        let this = Self::holding(Keeping::Held(Vec::new()), Members::of(&kept));
        this.state.lock().keeping = this.spawn(kept, opts);
        this
    }

    fn spawn(&self, kept: Vec<KeptConnection>, opts: &PeerConnectionOptions) -> Keeping {
        let (stop, stopped) = oneshot::channel();
        let (join, joining) = mpsc::unbounded_channel();
        let task = tokio::spawn(keep_alive(
            kept,
            *opts,
            stopped,
            joining,
            Arc::clone(&self.members),
            Arc::clone(&self.listening),
            Arc::clone(&self.unasked),
        ));
        Keeping::Kept { stop, join, task }
    }

    /// `kept` joins the connections held.
    pub(crate) fn add(&self, kept: KeptConnection) {
        let mut state = self.state.lock();
        self.members.lock().insert(kept.handed.checked.peer);
        match &mut state.keeping {
            Keeping::Held(held) | Keeping::Stopping(held) | Keeping::Stopped(held) => {
                held.push(kept);
            }
            Keeping::Kept { join, .. } => {
                if let Err(refused) = join.send(kept) {
                    self.members.lock().remove(refused.0.handed.checked.peer);
                }
            }
        }
    }

    /// From now until the connections are taken a check runs, and a fetch
    /// connection that finishes opening is kept ([`Self::keep`]).
    pub(crate) fn open(&self) {
        self.state.lock().open = true;
    }

    /// A connection of the torrent's metadata fetch that finished opening
    /// while the torrent checks joins those held, kept alive under `opts` as
    /// they are, unless no check runs, `limit` are held, or one to its peer's
    /// address is (its port too when `many_per_ip`). libtorrent keeps a
    /// checking torrent's connections, under its connection limit
    /// (`peer_connection::keep_alive`, `torrent::files_checked`).
    pub(crate) fn keep(
        &self,
        kept: KeptConnection,
        opts: &PeerConnectionOptions,
        limit: usize,
        many_per_ip: bool,
    ) -> Result<(), NotKept> {
        let mut state = self.state.lock();
        if !state.open {
            return Err(NotKept::NotChecking(Box::new(kept)));
        }
        {
            let mut members = self.members.lock();
            let addr = kept.handed.checked.peer;
            if members.holds(addr, many_per_ip) {
                return Err(NotKept::Already);
            }
            if members.addrs.len() >= limit {
                return Err(NotKept::Full);
            }
            members.insert(addr);
        }
        match &mut state.keeping {
            Keeping::Held(held) => {
                let held = std::mem::take(held);
                state.keeping = self.spawn(held, opts);
                let Keeping::Kept { join, .. } = &state.keeping else {
                    unreachable!("a task was just spawned");
                };
                if let Err(refused) = join.send(kept) {
                    self.members.lock().remove(refused.0.handed.checked.peer);
                }
            }
            Keeping::Kept { join, .. } => {
                if let Err(refused) = join.send(kept) {
                    self.members.lock().remove(refused.0.handed.checked.peer);
                }
            }
            Keeping::Stopping(held) | Keeping::Stopped(held) => held.push(kept),
        }
        Ok(())
    }

    /// How many connections are held, as last counted.
    pub(crate) fn len(&self) -> usize {
        self.members.lock().addrs.len()
    }

    /// Stops the reads and keepalives at once, so the connections have one
    /// owner again: whoever takes them next, each with the frames read
    /// meanwhile to replay. One whose keepalive is being written closes
    /// ([`keep_alive`]).
    pub(crate) async fn stop(&self) {
        let task = {
            let mut state = self.state.lock();
            match std::mem::replace(&mut state.keeping, Keeping::Stopping(Vec::new())) {
                Keeping::Kept { stop, task, .. } => {
                    let _ = stop.send(());
                    task
                }
                Keeping::Held(held) => {
                    state.keeping = Keeping::Stopped(held);
                    return;
                }
                other => {
                    state.keeping = other;
                    return;
                }
            }
        };
        let mut kept = task.await.unwrap_or_default();
        let mut state = self.state.lock();
        if let Keeping::Stopping(late) = &mut state.keeping {
            kept.append(late);
            state.keeping = Keeping::Stopped(kept);
        }
    }

    /// The connections held. Ones still kept alive by the task, which
    /// [`Self::stop`] was not awaited for, close with it: no connection is
    /// written by two owners. No connection is kept from now until the
    /// next check opens ([`Self::open`]).
    pub(crate) fn take(&self) -> Vec<KeptConnection> {
        let mut state = self.state.lock();
        state.open = false;
        *self.members.lock() = Members::default();
        match std::mem::replace(&mut state.keeping, Keeping::Held(Vec::new())) {
            Keeping::Held(kept) | Keeping::Stopping(kept) | Keeping::Stopped(kept) => kept,
            Keeping::Kept { task, .. } => {
                task.abort();
                Vec::new()
            }
        }
    }

    /// Closes every connection held.
    pub(crate) fn clear(&self) {
        drop(self.take());
    }

    /// The task keeping connections alive runs.
    #[cfg(test)]
    pub(crate) fn is_keeping(&self) -> bool {
        matches!(self.state.lock().keeping, Keeping::Kept { .. })
    }
}

impl Drop for KeptWhileChecking {
    fn drop(&mut self) {
        if let Keeping::Kept { task, .. } = &self.state.get_mut().keeping {
            task.abort();
        }
    }
}

impl std::fmt::Debug for KeptWhileChecking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptWhileChecking").finish_non_exhaustive()
    }
}

/// When keepalives are written: one each `interval`, each within `timeout`.
#[derive(Clone, Copy)]
struct Rounds {
    interval: Duration,
    timeout: Duration,
}

impl Rounds {
    /// Those of a connection over `kind`, under `opts`: on I2P, the read
    /// timeout and so the keepalive interval are four times those on the
    /// clearnet, as on a connection the torrent runs (libtorrent 2.0.15
    /// `peer_connection::keep_alive` writes one once nothing was sent for
    /// `timeout() / 2`, src/peer_connection.cpp:6820-6828, and `timeout()`
    /// is quadrupled for an I2P peer, src/peer_connection.cpp:257-268).
    fn over(opts: &PeerConnectionOptions, kind: crate::stream_connect::ConnectionKind) -> Self {
        Self {
            interval: opts.keep_alive_interval_over(kind),
            timeout: opts.read_write_timeout_over(kind),
        }
    }
}

/// Each connection of the set read and written keepalives, neither waiting
/// on the other, until `stop` is sent or dropped.
///
/// Each connection is read and written on the thread its stream runs on.
/// Each keepalive interval of its kind ([`Rounds::over`]), one keepalive
/// written through each connection's own writing half, under its
/// encryption, the connections of one kind on one schedule, each within
/// the write timeout of its kind. A connection from `joining` joins the set at once, and is
/// written at the next round.
///
/// Each connection is read as its peer sends, under its encryption, with no
/// read timeout: a peer silent while the torrent checks is no fault of its
/// own. Each frame is read within its message's length rule. Every frame
/// the run acts on is kept, whole and in order, within
/// [`FRAME_RECORD_LIMIT`](crate::read_buf::FRAME_RECORD_LIMIT), for the
/// connection's next handler to replay, as the socket would have held it:
/// all but keepalives and Piece messages, as nothing was asked of the peer.
/// A request is answered at go-live, not during the check. Of what is read
/// only the `p` of an extended
/// handshake on a connection its peer opened is acted on: `listening` is
/// told where the peer listens. Each frame is counted once: those the
/// handler before read already, at the front of the buffer, are not
/// counted again.
///
/// A connection whose peer closes it, whose read or write fails, or whose
/// write times out closes and leaves the set at once; one whose frames run
/// past their bound closes as a hand-over past it does. Its peer is on the
/// torrent's list already, to be dialled, with no failure counted.
/// `members` are the addresses of the set. Ends with the connections at
/// once when `stop` comes, each with the frames read put back for its next
/// handler; a connection whose write is under way closes as one whose write
/// fails does, with no failure counted.
async fn keep_alive(
    kept: Vec<KeptConnection>,
    opts: PeerConnectionOptions,
    mut stop: oneshot::Receiver<()>,
    mut joining: mpsc::UnboundedReceiver<KeptConnection>,
    members: Arc<Mutex<Members>>,
    listening: Arc<Mutex<Listening>>,
    unasked: Arc<AtomicU64>,
) -> Vec<KeptConnection> {
    let start = Instant::now();
    // The first round of `interval` after `now`.
    let due = |now: Instant, interval: Duration| {
        let rounds =
            now.saturating_duration_since(start).as_nanos() / interval.as_nanos().max(1) + 1;
        start + interval.saturating_mul(u32::try_from(rounds).unwrap_or(u32::MAX))
    };
    let (stopping, stopped_rx) = watch::channel(false);
    // Each connection is held on the thread its stream runs on, a uTP
    // connection's on its uTP thread. One whose task there panics, or whose
    // runtime ends, is lost alone, and leaves the set.
    let held = |kept: KeptConnection, now| {
        let addr = kept.handed.checked.peer;
        let home = kept.home.clone();
        let rounds = Rounds::over(&opts, kept.kind());
        let holding = hold(
            kept,
            due(now, rounds.interval),
            rounds,
            stopped_rx.clone(),
            Arc::clone(&listening),
            Arc::clone(&unasked),
        );
        async move {
            match crate::spawn_utils::on_home_thread(home.as_ref(), holding).await {
                Ok(held) => held,
                Err(error) => {
                    debug!(%addr, "a kept connection was lost: {error}");
                    Held::Lost(addr)
                }
            }
        }
    };
    let mut holding: FuturesUnordered<_> = kept.into_iter().map(|kept| held(kept, start)).collect();
    let mut kept = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => break,
            Some(late) = joining.recv() => holding.push(held(late, Instant::now())),
            Some(ended) = holding.next() => kept.extend(ended.kept(&members)),
        }
    }
    let _ = stopping.send(true);
    while let Some(ended) = holding.next().await {
        kept.extend(ended.kept(&members));
    }
    stopped(kept, &mut joining)
}

/// How a connection held ended.
enum Held {
    /// Stopped, the frames read put back for its next handler.
    Kept(KeptConnection),
    /// Closed, why already said.
    Closed(KeptConnection),
    /// Gone with the task that held it on its stream's thread, which
    /// panicked or whose runtime ended: the connection's address.
    Lost(PeerHandle),
}

impl Held {
    // The connection, unless it closed or was lost: then it leaves
    // `members`.
    fn kept(self, members: &Mutex<Members>) -> Option<KeptConnection> {
        match self {
            Self::Kept(kept) => Some(kept),
            Self::Closed(closed) => {
                members.lock().remove(closed.handed.checked.peer);
                None
            }
            Self::Lost(addr) => {
                members.lock().remove(addr);
                None
            }
        }
    }
}

async fn hold(
    mut kept: KeptConnection,
    due: Instant,
    rounds: Rounds,
    stop: watch::Receiver<bool>,
    listening: Arc<Mutex<Listening>>,
    unasked: Arc<AtomicU64>,
) -> Held {
    match read_and_keep_alive(&mut kept, due, rounds, stop, &listening, &unasked).await {
        None => Held::Kept(kept),
        Some(reason) => {
            kept.closing.reason = reason;
            Held::Closed(kept)
        }
    }
}

// Why reading or writing a connection held ended it.
enum Ended {
    Failed(crate::Error),
    RecordFull,
}

// Reads `kept` and writes it a keepalive at `due` and each `rounds.interval`
// after, until `stop`; see [`keep_alive`]. None once stopped, the frames read
// put back; or why it closed.
async fn read_and_keep_alive(
    kept: &mut KeptConnection,
    mut due: Instant,
    Rounds { interval, timeout }: Rounds,
    mut stop: watch::Receiver<bool>,
    listening: &Mutex<Listening>,
    unasked: &AtomicU64,
) -> Option<CloseReason> {
    let KeptConnection {
        handed: HandedOver { checked, resumed },
        closing,
        ..
    } = kept;
    let addr = checked.peer;
    let opened_by_peer = checked.opened_by_peer;
    let transport = closing.transport();
    let swarm = &closing.swarm;
    let reader = &mut checked.reader;
    let read_buf = &mut checked.read_buf;
    let writer = &mut checked.writer;
    let keepalives = &mut resumed.keepalives;
    // The bytes at the front of the buffer the handler before read, and
    // counted: whole frames.
    let mut counted_before = resumed.replayed as u64;
    read_buf.keep_frames_but_pieces();
    // A keepalive is being written.
    let writing = AtomicBool::new(false);
    let ended = {
        let read = async {
            loop {
                let before = read_buf.consumed();
                let message = match read_buf
                    .read_message(&mut *reader, Duration::MAX, None, &mut Unlimited)
                    .await
                {
                    Ok(message) => message,
                    Err(e) => return Ended::Failed(e),
                };
                let kind = match &message {
                    Message::Extended(ExtendedMessage::NotAdvertised(
                        crate::peer_protocol::MY_EXTENDED_UT_PEX,
                    )) if listening.lock().pex => MessageKind::Pex,
                    message => MessageKind::of(message),
                };
                let payload = match &message {
                    Message::Piece(piece) => piece.len() as u64,
                    _ => 0,
                };
                // libtorrent `bt_peer_connection::on_extended_handshake`, into
                // `peer_list::update_peer_port`.
                let listen = match &message {
                    Message::Extended(ExtendedMessage::Handshake(h)) if opened_by_peer => {
                        h.port().filter(|&port| port != 0)
                    }
                    _ => None,
                };
                let size = read_buf.consumed() - before;
                if counted_before > 0 {
                    counted_before = counted_before.saturating_sub(size);
                } else {
                    swarm.messages(Direction::In, kind, 1);
                    unasked.fetch_add(payload, Ordering::Relaxed);
                    if let Some(transport) = transport {
                        swarm.bytes(transport, Direction::In, ByteKind::Protocol, size - payload);
                        swarm.bytes(transport, Direction::In, ByteKind::Payload, payload);
                    }
                }
                if read_buf.kept_frames_full() {
                    return Ended::RecordFull;
                }
                // A peer with no host of its own has no address to listen
                // at; it is dialled where it is listed once it says so on
                // the torrent's own connection.
                if let (Some(port), Some(from)) = (listen, addr.dial_addr()) {
                    Listening::said(listening, from, SocketAddr::new(from.ip(), port));
                }
            }
        };
        let write = async {
            loop {
                tokio::time::sleep_until(due).await;
                due += interval;
                writing.store(true, Ordering::Relaxed);
                let mut frame = KEEPALIVE;
                match tokio::time::timeout(timeout, writer.write_all(&mut frame)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => return Ended::Failed(crate::Error::Write(e)),
                    Err(_) => {
                        return Ended::Failed(crate::Error::Timeout(
                            crate::IoStep::WritingKeepalive,
                        ));
                    }
                }
                writing.store(false, Ordering::Relaxed);
                *keepalives += 1;
                #[cfg(test)]
                count_keepalive(addr);
            }
        };
        tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => None,
            ended = read => Some(ended),
            ended = write => Some(ended),
        }
    };
    let frames = read_buf.take_kept_frames();
    match ended {
        Some(Ended::Failed(e)) => {
            debug!(%addr, "closing a kept connection: {e:#}");
            return Some(CloseReason::of(Some(&e)));
        }
        Some(Ended::RecordFull) => {
            debug!(%addr, "the frames of a kept connection ran past their bound, closing");
            return Some(CloseReason::Closed);
        }
        // Its write under way is dropped with it.
        None if writing.load(Ordering::Relaxed) => return Some(CloseReason::Closed),
        None => {}
    }
    let Some(frames) = frames else {
        return Some(CloseReason::Closed);
    };
    read_buf.put_back(&frames);
    resumed.replayed = frames.len() + usize::try_from(counted_before).unwrap_or(usize::MAX);
    None
}

/// The keepalives written to kept connections so far, by the connection's
/// address: off the uTP threads, and on one.
#[cfg(test)]
static KEEPALIVES_BY_THREAD: Mutex<std::collections::BTreeMap<PeerHandle, [usize; 2]>> =
    Mutex::new(std::collections::BTreeMap::new());

/// The keepalives [`KEEPALIVES_BY_THREAD`] counted for `addr`.
#[cfg(test)]
pub(crate) fn keepalives_by_thread(addr: PeerHandle) -> [usize; 2] {
    KEEPALIVES_BY_THREAD
        .lock()
        .get(&addr)
        .copied()
        .unwrap_or_default()
}

#[cfg(test)]
fn count_keepalive(addr: PeerHandle) {
    KEEPALIVES_BY_THREAD.lock().entry(addr).or_default()
        [usize::from(weaver_utp::on_shard_thread())] += 1;
}

// The connections held when `stop` came, with any that joined meanwhile.
fn stopped(
    mut kept: Vec<KeptConnection>,
    joining: &mut mpsc::UnboundedReceiver<KeptConnection>,
) -> Vec<KeptConnection> {
    while let Ok(late) = joining.try_recv() {
        kept.push(late);
    }
    kept
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Rounds;
    use crate::peer_connection::PeerConnectionOptions;
    use crate::stream_connect::ConnectionKind;

    // A connection held while its torrent checks is kept alive on the
    // schedule of its kind, as a live one is: an I2P link each four
    // minutes, within its four-minute write timeout, a TCP or uTP one each
    // minute (libtorrent 2.0.15 src/peer_connection.cpp:257-268 and
    // 6820-6828). An interval set by the session is kept for every kind.
    #[test]
    fn a_held_i2p_connection_is_kept_alive_on_the_i2p_schedule() {
        let opts = PeerConnectionOptions::default();
        let of = |kind| {
            let rounds = Rounds::over(&opts, kind);
            (rounds.interval, rounds.timeout)
        };
        let clearnet = (Duration::from_secs(60), Duration::from_secs(120));
        assert_eq!(of(ConnectionKind::Tcp), clearnet);
        assert_eq!(of(ConnectionKind::Utp), clearnet);
        assert_eq!(
            of(ConnectionKind::I2p),
            (Duration::from_secs(240), Duration::from_secs(480))
        );
        assert_eq!(
            of(ConnectionKind::I2p).0,
            opts.keep_alive_interval_over(ConnectionKind::I2p)
        );

        let set = PeerConnectionOptions {
            keep_alive_interval: Some(Duration::from_secs(30)),
            ..opts
        };
        assert_eq!(
            Rounds::over(&set, ConnectionKind::I2p).interval,
            Duration::from_secs(30)
        );
    }
}
