// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! From a matched signal through one channel to its final accounting.
use super::metrics::{Exit, Stage};
use super::*;

impl Run {
    pub(super) async fn connect(
        self: Arc<Self>,
        hash: Id20,
        torrent: Arc<Torrent>,
        slots: Slots,
        remote: Remote,
        handshake: Handshake,
    ) {
        let _peer = torrent.peers.token();
        let started = Instant::now();
        let ours = matches!(&handshake, Handshake::Offered(..));
        let peer = remote.peer;
        let permit = |a| self.permitted(hash, a);
        let mut addresses: Vec<_> = remote
            .description
            .candidates
            .iter()
            .filter_map(|c| Allowed::check(c.address, permit))
            .map(Allowed::addr)
            .collect();
        let port = tokio::select! {
            biased;
            _ = torrent.stop.cancelled() => return self.metrics.exit(Exit::Revoked),
            _ = torrent.finish.cancelled() => {
                return self.metrics.ended(Reason::Shutdown, Stage::NoCandidate);
            }
            port = self.port(hash, torrent.id, peer, ours, &addresses) => match port {
                Some(port) => port,
                None => return self.metrics.exit(Exit::PortUnavailable),
            },
        };
        // Port acquisition can suspend. Charge identity work when the port
        // is ready so concurrent binds cannot spend an earlier turn's quota.
        self.handshakes.take().await;
        if torrent.stop.is_cancelled() || self.stop.is_cancelled() {
            return self.metrics.exit(Exit::Revoked);
        }
        if torrent.finish.is_cancelled() {
            return self.metrics.ended(Reason::Shutdown, Stage::NoCandidate);
        }
        let cert = match &handshake {
            Handshake::Offered(_, cert) => cert.clone(),
            Handshake::Answer(_) => {
                let Some(cert) = torrent.cert.current().await else {
                    return self
                        .metrics
                        .ended(Reason::LocalIdentity, Stage::NoCandidate);
                };
                cert
            }
        };
        let mut entropy = [0; 32];
        if aws_lc_rs::rand::fill(&mut entropy).is_err() {
            return self
                .metrics
                .ended(Reason::LocalIdentity, Stage::NoCandidate);
        }
        let setup = Setup {
            identity: &cert,
            budget: self.signal.budget.clone(),
            entropy,
            now: Instant::now(),
        };
        let built = match handshake {
            Handshake::Offered(sent, _) => {
                let user = sent.description.ufrag().to_owned();
                Connection::offered(*sent, remote.description, setup, permit)
                    .map(|c| (c, user, None))
            }
            Handshake::Answer(tx) => Connection::answer(
                remote.description,
                &port.sources.candidates(),
                setup,
                permit,
            )
            .map(|(c, answer)| (c, answer.ufrag().to_owned(), Some((tx, answer)))),
        };
        let (mut core, user, answer) = match built {
            Ok(v) => v,
            Err(reason) => {
                self.metrics.ended(reason, Stage::NoCandidate);
                return;
            }
        };
        core.set_link_mtu(port.socket.link_mtu());
        // Early authenticated checks may have taken an SDP candidate's slot.
        addresses.retain(|addr| core.has_candidate(*addr));
        let (tx, rx) = mpsc::channel(64);
        let dest = Destination {
            hash,
            peer,
            ours,
            stop: torrent.stop.child_token(),
            tx,
        };
        {
            let mut routes = port.routes.lock();
            if routes.users.contains_key(&user)
                || addresses.iter().any(|addr| {
                    routes
                        .addresses
                        .get(addr)
                        .is_some_and(|p| !p.stop.is_cancelled())
                })
            {
                return self.metrics.exit(Exit::AddressConflict);
            }
            for addr in &addresses {
                port.checking(*addr, true);
                routes.addresses.insert(*addr, dest.clone());
            }
            routes.users.insert(user.clone(), dest.clone());
        }
        let mut peer = Peer {
            port,
            user,
            dest,
            addresses,
            channel: Channel::new(core, self.metrics.clone()),
            metrics: self.metrics.clone(),
            state: None,
            stage: Stage::NoCandidate,
            checked: None,
            started,
            slots: Some(slots),
            held: None,
            closed_here: false,
            marked: None,
            reason: Err(Exit::Revoked),
            last: Default::default(),
        };
        if let Some((tx, answer)) = answer
            && tx.send(answer).is_err()
        {
            peer.reason = Err(Exit::AnswerLost);
            return;
        }
        let stopped = peer.dest.stop.clone().cancelled_owned();
        #[cfg(test)]
        let tap = peer.port.clone();
        let drive = peer.drive(&self, rx, &torrent.finish);
        #[cfg(test)]
        let drive = measure_polls(tap, drive);
        tokio::select! {
            biased;
            _ = stopped => {},
            _ = self.stop.cancelled() => {},
            _ = drive => {},
        }
    }
}

// A driver thread polls one peer at a time. Count the actual encrypted
// datagrams handed to its core before that peer gives the thread back.
#[cfg(test)]
thread_local! {
    static RECEIVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
async fn measure_polls(port: Arc<Port>, drive: impl Future<Output = ()>) {
    tokio::pin!(drive);
    std::future::poll_fn(|cx| {
        RECEIVED.set(0);
        let progress = drive.as_mut().poll(cx);
        port.record_peer_poll(RECEIVED.get());
        progress
    })
    .await
}

struct Peer {
    port: Arc<Port>,
    user: String,
    dest: Destination,
    addresses: Vec<SocketAddr>,
    channel: Arc<Channel>,
    metrics: Arc<Metrics>,
    state: Option<usize>,
    stage: Stage,
    checked: Option<Arc<AtomicBool>>,
    started: Instant,
    slots: Option<Slots>,
    held: Option<super::Engaged>,
    /// This side began the close while the channel was still open.
    closed_here: bool,
    marked: Option<SocketAddr>,
    reason: Result<Reason, Exit>,
    last: weaver_webrtc::connection::Counters,
}

impl Peer {
    fn account(&mut self) {
        let totals = self.channel.core.lock().counters();
        let dropped = totals
            .dropped_packets
            .saturating_sub(self.last.dropped_packets);
        if dropped != 0 {
            self.metrics.drops.protocol.fetch_add(dropped, Relaxed);
        }
        let resends = totals
            .retransmissions
            .saturating_sub(self.last.retransmissions);
        if resends != 0 {
            self.metrics.resends.fetch_add(resends, Relaxed);
        }
        let moves = totals
            .address_changes
            .saturating_sub(self.last.address_changes);
        if moves != 0 {
            self.metrics.moves.fetch_add(moves, Relaxed);
        }
        self.last = totals;
    }
    // Reserve a peer-reflexive path only after ICE accepts it. A forged
    // request must never displace another peer from the same socket.
    fn claim(&mut self, addr: SocketAddr) -> bool {
        let mut routes = self.port.routes.lock();
        if let Some(other) = routes.addresses.get(&addr) {
            return other.tx.same_channel(&self.dest.tx);
        }
        let core = self.channel.core.lock();
        routes.reserve(
            addr,
            &self.dest,
            &mut self.addresses,
            |a| core.has_candidate(a),
            |a, add| self.port.checking(a, add),
        )
    }

    fn observe(&mut self) -> bool {
        self.account();
        let (state, addr) = {
            let c = self.channel.core.lock();
            (c.state(), c.remote())
        };
        let idx = match state {
            State::Checking => 0,
            State::Securing => 1,
            State::Opening => 2,
            State::Open => 3,
            State::Closing => 4,
            State::Closed(reason) => {
                if self
                    .checked
                    .as_ref()
                    .is_some_and(|passed| passed.load(Relaxed))
                {
                    self.stage = Stage::Checked;
                }
                self.reason = Ok(reason);
                return false;
            }
        };
        if self.slots.is_some() {
            self.stage = match state {
                State::Checking if self.addresses.is_empty() => Stage::NoCandidate,
                State::Checking if matches!(self.stage, Stage::IceWithInput) => self.stage,
                State::Checking => Stage::Ice,
                State::Securing => Stage::Dtls,
                State::Opening => Stage::Opening,
                State::Open => Stage::Open,
                State::Closing | State::Closed(_) => self.stage,
            };
        }
        if self.state != Some(idx) {
            if let Some(old) = self.state.replace(idx) {
                self.metrics.states[old].fetch_sub(1, Relaxed);
            }
            self.metrics.states[idx].fetch_add(1, Relaxed);
        }
        if let Some(addr) = addr {
            if !self.claim(addr) {
                self.reason = Err(Exit::AddressConflict);
                return false;
            }
            if state == State::Open {
                if self.marked != Some(addr) {
                    if let Some(old) = self.marked.replace(addr) {
                        self.port.mark(old, false)
                    }
                    self.port.mark(addr, true);
                }
                if let Some(slots) = self.slots.take() {
                    self.metrics.opened(self.dest.ours, self.started.elapsed());
                    self.channel.core.lock().admitted();
                    self.held = Some(slots.engaged);
                    let link = self.channel.link(
                        addr,
                        Offer {
                            hash: self.dest.hash,
                            ours: self.dest.ours,
                            reservation: Box::new(slots.reservation),
                            checked: self.checked.get_or_insert_default().clone(),
                        },
                    );
                    slots.accept.send(link);
                }
            }
        }
        true
    }

    async fn drive(
        &mut self,
        run: &Run,
        mut rx: mpsc::Receiver<Packet>,
        finish: &CancellationToken,
    ) {
        let mut single = Vec::new();
        let mut closing = false;
        // Once the torrent is finished, only the last admitted path is
        // used. A refusal seen as it finishes falls back to that path.
        let hash = self.dest.hash;
        let last_path = |addr: SocketAddr, admitted: Option<SocketAddr>| {
            admitted == Some(addr)
                && run
                    .session
                    .upgrade()
                    .is_some_and(|s| s.may_reach(addr.ip()).is_ok() && !s.refuses_port(addr.port()))
        };
        let permitted = |addr: SocketAddr, admitted: Option<SocketAddr>| {
            if finish.is_cancelled() {
                last_path(addr, admitted)
            } else {
                run.permitted(hash, addr) || (finish.is_cancelled() && last_path(addr, admitted))
            }
        };
        loop {
            {
                // Keep taking input while waiting in line for a send turn.
                let turn = run.packets.take();
                tokio::pin!(turn);
                loop {
                    tokio::select! {
                        biased;
                        () = &mut turn => break,
                        Some(packet) = rx.recv() => self.arrive(run, packet, &permitted).await,
                    }
                }
            }
            if self.dest.stop.is_cancelled() || run.stop.is_cancelled() {
                break;
            }
            // Take what has already arrived before sending a batch. These
            // packets acknowledge the last one, and the dispatcher can fill
            // the queue again while this batch leaves. Later arrivals wait
            // for the next batch, so a steady stream cannot stop sending.
            for _ in 0..rx.len() {
                let Ok(packet) = rx.try_recv() else { break };
                self.arrive(run, packet, &permitted).await;
            }
            if !closing && (finish.is_cancelled() || self.channel.shutdown.is_cancelled()) {
                if self.slots.is_some() {
                    self.reason = Ok(Reason::Shutdown);
                    break;
                }
                closing = true;
                self.channel.shutdown.cancel();
                let mut core = self.channel.core.lock();
                self.closed_here = !matches!(core.state(), State::Closing | State::Closed(_));
                core.close(Instant::now());
            }
            let mut full = true;
            {
                let port = self.port.clone();
                let mut batch = (port.batch_size > 1).then(|| port.batch.lock());
                // Encode straight into the retained port slab or a single
                // datagram. Only the occupied prefix may leave this turn.
                let bytes = batch.as_deref_mut().unwrap_or(&mut single);
                bytes.resize(port.batch_size * weaver_webrtc::dtls::MAX_DATAGRAM, 0);
                let mut used = 0;
                let mut parts = arrayvec::ArrayVec::<_, 16>::new();
                for n in 0..64 {
                    if n != 0 && !run.packets.try_take() {
                        break;
                    }
                    let slot = bytes[used..]
                        .first_chunk_mut()
                        .expect("one slot per datagram");
                    let next = self.channel.core.lock().poll_datagram(slot, Instant::now());
                    let Some((target, len)) = next else {
                        full = false;
                        break;
                    };
                    let addr = target.addr();
                    if self.dest.stop.is_cancelled() || run.stop.is_cancelled() {
                        return;
                    }
                    if !permitted(addr, self.marked) {
                        // A setup has no admitted path. Under a finished
                        // torrent it ends as it does at the top of a turn.
                        self.reason = if self.slots.is_some() && finish.is_cancelled() {
                            Ok(Reason::Shutdown)
                        } else {
                            Err(Exit::Refused)
                        };
                        return;
                    }
                    if !self.claim(addr) {
                        self.reason = Err(Exit::AddressConflict);
                        return;
                    }
                    if port.batch_size > 1 {
                        used += len;
                        parts.push((len, addr));
                        if parts.len() == port.batch_size {
                            break;
                        }
                    } else if port.send(&bytes[..len], addr).is_err() {
                        self.reason = Err(Exit::Send);
                        return;
                    }
                }
                if !parts.is_empty()
                    && !self.dest.stop.is_cancelled()
                    && !run.stop.is_cancelled()
                    && port.send_batch(&bytes[..used], &parts).is_err()
                {
                    self.reason = Err(Exit::Send);
                    return;
                }
            }
            if !self.observe() {
                break;
            }
            self.channel.wake();
            if full {
                tokio::task::yield_now().await;
                continue;
            }
            let deadline = self.channel.core.lock().deadline();
            let timer = async {
                match deadline {
                    Some(d) => tokio::time::sleep_until(d.into()).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = self.port.closed() => break,
                _ = finish.cancelled(), if !closing => {},
                _ = self.channel.shutdown.cancelled(), if !closing => {},
                _ = self.channel.changed.notified() => {},
                _ = timer => self.channel.core.lock().timeout(Instant::now()),
                Some(packet) = rx.recv() => self.arrive(run, packet, &permitted).await,
            }
        }
    }

    /// Hand one queued packet to the core if its source is still permitted.
    async fn arrive(
        &mut self,
        run: &Run,
        packet: Packet,
        permitted: &impl Fn(SocketAddr, Option<SocketAddr>) -> bool,
    ) {
        if let Some(addr) = Allowed::check(packet.from, |a| permitted(a, self.marked)) {
            self.receive(run, packet, addr).await;
        } else {
            self.metrics.drop_packet(&self.metrics.drops.address_policy);
        }
    }

    async fn receive(&mut self, run: &Run, mut packet: Packet, addr: Allowed) {
        // Charge every potential DTLS handshake record before parsing it,
        // including malformed or replayed ones.
        if self.slots.is_some() && matches!(packet.bytes[0], 20..=26) {
            run.handshakes.take().await;
        }
        // Input only records arrival. Authentication and ICE success have
        // their own counters.
        if matches!(self.stage, Stage::Ice) {
            self.stage = Stage::IceWithInput;
        }
        #[cfg(test)]
        if packet.bytes[0] == 23 {
            RECEIVED.set(RECEIVED.get() + 1);
        }
        self.channel
            .core
            .lock()
            .receive(&mut packet.bytes, addr, Instant::now());
    }
}

impl Peer {
    /// How a setup or an open channel ended, for the torrent's memory of
    /// peer ids.
    fn ending(&self) -> super::Ending {
        if self.slots.is_some() {
            return setup_ending(self.reason, self.channel.core.lock().timeout_ice());
        }
        let checked = self
            .checked
            .as_ref()
            .is_some_and(|passed| passed.load(Relaxed));
        ending(
            checked,
            self.closed_here,
            self.reason,
            self.last.stream_received,
        )
    }
}

/// A setup that never opened failed only when the remote never answered it:
/// it ended by the silent setup rule. Every other end of a setup, a local
/// one or a timeout after the remote was heard, is not held against it.
fn setup_ending(reason: Result<Reason, Exit>, timed_out: Option<IceProgress>) -> super::Ending {
    if matches!(reason, Ok(Reason::SetupTimeout)) && timed_out == Some(IceProgress::NoBinding) {
        super::Ending::Failed
    } else {
        super::Ending::Other
    }
}

/// A BitTorrent handshake is 68 bytes.
const HANDSHAKE: u64 = 68;

/// An open channel failed when the remote closed it before its handshake. A
/// channel that carried a whole handshake from the remote did not close
/// before it, even when the check of that handshake has not finished.
fn ending(
    checked: bool,
    closed_here: bool,
    reason: Result<Reason, Exit>,
    received: u64,
) -> super::Ending {
    if checked {
        super::Ending::Handshake
    } else if !closed_here
        && received < HANDSHAKE
        && matches!(
            reason,
            Ok(Reason::Shutdown
                | Reason::PeerClosed
                | Reason::Sctp(Sctp::PeerAbort | Sctp::PeerUserAbort | Sctp::Shutdown))
        )
    {
        super::Ending::Failed
    } else {
        super::Ending::Other
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.account();
        self.channel.shutdown.cancel();
        self.channel.wake();
        if let Some(old) = self.state {
            self.metrics.states[old].fetch_sub(1, Relaxed);
        }
        match self.reason {
            Ok(Reason::SetupTimeout) => {
                if let Some(progress) = self.channel.core.lock().timeout_ice() {
                    self.metrics.setup_timeout(self.stage, progress);
                } else {
                    self.metrics.ended(Reason::SetupTimeout, self.stage);
                }
            }
            Ok(reason) => self.metrics.ended(reason, self.stage),
            Err(exit) => self.metrics.exit(exit),
        }
        let ending = self.ending();
        // One line a minute for each peer id: a peer whose setups keep
        // failing is tried again after each wait.
        weaver_log_throttle::debug_throttled!(
            every = std::time::Duration::from_secs(60),
            per = self.dest.peer.0,
            remote = ?self.marked.or_else(|| self.addresses.first().copied()),
            ours = self.dest.ours,
            stage = ?self.stage,
            reason = ?self.reason,
            ms = self.started.elapsed().as_millis(),
            peer = %String::from_utf8_lossy(&self.dest.peer.0[..8]),
            remembered = ending == super::Ending::Failed,
            "WebRTC setup or channel ended"
        );
        if let Some(held) = &mut self.held {
            held.ended(ending);
        } else if let Some(slots) = &mut self.slots {
            slots.engaged.ended(ending);
        }
        if let Some(addr) = self.marked {
            self.port.mark(addr, false)
        }
        let mut routes = self.port.routes.lock();
        routes.users.remove(&self.user);
        for addr in &self.addresses {
            self.port.checking(*addr, false);
            if routes
                .addresses
                .get(addr)
                .is_some_and(|p| p.tx.same_channel(&self.dest.tx))
            {
                routes.addresses.remove(addr);
            }
        }
    }
}

#[cfg(test)]
mod ending_tests {
    use super::*;
    use crate::webtorrent::driver::{Ending, Refusal};

    #[test]
    fn a_remote_that_sent_its_handshake_and_closed_is_not_remembered() {
        let shutdown = Ok(Reason::Shutdown);
        let abort = Ok(Reason::Sctp(Sctp::PeerUserAbort));
        // The check of the handshake has not finished when the channel ends.
        assert_eq!(ending(false, false, shutdown, HANDSHAKE), Ending::Other);
        assert_eq!(ending(false, false, abort, 4096), Ending::Other);
        assert_eq!(ending(true, false, abort, HANDSHAKE), Ending::Handshake);
        // Less than a handshake, then the remote closed.
        assert_eq!(
            ending(false, false, shutdown, HANDSHAKE - 1),
            Ending::Failed
        );
        assert_eq!(ending(false, false, abort, 0), Ending::Failed);
        // This side closed it, or it ended another way.
        assert_eq!(ending(false, true, shutdown, 0), Ending::Other);
        assert_eq!(ending(false, false, Err(Exit::Revoked), 0), Ending::Other);
    }

    #[test]
    fn only_a_setup_the_remote_never_answered_failed() {
        let timeout = Ok(Reason::SetupTimeout);
        let silent = Some(IceProgress::NoBinding);
        assert_eq!(setup_ending(timeout, silent), Ending::Failed);
        // Heard, then timed out at the full setup time.
        for heard in [
            IceProgress::ErrorOnly,
            IceProgress::RequestOnly,
            IceProgress::Valid,
            IceProgress::Nominated,
        ] {
            assert_eq!(setup_ending(timeout, Some(heard)), Ending::Other);
        }
        // Ended here: by a finish or shutdown, a revoke, or no path.
        assert_eq!(setup_ending(Ok(Reason::Shutdown), None), Ending::Other);
        assert_eq!(setup_ending(Err(Exit::Revoked), None), Ending::Other);
        assert_eq!(setup_ending(Err(Exit::Refused), None), Ending::Other);
    }

    #[test]
    fn a_silent_setup_and_an_early_close_share_one_streak() {
        let ids = Arc::new(PeerIds::default());
        let peer = Id20::new([1; 20]);
        let start = Instant::now();
        let mut setup = ids.engage(peer, start).unwrap();
        setup.ended(setup_ending(
            Ok(Reason::SetupTimeout),
            Some(IceProgress::NoBinding),
        ));
        drop(setup);
        assert_eq!(ids.0.lock().failed[&peer].streak, 1);
        let first = ids.0.lock().failed[&peer].until;
        assert_eq!(ids.refusal(peer, start), Some(Refusal::Failed));
        let mut channel = ids.engage(peer, first).unwrap();
        channel.ended(ending(false, false, Ok(Reason::PeerClosed), 0));
        let closed = Instant::now();
        drop(channel);
        let memory = ids.0.lock();
        assert_eq!(memory.failed[&peer].streak, 2);
        assert!(memory.failed[&peer].until >= closed + Duration::from_secs(240));
    }
}
