// SPDX-License-Identifier: GPL-3.0-or-later
//! One task owns the WebSocket, its pending announces and its write order.
use super::*;
use crate::session_stats::tracker::WebSocketEvent as Ws;

pub(super) const SEND_INTERVAL: Duration = Duration::from_millis(50);

pub(super) fn spawn(
    tasks: &tokio_util::task::TaskTracker,
    socket: Arc<Socket>,
    route: upgrade::Route,
    budget: Arc<Budget>,
    counts: Arc<TrackerStats>,
    urgent: mpsc::Receiver<Request>,
    regular: mpsc::Receiver<Request>,
) {
    let closed = socket.closed.clone().drop_guard();
    tasks.spawn(async move {
        let _closed = closed;
        let cancel = socket.cancel.clone();
        let mut actor = Actor {
            route,
            budget,
            counts,
            socket,
            urgent,
            regular,
            rows: HashMap::new(),
            answers: Default::default(),
            preparing: Default::default(),
            opened: None,
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Ok(Ended::Orderly),
            result = actor.run() => result,
        };
        let lost = match &result {
            Ok(Ended::Orderly) => false,
            Ok(Ended::ByTracker) | Err(_) => true,
        };
        let tracker = redacted_tracker_url(actor.socket.key.url.as_str());
        match &result {
            Ok(Ended::Orderly) => {
                actor.counts.websocket(Ws::Orderly);
                weaver_log_throttle::debug_throttled!(
                    every = std::time::Duration::from_secs(60),
                    per = tracker,
                    %tracker,
                    ended = "orderly",
                    lost,
                    "WebSocket tracker connection ended"
                )
            }
            Ok(Ended::ByTracker) => {
                weaver_log_throttle::debug_throttled!(
                    every = std::time::Duration::from_secs(60),
                    per = tracker,
                    %tracker,
                    ended = "by the tracker",
                    lost,
                    "WebSocket tracker connection ended"
                )
            }
            Err(_) => {}
        }
        if let Err(error) = result {
            let reason = CloseReason::from_error(&error);
            actor.counts.websocket(match reason {
                CloseReason::Closed => Ws::Closed,
                CloseReason::Timeout => Ws::Timeout,
                CloseReason::Unreadable => Ws::Unreadable,
                CloseReason::Http(_) => Ws::Http,
                CloseReason::Upgrade => Ws::Upgrade,
                CloseReason::Reach => Ws::Reach,
                CloseReason::Connect => Ws::Connect,
                CloseReason::Budget => Ws::Budget,
            });
            let _ = actor.socket.reason.set(reason);
            // A tracker that refuses or drops its socket is dialled again
            // after each backoff.
            weaver_log_throttle::debug_throttled!(
                every = std::time::Duration::from_secs(60),
                per = tracker,
                %tracker,
                ended = %reason,
                lost,
                "WebSocket tracker connection ended"
            );
        }
        actor.retire(lost && !cancel.is_cancelled());
    });
}

/// How a socket's run ended without an error.
enum Ended {
    /// No registration is left on it, or its route withheld the stops.
    Orderly,
    /// The tracker closed it.
    ByTracker,
}

struct Row {
    peer: Id20,
    started: bool,
    event: Option<TrackerRequestEvent>,
    departure: Option<Request>,
    owner: Weak<TrackerComms>,
    pending: Option<oneshot::Sender<Result<Reply, Refused>>>,
    sent: Instant,
}

struct Actor {
    route: upgrade::Route,
    budget: Arc<Budget>,
    counts: Arc<TrackerStats>,
    socket: Arc<Socket>,
    urgent: mpsc::Receiver<Request>,
    regular: mpsc::Receiver<Request>,
    rows: HashMap<Id20, Row>,
    answers: std::collections::VecDeque<OutgoingAnswer>,
    preparing: futures::stream::FuturesUnordered<BoxFuture<'static, Option<OutgoingAnswer>>>,
    // When the upgrade finished, once it has.
    opened: Option<Instant>,
}
impl Actor {
    fn remove(&mut self, hash: Id20) -> bool {
        self.rows.remove(&hash);
        self.socket.detach(Some(hash))
    }

    /// The socket ended, `lost` when it failed or the tracker closed it,
    /// and neither the session nor its route ended it.
    fn retire(&mut self, lost: bool) {
        self.socket.detach(None);
        // The registrations ended with the socket: each row announces again
        // on a new one, after the floor and a delay that grows with each
        // loss of its tracker's socket in a row.
        let now = Instant::now();
        let delay = match self.opened {
            Some(opened) if lost => self.socket.lost(now.duration_since(opened), now),
            _ => backoff(1),
        };
        // A lost socket does not acknowledge anything. Wake the original
        // announcer, preserving its accepted events, floor and backoff.
        for row in self.rows.values() {
            if row.pending.is_none()
                && let Some(owner) = row.owner.upgrade()
            {
                let mut list = owner.list.lock();
                if let Some(&i) = list.positions.get(&self.socket.key.url)
                    && list.entries[i].fails == 0
                {
                    let entry = &mut list.entries[i];
                    entry.next_announce =
                        entry.next_announce.min((row.sent + FLOOR).max(now + delay));
                    list.changed(i);
                    owner.poke.notify_one();
                }
            }
        }
    }

    fn announce_text(&self, req: &Request) -> anyhow::Result<(String, usize)> {
        if req.wanted == 0 {
            return wire::encode(req, &[]);
        }
        let owner = req
            .owner
            .upgrade()
            .context(super::AnnounceEnd::TorrentEnded)?;
        let endpoint = owner
            .status
            .0
            .protocols
            .rtc()
            .context(super::AnnounceEnd::NoEndpoint)?;
        // A queued announce has no reservation. Other setups can consume
        // the last slot during the upgrade or while we wait for a send turn.
        let wanted = req
            .wanted
            .min(endpoint.ready()?)
            .min(owner.stats.peers_wanted());
        if wanted == 0 {
            return wire::encode(req, &[]);
        }
        let offers = {
            let list = owner.list.lock();
            let active = owner.status.0.signalling.active.lock();
            anyhow::ensure!(
                list.announcing && active.permits(&self.socket.key),
                super::AnnounceEnd::RegistrationEnded
            );
            endpoint.offers(req.hash, &self.socket.key.url, wanted)?
        };
        let encoded = wire::encode(req, &offers);
        let used = encoded.as_ref().map_or(0, |(_, used)| *used);
        for unused in &offers[used..] {
            endpoint
                .trackers()
                .discard(req.hash, &self.socket.key.url, unused.id);
        }
        encoded
    }

    async fn send(&mut self, req: Request, stream: &mut upgrade::Stream) -> anyhow::Result<bool> {
        let now = Instant::now();
        let hash = req.hash;
        let stop = req.event == Some(TrackerRequestEvent::Stopped);
        // A stop can overtake a queued periodic announce. Never let that
        // stale request recreate the registration or remove its successor.
        if !self.socket.members.lock().contains(&hash) {
            if req.departure.is_some() {
                let _ = req.reply.send(Ok(Reply::default()));
            }
            return Ok(false);
        }
        if let Some(exit) = &req.departure {
            // Keep reading replies and servicing the other hashes while this
            // hash waits. The departing owner can already have dropped its
            // original reply receiver.
            if let Some(row) = self.rows.get_mut(&hash) {
                if row.pending.is_some() {
                    row.departure = Some(req);
                    return Ok(false);
                }
                if row.started {
                    exit.started
                        .store(true, std::sync::atomic::Ordering::Release);
                }
            }
            if !exit.started.load(std::sync::atomic::Ordering::Acquire) {
                let last = self.remove(hash);
                let _ = req.reply.send(Ok(Reply::default()));
                return Ok(last);
            }
        }
        if req.reply.is_closed()
            || (!stop
                && req.owner.upgrade().is_none_or(|owner| {
                    let active = owner.list.lock().announcing;
                    !active || !Self::registered(&owner, &self.socket.key)
                }))
        {
            return Ok((stop || !self.rows.contains_key(&hash)) && self.remove(hash));
        }
        if let Some(row) = self.rows.get(&hash)
            && (row.peer != req.peer || (!stop && row.pending.is_some()))
        {
            // An ambiguous request cannot take down unrelated members.
            return Ok(false);
        }
        let Ok((text, used)) = self.announce_text(&req) else {
            // Nothing went on the wire. Keep an existing registration so
            // its next announce or stop still uses the same connection.
            return Ok(!self.rows.contains_key(&hash) && self.remove(hash));
        };
        let write =
            tokio::time::timeout(COMPLETION_TIMEOUT, stream.send(Message::Text(text.into())));
        if stop && let Some(owner) = req.owner.upgrade() {
            // A departure may have waited for a previous reply on this hash.
            // Revocation also cuts a blocked write by retiring its stream.
            tokio::select! {
                biased;
                () = owner.stopped.withheld.cancelled() => return Ok(true),
                result = write => result??,
            }
        } else {
            write.await??;
        }
        if used > 0
            && let Some(owner) = req.owner.upgrade()
            && let Some(rtc) = owner.status.0.protocols.rtc()
        {
            rtc.trackers().sent_offers(used);
        }
        if stop {
            let last = self.remove(hash);
            let _ = req.reply.send(Ok(Reply::default()));
            return Ok(last);
        }
        let row = self.rows.entry(hash).or_insert_with(|| Row {
            peer: req.peer,
            started: req.event != Some(TrackerRequestEvent::Started),
            event: req.event,
            departure: None,
            owner: req.owner.clone(),
            sent: now,
            pending: None,
        });
        row.sent = now;
        row.event = req.event;
        row.owner = req.owner;
        row.pending = Some(req.reply);
        Ok(false)
    }
    fn registered(owner: &TrackerComms, key: &Key) -> bool {
        owner.status.0.signalling.active.lock().permits(key)
    }

    fn deliver(&mut self, msg: wire::Incoming) -> Option<Request> {
        match msg {
            wire::Incoming::Reply(hash, reply) => {
                if let Some(row) = self.rows.get_mut(&hash)
                    && let Some(tx) = row.pending.take()
                {
                    if reply.is_ok() {
                        match row.event {
                            Some(TrackerRequestEvent::Started) => row.started = true,
                            Some(TrackerRequestEvent::Completed) => {
                                if let Some(owner) = row.owner.upgrade() {
                                    owner.identity.completion.sent();
                                }
                            }
                            Some(TrackerRequestEvent::Stopped | TrackerRequestEvent::Paused)
                            | None => {}
                        }
                    }
                    let _ = tx.send(reply);
                    return row.departure.take();
                }
            }
            wire::Incoming::Signal {
                hash,
                peer,
                offer_id,
                answer,
                sdp,
            } => {
                let row = self.rows.get_mut(&hash)?;
                if peer == row.peer {
                    return None;
                }
                let owner = row.owner.upgrade()?;
                let active = owner.list.lock().announcing;
                if !active || !Self::registered(&owner, &self.socket.key) {
                    return None;
                }
                let endpoint = owner.status.0.protocols.rtc()?;
                // An answer to no offer of this torrent still waiting on this
                // tracker is dropped before its description is read.
                if answer
                    && !endpoint
                        .trackers()
                        .answered(hash, &self.socket.key.url, offer_id)
                {
                    return None;
                }
                if !answer && self.answers.len() + self.preparing.len() >= MEMBERS {
                    self.counts.websocket(Ws::AnswerQueueFull);
                    return None;
                }
                if !answer {
                    let skipped = if !endpoint.permits(hash, peer) {
                        Some(Ws::OfferNoPermit)
                    } else if !endpoint.capacity().is_some_and(|room| room > 0) {
                        Some(Ws::OfferNoCapacity)
                    } else if !owner.stats.takes_offers() {
                        Some(Ws::OfferUnwanted)
                    } else {
                        None
                    };
                    if let Some(skipped) = skipped {
                        self.counts.websocket(skipped);
                        return None;
                    }
                }
                let Ok(description) = weaver_webrtc::sdp::Description::parse(&sdp, answer) else {
                    self.counts.websocket(Ws::InvalidSdp);
                    return None;
                };
                let signal = Remote {
                    peer,
                    id: offer_id,
                    description,
                };
                if answer {
                    endpoint.answered(hash, &self.socket.key.url, signal);
                } else {
                    // Answers are short lived and may spend the headroom
                    // protected from persistent sockets and offers.
                    let space = self.budget.reserve(Class::Signalling, OUTGOING)?;
                    let to = signal.peer;
                    let key = self.socket.key.clone();
                    self.preparing.push(
                        async move {
                            if !Self::registered(&owner, &key) {
                                return None;
                            }
                            let endpoint = owner.status.0.protocols.rtc()?;
                            let description =
                                endpoint.receive_offer(hash, &key.url, signal).await?;
                            Some(OutgoingAnswer {
                                hash,
                                to,
                                offer_id,
                                description,
                                _space: space,
                            })
                        }
                        .boxed(),
                    );
                }
            }
            wire::Incoming::Unassigned => self.counts.unassigned_refusal(),
        }
        None
    }
    fn next_answer(&mut self) -> Option<(String, Arc<TrackerComms>)> {
        // A row is installed only after our first announce was flushed.
        // Revalidate here since a stop can overtake the queued answer.
        while let Some(reply) = self.answers.pop_front() {
            let Some(row) = self.rows.get(&reply.hash) else {
                continue;
            };
            let Some(owner) = row.owner.upgrade() else {
                continue;
            };
            if row.departure.is_none()
                && owner.list.lock().announcing
                && Self::registered(&owner, &self.socket.key)
                && owner
                    .status
                    .0
                    .protocols
                    .rtc()
                    .is_some_and(|rtc| rtc.ready().is_ok())
                && let Some(text) = wire::answer(
                    reply.hash,
                    row.peer,
                    &reply,
                    owner.stats.get().announced_left(),
                )
            {
                return Some((text, owner));
            }
        }
        None
    }
    fn sweep(&mut self) -> bool {
        let mut gone = vec![];
        for (&hash, row) in &mut self.rows {
            let owner = row.owner.upgrade();
            // A departing hash has its own deadline and may still be owed
            // the reply to an announce the old run no longer drives.
            if row.departure.is_some()
                || owner
                    .as_ref()
                    .is_some_and(|owner| owner.status.0.signalling.active.lock().disabled.is_some())
            {
                continue;
            }
            // Retired hashes cannot rejoin this stream, so a delayed reply
            // cannot be mistaken for the next run's acknowledgement.
            if self.socket.retired.lock().contains(&hash)
                || row.pending.as_ref().is_some_and(oneshot::Sender::is_closed)
                || owner.is_none_or(|owner| !Self::registered(&owner, &self.socket.key))
            {
                gone.push(hash)
            }
        }
        gone.into_iter().any(|hash| self.remove(hash))
    }
    async fn run(&mut self) -> anyhow::Result<Ended> {
        // Admit reads and writes together before upgrading. Concurrent opens
        // cannot share a frame allowance, even across cancelled partial reads.
        // Even the last socket must leave room to make offers (which in
        // turn reserve SOCKET_SPACE) and answer an incoming offer.
        let _space = self
            .budget
            .reserve_with_headroom(Class::Signalling, SOCKET_SPACE, SOCKET_SPACE + OUTGOING)
            .ok_or(CloseReason::Budget)?;
        self.counts.websocket(Ws::Dial);
        let (mut stream, _client) =
            tokio::time::timeout(COMPLETION_TIMEOUT, self.route.connect(&self.socket.key))
                .await?
                .map_err(|error| {
                    if error.is::<CloseReason>() || error.is::<reqwest::Error>() {
                        CloseReason::from_error(&error)
                    } else {
                        CloseReason::Reach
                    }
                })?;
        self.counts.websocket(Ws::Open);
        self.opened = Some(Instant::now());
        let tracker = redacted_tracker_url(self.socket.key.url.as_str());
        weaver_log_throttle::debug_throttled!(
            every = std::time::Duration::from_secs(60),
            per = tracker,
            %tracker,
            "WebSocket tracker connection open"
        );
        let mut send_at = Instant::now();
        let mut ping = send_at + FLOOR;
        let mut awaiting_pong = false;
        let mut sweep = send_at + COMPLETION_TIMEOUT;
        let mut read_at = send_at;
        let mut bad = 0;
        let mut prefer_answer = true;
        let ended = loop {
            tokio::select! {
                biased;
                Some(req) = self.urgent.recv() => {
                    if self.send(req, &mut stream).await? { break Ended::Orderly }
                }
                _ = self.socket.reap.notified() => {
                    if self.sweep() { break Ended::Orderly }
                }
                _ = tokio::time::sleep_until(sweep) => {
                    if self.sweep() { break Ended::Orderly }
                    sweep = Instant::now() + COMPLETION_TIMEOUT;
                }
                _ = tokio::time::sleep_until(ping) => {
                    if awaiting_pong {
                        self.counts.websocket(Ws::Silent);
                        return Err(CloseReason::Timeout.into());
                    }
                    let write = stream.send(Message::Ping(Default::default()));
                    tokio::time::timeout(COMPLETION_TIMEOUT, write).await??;
                    self.counts.websocket(Ws::Ping);
                    awaiting_pong = true;
                    ping = Instant::now() + COMPLETION_TIMEOUT;
                }
                _ = tokio::time::sleep_until(send_at),
                    if !self.answers.is_empty() && (prefer_answer || self.regular.is_empty()) => {
                    if let Some((text, owner)) = self.next_answer() {
                        let write = stream.send(Message::Text(text.into()));
                        tokio::time::timeout(COMPLETION_TIMEOUT, write).await??;
                        send_at = Instant::now() + SEND_INTERVAL;
                        if let Some(rtc) = owner.status.0.protocols.rtc() {
                            rtc.trackers().sent_answer();
                        }
                        prefer_answer = false;
                    }
                }
                Some(answer) = self.preparing.next(), if !self.preparing.is_empty() => {
                    if let Some(answer) = answer {
                        self.answers.push_back(answer);
                    }
                }
                Some(req) = async {
                    if send_at > Instant::now() { tokio::time::sleep_until(send_at).await }
                    self.regular.recv().await
                } => {
                    if self.send(req, &mut stream).await? { break Ended::Orderly }
                    prefer_answer = true;
                    send_at = Instant::now() + SEND_INTERVAL;
                }
                packet = async {
                    if read_at > Instant::now() { tokio::time::sleep_until(read_at).await }
                    stream.next().await
                } => {
                    let Some(packet) = packet else { self.counts.websocket(Ws::Closed); break Ended::ByTracker };
                    awaiting_pong = false;
                    ping = Instant::now() + FLOOR;
                    read_at = Instant::now() + Duration::from_millis(10);
                    let msg = match packet.inspect_err(|error| {
                        use tokio_tungstenite::tungstenite::Error;
                        if matches!(error, Error::Capacity(_) | Error::Utf8(_)) {
                            self.counts.unreadable_message();
                        }
                    })? {
                        Message::Text(text) => wire::decode(&text),
                        Message::Binary(data) => std::str::from_utf8(&data).ok().and_then(wire::decode),
                        Message::Ping(_) => {
                            tokio::time::timeout(COMPLETION_TIMEOUT, stream.flush()).await??;
                            continue
                        }
                        Message::Close(_) => { self.counts.websocket(Ws::Closed); break Ended::ByTracker },
                        _ => continue,
                    };
                    if let Some(msg) = msg {
                        bad = 0;
                        if let Some(stop) = self.deliver(msg)
                            && self.send(stop, &mut stream).await? { break Ended::Orderly }
                    } else {
                        self.counts.unreadable_message();
                        bad += 1;
                        if bad >= 10 { return Err(CloseReason::Unreadable.into()) }
                    }
                }
            }
        };
        Ok(ended)
    }
}
