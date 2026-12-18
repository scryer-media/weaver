// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Streaming for one destination and route generation. The address driver
//! supplies authenticated session input, drains output and arms the next
//! deadline. Application reads and writes wake it without a per-stream task.

use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    io::ErrorKind,
    sync::Arc,
    time::{Duration, Instant, UNIX_EPOCH},
};

use bytes::Bytes;
use tokio::sync::Notify;
use weaver_i2p_proto::streaming::{self as wire, Local, MTU, Packet, Verifier};
use zeroize::Zeroizing;

use crate::{
    DestHash, Env, Generation, Stream,
    budget::{Budget, Charge, Class},
    tcp::worker::Workers,
};

mod pacing;
mod pipe;
#[cfg(test)]
mod tests;
mod window;

pub(crate) use pacing::Path;
use pipe::{Mail, Ready};
use window::{Receive, SendWindow, WINDOW};

const ACK_DELAY: Duration = Duration::from_millis(50);
const BACKLOG_AGE: Duration = Duration::from_secs(10);
const MAX_REJECTIONS: usize = 16;
const PER_PEER: usize = 32;
const IDLE: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Packet(#[from] wire::Error),
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error("stream limit reached")]
    Full,
    #[error("stream verification unavailable")]
    Worker,
    #[error("destination closed")]
    Closed,
    #[error("listener already open")]
    Listening,
    #[error("unknown stream")]
    Unknown,
    #[error("stream peer mismatch")]
    Peer,
    #[error("invalid stream sequence")]
    Sequence,
    #[error("stream retransmissions exhausted")]
    Timeout,
    #[error("invalid clock")]
    Clock,
}

type Result<T> = std::result::Result<T, Error>;

/// Payload of an I2NP Data message, including its four-byte length.
#[derive(Clone)]
pub struct Outbound {
    pub peer: DestHash,
    pub data: Bytes,
    _charge: Arc<Charge>,
}

/// A packet verified while decrypting its garlic message. Signatures that
/// need a previously negotiated key take the normal path.
pub(crate) struct Decoded {
    received: wire::Received,
    from: u16,
    to: u16,
}

impl Decoded {
    pub(crate) fn standalone(
        data: &[u8],
        peer: DestHash,
        local: DestHash,
        now: u32,
    ) -> Option<Self> {
        let frame = wire::decode(data).ok()?;
        let (from, to) = (frame.from_port, frame.to_port);
        let received = frame.verify(peer, local, None, u64::from(now)).ok()?;
        Some(Self { received, from, to })
    }
}

struct Flow {
    id: u32,
    peer: DestHash,
    remote: u32,
    from: u16,
    to: u16,
    verifier: Verifier,
    mail: Arc<Mail>,
    tx: SendWindow,
    lane: pacing::Lane,
    rx: Receive,
    ack: Option<Instant>,
    unacked: u8,
    choked: bool,
    timer: Option<u32>,
    backlog: Option<(Instant, u32)>,
    linger: Option<Instant>,
    idle: Instant,
    _charge: Charge,
}

struct Reply {
    peer: DestHash,
    from: u16,
    to: u16,
    remote: u32,
}

pub struct Streams {
    local: Arc<Local>,
    budget: Budget,
    workers: Arc<Workers>,
    generation: Generation,
    limit: usize,
    listener: Option<u16>,
    flows: HashMap<u32, Flow>,
    per_peer: HashMap<DestHash, usize>,
    unreported: HashSet<u32>,
    completed: VecDeque<u32>,
    incoming: HashMap<(DestHash, u32), u32>,
    backlog: BTreeSet<(Instant, u32)>,
    timers: crate::timers::Timers<Instant, u32>,
    ready: Arc<Ready>,
    rejects: VecDeque<Reply>,
    pacing: pacing::Pacing,
    meter_charge: Option<Charge>,
    revoked: bool,
    _charge: Charge,
}

impl Streams {
    pub fn new(
        local: Bytes,
        signing_seed: Zeroizing<[u8; 32]>,
        budget: Budget,
        workers: Arc<Workers>,
        generation: Generation,
        limit: usize,
    ) -> Result<Self> {
        if limit == 0 {
            return Err(Error::Full);
        }
        // Bound retained hash-table capacity and pending listener replies.
        let bytes = limit
            .checked_mul(1024)
            .and_then(|n| n.checked_add(8192 + wire::MAX_PACKET * 2))
            .ok_or(Error::Full)?;
        let charge = budget.charge(Class::Control, bytes)?;
        Ok(Self {
            local: Arc::new(Local::new(local, &signing_seed)?),
            budget,
            workers,
            generation,
            limit,
            listener: None,
            flows: HashMap::new(),
            per_peer: HashMap::new(),
            unreported: HashSet::new(),
            completed: VecDeque::new(),
            incoming: HashMap::new(),
            backlog: BTreeSet::new(),
            timers: crate::timers::Timers::new(limit),
            ready: Arc::default(),
            rejects: VecDeque::new(),
            pacing: pacing::Pacing::default(),
            meter_charge: None,
            revoked: false,
            _charge: charge,
        })
    }

    pub fn ready(&self) -> Arc<Notify> {
        self.ready.notify.clone()
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.timers.first().map(|(at, _)| at)
    }

    fn active(&self) -> Result<()> {
        if self.revoked {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    pub fn listen(&mut self, port: u16) -> Result<()> {
        self.active()?;
        if self.listener.is_some() {
            return Err(Error::Listening);
        }
        self.listener = Some(port);
        Ok(())
    }

    pub fn close_listener(&mut self) {
        self.listener = None;
        while let Some((_, id)) = self.backlog.pop_first() {
            self.reject(id);
        }
    }

    pub(crate) fn awaiting_accept(&self) -> bool {
        !self.backlog.is_empty()
    }

    pub(crate) fn cancel_open(&mut self, id: u32) {
        if self.unreported.contains(&id) {
            self.remove(id, Some(ErrorKind::TimedOut));
        }
    }

    pub fn accept(&mut self) -> Option<(DestHash, Stream)> {
        let (_, id) = self.backlog.pop_first()?;
        let flow = self.flows.get_mut(&id)?;
        flow.backlog = None;
        self.ready.push(id);
        Some((flow.peer, flow.mail.handle()))
    }

    // The map retains its high-water capacity until the last stream
    // closes. Reserve two meters per stream, including bucket slack.
    fn reserve_meters(&mut self) -> Result<()> {
        if self.meter_charge.is_none() {
            self.meter_charge = Some(self.budget.charge(Class::Streams, self.limit * 1024)?);
        }
        Ok(())
    }

    pub fn open(
        &mut self,
        env: &mut impl Env,
        peer: Bytes,
        from_port: u16,
        to_port: u16,
    ) -> Result<(u32, Stream)> {
        self.active()?;
        if self.unreported.len() >= self.limit {
            return Err(Error::Full);
        }
        let verifier = Verifier::destination(&peer)?;
        let flow = self.allocate(env, verifier, from_port, to_port)?;
        self.reserve_meters()?;
        let id = flow.id;
        let handle = flow.mail.handle();
        self.unreported.insert(id);
        *self.per_peer.entry(flow.peer).or_default() += 1;
        self.flows.insert(id, flow);
        self.ready.push(id);
        Ok((id, handle))
    }

    /// Each outgoing open reserves a completion slot until the driver
    /// consumes the result. Query is_established for the current outcome.
    pub fn completed(&mut self) -> Option<u32> {
        let id = self.completed.pop_front()?;
        self.unreported.remove(&id);
        Some(id)
    }

    pub fn is_established(&self, id: u32) -> Result<bool> {
        self.active()?;
        Ok(self.flows.get(&id).ok_or(Error::Unknown)?.remote != 0)
    }

    fn allocate(&self, env: &mut impl Env, verifier: Verifier, from: u16, to: u16) -> Result<Flow> {
        if self.flows.len() >= self.limit
            || self.per_peer.get(&verifier.hash()).copied().unwrap_or(0) >= PER_PEER
        {
            return Err(Error::Full);
        }
        let id = (0..16)
            .find_map(|_| {
                let mut bytes = [0; 4];
                env.fill(&mut bytes);
                let id = u32::from_be_bytes(bytes);
                (id != 0 && !self.flows.contains_key(&id) && !self.unreported.contains(&id))
                    .then_some(id)
            })
            .ok_or(Error::Full)?;
        let charge = self
            .budget
            .charge(Class::Streams, WINDOW * 2 * size_of::<usize>() + 2048)?;
        let mail = Mail::new(id, self.budget.clone(), self.ready.clone())?;
        Ok(Flow {
            id,
            peer: verifier.hash(),
            remote: 0,
            from,
            to,
            verifier,
            mail,
            tx: SendWindow::new(),
            lane: pacing::Lane::default(),
            rx: Receive::new(),
            ack: None,
            unacked: 0,
            timer: None,
            backlog: None,
            linger: None,
            idle: env.now() + IDLE,
            choked: false,
            _charge: charge,
        })
    }

    /// Input is scoped by the ratchet session. A stream ID alone is never
    /// enough to inject data, acknowledge bytes or close a connection.
    pub async fn input(&mut self, env: &mut impl Env, peer: DestHash, data: Bytes) -> Result<()> {
        self.active()?;
        if data.len() > wire::MAX_DATA {
            return Err(wire::Error::Size.into());
        }
        // ACK processing must still release outstanding sends when all
        // stream bytes are committed. Only retained data uses that pool.
        // One frame of decoding scratch is charged at construction.
        let frame = self
            .workers
            .run_wait(self.generation, 96 * 1024, move || Ok(wire::decode(&data)))
            .await
            .map_err(|_| Error::Worker)?
            .value?;
        let (from, to) = (frame.from_port, frame.to_port);
        let known = self
            .identify(peer, frame.send_id(), frame.receive_id(), from, to)?
            .map(|id| self.flows[&id].verifier.clone());
        let local = self.local.hash();
        let seconds = env
            .wall()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Clock)?
            .as_secs();
        let received = self
            .workers
            .run_wait(self.generation, 16384, move || {
                Ok(frame.verify(peer, local, known.as_ref(), seconds))
            })
            .await
            .map_err(|_| Error::Worker)?
            .value?;
        self.decoded(env, peer, Decoded { received, from, to })
    }

    fn identify(
        &self,
        peer: DestHash,
        send: u32,
        remote: u32,
        from: u16,
        to: u16,
    ) -> Result<Option<u32>> {
        let id = match send {
            0 => self.incoming.get(&(peer, remote)).copied(),
            id => Some(id),
        };
        if let Some(id) = id {
            let flow = self.flows.get(&id).ok_or(Error::Unknown)?;
            if flow.peer != peer
                || flow.from != to
                || flow.to != from
                || (flow.remote != 0 && flow.remote != remote && remote != 0)
            {
                return Err(Error::Peer);
            }
        }
        Ok(id)
    }

    pub(crate) fn decoded(
        &mut self,
        env: &mut impl Env,
        peer: DestHash,
        decoded: Decoded,
    ) -> Result<()> {
        self.active()?;
        let Decoded { received, from, to } = decoded;
        let packet = received.packet;
        let remote = packet.receive_id;
        let id = self.identify(peer, packet.send_id, remote, from, to)?;
        let now = env.now();
        if let Some(id) = id {
            if packet.reset {
                self.remove(id, Some(ErrorKind::ConnectionReset));
                return Ok(());
            }
            let flow = self.flows.get_mut(&id).unwrap();
            if remote == 0 || (flow.remote == 0 && !packet.syn) {
                return Err(Error::Peer);
            }
            let opening = flow.remote == 0;
            if opening {
                if flow.tx.next == 0 {
                    return Err(Error::Sequence);
                }
                flow.verifier = received.signer.ok_or(Error::Peer)?;
            }
            let before = flow.tx.delivered;
            flow.input(packet, now, &self.budget)?;
            self.pacing
                .ack(&mut flow.lane, now, flow.tx.delivered - before);
            flow.idle = now + IDLE;
            if opening {
                self.completed.push_back(id);
            }
            self.ready.push(id);
        } else {
            if !packet.syn {
                return Err(Error::Unknown);
            }
            if self.listener.is_none_or(|port| port != 0 && port != to)
                || self.flows.len() >= self.limit
                || self.incoming.len() >= self.limit.div_ceil(2)
                || self.per_peer.get(&peer).copied().unwrap_or(0) >= PER_PEER / 2
            {
                self.queue_reset(Reply {
                    peer,
                    from: to,
                    to: from,
                    remote,
                });
                return Ok(());
            }
            let mut flow = self.allocate(env, received.signer.ok_or(Error::Peer)?, to, from)?;
            flow.input(packet, now, &self.budget)?;
            self.reserve_meters()?;
            let id = flow.id;
            flow.backlog = Some((now, id));
            self.backlog.insert((now, id));
            self.incoming.insert((peer, remote), id);
            *self.per_peer.entry(peer).or_default() += 1;
            self.flows.insert(id, flow);
            self.ready.push(id);
        }
        Ok(())
    }

    fn queue_reset(&mut self, reply: Reply) {
        if self.rejects.len() < MAX_REJECTIONS {
            self.rejects.push_back(reply);
            self.ready.notify.notify_one();
        }
    }

    fn reject(&mut self, id: u32) {
        if let Some(flow) = self.flows.get(&id) {
            self.queue_reset(Reply {
                peer: flow.peer,
                from: flow.from,
                to: flow.to,
                remote: flow.remote,
            });
        }
        self.remove(id, Some(ErrorKind::ConnectionAborted));
    }

    fn remove(&mut self, id: u32, error: Option<ErrorKind>) {
        if let Some(mut flow) = self.flows.remove(&id) {
            self.pacing.release(&mut flow.lane);
            if self.flows.is_empty() {
                self.pacing = pacing::Pacing::default();
                self.meter_charge = None;
            }
            let count = self.per_peer.get_mut(&flow.peer).unwrap();
            *count -= 1;
            if *count == 0 {
                self.per_peer.remove(&flow.peer);
            }
            if flow.remote == 0 {
                self.completed.push_back(id);
                self.ready.notify.notify_one();
            }
            self.timers.release(flow.timer);
            if let Some(key) = flow.backlog {
                self.backlog.remove(&key);
            }
            if self.incoming.get(&(flow.peer, flow.remote)) == Some(&id) {
                self.incoming.remove(&(flow.peer, flow.remote));
            }
            flow.mail.retire(error);
        }
    }

    /// Drain until None before waiting for ready() or next_deadline().
    pub async fn output(&mut self, env: &impl Env) -> Result<Option<Outbound>> {
        self.output_observed(env, |_| {}).await
    }

    pub(crate) async fn output_observed(
        &mut self,
        env: &impl Env,
        on_resend: impl FnOnce(usize),
    ) -> Result<Option<Outbound>> {
        Ok(self
            .output_routed(env, on_resend, &[], 0, |_| &[])
            .await?
            .map(|(item, _)| item))
    }

    pub(crate) async fn output_routed<'a>(
        &mut self,
        env: &impl Env,
        on_resend: impl FnOnce(usize),
        outbound: &[crate::tunnels::TunnelId],
        wall: u32,
        leases: impl Fn(DestHash) -> &'a [weaver_i2p_proto::lease::Lease],
    ) -> Result<Option<(Outbound, Option<Path>)>> {
        self.active()?;
        let now = env.now();
        while let Some(id) = self.timers.fire(now) {
            self.ready.push(id);
        }
        while let Some(id) = self.ready.pop() {
            let Some(flow) = self.flows.get_mut(&id) else {
                continue;
            };
            if flow.backlog.is_some_and(|(at, _)| now >= at + BACKLOG_AGE) {
                self.reject(id);
                continue;
            }
            if flow.linger.is_some_and(|at| now >= at) {
                self.remove(id, None);
                continue;
            }
            if now >= flow.idle {
                self.remove(id, Some(ErrorKind::TimedOut));
                continue;
            }
            if flow.mail.lock().dropped && flow.remote == 0 {
                self.remove(id, Some(ErrorKind::ConnectionAborted));
                continue;
            }
            let mut repair = flow.tx.repair(now);
            let mut probe = false;
            if matches!(repair, Some((_, _, false)))
                && flow.lane.coalesce_until.is_some_and(|at| now < at)
                && flow.tx.can_probe(now)
                && !flow.rx.has_gaps()
                && flow.queued_data_size().is_some()
            {
                probe = true;
                repair = None;
            }
            let size = repair.map(|(bytes, ..)| bytes).or_else(|| {
                if flow.remote == 0 || !flow.tx.room(now) {
                    return None;
                }
                flow.queued_data_size()
            });
            let admitted = if let Some(bytes) = size {
                let old = flow.lane.path;
                self.pacing
                    .select(&mut flow.lane, outbound, leases(flow.peer), wall, id, now);
                if old.map(|p| (p.via, p.lease.gateway, p.lease.tunnel))
                    != flow
                        .lane
                        .path
                        .map(|p| (p.via, p.lease.gateway, p.lease.tunnel))
                {
                    flow.tx.path_start = flow.tx.next;
                }
                self.pacing.admit(
                    &mut flow.lane,
                    now,
                    bytes,
                    repair.map(|(_, sent, gap)| (sent, gap)),
                )
            } else {
                flow.lane.reserved = None;
                true
            };
            let path = flow.lane.path;
            let resend = if admitted && !probe {
                flow.tx.retransmit(now)
            } else {
                Ok(None)
            };
            match resend {
                Err(Error::Timeout) => {
                    self.remove(id, Some(ErrorKind::TimedOut));
                    self.ready.notify.notify_one();
                    continue;
                }
                Ok(Some(message)) => {
                    flow.lane.reserved = None;
                    on_resend(message.data.len());
                    self.ready.push(id);
                    return Ok(Some((message, path)));
                }
                Err(error) => return Err(error),
                Ok(None) => {}
            }
            let Ok(out) = flow.prepare(now, admitted && size.is_some()) else {
                self.remove(id, Some(ErrorKind::InvalidData));
                continue;
            };
            let Some(out) = out else {
                self.timers.cancel(flow.timer);
                if let Some(at) = flow.due(now) {
                    self.timers.set(&mut flow.timer, at, id);
                }
                continue;
            };
            // Reschedule before awaiting signatures. If cancelled, the
            // original data and sequence number still belong to the stream.
            self.ready.push(id);
            let signed = out.packet.syn || out.packet.close;
            let close = out.packet.close;
            let kind = out.kind;
            if matches!(kind, Kind::Data) {
                if probe {
                    flow.tx.probed(now);
                }
                flow.lane.reserved = None;
            }
            let peer = flow.peer;
            let (from, to) = (flow.from, flow.to);
            let rto = flow.tx.rto.as_secs() as u8;
            let message = if signed {
                self.signed(peer, from, to, out.packet, rto).await
            } else {
                let charge = match out.charge {
                    Some(charge) => charge,
                    None => Arc::new(self.budget.wait(Class::Control, 1280).await?),
                };
                self.local
                    .encode(&out.packet, peer, from, to, rto)
                    .map(|data| Outbound {
                        peer,
                        data,
                        _charge: charge,
                    })
                    .map_err(Error::Packet)
            };
            let Ok(message) = message else {
                self.remove(id, Some(ErrorKind::InvalidData));
                continue;
            };
            self.flows
                .get_mut(&id)
                .unwrap()
                .commit(kind, message.clone(), now, close);
            return Ok(Some((message, path)));
        }
        while let Some(reply) = self.rejects.front() {
            let packet = Packet {
                send_id: reply.remote,
                reset: true,
                ack: Some(0),
                ..Packet::default()
            };
            let message = self
                .signed(reply.peer, reply.from, reply.to, packet, 0)
                .await;
            self.rejects.pop_front();
            if let Ok(message) = message {
                return Ok(Some((message, None)));
            }
        }
        Ok(None)
    }

    async fn signed(
        &self,
        peer: DestHash,
        from: u16,
        to: u16,
        packet: Packet,
        rto: u8,
    ) -> Result<Outbound> {
        let local = self.local.clone();
        let data = self
            .workers
            .run_wait(self.generation, 8192, move || {
                Ok(local.encode(&packet, peer, from, to, rto))
            })
            .await
            .map_err(|_| Error::Worker)?
            .value?;
        let charge = Arc::new(self.budget.wait(Class::Control, 1024).await?);
        Ok(Outbound {
            peer,
            data,
            _charge: charge,
        })
    }

    /// Called by the owning address before its route generation changes.
    pub fn revoke(&mut self) {
        self.revoked = true;
        self.listener = None;
        self.rejects.clear();
        self.pacing = pacing::Pacing::default();
        self.meter_charge = None;
        for (_, flow) in self.flows.drain() {
            self.timers.release(flow.timer);
            if flow.remote == 0 {
                self.completed.push_back(flow.id);
            }
            flow.mail.retire(Some(ErrorKind::ConnectionAborted));
        }
        self.backlog.clear();
        self.incoming.clear();
        self.per_peer.clear();
        self.ready.notify.notify_one();
    }
}

impl Drop for Streams {
    fn drop(&mut self) {
        self.revoke();
    }
}

enum Kind {
    Control,
    Data,
    Ack,
}

struct Prepared {
    packet: Packet,
    kind: Kind,
    charge: Option<Arc<Charge>>,
}

impl Flow {
    fn queued_data_size(&self) -> Option<usize> {
        // Match the encoded size used for repairs and ACK credit without
        // building a packet before admission. Data uses a stored block
        // (27 bytes including the length prefix), a 22-byte Streaming
        // header and at most one two-byte delay option. NACKs go alone.
        let payload = self.mail.lock().outgoing.front()?.bytes.len();
        let delay = if self.rx.blocked || self.choked { 2 } else { 0 };
        Some(payload + 27 + 22 + delay)
    }

    fn input(&mut self, packet: Packet, now: Instant, budget: &Budget) -> Result<()> {
        if packet.ack.is_some_and(|through| through >= self.tx.next) {
            return Err(Error::Sequence);
        }
        if packet.seq == 0 && !packet.syn {
            return self.tx.acknowledge(&packet, now);
        }
        let new = self.remote == 0;
        let remote = packet.receive_id;
        let mtu = usize::from(packet.mtu.unwrap_or(1730)).min(MTU);
        let requested = packet.delay == Some(0);
        // Retain the reply before releasing the SYN it acknowledges.
        let immediate = self.rx.insert(&packet, budget)?;
        self.tx.acknowledge(&packet, now)?;
        if new {
            self.remote = remote;
            let mut app = self.mail.lock();
            app.mtu = mtu;
            let writer = app.writer.take();
            drop(app);
            if let Some(waker) = writer {
                waker.wake();
            }
        }
        self.rx.deliver(&self.mail);
        // A standalone ACK uses a whole cell on the same path as data.
        // During recovery, combine in-order ACKs within the original
        // delay bound. Never postpone the first deadline or a gap report.
        self.unacked = self.unacked.saturating_add(1);
        let (batch, delay) = if self.lane.coalesce_until.is_some_and(|until| now < until) {
            (4, self.tx.ack_delay())
        } else {
            (2, ACK_DELAY)
        };
        self.ack = Some(
            if requested || immediate || self.unacked >= batch || self.rx.blocked {
                now
            } else {
                self.ack.unwrap_or(now + delay)
            },
        );
        Ok(())
    }

    fn prepare(&mut self, now: Instant, admitted: bool) -> Result<Option<Prepared>> {
        if self.rx.deliver(&self.mail) {
            self.ack = Some(now);
        }
        let app = self.mail.lock();
        if (self.rx.closed || app.dropped)
            && self.tx.finished
            && self.tx.empty()
            && self.linger.is_none()
        {
            self.linger = Some(now + self.tx.rto * 2);
        }
        let mut packet = Packet {
            send_id: self.remote,
            receive_id: self.id,
            seq: self.tx.next,
            ..Packet::default()
        };
        let (kind, charge) = if self.tx.next == 0 {
            packet.syn = true;
            packet.mtu = Some(MTU as u16);
            (Kind::Control, None)
        } else if self.rx.has_gaps() && self.ack.is_some_and(|at| at <= now) {
            // A full reverse-direction packet would omit the selective ACK.
            packet.seq = 0;
            (Kind::Ack, None)
        } else if admitted && self.remote != 0 && self.tx.room(now) && !app.outgoing.is_empty() {
            let chunk = app.outgoing.front().unwrap();
            packet.payload = chunk.bytes.clone();
            (Kind::Data, Some(chunk.charge.clone()))
        } else if self.remote != 0
            && self.tx.room(now)
            && self.tx.empty()
            && app.outgoing.is_empty()
            && (app.shutdown || app.dropped)
        {
            packet.close = true;
            (Kind::Control, None)
        } else if self.ack.is_some_and(|at| at <= now) {
            packet.seq = 0;
            (Kind::Ack, None)
        } else {
            return Ok(None);
        };
        if packet.seq == u32::MAX {
            return Err(Error::Sequence);
        }
        let selective = matches!(kind, Kind::Ack);
        (packet.ack, packet.nacks) = self.rx.ack(selective);
        if self.rx.blocked {
            packet.delay = Some(61_000);
        } else if self.choked {
            packet.delay = Some(0);
        }
        Ok(Some(Prepared {
            packet,
            kind,
            charge,
        }))
    }

    fn commit(&mut self, kind: Kind, message: Outbound, now: Instant, close: bool) {
        self.ack = None;
        self.unacked = 0;
        self.choked = self.rx.blocked;
        if matches!(kind, Kind::Ack) {
            return;
        }
        self.idle = now + IDLE;
        self.tx.remember(message, now, close);
        let mut app = self.mail.lock();
        if matches!(kind, Kind::Data) {
            app.outgoing.pop_front();
        }
        if close {
            app.fin_sent = true;
        }
        let writer = app.writer.take();
        drop(app);
        if let Some(writer) = writer {
            writer.wake();
        }
    }

    fn due(&self, now: Instant) -> Option<Instant> {
        [
            self.lane.reserved.or_else(|| self.tx.deadline(now)),
            self.ack,
            self.backlog.map(|(at, _)| at + BACKLOG_AGE),
            self.linger,
            Some(self.idle),
        ]
        .into_iter()
        .flatten()
        .min()
    }
}
