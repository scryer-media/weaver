// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Drain ready streams, encode admitted packets and service rejected opens.
use super::*;
use flow::Expiry;
use scheduler::Decision;

impl Streams {
    /// Route-less loopback acknowledges local dispatch synchronously.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn output(&mut self, env: &impl Env) -> Result<Option<Outbound>> {
        self.output_observed(env, |_| {}).await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn output_observed(
        &mut self,
        env: &impl Env,
        on_resend: impl FnOnce(usize),
    ) -> Result<Option<Outbound>> {
        Ok(self
            .output_inner(env, on_resend, |_| None)
            .await?
            .map(|(item, _)| item))
    }

    #[cfg(test)]
    pub(crate) async fn output_routed<'a>(
        &mut self,
        env: &impl Env,
        on_resend: impl FnOnce(usize),
        outbound: &[crate::tunnels::TunnelId],
        grants: &[(crate::tunnels::TunnelId, u64)],
        wall: u32,
        leases: impl Fn(DestHash) -> &'a [weaver_i2p_proto::lease::Lease],
    ) -> Result<Option<(Outbound, Option<Dispatch>)>> {
        self.output_on(env, on_resend, outbound, grants, wall, |peer| {
            Remote::Leases(leases(peer))
        })
        .await
    }

    pub(crate) async fn output_on<'a>(
        &mut self,
        env: &impl Env,
        on_resend: impl FnOnce(usize),
        outbound: &[crate::tunnels::TunnelId],
        grants: &[(crate::tunnels::TunnelId, u64)],
        wall: u32,
        remote: impl Fn(DestHash) -> Remote<'a>,
    ) -> Result<Option<(Outbound, Option<Dispatch>)>> {
        self.output_inner(env, on_resend, |peer| {
            let (remote, opening) = match remote(peer) {
                Remote::Leases(leases) => (leases, false),
                Remote::Opening => (&[][..], true),
            };
            Some(scheduler::Routes {
                local: outbound,
                grants,
                remote,
                opening,
                wall,
            })
        })
        .await
    }

    /// Drain until None before waiting for ready() or next_deadline().
    async fn output_inner<'a>(
        &mut self,
        env: &impl Env,
        on_resend: impl FnOnce(usize),
        routes: impl Fn(DestHash) -> Option<scheduler::Routes<'a>>,
    ) -> Result<Option<(Outbound, Option<Dispatch>)>> {
        let out = self.output_turn(env, on_resend, routes).await;
        self.report(env);
        out
    }

    async fn output_turn<'a>(
        &mut self,
        env: &impl Env,
        on_resend: impl FnOnce(usize),
        routes: impl Fn(DestHash) -> Option<scheduler::Routes<'a>>,
    ) -> Result<Option<(Outbound, Option<Dispatch>)>> {
        self.active()?;
        self.drain_receipts();
        let now = env.now();
        self.turn = Some(now);
        while let Some(id) = self.timers.fire(now) {
            self.ready.push(id);
        }

        while let Some(id) = self.scheduler.next(&self.ready) {
            let Some(flow) = self.flows.get_mut(&id) else {
                continue;
            };
            if let Some(expiry) = flow.expiry(now) {
                match expiry {
                    Expiry::Reject(cause) => self.reject(id, cause),
                    Expiry::Remove(end) => self.remove(id, end),
                }
                continue;
            }
            let decision = self
                .scheduler
                .decide(flow, &mut self.pacing, &routes, now, &self.ready);
            flow.report(&mut self.tally);
            match decision {
                Ok(Decision::Wait(at)) => {
                    self.timers.cancel(flow.timer);
                    if let Some(at) = at {
                        self.timers.set(&mut flow.timer, at, id);
                    }
                }
                Ok(Decision::Repeat(message, dispatch, repair)) => {
                    if repair {
                        on_resend(message.data.len());
                        // Before an answer the SYN is the only packet sent.
                        if flow.remote == 0 {
                            self.counts.stream(StreamEvent::SynResent);
                        }
                    }
                    self.ready.push(id);
                    return Ok(Some((message, dispatch)));
                }
                Ok(Decision::Fresh(out, dispatch)) => {
                    if let Some(message) = self.finish(id, out, now, dispatch.is_some()).await? {
                        return Ok(Some((message, dispatch)));
                    }
                }
                Err(Error::Timeout) => {
                    if flow.remote == 0 {
                        self.counts.stream(StreamEvent::OpenTimedOut);
                    }
                    self.remove(id, StreamEnd::TimedOut);
                    self.ready.notify.notify_one();
                }
                Err(
                    Error::Packet(_)
                    | Error::Budget(_)
                    | Error::Full
                    | Error::Held
                    | Error::Ended
                    | Error::Worker
                    | Error::Closed
                    | Error::Listening
                    | Error::Unknown
                    | Error::Peer
                    | Error::Sequence
                    | Error::Clock,
                ) => self.remove(id, StreamEnd::Invalid),
            }
        }
        Ok(self.next_reset().await.map(|message| (message, None)))
    }

    // Only the address owner creates packets. Clones share the same wire
    // bytes and can only make the slot count conservative. Never wait here
    // for memory that processing an incoming ACK would release.
    fn transient_charge(&self) -> Result<Arc<Charge>> {
        if let Some(transient) = &self.transient
            && Arc::strong_count(transient) <= TRANSIENT_SLOTS
        {
            return Ok(transient.clone());
        }
        Ok(Arc::new(self.budget.charge(Class::Control, ACK_BYTES)?))
    }

    async fn finish(
        &mut self,
        id: u32,
        out: Prepared,
        now: Instant,
        pending: bool,
    ) -> Result<Option<Outbound>> {
        let flow = &self.flows[&id];
        // Reschedule before awaiting signatures. If cancelled, the
        // original data and sequence number still belong to the stream.
        self.ready.push(id);
        let syn = out.packet.syn;
        let signed = syn || out.packet.close;
        // A SYN's payload is the first bytes, counted once: a SYN sent
        // again is the one the window kept.
        let payload = match out.kind {
            Kind::Data => out.packet.payload.len() as u64,
            Kind::Control if syn => out.packet.payload.len() as u64,
            Kind::Control | Kind::Ack => 0,
        };
        let choke = out.packet.delay.map(|delay| delay >= window::CHOKE_DELAY);
        let close = out.packet.close;
        let event = match out.kind {
            Kind::Control if out.packet.syn && flow.remote == 0 => Some(StreamEvent::Opened),
            Kind::Control => None,
            Kind::Data if out.packet.delay == Some(0) => Some(StreamEvent::AckRequested),
            Kind::Data => None,
            Kind::Ack => Some(StreamEvent::StandaloneAck),
        };
        let kind = out.kind;
        let peer = flow.peer;
        let (from, to) = (flow.from, flow.to);
        let rto = flow.tx.rto.as_secs() as u8;
        // Paced data takes its lane's path; the rest follows the stream's
        // ACK turn.
        let turn = flow.ack_turn;
        let message = if signed {
            self.signed(peer, from, to, out.packet, rto, flow.signed.clone())
                .await
        } else {
            let charge = match out.charge {
                Some(charge) => charge,
                None => self.transient_charge()?,
            };
            self.local
                .encode(&out.packet, peer, from, to, rto)
                .map(|data| Outbound {
                    peer,
                    data,
                    turn,
                    _charge: charge,
                })
                .map_err(Error::Packet)
        };
        let Ok(message) = message else {
            self.remove(id, StreamEnd::Invalid);
            return Ok(None);
        };
        let flow = self.flows.get_mut(&id).unwrap();
        if let Some(event) = event {
            self.counts.stream(event);
            if event == StreamEvent::Opened {
                flow.syn_at = Some(now);
            }
        }
        flow.sent_bytes += payload;
        if syn {
            flow.first = Bytes::new();
        }
        if let Some(choke) = choke
            && choke != flow.choke_said
        {
            flow.choke_said = choke;
            if choke {
                self.tally.signal(crate::events::StreamSignal::ChokeSent, 1);
            }
        }
        flow.commit(kind, message.clone(), now, close, pending);
        Ok(Some(message))
    }

    async fn next_reset(&mut self) -> Option<Outbound> {
        while let Some((reply, _)) = self.rejects.front() {
            let cause = reply.cause;
            let packet = Packet {
                send_id: reply.remote,
                receive_id: reply.local,
                reset: true,
                ack: Some(0),
                ..Packet::default()
            };
            let charge = self.transient_charge().ok()?;
            let message = self
                .signed(reply.peer, reply.from, reply.to, packet, 0, charge)
                .await;
            self.rejects.pop_front();
            super::shrink::trim(&mut self.rejects);
            self.release_slots();
            if let Ok(message) = message {
                self.counts.stream(StreamEvent::ResetSent);
                self.tally.reset_sent(cause);
                return Some(message);
            }
        }
        None
    }

    async fn signed(
        &self,
        peer: DestHash,
        from: u16,
        to: u16,
        packet: Packet,
        rto: u8,
        charge: Arc<Charge>,
    ) -> Result<Outbound> {
        let local = self.local.clone();
        let data = self
            .workers
            .run_wait(self.generation, 8192, move || {
                local.encode(&packet, peer, from, to, rto)
            })
            .await
            .map_err(|_| Error::Worker)?
            .value?;
        Ok(Outbound {
            peer,
            data,
            turn: 0,
            _charge: charge,
        })
    }
}
