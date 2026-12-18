// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One stream's receive state, packet preparation and send commit.
use super::*;

pub(super) enum Expiry {
    Reject,
    Remove(Option<ErrorKind>),
}

pub(super) enum Kind {
    Control,
    Data,
    Ack,
}

pub(super) struct Prepared {
    pub(super) packet: Packet,
    pub(super) kind: Kind,
    pub(super) charge: Option<Arc<Charge>>,
}

impl Drop for Flow {
    fn drop(&mut self) {
        // A handle shutdown still flushes its data and FIN. Only removal
        // of the stream invalidates all of its queued first transmissions.
        self.retired
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

impl Flow {
    pub(super) fn expiry(&self, now: Instant) -> Option<Expiry> {
        if self.backlog.is_some_and(|(at, _)| now >= at + BACKLOG_AGE) {
            Some(Expiry::Reject)
        } else if self.linger.is_some_and(|at| now >= at) {
            Some(Expiry::Remove(None))
        } else if now >= self.idle {
            Some(Expiry::Remove(Some(ErrorKind::TimedOut)))
        } else if self.remote == 0 && self.mail.lock().dropped {
            Some(Expiry::Remove(Some(ErrorKind::ConnectionAborted)))
        } else {
            None
        }
    }

    pub(super) fn queued_data_size(&self) -> Option<usize> {
        let payload = self.mail.lock().outgoing.front()?.bytes.len();
        Some(wire::data_size(payload, self.rx.blocked || self.choked))
    }

    pub(super) fn input(&mut self, packet: Packet, now: Instant, budget: &Budget) -> Result<()> {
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
        let immediate = if new {
            // Retain the reply before releasing the SYN it acknowledges.
            let immediate = self.rx.insert(&packet, budget)?;
            self.tx.acknowledge(&packet, now)?;
            self.remote = remote;
            let mut app = self.mail.lock();
            app.mtu = mtu;
            let writer = app.writer.take();
            drop(app);
            if let Some(waker) = writer {
                waker.wake();
            }
            immediate
        } else {
            // The piggyback ACK can free the very bytes needed to retain
            // the reverse payload. Only an admitted payload advances rx.
            self.tx.acknowledge(&packet, now)?;
            self.rx.insert(&packet, budget)?
        };
        self.rx.deliver(&self.mail);
        if !immediate || self.rx.closed || self.rx.blocked {
            // New in-order data shows progress. An old duplicate or
            // standalone ACK does not establish that a resume arrived.
            self.resume_at = None;
        }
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

    // Deliver before deciding what to reserve. Draining a previously
    // full receive queue can expose a gap and require a selective ACK.
    pub(super) fn refresh_receive(&mut self, now: Instant) {
        if self.rx.deliver(&self.mail) {
            self.ack = Some(now);
        }
    }

    pub(super) fn standalone_ack(&self, now: Instant) -> bool {
        self.resume_at.is_some_and(|at| at <= now)
            || self.rx.has_gaps() && self.ack.is_some_and(|at| at <= now)
    }

    pub(super) fn prepare(&mut self, now: Instant, admitted: bool) -> Result<Option<Prepared>> {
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
        } else if self.standalone_ack(now) {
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
            // Java recognizes a choke above 60 s. The exact value 61 s
            // also identifies a Java peer to i2pd and changes its limits.
            packet.delay = Some(60_001);
        } else if self.choked || self.resume_at.is_some_and(|at| at <= now) {
            packet.delay = Some(0);
        }
        Ok(Some(Prepared {
            packet,
            kind,
            charge,
        }))
    }

    pub(super) fn commit(
        &mut self,
        kind: Kind,
        message: Outbound,
        now: Instant,
        close: bool,
        pending: bool,
    ) {
        self.ack = None;
        self.unacked = 0;
        // A lost window update can silence the peer for the entire
        // choke interval. Repeat it once if no data follows.
        if self.choked && !self.rx.blocked && !self.rx.closed {
            self.resume_at = Some(
                now + self
                    .tx
                    .rto
                    .clamp(Duration::from_millis(500), Duration::from_secs(3)),
            );
        } else if self.rx.blocked || self.resume_at.is_some_and(|at| at <= now) {
            self.resume_at = None;
        }
        self.choked = self.rx.blocked;
        if matches!(kind, Kind::Ack) {
            return;
        }
        self.idle = now + IDLE;
        if pending {
            self.tx.remember_pending(message, close);
        } else {
            self.tx.remember(message, now, close);
        }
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

    pub(super) fn due(&self, tx: Option<Instant>) -> Option<Instant> {
        [
            tx,
            self.ack,
            self.resume_at,
            self.backlog.map(|(at, _)| at + BACKLOG_AGE),
            self.linger,
            Some(self.idle),
        ]
        .into_iter()
        .flatten()
        .min()
    }
}
