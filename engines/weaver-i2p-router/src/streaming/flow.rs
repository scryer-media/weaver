// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One stream's receive state, packet preparation and send commit.
use super::*;

/// How long a selective ACK waits before it is repeated, doubling once.
pub(super) const GAP_REPEAT: Duration = Duration::from_millis(500);

/// How long an open stream with nothing to send may hear nothing before
/// it asks the peer for an ACK: Java's inactivity timeout
/// (ConnectionOptions.java:143-144). A sender that gave up sends no
/// RESET from i2pd (Streaming.cpp:1429-1443), and from Java only after
/// it was sent data (Connection.java:786), so a reader would otherwise
/// wait for `IDLE`.
pub(super) const QUIET: Duration = Duration::from_secs(90);

/// The packets that state an unchoke. Java leaves a choke only on a packet
/// whose delay is below 60 s (ConnectionPacketHandler.java:139-148) and
/// states its own unchoke on its next seven packets, ACKs included
/// (`UNCHOKES_TO_SEND`, Connection.java:118, 403-423, 1101-1110). A choked
/// Java sender sends nothing new (Connection.java:244-247), only resends,
/// so neither data nor time shows that the statement arrived.
const UNCHOKES: u8 = 7;

pub(super) enum Expiry {
    Reject(crate::events::ResetCause),
    Remove(StreamEnd),
}

pub(super) enum Kind {
    Control,
    Data,
    Ack,
}

impl Kind {
    pub(super) fn is_data(&self) -> bool {
        match self {
            Self::Data => true,
            Self::Control | Self::Ack => false,
        }
    }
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
        if let Some(limits) = &mut self.limits {
            limits.end(self.tx.limits_view(limits.last()));
        }
    }
}

impl Flow {
    /// Note what holds the next send. Returns the span of the limit this
    /// one ends.
    pub(super) fn limit(
        &mut self,
        state: limits::Limit,
        now: Instant,
    ) -> Option<(limits::Limit, std::time::Duration)> {
        if let Some(limits) = &mut self.limits {
            limits.set(state, now);
        }
        match self.held {
            Some((current, _)) if current == state => None,
            previous => {
                self.held = Some((state, now));
                previous.map(|(current, since)| (current, now.saturating_duration_since(since)))
            }
        }
    }

    /// Hand over what the sender met since the last report. Each count is
    /// at most a few per packet heard or sent.
    pub(super) fn report(&mut self, tally: &mut super::tally::Tally) {
        use crate::events::{LossRule, StreamSignal};
        let signals = std::mem::take(&mut self.tx.signals);
        tally.signal(StreamSignal::ChokeReceived, signals.chokes);
        tally.signal(StreamSignal::Timeout, signals.timeouts);
        tally.signal(StreamSignal::TailProbe, signals.tail_probes);
        tally.lost(LossRule::Time, signals.lost_time);
        tally.lost(LossRule::Tail, signals.lost_tail);
        if let Some((half, cause)) = self.moved.take() {
            tally.path_moved(half, cause);
        }
        if let Some(cause) = self.ack_moved.take() {
            tally.ack_moved(cause);
        }
        if std::mem::take(&mut self.silence_changed) {
            tally.signal(
                if self.silent {
                    StreamSignal::BlackoutEntered
                } else {
                    StreamSignal::BlackoutLeft
                },
                1,
            );
        }
    }
}

impl Flow {
    pub(super) fn expiry(&self, now: Instant) -> Option<Expiry> {
        use crate::events::ResetCause;
        if self.backlog.is_some_and(|(at, _)| now >= at + BACKLOG_AGE) {
            Some(Expiry::Reject(ResetCause::Unaccepted))
        } else if self.linger.is_some_and(|at| now >= at) {
            Some(Expiry::Remove(StreamEnd::Closed))
        } else if now >= self.idle {
            Some(Expiry::Remove(StreamEnd::Idle))
        } else if self.remote == 0 && self.mail.lock().dropped {
            // A dropped opening stream resets a peer that has our SYN.
            Some(if self.tx.next > 0 {
                Expiry::Reject(ResetCause::Abandoned)
            } else {
                Expiry::Remove(StreamEnd::Aborted)
            })
        } else {
            None
        }
    }

    pub(super) fn queued_data_size(&self, now: Instant) -> Option<usize> {
        let app = self.mail.lock();
        let payload = app.outgoing.front()?.bytes.len();
        let delay = self.delay(now, Some(app.outgoing.len()));
        Some(wire::data_size(payload, delay.is_some()))
    }

    // One option carries the choke, the resume and the ACK request. A
    // choke wins. Java and i2pd read any lower value as an unchoke and 0
    // as a request to ACK at once, which a resume wants as well. Only a
    // data packet, given the chunks queued with it, asks for an ACK.
    fn delay(&self, now: Instant, queued: Option<usize>) -> Option<u16> {
        if self.rx.blocked {
            // Java recognizes a choke above 60 s. The exact value 61 s
            // also identifies a Java peer to i2pd and changes its limits.
            Some(window::CHOKE_DELAY + 1)
        } else if self.choked
            || self.unchokes > 0
            || queued.is_some_and(|queued| self.tx.asks_ack(now, queued <= 1))
        {
            Some(0)
        } else {
            None
        }
    }

    // Retains `packet`. One refused for memory, in order or ahead of a
    // hole, presses the reader to take what it holds, so the queued
    // chunks give back the stream's reserved packet at any read mark.
    fn admit(&mut self, packet: &Packet, budget: &Budget) -> Result<bool> {
        let admitted = self.rx.insert(packet, budget);
        if matches!(admitted, Err(Error::Budget(_))) {
            self.mail.press();
        }
        admitted
    }

    pub(super) fn input(&mut self, packet: Packet, now: Instant, budget: &Budget) -> Result<()> {
        if packet.ack.is_some_and(|through| through >= self.tx.next) {
            return Err(Error::Sequence);
        }
        // A peer that sent nothing before its signed CLOSE numbers it 0
        // (i2pd `Stream::SendClose`); it answers an opening stream. On an
        // established stream sequence 0 is an ACK only, as in i2pd.
        if packet.seq == 0 && !packet.syn && !(packet.close && self.remote == 0) {
            self.tx.acknowledge(&packet, now)?;
            // An idle peer may request an RTT sample with a standalone
            // zero-delay ACK. Answer once without soliciting a reply.
            // Always process the incoming ACK, even within the cooldown.
            if packet.delay == Some(0) && self.next_ack_request.is_none_or(|at| now >= at) {
                // A ready data segment can carry this ACK on a resume.
                self.ack = Some(now);
                self.next_ack_request = Some(now + ACK_DELAY);
            }
            // A repeated CLOSE numbered 0 lost our ACK; send it again.
            if packet.close {
                self.ack = Some(now);
            }
            return Ok(());
        }
        let new = self.remote == 0;
        let remote = packet.receive_id;
        let mtu = usize::from(packet.mtu.unwrap_or(1730)).min(MTU);
        let requested = packet.delay == Some(0);
        let had_gap = self.rx.has_gaps();
        let frontier = self.rx.frontier();
        let duplicate = !new && packet.seq > 0 && packet.seq < self.rx.next();
        if duplicate {
            // The peer resent what we acknowledged: our ACK was lost. A
            // repeat of the last packet in order, or one at or below the
            // previous duplicate, moves the ACK to the next tunnel and
            // lease, as i2pd does (Streaming.cpp:328-337).
            let cause = if packet.seq + 1 == self.rx.next() {
                Some(crate::events::AckMove::Last)
            } else if self.dup_mark.is_some_and(|mark| packet.seq <= mark) {
                Some(crate::events::AckMove::Earlier)
            } else {
                None
            };
            if let Some(cause) = cause {
                self.ack_turn = self.ack_turn.wrapping_add(1);
                self.ack_moved = Some(cause);
            }
            self.dup_mark = Some(packet.seq);
        }
        let immediate = if new {
            // Retain the reply before releasing the SYN it acknowledges.
            let immediate = self.admit(&packet, budget)?;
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
            self.admit(&packet, budget)?
        };
        self.probe_owed |= !packet.payload.is_empty();
        let advanced = self.rx.deliver(&self.mail);
        if !had_gap || advanced {
            self.gap_repeats = 0;
        }
        if self.rx.closed || self.rx.blocked {
            self.unchokes = 0;
            self.resume_at = None;
        }
        // A standalone ACK costs a whole tunnel message. In-order data
        // gets one ACK per delay, timed from the first packet it covers;
        // a new hole, the fill of the last one, a request or a full queue
        // is answered at once. While a hole stays open, and for a
        // duplicate, ACKs follow each other at most once per follow
        // delay, as from Java (ConnectionPacketHandler.java:229-237,
        // 260-272) and i2pd (Streaming.cpp:338-344, 385-391).
        self.unacked = self.unacked.saturating_add(1);
        let at = if self.rx.blocked || packet.syn || packet.close || packet.seq > frontier {
            now
        } else if duplicate || self.rx.has_gaps() {
            let follow = self.tx.follow_delay();
            self.acked_at.map_or(now, |at| now.max(at + follow))
        } else if requested || immediate || had_gap {
            now
        } else {
            now + self.tx.ack_delay()
        };
        self.ack = Some(self.ack.map_or(at, |due| due.min(at)));
        Ok(())
    }

    // Deliver before deciding what to reserve. Draining a previously
    // full receive queue can expose a gap and require a selective ACK.
    pub(super) fn refresh_receive(&mut self, now: Instant) {
        let blocked = self.rx.blocked;
        if self.rx.deliver(&self.mail) {
            self.gap_repeats = 0;
            // Reopening the queue is answered at once; a read that only
            // moves held data along waits for the delayed ACK.
            let at = if blocked != self.rx.blocked {
                now
            } else {
                now + self.tx.ack_delay()
            };
            self.ack = Some(self.ack.map_or(at, |due| due.min(at)));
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
        let mut probe = false;
        let (kind, charge) = if self.tx.next == 0 {
            packet.syn = true;
            packet.mtu = Some(MTU as u16);
            packet.payload = self.first.clone();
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
        } else if self.probe_at(&app).is_some_and(|at| at <= now) {
            // Java's inactivity action (Connection.java:1333-1337): an
            // empty packet the peer must acknowledge. A peer that stays
            // silent is given up on through the resend limit, as data is.
            // It asks for the ACK at once, which also ends a choke the
            // peer still holds from us.
            probe = true;
            (Kind::Control, None)
        } else if self.ack.is_some_and(|at| at <= now) {
            packet.seq = 0;
            (Kind::Ack, None)
        } else {
            return Ok(None);
        };
        // A packet the window keeps needs its slot table. Refused, the
        // stream asks again after `TABLE_RETRY`.
        if !matches!(kind, Kind::Ack) && !self.tx.reserve(&self.mail.budget) {
            self.table_retry = Some(now + TABLE_RETRY);
            return Ok(None);
        }
        self.table_retry = None;
        if matches!(kind, Kind::Control) && !packet.syn && !packet.close {
            // Probe once per silence: its answer refreshes `idle`, which
            // must still end a stream neither side uses.
            self.probe_owed = false;
        }
        if packet.seq == u32::MAX {
            return Err(Error::Sequence);
        }
        let selective = matches!(kind, Kind::Ack);
        // A full reverse packet cannot carry the selective report. A
        // lower cumulative ACK would clear i2pd's pending NACKs, so
        // leave feedback to the standalone ACK while the gap is open.
        if !kind.is_data() || !self.rx.has_gaps() {
            (packet.ack, packet.nacks) = self.rx.ack(selective);
        }
        let data = kind.is_data();
        packet.delay = match self.delay(now, data.then(|| app.outgoing.len())) {
            None if probe => Some(0),
            delay => delay,
        };
        drop(app);
        if data && packet.delay == Some(0) {
            self.tx.ask_ack(now);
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
        if !self.rx.has_gaps() {
            self.ack = None;
        } else if matches!(kind, Kind::Ack) {
            // One flight of selective ACKs can be lost together. Repeat
            // after one and then two meter intervals, only while the
            // same hole persists. Repeating indefinitely would keep
            // restarting the peer's retransmission timer. Reverse data
            // carries NO_ACK and must leave this deadline intact.
            if self.unacked == 0 {
                self.gap_repeats = self.gap_repeats.saturating_add(1);
            }
            self.ack = (self.gap_repeats < 2).then(|| now + GAP_REPEAT * (1 << self.gap_repeats));
        }
        self.unacked = 0;
        if matches!(kind, Kind::Ack) {
            self.acked_at = Some(now);
        }
        // Every packet sent while the unchoke is owed states it. Without
        // other traffic the next statement goes alone after a resend
        // interval.
        self.unchokes = if self.rx.blocked || self.rx.closed {
            0
        } else if self.choked {
            UNCHOKES - 1
        } else {
            self.unchokes.saturating_sub(1)
        };
        self.resume_at = (self.unchokes > 0).then(|| {
            now + self
                .tx
                .rto
                .clamp(Duration::from_millis(500), Duration::from_secs(3))
        });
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
        if kind.is_data() {
            app.sent();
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

    /// When an open stream with nothing to send or in flight asks the
    /// peer for an ACK, once the peer has sent data: `QUIET` after it last
    /// sent or heard a sequenced packet, and not before a choke from the
    /// peer ends.
    fn probe_at(&self, app: &pipe::Buffers) -> Option<Instant> {
        (self.probe_owed
            && self.remote != 0
            && !self.rx.closed
            && !self.rx.blocked
            && !self.tx.finished
            && self.tx.empty()
            && app.outgoing.is_empty()
            && !app.shutdown
            && !app.dropped)
            .then(|| {
                let quiet = self.idle - (IDLE - QUIET);
                self.tx
                    .paused_until()
                    .map_or(quiet, |until| until.max(quiet))
            })
    }

    pub(super) fn due(&self, tx: Option<Instant>) -> Option<Instant> {
        let probe = self.probe_at(&self.mail.lock());
        [
            tx,
            probe,
            self.ack,
            self.resume_at,
            self.backlog.map(|(at, _)| at + BACKLOG_AGE),
            self.linger,
            self.table_retry,
            Some(self.idle),
        ]
        .into_iter()
        .flatten()
        .min()
    }
}
