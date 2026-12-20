// SPDX-License-Identifier: GPL-3.0-or-later
//! Single-component full ICE with regular nomination and RFC 7675 consent.
//! A pair here is relative to the one local socket owning this instance.
use crate::{
    budget::{Budget, Class, Grant, Share},
    sdp::{Allowed, Description},
    stun::{self, Tx},
};
use aws_lc_rs::hmac;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const EXPIRY: Duration = Duration::from_secs(30);
const PACE: Duration = Duration::from_millis(50);
const MAX_PAIRS: usize = crate::sdp::MAX_CANDIDATES;
const MAX_CHECKS: u8 = 7;

#[cfg(test)]
mod tests;

pub struct SentOffer {
    pub description: Description,
    early: Vec<(Allowed, String, u32)>,
    early_space: Option<Grant>,
    headroom: usize,
    share: Share,
}
impl SentOffer {
    pub fn new(description: Description) -> Self {
        Self {
            description,
            early: vec![],
            early_space: None,
            headroom: 0,
            share: Share::default(),
        }
    }

    /// Keep higher priority signalling available while retaining early checks.
    pub fn with_headroom(mut self, bytes: usize) -> Self {
        self.headroom = bytes;
        self
    }

    pub fn early(
        &mut self,
        data: &[u8],
        from: Allowed,
        out: &mut Vec<u8>,
        budget: &Arc<Budget>,
        now: Instant,
    ) -> bool {
        let Some(tx) = stun::transaction(data) else {
            return false;
        };
        let Some(m) = stun::authenticate_if(
            data,
            || self.description.integrity(),
            |m| {
                m.kind == 1
                    && m.username
                        .and_then(|u| u.split_once(':'))
                        .is_some_and(|(ours, _)| ours == self.description.ufrag)
                    && self.share.allow(now)
                    && budget.request(from.addr().ip(), false, now)
            },
        ) else {
            return false;
        };
        let Some((our, their)) = m.username.and_then(|u| u.split_once(':')) else {
            return false;
        };
        let Some(priority) = m.priority else {
            return false;
        };
        if m.kind != 1
            || our != self.description.ufrag
            || !crate::sdp::token(their, 4)
            || m.controlling != Some(false)
            || m.nominate
        {
            return false;
        }
        if !m.unknown.is_empty() {
            stun::unknown_attributes(out, tx, self.description.integrity(), &m.unknown);
            return true;
        }
        if !self.early.iter().any(|(a, _, _)| *a == from) {
            if self.early.len() >= MAX_PAIRS {
                return false;
            }
            // Reserve the bounded address table once and each owned username
            // before allocating. Duplicate checks consume no additional bytes.
            if let Some(grant) = &mut self.early_space {
                if !grant.grow_with_headroom(grant.amount() + their.len(), self.headroom) {
                    return false;
                }
            } else {
                let bytes = MAX_PAIRS * size_of::<(Allowed, String, u32)>() + their.len();
                let Some(grant) =
                    budget.reserve_with_headroom(Class::Signalling, bytes, self.headroom)
                else {
                    return false;
                };
                self.early_space = Some(grant);
                self.early = Vec::with_capacity(MAX_PAIRS);
            }
            self.early.push((from, their.into(), priority));
        }
        stun::reply(out, tx, from.addr(), self.description.integrity());
        true
    }
}

#[derive(Clone, Copy)]
struct Check {
    id: Tx,
    nominate: bool,
    expires: Instant,
}

struct Pair {
    addr: Allowed,
    remote_priority: u32,
    attempt: u8,
    sent: u8,
    // RFC 8445 §7.3.1.4 allows a reply after retransmissions stop.
    // At most MAX_CHECKS - 1 checks can have been superseded.
    superseded: Vec<(Tx, Instant)>,
    due: Instant,
    pending: Option<Check>,
    consent: Option<Instant>,
    nominated: bool,
}
impl Pair {
    fn valid(&self, now: Instant) -> bool {
        self.consent.is_some_and(|until| until > now)
    }
}
pub(crate) enum Binding {
    Dropped,
    Handled,
    Reply,
}

/// Furthest authenticated progress during setup, independent of the DTLS
/// phase. A binding error never counts as an accepted request or check.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum IceProgress {
    NoBinding,
    ErrorOnly,
    RequestOnly,
    Valid,
    Nominated,
}

pub struct Ice {
    pub(crate) progress: IceProgress,
    pub(crate) retransmissions: u64,
    local: Description,
    remote: Description,
    username: String,
    expected: String,
    controlling: bool,
    pairs: Vec<Pair>,
    triggered: std::collections::VecDeque<usize>,
    chosen: Option<usize>,
    nominate_at: Instant,
    pace: Instant,
    ticket: Option<crate::budget::Ticket>,
    refresh: Instant,
    outstanding: [Option<(Tx, Instant)>; 8],
    // Rate accounting survives retries, nomination and ICE role changes.
    reply_end: Instant,
    revocation_end: Instant,
    // This connection's part of the session's request window.
    share: Share,
    seq: u64,
    key: hmac::Key,
    tie: u64,
    budget: Arc<Budget>,
    closed: bool,
    admitted: bool,
}
impl Ice {
    pub fn new(
        local: SentOffer,
        remote: Description,
        controlling: bool,
        entropy: [u8; 32],
        now: Instant,
        budget: Arc<Budget>,
        permit: impl Fn(std::net::SocketAddr) -> bool,
    ) -> Self {
        let SentOffer {
            description: local,
            early,
            early_space: _space,
            share,
            ..
        } = local;
        let mut this = Self {
            username: format!("{}:{}", remote.ufrag, local.ufrag),
            expected: format!("{}:{}", local.ufrag, remote.ufrag),
            key: hmac::Key::new(hmac::HMAC_SHA256, &entropy),
            tie: 0,
            local,
            remote,
            controlling,
            pairs: vec![],
            triggered: Default::default(),
            chosen: None,
            nominate_at: now + Duration::from_secs(2),
            pace: now,
            ticket: None,
            refresh: now,
            outstanding: [None; 8],
            reply_end: now,
            revocation_end: now,
            share,
            seq: 0,
            retransmissions: 0,
            progress: IceProgress::NoBinding,
            budget,
            closed: false,
            admitted: false,
        };
        // The tie-breaker is sent in every check, so it is not the key's
        // bytes. A label of another length than a transaction sequence
        // number keeps it apart from the transaction ids.
        this.tie = u64::from_be_bytes(
            hmac::sign(&this.key, b"ice tie-breaker").as_ref()[..8]
                .try_into()
                .unwrap(),
        );
        // Triggered checks need a slot even when the SDP fills the checklist.
        for (addr, user, priority) in early {
            if user == this.remote.ufrag
                && permit(addr.addr())
                && let Some(i) = this.add(addr, priority, now)
            {
                this.progress = IceProgress::RequestOnly;
                this.trigger(i, now);
            }
        }
        for i in 0..this.remote.candidates.len() {
            let candidate = &this.remote.candidates[i];
            let priority = candidate.priority;
            if let Some(a) = Allowed::check(candidate.address, &permit)
                && let Some(index) = this.add(a, priority, now)
            {
                // An advertised address can also have sent an early check.
                this.pairs[index].remote_priority = priority;
            }
        }
        this
    }
    // RFC 8445 §6.1.2.3. Each checklist has one local socket.
    // For an unadvertised socket use the priority we send in checks.
    fn priority(&self, pair: &Pair) -> u64 {
        let local = self
            .local
            .candidates
            .first()
            .map_or(stun::REFLEXIVE_PRIORITY, |c| c.priority);
        let remote = pair.remote_priority;
        let (g, d) = if self.controlling {
            (local, remote)
        } else {
            (remote, local)
        };
        (u64::from(g.min(d).min(i32::MAX as u32)) << 32)
            + 2 * u64::from(g.max(d))
            + u64::from(g > d)
    }
    fn best_valid(&self, now: Instant) -> Option<usize> {
        self.pairs
            .iter()
            .enumerate()
            .filter(|(_, p)| p.valid(now))
            .min_by_key(|(_, p)| std::cmp::Reverse(self.priority(p)))
            .map(|(i, _)| i)
    }
    fn add(&mut self, addr: Allowed, remote_priority: u32, now: Instant) -> Option<usize> {
        if let Some(i) = self.pairs.iter().position(|p| p.addr == addr) {
            return Some(i);
        }
        let pair = Pair {
            addr,
            remote_priority,
            attempt: 0,
            sent: 0,
            superseded: Vec::new(),
            due: now,
            pending: None,
            consent: None,
            nominated: false,
        };
        if self.pairs.len() == MAX_PAIRS {
            // After selection allow a peer-reflexive path to replace only
            // an idle, unvalidated alternative. Keep all active checks.
            let chosen = self.chosen?;
            let i = self.pairs.iter().enumerate().rposition(|(i, p)| {
                i != chosen && !p.nominated && p.pending.is_none() && !p.valid(now)
            })?;
            self.triggered.retain(|index| *index != i);
            self.pairs[i] = pair;
            return Some(i);
        }
        self.pairs.push(pair);
        Some(self.pairs.len() - 1)
    }
    fn nonce(&mut self) -> Tx {
        self.seq += 1;
        hmac::sign(&self.key, &self.seq.to_be_bytes()).as_ref()[..12]
            .try_into()
            .unwrap()
    }
    pub fn admitted(&mut self) {
        self.admitted = true
    }
    pub fn closed(&self) -> bool {
        self.closed
    }
    pub(crate) fn has_candidate(&self, addr: std::net::SocketAddr) -> bool {
        self.pairs.iter().any(|pair| pair.addr.addr() == addr)
    }
    pub fn selected(&self, now: Instant) -> Option<Allowed> {
        self.chosen
            .filter(|i| !self.closed && self.pairs[*i].valid(now))
            .map(|i| self.pairs[i].addr)
    }
    pub fn accepts(&self, from: Allowed, now: Instant) -> bool {
        if self.chosen.is_some() {
            return self.selected(now) == Some(from);
        }
        !self.closed && self.pairs.iter().any(|p| p.addr == from && p.valid(now))
    }
    pub fn path(&self, now: Instant) -> Option<Allowed> {
        if self.closed {
            return None;
        }
        if self.chosen.is_some() {
            return self.selected(now);
        }
        self.best_valid(now).map(|i| self.pairs[i].addr)
    }
    fn choose(&mut self, i: usize, now: Instant) {
        if self.chosen == Some(i) || !self.pairs[i].valid(now) {
            return;
        }
        if let Some(old) = self.chosen
            && self.admitted
            && self.pairs[old].addr.addr().ip() != self.pairs[i].addr.addr().ip()
        {
            self.revoke();
            return;
        }
        self.chosen = Some(i);
        self.progress = IceProgress::Nominated;
        self.ticket = None;
        self.triggered.clear();
        self.outstanding.fill(None);
        self.schedule(now);
        for p in &mut self.pairs {
            p.nominated = false;
            p.pending = None;
            p.superseded.clear();
            p.sent = 0;
            p.attempt = 0;
            p.due = now;
        }
    }
    fn schedule(&mut self, now: Instant) {
        let random = self.nonce();
        let jitter = u16::from_be_bytes([random[0], random[1]]) as u64 % 2001;
        self.refresh = now + Duration::from_millis(4000 + jitter);
    }
    fn revoke(&mut self) {
        self.ticket = None;
        self.closed = true;
        self.outstanding.fill(None);
        self.pairs.clear();
        self.chosen = None;
    }
    pub fn timeout(&mut self, now: Instant) {
        if self.chosen.is_some_and(|i| !self.pairs[i].valid(now)) {
            self.revoke()
        }
    }
    fn trigger(&mut self, i: usize, now: Instant) {
        let pair = &mut self.pairs[i];
        if pair.valid(now) || pair.sent >= MAX_CHECKS || self.triggered.contains(&i) {
            return;
        }
        pair.attempt = 0;
        pair.due = now;
        self.triggered.push_back(i);
    }

    fn switch_role(&mut self, now: Instant) {
        self.controlling = !self.controlling;
        self.outstanding.fill(None);
        self.triggered.clear();
        for pair in &mut self.pairs {
            pair.pending = None;
            pair.superseded.clear();
            pair.nominated = false;
            pair.attempt = 0;
            pair.due = now;
        }
    }

    fn target(&self, now: Instant) -> Option<(usize, Instant, bool)> {
        if self.closed {
            return None;
        }
        if let Some(&i) = self.triggered.front() {
            return Some((i, self.pairs[i].due, false));
        }
        // Once sent, regular nomination retries the same pair and transaction
        // even if an earlier check for a higher priority pair answers late.
        if let Some((i, p)) = self
            .pairs
            .iter()
            .enumerate()
            .find(|(_, p)| p.pending.is_some_and(|c| c.nominate))
        {
            return (p.sent < MAX_CHECKS).then_some((i, p.due, true));
        }
        if self.controlling
            && self.chosen.is_none()
            && let Some(i) = self.best_valid(now)
        {
            let all = self.pairs.iter().all(|p| p.attempt > 0 || p.valid(now));
            if all || now >= self.nominate_at {
                return Some((i, self.pace, true));
            }
        }
        self.pairs
            .iter()
            .enumerate()
            .filter(|(i, p)| {
                Some(*i) != self.chosen
                    && (self.chosen.is_none() || p.nominated)
                    && !p.valid(now)
                    && p.sent < MAX_CHECKS
            })
            .min_by_key(|(_, p)| (p.attempt != 0, p.due, std::cmp::Reverse(self.priority(p))))
            .map(|(i, p)| (i, p.due, false))
    }
    pub fn deadline(&self, now: Instant) -> Option<Instant> {
        let mut at = self.target(now).map(|(_, at, _)| at.max(self.pace));
        if let Some(i) = self.chosen {
            let t = self.refresh.min(self.pairs[i].consent?);
            at = Some(at.map_or(t, |a| a.min(t)));
        }
        at
    }
    /// Only call this with room to send. All sessions spend the same pacing credit.
    pub fn check(&mut self, out: &mut Vec<u8>, now: Instant) -> Option<Allowed> {
        self.timeout(now);
        let Some((i, at, nominate)) = self.target(now) else {
            self.ticket = None;
            return None;
        };
        if now < at.max(self.pace) {
            return None;
        }
        if let Err(next) = self.budget.check_slot(&mut self.ticket, now) {
            self.pace = next;
            return None;
        }
        self.pace = now + PACE;
        if self.triggered.front() == Some(&i) {
            self.triggered.pop_front();
            let pair = &mut self.pairs[i];
            if let Some(check) = pair.pending.take() {
                pair.superseded.push((check.id, check.expires));
            }
        }
        let check = if let Some(check) = self.pairs[i].pending.filter(|c| c.nominate == nominate) {
            self.retransmissions = self.retransmissions.saturating_add(1);
            check
        } else {
            Check {
                id: self.nonce(),
                nominate,
                expires: now + EXPIRY,
            }
        };
        let pair = &mut self.pairs[i];
        pair.pending = Some(check);
        pair.sent += 1;
        pair.due = now + Duration::from_millis(500 << pair.attempt.min(6));
        pair.attempt = pair.attempt.saturating_add(1);
        stun::request(
            out,
            check.id,
            &self.username,
            self.remote.integrity(),
            Some((self.controlling, self.tie)),
            nominate,
        );
        Some(pair.addr)
    }
    pub fn consent(&mut self, out: &mut Vec<u8>, now: Instant) -> Option<Allowed> {
        self.timeout(now);
        let addr = self.selected(now)?;
        if now < self.refresh {
            return None;
        }
        let tx = self.nonce();
        self.outstanding.rotate_right(1);
        self.outstanding[0] = Some((tx, now + EXPIRY));
        self.schedule(now);
        stun::request(
            out,
            tx,
            &self.username,
            self.remote.integrity(),
            Some((self.controlling, self.tie)),
            false,
        );
        Some(addr)
    }
    /// A true result means a signed binding reply is ready in out.
    pub fn receive(&mut self, data: &[u8], addr: Allowed, now: Instant, out: &mut Vec<u8>) -> bool {
        matches!(self.receive_binding(data, addr, now, out), Binding::Reply)
    }

    pub(crate) fn receive_binding(
        &mut self,
        data: &[u8],
        addr: Allowed,
        now: Instant,
        out: &mut Vec<u8>,
    ) -> Binding {
        self.timeout(now);
        if self.closed {
            return Binding::Dropped;
        }
        let Some(tx) = stun::transaction(data) else {
            return Binding::Dropped;
        };
        if data[..2] == [0, 1] {
            let known = self.selected(now) == Some(addr);
            let Some(m) = stun::authenticate_if(
                data,
                || self.local.integrity(),
                |m| {
                    m.username == Some(self.expected.as_str())
                        && self.share.allow(now)
                        && self.budget.request(addr.addr().ip(), known, now)
                },
            ) else {
                return Binding::Dropped;
            };
            if !m.unknown.is_empty() {
                self.progress = self.progress.max(IceProgress::ErrorOnly);
                stun::unknown_attributes(out, tx, self.local.integrity(), &m.unknown);
                return Binding::Reply;
            }
            if m.controlling.is_some() != m.priority.is_some()
                || (m.nominate && m.controlling != Some(true))
            {
                return Binding::Dropped;
            }
            if let (Some(controlling), Some(priority)) = (m.controlling, m.priority) {
                if controlling == self.controlling {
                    if controlling == (self.tie >= m.tie) {
                        self.progress = self.progress.max(IceProgress::ErrorOnly);
                        stun::role_conflict(out, tx, self.local.integrity());
                        return Binding::Reply;
                    }
                    self.switch_role(now);
                }
                let Some(i) = self.add(addr, priority, now) else {
                    return Binding::Dropped;
                };
                self.trigger(i, now);
                if m.nominate {
                    for p in &mut self.pairs {
                        p.nominated = false
                    }
                    self.pairs[i].nominated = true;
                    self.choose(i, now);
                    if self.closed {
                        return Binding::Dropped;
                    }
                }
            } else if !self.pairs.iter().any(|p| p.addr == addr) {
                return Binding::Dropped;
            }
            self.progress = self.progress.max(IceProgress::RequestOnly);
            stun::reply(out, tx, addr.addr(), self.local.integrity());
            return Binding::Reply;
        }
        let Some(i) = self.pairs.iter().position(|p| p.addr == addr) else {
            return Binding::Dropped;
        };
        let pending = self.pairs[i]
            .pending
            .filter(|c| c.id == tx && now < c.expires);
        let refresh = self
            .outstanding
            .iter()
            .position(|slot| slot.is_some_and(|(id, until)| id == tx && until > now))
            .filter(|_| self.chosen == Some(i));
        let superseded = self.pairs[i]
            .superseded
            .iter()
            .any(|&(id, until)| id == tx && now < until);
        if pending.is_none() && refresh.is_none() && !superseded {
            return Binding::Dropped;
        }
        // RFC 8489 §9.1.4: charge each attempted MAC, but leave the UDP
        // transaction pending on a bad MAC or a rate-limited packet.
        let Some(m) = stun::authenticate_if(
            data,
            || self.remote.integrity(),
            |m| match (m.kind, m.error) {
                (0x111, Some(403)) => self.budget.reply(now, true, &mut self.revocation_end),
                (0x111, Some(487)) => self.budget.reply(now, false, &mut self.reply_end),
                (0x101, None) if m.mapped.is_some() => {
                    self.budget.reply(now, false, &mut self.reply_end)
                }
                _ => false,
            },
        ) else {
            return Binding::Dropped;
        };
        if m.kind == 0x111 && m.error == Some(487) {
            self.progress = self.progress.max(IceProgress::ErrorOnly);
            // Old-role transaction ids are retired together so a delayed
            // conflict cannot reverse the switch a second time.
            self.switch_role(now);
            self.tie = u64::from_be_bytes(self.nonce()[..8].try_into().unwrap());
            if self.chosen == Some(i) {
                self.refresh = now.max(self.pace);
            } else {
                self.trigger(i, now);
            }
            return Binding::Handled;
        }
        if m.kind == 0x111 && m.error == Some(403) {
            self.revoke();
            return Binding::Handled;
        }
        if let Some(slot) = refresh {
            self.outstanding[slot] = None;
        }
        if pending.is_some() || superseded {
            self.pairs[i].pending = None;
            self.pairs[i].superseded.clear();
            self.pairs[i].sent = 0;
        }
        self.triggered.retain(|index| *index != i);
        self.pairs[i].consent = Some(now + EXPIRY);
        self.progress = self.progress.max(IceProgress::Valid);
        self.pairs[i].attempt = 0;
        if pending.is_some_and(|c| c.nominate) || self.pairs[i].nominated {
            self.choose(i, now)
        }
        Binding::Handled
    }
}
