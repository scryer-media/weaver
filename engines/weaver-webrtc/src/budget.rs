// SPDX-License-Identifier: GPL-3.0-or-later
//! Shared by every driver. Reservations move with the data and return on drop.
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
pub struct Budget {
    shared: Arc<Shared>,
    requests: Mutex<Requests>,
    auth: [[AtomicU64; 2]; 3],
    replies: Mutex<Window>,
    revocations: Mutex<Window>,
}
struct Shared {
    limits: [usize; 6],
    charged: [AtomicUsize; 6],
    denied: [AtomicU64; 6],
    checks: Mutex<Checks>,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            limits: [
                Class::Packet,
                Class::Receive,
                Class::Send,
                Class::Handshake,
                Class::Signalling,
                Class::Offer,
            ]
            .map(Class::maximum),
            charged: Default::default(),
            denied: Default::default(),
            checks: Default::default(),
        }
    }
}

const INTERVAL: Duration = Duration::from_millis(5);

#[derive(Default)]
struct Checks {
    next: Option<Instant>,
    missed_at: Option<Instant>,
    issued: u64,
    waiting: std::collections::BTreeSet<u64>,
}

/// One ticket per ready checklist. Removing a cancelled peer never scans
/// other sessions, and no queue entry owns the connection.
pub(crate) struct Ticket {
    shared: Arc<Shared>,
    id: u64,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.shared
            .checks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiting
            .remove(&self.id);
    }
}

#[derive(Clone, Copy)]
pub enum Class {
    Packet,
    Receive,
    Send,
    Handshake,
    Signalling,
    Offer,
}

impl Class {
    pub(crate) const fn maximum(self) -> usize {
        match self {
            Self::Packet => 8 << 20,
            // 768 minimum grants cover 500 active peers plus all 256
            // setups. Limit optional window growth on Android first.
            Self::Receive | Self::Send if cfg!(target_os = "android") => 48 << 20,
            Self::Receive | Self::Send => 64 << 20,
            Self::Handshake | Self::Signalling => 16 << 20,
            Self::Offer => 16_384,
        }
    }
}

pub struct Grant {
    budget: Arc<Budget>,
    class: Class,
    amount: usize,
}
impl Grant {
    pub fn amount(&self) -> usize {
        self.amount
    }

    pub fn grow(&mut self, target: usize) -> bool {
        self.grow_with_headroom(target, 0)
    }

    pub(crate) fn maximum(&self) -> usize {
        self.budget.maximum(self.class)
    }

    pub(crate) fn available(&self) -> usize {
        self.budget.maximum(self.class)
            - self.budget.shared.charged[self.class as usize].load(Ordering::Relaxed)
    }

    pub(crate) fn grow_with_headroom(&mut self, target: usize, spare: usize) -> bool {
        let Some(delta) = target.checked_sub(self.amount) else {
            return false;
        };
        if !self.budget.charge(self.class, delta, spare) {
            return false;
        }
        self.amount = target;
        true
    }

    /// Only release bytes once the peer can no longer spend the advertised credit.
    pub fn shrink(&mut self, target: usize) {
        if let Some(n) = self.amount.checked_sub(target) {
            self.budget.shared.charged[self.class as usize].fetch_sub(n, Ordering::Relaxed);
            self.amount = target;
        }
    }
}
impl Drop for Grant {
    fn drop(&mut self) {
        self.shrink(0)
    }
}

impl Budget {
    /// One fitted process budget, in bytes. Both window directions have
    /// their own allowance. A profile cannot raise platform ceilings.
    pub fn with_limits(packet: usize, window: usize, handshake: usize, signalling: usize) -> Self {
        let mut shared = Shared::default();
        for (class, limit) in [
            (Class::Packet, packet),
            (Class::Receive, window),
            (Class::Send, window),
            (Class::Handshake, handshake),
            (Class::Signalling, signalling),
        ] {
            shared.limits[class as usize] = limit.min(class.maximum());
        }
        Self {
            shared: Arc::new(shared),
            requests: Default::default(),
            auth: Default::default(),
            replies: Default::default(),
            revocations: Default::default(),
        }
    }

    pub fn maximum(&self, class: Class) -> usize {
        self.shared.limits[class as usize]
    }

    pub fn session(&self) -> Arc<Self> {
        Arc::new(Self {
            shared: self.shared.clone(),
            requests: Default::default(),
            auth: Default::default(),
            replies: Default::default(),
            revocations: Default::default(),
        })
    }
    pub(crate) fn request(&self, ip: std::net::IpAddr, known: bool, now: Instant) -> bool {
        let allowed = self
            .requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .allow(ip, known, now);
        self.record_auth(0, allowed)
    }
    pub(crate) fn reply(&self, now: Instant, revocation: bool, peer: &mut Instant) -> bool {
        let window = if revocation {
            &self.revocations
        } else {
            &self.replies
        };
        let allowed = window
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .allow(peer, now);
        self.record_auth(if revocation { 2 } else { 1 }, allowed)
    }

    fn record_auth(&self, kind: usize, allowed: bool) -> bool {
        self.auth[kind][usize::from(!allowed)].fetch_add(1, Ordering::Relaxed);
        allowed
    }

    /// Admitted and denied STUN authentication attempts on this route,
    /// for requests, replies and consent revocations respectively.
    pub fn auth_counts(&self) -> [[u64; 2]; 3] {
        self.auth
            .each_ref()
            .map(|row| row.each_ref().map(|n| n.load(Ordering::Relaxed)))
    }

    /// Current reservations, ceiling and cumulative unsuccessful charges.
    pub fn usage(&self, class: Class) -> (usize, usize, u64) {
        let index = class as usize;
        (
            self.shared.charged[index].load(Ordering::Relaxed),
            self.maximum(class),
            self.shared.denied[index].load(Ordering::Relaxed),
        )
    }

    fn charge(&self, class: Class, amount: usize, spare: usize) -> bool {
        let index = class as usize;
        let charged = self.maximum(class).checked_sub(spare).is_some_and(|limit| {
            self.shared.charged[index]
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_add(amount).filter(|n| *n <= limit)
                })
                .is_ok()
        });
        if !charged {
            self.shared.denied[index].fetch_add(1, Ordering::Relaxed);
        }
        charged
    }
    pub fn reserve(self: &Arc<Self>, class: Class, amount: usize) -> Option<Grant> {
        self.reserve_with_headroom(class, amount, 0)
    }

    /// Admit optional work only if the same atomic charge leaves room
    /// for higher-priority work on every session sharing this budget.
    pub fn reserve_with_headroom(
        self: &Arc<Self>,
        class: Class,
        amount: usize,
        spare: usize,
    ) -> Option<Grant> {
        self.charge(class, amount, spare).then(|| Grant {
            budget: self.clone(),
            class,
            amount,
        })
    }

    /// Only an actual ICE connectivity check consumes a turn. Consent is independent.
    pub(crate) fn check_slot(
        &self,
        ticket: &mut Option<Ticket>,
        now: Instant,
    ) -> Result<(), Instant> {
        let mut checks = self.shared.checks.lock().unwrap_or_else(|e| e.into_inner());
        let at = checks.next.unwrap_or(now);
        let first = checks.waiting.first().copied();
        // Start the grace interval when a different waiter actually wakes.
        // A late clock tick can wake everyone together, in arbitrary order.
        let waiting = first.is_some() && ticket.as_ref().map(|t| t.id) != first;
        if now < at || (waiting && now < *checks.missed_at.get_or_insert(now) + INTERVAL) {
            // Stagger wakeups by queue position instead of waking every
            // driver for every slot. Recheck the actual spacing on wake.
            let t = ticket.get_or_insert_with(|| {
                checks.issued += 1;
                let id = checks.issued;
                checks.waiting.insert(id);
                Ticket {
                    shared: self.shared.clone(),
                    id,
                }
            });
            let ahead = t.id - first.unwrap_or(t.id);
            return Err(at.max(now) + INTERVAL * ahead.min(checks.waiting.len() as u64) as u32);
        }
        // Give a delayed driver one full slot of grace. If it stalls,
        // others may use the clock without forfeiting its place in line.
        checks.next = Some(now + INTERVAL);
        checks.missed_at = None;
        drop(checks);
        *ticket = None;
        Ok(())
    }
}

use std::{
    collections::{HashMap, VecDeque},
    net::IpAddr,
};

// Each session shares four independent rolling windows across all its
// sockets. Early and selected requests have separate aggregate limits
// but share a source limit. Ordinary replies cannot spend the capacity
// reserved for consent revocation (RFC 7675).
// Only the most recent LIMIT admissions matter, even after a long idle.
#[derive(Default)]
struct Window(VecDeque<Instant>);

impl Window {
    const LIMIT: usize = 2000;

    fn full(&self, now: Instant) -> bool {
        self.0.len() == Self::LIMIT
            && now.saturating_duration_since(self.0[0]) < Duration::from_secs(1)
    }

    fn allow(&mut self, end: &mut Instant, now: Instant) -> bool {
        // Each request prefix or responding peer gets 50/s, burst 100.
        let next = now.max(*end) + Duration::from_millis(20);
        if next > now + Duration::from_secs(2) || self.full(now) {
            return false;
        }
        *end = next;
        if self.0.len() == Self::LIMIT {
            self.0.pop_front();
        }
        // Concurrent receivers can acquire the lock out of timestamp order.
        self.0
            .push_back(self.0.back().copied().unwrap_or(now).max(now));
        true
    }
}

// One connection's part of its session's request window, charged before
// that window: at most a sixteenth of it, and never below 16, in any second.
// A peer that knows its own username cannot spend the whole session's window.
#[derive(Default)]
pub(crate) struct Share(VecDeque<Instant>);

impl Share {
    pub(crate) const LIMIT: usize = if Window::LIMIT / 16 > 16 {
        Window::LIMIT / 16
    } else {
        16
    };

    pub(crate) fn allow(&mut self, now: Instant) -> bool {
        if self.0.len() == Self::LIMIT {
            if now.saturating_duration_since(self.0[0]) < Duration::from_secs(1) {
                return false;
            }
            self.0.pop_front();
        }
        let at = self.0.back().copied().unwrap_or(now).max(now);
        self.0.push_back(at);
        true
    }
}

#[derive(Default)]
struct Requests {
    sources: HashMap<IpAddr, Instant>,
    oldest: VecDeque<IpAddr>,
    strangers: Window,
    selected: Window,
}
impl Requests {
    fn allow(&mut self, ip: IpAddr, known: bool, now: Instant) -> bool {
        let key = match ip.to_canonical() {
            IpAddr::V6(a) => IpAddr::V6((u128::from(a) & (u128::MAX << 64)).into()),
            a => a,
        };
        let window = if known {
            &mut self.selected
        } else {
            &mut self.strangers
        };
        // Do not evict a source for a request that cannot be admitted.
        if window.full(now) {
            return false;
        }
        if !self.sources.contains_key(&key) {
            if self.oldest.len() == 4096
                && let Some(old) = self.oldest.pop_front()
            {
                self.sources.remove(&old);
            }
            self.oldest.push_back(key);
        }
        window.allow(self.sources.entry(key).or_insert(now), now)
    }
}

#[cfg(test)]
pub(crate) mod work {
    use std::{cell::Cell, time::Instant};

    // These probes are local to a synchronous protocol test. Elapsed time
    // is diagnostic only. The assertions use counts and the simulated clock.
    #[derive(Clone, Copy, Default, Debug)]
    pub struct Sample {
        pub calls: usize,
        pub elapsed: std::time::Duration,
    }

    #[derive(Clone, Copy, Default, Debug)]
    pub struct Work {
        pub setup_key: Sample,
        pub integrity_key: Sample,
        pub transcript: Sample,
        pub request: Sample,
        pub reply: Sample,
        pub agree: Sample,
        pub sign: Sample,
        pub verify: Sample,
        pub open: Sample,
    }

    thread_local! {
        static WORK: Cell<Work> = Cell::default();
    }

    pub fn take() -> Work {
        WORK.take()
    }

    pub struct Probe(Instant, fn(&mut Work) -> &mut Sample);

    pub fn measure(field: fn(&mut Work) -> &mut Sample) -> Probe {
        Probe(Instant::now(), field)
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            let elapsed = self.0.elapsed();
            let mut work = WORK.get();
            let sample = self.1(&mut work);
            sample.calls += 1;
            sample.elapsed += elapsed;
            WORK.set(work);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fitted_limits_are_shared_and_cannot_raise_platform_ceilings() {
        let pool = Budget::with_limits(usize::MAX, 4 << 20, 1 << 20, 2 << 20);
        let a = pool.session();
        let b = pool.session();
        for (class, limit) in [
            (Class::Packet, 8 << 20),
            (Class::Receive, 4 << 20),
            (Class::Send, 4 << 20),
            (Class::Handshake, 1 << 20),
            (Class::Signalling, 2 << 20),
            (Class::Offer, 16_384),
        ] {
            assert_eq!(a.maximum(class), limit);
            let held = a.reserve(class, limit).unwrap();
            assert!(b.reserve(class, 1).is_none());
            assert_eq!(b.usage(class), (limit, limit, 1));
            drop(held);
            assert_eq!(a.usage(class), (0, limit, 1));
        }
    }

    #[test]
    fn signature_limits_share_a_prefix_and_isolate_sessions() {
        let now = Instant::now();
        let pool = Budget::default();
        let a = pool.session();
        let ip = "2606:4700::1".parse().unwrap();
        for _ in 0..100 {
            assert!(a.request(ip, false, now))
        }
        assert!(!a.request("2606:4700::2".parse().unwrap(), false, now));
        assert!(pool.session().request(ip, false, now));
        for n in 1..=1900u32 {
            assert!(a.request(std::net::Ipv4Addr::from(n).into(), false, now))
        }
        let other = IpAddr::from([11, 1, 2, 3]);
        assert!(!a.request(other, false, now));
        assert!(a.request(other, true, now));
        assert!(a.request(ip, true, now + Duration::from_millis(20)));
        assert!(a.request(other, false, now + Duration::from_secs(1)));
        assert_eq!(a.auth_counts()[0], [2003, 2]);
        assert_eq!(pool.auth_counts()[0], [0, 0]);
    }
    #[test]
    fn late_timer_ticks_preserve_order_and_cancellation_releases_the_slot() {
        let pool = Budget::default();
        let mut tickets: [_; 16] = std::array::from_fn(|_| None);
        let start = Instant::now();
        for slot in 0..32 {
            let now = start + Duration::from_millis(slot * 10);
            let mut sent = Vec::new();
            for (id, ticket) in tickets.iter_mut().enumerate() {
                if pool.check_slot(ticket, now).is_ok() {
                    sent.push(id);
                }
            }
            assert_eq!(sent, [slot as usize % tickets.len()]);
        }
        tickets[0] = None;
        assert_eq!(
            pool.check_slot(&mut tickets[1], start + Duration::from_millis(315)),
            Ok(())
        );
    }

    #[test]
    fn eight_sessions_share_one_clock_and_one_pool() {
        let start = Instant::now();
        let pool = Arc::new(Budget::default());
        let sessions: [_; 8] = std::array::from_fn(|_| pool.session());
        let mut ticket = None;
        let mut grants = Vec::new();
        for (i, s) in sessions.iter().enumerate() {
            let now = start + Duration::from_millis(i as u64 * 5);
            assert_eq!(s.check_slot(&mut ticket, now), Ok(()));
            assert_eq!(
                sessions[(i + 1) % 8].check_slot(&mut ticket, now),
                Err(now + Duration::from_millis(5))
            );
            grants.push(
                s.reserve(Class::Receive, Class::Receive.maximum() / sessions.len())
                    .unwrap(),
            );
        }
        assert!(pool.reserve(Class::Receive, 1).is_none());
        assert!(!grants[0].grow(usize::MAX));
        assert!(pool.reserve(Class::Packet, 1600).is_some());
        grants.pop();
        assert!(grants[0].grow(2 * Class::Receive.maximum() / sessions.len()));
        drop(grants);
        assert!(
            pool.reserve(Class::Receive, Class::Receive.maximum())
                .is_some()
        );
    }
}
