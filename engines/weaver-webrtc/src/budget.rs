// SPDX-License-Identifier: GPL-3.0-or-later
//! Shared by every driver. Reservations move with the data and return on drop.
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
pub struct Budget {
    shared: Arc<Shared>,
    requests: Mutex<Requests>,
}
#[derive(Default)]
struct Shared {
    charged: [AtomicUsize; 6],
    next_check: Mutex<Option<Instant>>,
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
    const fn maximum(self) -> usize {
        match self {
            Self::Packet => 8 << 20,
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
        let Some(delta) = target.checked_sub(self.amount) else {
            return false;
        };
        if !self.budget.charge(self.class, delta, 0) {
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
    pub fn session(&self) -> Arc<Self> {
        Arc::new(Self {
            shared: self.shared.clone(),
            requests: Default::default(),
        })
    }
    pub(crate) fn request(&self, ip: std::net::IpAddr, known: bool, now: Instant) -> bool {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .allow(ip, known, now)
    }
    fn charge(&self, class: Class, amount: usize, spare: usize) -> bool {
        let Some(limit) = class.maximum().checked_sub(spare) else {
            return false;
        };
        self.shared.charged[class as usize]
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(amount).filter(|n| *n <= limit)
            })
            .is_ok()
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
    pub fn check_slot(&self, now: Instant) -> Result<(), Instant> {
        let mut next = self
            .shared
            .next_check
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(at) = *next
            && now < at
        {
            return Err(at);
        }
        *next = Some(now + Duration::from_millis(5));
        Ok(())
    }
}

use std::{
    collections::{HashMap, VecDeque},
    net::IpAddr,
};
#[derive(Default)]
struct Requests {
    // The virtual finish time advances 20 ms per signature, up to 2 s ahead.
    sources: HashMap<IpAddr, Instant>,
    oldest: VecDeque<IpAddr>,
    strangers: VecDeque<Instant>,
}
impl Requests {
    fn allow(&mut self, ip: IpAddr, known: bool, now: Instant) -> bool {
        let key = match ip.to_canonical() {
            IpAddr::V6(a) => IpAddr::V6((u128::from(a) & (u128::MAX << 64)).into()),
            a => a,
        };
        if !known && self.strangers.len() == 2000 {
            if now.saturating_duration_since(self.strangers[0]) < Duration::from_secs(1) {
                return false;
            }
            self.strangers.pop_front();
        }
        if !self.sources.contains_key(&key) {
            if self.oldest.len() == 4096
                && let Some(old) = self.oldest.pop_front()
            {
                self.sources.remove(&old);
            }
            self.oldest.push_back(key);
        }
        let end = self.sources.entry(key).or_insert(now);
        let next = now.max(*end) + Duration::from_millis(20);
        if next > now + Duration::from_secs(2) {
            return false;
        }
        *end = next;
        if !known {
            self.strangers.push_back(now)
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
    }
    #[test]
    fn eight_sessions_share_one_clock_and_one_pool() {
        let start = Instant::now();
        let pool = Arc::new(Budget::default());
        let sessions: [_; 8] = std::array::from_fn(|_| pool.session());
        let mut grants = Vec::new();
        for (i, s) in sessions.iter().enumerate() {
            let now = start + Duration::from_millis(i as u64 * 5);
            assert_eq!(s.check_slot(now), Ok(()));
            assert_eq!(
                sessions[(i + 1) % 8].check_slot(now),
                Err(now + Duration::from_millis(5))
            );
            grants.push(s.reserve(Class::Receive, 8 << 20).unwrap());
        }
        assert!(pool.reserve(Class::Receive, 1).is_none());
        assert!(!grants[0].grow(usize::MAX));
        assert!(pool.reserve(Class::Packet, 1600).is_some());
        grants.pop();
        assert!(grants[0].grow(16 << 20));
        drop(grants);
        assert!(pool.reserve(Class::Receive, 64 << 20).is_some());
    }
}
