// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Two keyed Bloom filters span at least one tunnel lifetime. A busy
//! relay may drop a fresh packet on a false positive, but a full filter
//! cannot evict another tunnel's live replay evidence.

use super::*;
use aws_lc_rs::hmac;
use std::time::Duration;
use zeroize::Zeroizing;

const LIFETIME: Duration = Duration::from_secs(600);
const BUILD_WINDOW: Duration = Duration::from_secs(14 * 60);
/// 1 MiB per array: 524,288 keys at sixteen bits each.
pub(crate) const ENDPOINT_WORDS: usize = 128 * 1024;
/// What the own-endpoint filter charges: both arrays and the key.
pub(crate) const ENDPOINT_BYTES: usize = ENDPOINT_WORDS * 16 + 1024;
/// The fewest keys an inbound tunnel may record per second at the
/// endpoint filter, however many tunnels share its rate.
pub(crate) const TUNNEL_FLOOR: u32 = 8;

/// Keys recorded in the current second, against a limit.
#[derive(Default)]
pub(crate) struct Allowance(Option<(Instant, u32)>);

impl Allowance {
    /// Whether one more key fits this second, starting a new second when
    /// the last has passed.
    fn room(&mut self, now: Instant, limit: u32) -> bool {
        let (start, used) = self.0.get_or_insert((now, 0));
        if now.saturating_duration_since(*start) >= Duration::from_secs(1) {
            *start = now;
            *used = 0;
        }
        *used < limit
    }
    fn spend(&mut self) {
        if let Some((_, used)) = &mut self.0 {
            *used += 1;
        }
    }
}

/// Why a key was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// Seen within the window.
    Replay,
    /// New, but this second's recording slots are spent.
    Full,
    /// The filter has no key: its draw failed.
    Random,
}

impl From<Refused> for Error {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Replay => Self::Replay,
            Refused::Full => Self::Full,
            Refused::Random => Self::Random,
        }
    }
}

/// A filter whose key is drawn, for a caller that holds the clock but
/// not the random source.
pub(crate) struct Keyed<'a>(&'a mut Filter);

impl Keyed<'_> {
    /// A TunnelData body at one of this router's own inbound endpoints,
    /// under the key a relayed one is checked with. `tunnel` is the
    /// allowance of the inbound tunnel it arrived on, one of `tunnels`
    /// live ones: each records at most its equal share of the filter's
    /// rate, and never fewer than `TUNNEL_FLOOR` keys a second.
    pub(crate) fn packet(
        &mut self,
        now: Instant,
        body: &[u8; 1024],
        tunnel: &mut Allowance,
        tunnels: usize,
    ) -> std::result::Result<(), Refused> {
        let share = self.0.per_second.map(|rate| {
            let tunnels = u32::try_from(tunnels.max(1)).unwrap_or(u32::MAX);
            (rate / tunnels).max(TUNNEL_FLOOR)
        });
        let share = share.map(|limit| (tunnel, limit));
        self.0.check_at(now, 0, &packet_key(body), share)
    }
}

// Bind the clear IV to the first chained ciphertext block, across all
// tunnels. A simultaneous change in both must not bypass it.
fn packet_key(body: &[u8; 1024]) -> [u8; 16] {
    std::array::from_fn(|i| body[i] ^ body[16 + i])
}

pub(crate) struct Filter {
    current: Box<[u64]>,
    previous: Box<[u64]>,
    epoch: Option<Instant>,
    window: Duration,
    per_second: Option<u32>,
    second: Allowance,
    key: Option<hmac::Key>,
    _permit: Charge,
}

impl Filter {
    pub(super) fn new(budget: &Budget, bytes_per_second: Option<u64>) -> Result<Self> {
        // One IV and up to one complete message per ordinary 1 KiB packet.
        // Sixteen bits per insertion, per window. Reserve one extra second
        // for the two partial admission intervals straddling a rotation.
        let seconds = LIFETIME.as_secs() + 1;
        let ceiling = budget.limit(Class::Relay) as u64 / 3 / 4 / seconds;
        let rate = bytes_per_second
            .map_or(ceiling, |n| n.div_ceil(512).max(256))
            .min(ceiling);
        let words = (rate * seconds).div_ceil(4) as usize;
        Self::allocate(budget, Class::Relay, words, LIFETIME, Some(rate as u32))
    }

    /// The filter for this router's own inbound endpoints: one array of
    /// `ENDPOINT_WORDS` per window, sixteen bits per recorded key. Its
    /// rate spreads that capacity over the window; a key past it is
    /// `Full`, which an endpoint delivers without recording.
    pub(crate) fn endpoints(
        budget: &Budget,
        class: Class,
    ) -> std::result::Result<Self, crate::budget::Error> {
        let rate = ENDPOINT_WORDS as u64 * 4 / (LIFETIME.as_secs() + 1);
        let permit = budget.charge(class, ENDPOINT_BYTES)?;
        Ok(Self::with(
            permit,
            ENDPOINT_WORDS,
            LIFETIME,
            Some(rate as u32),
        ))
    }

    pub(in super::super) fn builds(budget: &Budget, class: Class, starts: u64) -> Result<Self> {
        // Admission bounds the number of decrypted requests. Use 32 bits
        // per token, including refused builds while relaying is disabled.
        let words = (starts * (BUILD_WINDOW.as_secs() + 2)).div_ceil(2) as usize;
        Self::allocate(budget, class, words, BUILD_WINDOW, None)
    }

    fn allocate(
        budget: &Budget,
        class: Class,
        words: usize,
        window: Duration,
        per_second: Option<u32>,
    ) -> Result<Self> {
        let permit = budget.charge(class, words * 16 + 1024)?;
        Ok(Self::with(permit, words, window, per_second))
    }

    fn with(permit: Charge, words: usize, window: Duration, per_second: Option<u32>) -> Self {
        Self {
            current: vec![0; words].into_boxed_slice(),
            previous: vec![0; words].into_boxed_slice(),
            epoch: None,
            window,
            per_second,
            second: Allowance::default(),
            key: None,
            _permit: permit,
        }
    }

    pub(in super::super) fn build(&mut self, env: &mut impl Env, token: &[u8; 32]) -> Result<()> {
        self.check(env, 0, token)
    }

    pub(super) fn packet(&mut self, env: &mut impl Env, body: &[u8; 1024]) -> Result<()> {
        self.check(env, 0, &packet_key(body))
    }

    /// An endpoint filter that records nothing, as one past its capacity.
    #[cfg(test)]
    pub(crate) fn unrecording(budget: &Budget) -> Self {
        let permit = budget.charge(Class::Control, 1024).unwrap();
        Self::with(permit, 1, LIFETIME, Some(0))
    }

    /// New keys recorded per second, when the filter is rate bound.
    #[cfg(test)]
    pub(crate) fn per_second(&self) -> Option<u32> {
        self.per_second
    }

    /// Draws the key on first use, so the filter can then be checked with
    /// the clock alone. A key from a failed draw is never kept: the filter
    /// stays unkeyed and refuses.
    pub(crate) fn keyed(&mut self, env: &mut impl Env) -> std::result::Result<Keyed<'_>, Refused> {
        if self.key.is_none() {
            let mut secret = Zeroizing::new([0; 32]);
            env.fill(&mut *secret);
            if env.random_failed() {
                return Err(Refused::Random);
            }
            self.key = Some(hmac::Key::new(hmac::HMAC_SHA256, &*secret));
        }
        Ok(Keyed(self))
    }

    pub(super) fn message(
        &mut self,
        env: &mut impl Env,
        receive_id: u32,
        wire: &[u8],
    ) -> Result<()> {
        // Only the exact nested message is a replay, and the same wire can
        // legitimately cross a local endpoint and then a local gateway.
        self.check(env, receive_id, wire)
    }

    fn check(&mut self, env: &mut impl Env, scope: u32, data: &[u8]) -> Result<()> {
        let now = env.now();
        Ok(self.keyed(env)?.0.check_at(now, scope, data, None)?)
    }

    fn check_at(
        &mut self,
        now: Instant,
        scope: u32,
        data: &[u8],
        share: Option<(&mut Allowance, u32)>,
    ) -> std::result::Result<(), Refused> {
        let start = self.epoch.get_or_insert(now);
        let elapsed = now.saturating_duration_since(*start);
        if elapsed >= self.window {
            *start = now;
            std::mem::swap(&mut self.previous, &mut self.current);
            self.current.fill(0);
            if elapsed >= 2 * self.window {
                self.previous.fill(0);
            }
        }
        // Every caller reaches here through `keyed`.
        let key = self.key.as_ref().expect("keyed filter");
        let mut digest = hmac::Context::with_key(key);
        digest.update(&scope.to_be_bytes());
        digest.update(data);
        let tag = digest.sign();
        let mut current = true;
        let mut previous = true;
        let mut locations = [(0usize, 0u64); 8];
        for (pos, bytes) in locations.iter_mut().zip(tag.as_ref().as_chunks::<4>().0) {
            let n = u32::from_be_bytes(*bytes) as usize;
            let index = (n >> 6) % self.current.len();
            let bit = 1 << (n & 63);
            current &= self.current[index] & bit != 0;
            previous &= self.previous[index] & bit != 0;
            *pos = (index, bit);
        }
        if current || previous {
            return Err(Refused::Replay);
        }
        // A short budget must throttle new traffic instead of erasing live
        // evidence or approaching saturation. Duplicate probes cost no slot,
        // and a key one tunnel cannot record costs no other tunnel's.
        if let Some(rate) = self.per_second {
            let mut share = share;
            let tunnel_room = share
                .as_mut()
                .is_none_or(|(tunnel, limit)| tunnel.room(now, *limit));
            if !tunnel_room || !self.second.room(now, rate) {
                return Err(Refused::Full);
            }
            self.second.spend();
            if let Some((tunnel, _)) = share {
                tunnel.spend();
            }
        }
        for (index, bit) in locations {
            self.current[index] |= bit;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::Simulation;
    use std::time::UNIX_EPOCH;

    #[test]
    fn a_filter_keyed_by_a_failed_draw_keeps_no_key_and_refuses() {
        let budget = Budget::new(64).unwrap();
        let env = Simulation::new(UNIX_EPOCH).env(9);
        let mut failed = crate::sim::Failed(env);
        let mut endpoints = Filter::endpoints(&budget, Class::Control).unwrap();
        assert!(matches!(endpoints.keyed(&mut failed), Err(Refused::Random)));
        assert!(endpoints.key.is_none());
        assert_eq!(endpoints.build(&mut failed, &[7; 32]), Err(Error::Random));
        assert!(endpoints.key.is_none());
    }

    #[test]
    fn the_endpoint_filter_is_one_mebibyte_per_array_charged_to_its_class() {
        let budget = Budget::new(64).unwrap();
        let before = budget.used(Class::Control);
        let endpoints = Filter::endpoints(&budget, Class::Control).unwrap();
        assert_eq!(endpoints.current.len() * 8, 1024 * 1024);
        assert_eq!(endpoints.previous.len(), endpoints.current.len());
        // Sixteen bits per key across the window and its straddle second.
        let rate = endpoints.per_second.unwrap();
        assert_eq!(rate, 872);
        assert!(u64::from(rate) * 601 <= ENDPOINT_WORDS as u64 * 4);
        assert_eq!(budget.used(Class::Control) - before, ENDPOINT_BYTES);
        assert_eq!(budget.used(Class::Relay), 0);
        drop(endpoints);
        assert_eq!(budget.used(Class::Control), before);
    }

    #[test]
    fn each_tunnel_records_its_equal_share_and_never_below_the_floor() {
        let budget = Budget::new(64).unwrap();
        let mut env = Simulation::new(UNIX_EPOCH).env(97);
        let now = env.now();
        let mut filter = Filter::endpoints(&budget, Class::Control).unwrap();
        let rate = filter.per_second.unwrap();
        let mut keyed = filter.keyed(&mut env).unwrap();
        let mut next = 0u32;
        let mut body = || {
            next += 1;
            let mut body = [0; 1024];
            body[..4].copy_from_slice(&next.to_be_bytes());
            body
        };
        // One of four tunnels records a quarter of the rate.
        let mut quarter = Allowance::default();
        for _ in 0..rate / 4 {
            assert_eq!(keyed.packet(now, &body(), &mut quarter, 4), Ok(()));
        }
        assert_eq!(
            keyed.packet(now, &body(), &mut quarter, 4),
            Err(Refused::Full)
        );
        // Among more tunnels than the rate can share, each keeps the floor.
        let mut floor = Allowance::default();
        for _ in 0..TUNNEL_FLOOR {
            assert_eq!(keyed.packet(now, &body(), &mut floor, 4096), Ok(()));
        }
        assert_eq!(
            keyed.packet(now, &body(), &mut floor, 4096),
            Err(Refused::Full)
        );
    }

    #[test]
    fn sizing_scales_with_bandwidth_and_throttling_keeps_live_evidence() {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH);
        let mut env = sim.env(98);
        let mut small = Filter::new(&budget, Some(1024)).unwrap();
        let large = Filter::new(&budget, None).unwrap();
        assert!(small.current.len() < large.current.len());
        let rate = small.per_second.unwrap();
        for n in 0..rate {
            small.message(&mut env, 1, &n.to_be_bytes()).unwrap();
        }
        assert_eq!(
            small.message(&mut env, 1, &rate.to_be_bytes()),
            Err(Error::Full)
        );
        assert_eq!(
            small.message(&mut env, 1, &0u32.to_be_bytes()),
            Err(Error::Replay)
        );
        sim.advance(Duration::from_secs(1));
        small.message(&mut env, 1, &rate.to_be_bytes()).unwrap();
        sim.advance(Duration::from_secs(599));
        assert_eq!(
            small.message(&mut env, 1, &rate.to_be_bytes()),
            Err(Error::Replay)
        );
    }

    #[test]
    fn refused_replay_protection_spans_two_rotations() {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH);
        let mut env = sim.env(99);
        let mut filter = Filter::builds(&budget, Class::Control, 64).unwrap();
        filter.build(&mut env, &[8; 32]).unwrap();
        sim.advance(BUILD_WINDOW - Duration::from_secs(1));
        filter.build(&mut env, &[7; 32]).unwrap();
        sim.advance(Duration::from_secs(1));
        assert_eq!(filter.build(&mut env, &[7; 32]), Err(Error::Replay));
        sim.advance(BUILD_WINDOW - Duration::from_secs(1));
        assert_eq!(filter.build(&mut env, &[7; 32]), Err(Error::Replay));
        sim.advance(Duration::from_secs(1));
        filter.build(&mut env, &[7; 32]).unwrap();
    }
}
