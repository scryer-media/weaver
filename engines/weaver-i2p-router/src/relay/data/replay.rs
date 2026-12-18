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

pub(in super::super) struct Filter {
    current: Box<[u64]>,
    previous: Box<[u64]>,
    epoch: Option<Instant>,
    window: Duration,
    per_second: Option<u32>,
    second: Option<(Instant, u32)>,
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
        Ok(Self {
            current: vec![0; words].into_boxed_slice(),
            previous: vec![0; words].into_boxed_slice(),
            epoch: None,
            window,
            per_second,
            second: None,
            key: None,
            _permit: permit,
        })
    }

    pub(in super::super) fn build(&mut self, env: &mut impl Env, token: &[u8; 32]) -> Result<()> {
        self.check(env, 0, token)
    }

    pub(super) fn packet(&mut self, env: &mut impl Env, body: &[u8; 1024]) -> Result<()> {
        // Bind the clear IV to the first chained ciphertext block, across
        // all tunnels. A simultaneous change in both must not bypass it.
        let combined: [u8; 16] = std::array::from_fn(|i| body[i] ^ body[16 + i]);
        self.check(env, 0, &combined)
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
        let key = self.key.get_or_insert_with(|| {
            let mut secret = Zeroizing::new([0; 32]);
            env.fill(&mut *secret);
            hmac::Key::new(hmac::HMAC_SHA256, &*secret)
        });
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
            return Err(Error::Replay);
        }
        // A short budget must throttle new traffic instead of erasing live
        // evidence or approaching saturation. Duplicate probes cost no slot.
        if let Some(rate) = self.per_second {
            let (start, used) = self.second.get_or_insert((now, 0));
            if now.saturating_duration_since(*start) >= Duration::from_secs(1) {
                *start = now;
                *used = 0;
            }
            if *used >= rate {
                return Err(Error::Full);
            }
            *used += 1;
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
