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

pub(super) struct Filter {
    current: Box<[u64]>,
    previous: Box<[u64]>,
    epoch: Option<Instant>,
    key: Option<hmac::Key>,
    _permit: Charge,
}

impl Filter {
    pub(super) fn new(budget: &Budget) -> Result<Self> {
        let words = budget.limit(Class::Relay) / (6 * size_of::<u64>());
        let permit = budget.charge(Class::Relay, words * 16 + 1024)?;
        Ok(Self {
            current: vec![0; words].into_boxed_slice(),
            previous: vec![0; words].into_boxed_slice(),
            epoch: None,
            key: None,
            _permit: permit,
        })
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
        if elapsed >= LIFETIME {
            *start = now;
            std::mem::swap(&mut self.previous, &mut self.current);
            self.current.fill(0);
            if elapsed >= 2 * LIFETIME {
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
        for (pos, bytes) in locations.iter_mut().zip(tag.as_ref().chunks_exact(4)) {
            let n = u32::from_be_bytes(bytes.try_into().unwrap()) as usize;
            let index = (n >> 6) % self.current.len();
            let bit = 1 << (n & 63);
            current &= self.current[index] & bit != 0;
            previous &= self.previous[index] & bit != 0;
            *pos = (index, bit);
        }
        if current || previous {
            return Err(Error::Replay);
        }
        for (index, bit) in locations {
            self.current[index] |= bit;
        }
        Ok(())
    }
}
