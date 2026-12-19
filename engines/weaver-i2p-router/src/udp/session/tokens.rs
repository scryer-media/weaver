// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SSU2 tokens. The tokens this router issues, in Retry and New Token
//! blocks, are a keyed MAC of the peer's address, port and a time
//! bucket, so they are checked by recomputation and need no table. The
//! tokens peers issue to us are kept in one bounded table.

use super::*;
use aws_lc_rs::hmac;
use std::{collections::BTreeSet, net::IpAddr};

/// A secret is used for one epoch and still checked during the next.
const EPOCH: u32 = 3600;
/// Tokens received from peers that are kept for later connections.
pub(super) const HELD: usize = 512;
/// A held token is used only when it outlives this many seconds, so
/// the peer still accepts it when the Session Request arrives.
const MARGIN: u32 = 10;
/// A peer may not make us keep its token longer than this.
const HOLD_MAX: u32 = 2 * EPOCH;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    /// Sent in a Retry and used at once: valid for 8 to 16 seconds.
    Retry,
    /// Sent in a New Token block for a later connection: valid for 30
    /// to 60 minutes.
    Session,
}

impl Kind {
    fn bucket(self) -> u32 {
        match self {
            Self::Retry => 8,
            Self::Session => EPOCH / 2,
        }
    }
    fn tag(self) -> u8 {
        match self {
            Self::Retry => 1,
            Self::Session => 2,
        }
    }
}

// A token is accepted in its own bucket and the next, so the longest
// lived one must still find its secret, which is kept for two epochs.
const _: () = assert!(2 * (EPOCH / 2) <= EPOCH);

#[derive(Default)]
pub(super) struct Minter {
    // The secrets of the current and the previous epoch.
    keys: [Option<(u32, hmac::Key)>; 2],
}

impl Minter {
    /// Called with the wall clock before any mint or check, so the
    /// current epoch always has its own random secret.
    pub fn rotate(&mut self, env: &mut impl Env, sec: u32) {
        let epoch = sec / EPOCH;
        if self.keys[0].as_ref().is_some_and(|(e, _)| *e == epoch) {
            return;
        }
        let previous = self.keys[0]
            .take()
            .filter(|(e, _)| e.checked_add(1) == Some(epoch));
        let secret = Zeroizing::new(random::<32>(env));
        self.keys = [
            Some((epoch, hmac::Key::new(hmac::HMAC_SHA256, &*secret))),
            previous,
        ];
    }

    fn mac(key: &hmac::Key, kind: Kind, addr: SocketAddr, bucket: u32) -> u64 {
        let mut input = [0; 1 + 16 + 2 + 4];
        input[0] = kind.tag();
        input[1..17].copy_from_slice(&match addr.ip().to_canonical() {
            IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
            IpAddr::V6(v6) => v6.octets(),
        });
        input[17..19].copy_from_slice(&addr.port().to_be_bytes());
        input[19..].copy_from_slice(&bucket.to_be_bytes());
        let tag = hmac::sign(key, &input);
        // Zero asks for a token in a Session Request and is never one.
        u64::from_be_bytes(tag.as_ref()[..8].try_into().unwrap()).max(1)
    }

    /// The token for `addr` and the wall time it stops being accepted.
    pub fn mint(&self, kind: Kind, addr: SocketAddr, sec: u32) -> Option<(u64, u32)> {
        let (epoch, key) = self.keys[0].as_ref()?;
        if *epoch != sec / EPOCH {
            return None;
        }
        let bucket = sec / kind.bucket();
        let expires = (bucket + 2).checked_mul(kind.bucket())?;
        Some((Self::mac(key, kind, addr, bucket), expires))
    }

    /// Whether `token` is one this router issued to `addr` and still
    /// accepts.
    pub fn check(&self, kind: Kind, addr: SocketAddr, token: u64, sec: u32) -> bool {
        let bucket = sec / kind.bucket();
        self.keys.iter().flatten().any(|(_, key)| {
            [Some(bucket), bucket.checked_sub(1)]
                .into_iter()
                .flatten()
                .any(|b| Self::mac(key, kind, addr, b) == token)
        })
    }
}

type Key = (RouterHash, SocketAddr);

/// The last token each peer gave us for its endpoint. Only the last is
/// kept, and the entry that expires first makes room when full.
#[derive(Default)]
pub(super) struct Held {
    tokens: HashMap<Key, (u64, u32)>,
    order: BTreeSet<(u32, Key)>,
}

impl Held {
    pub fn insert(
        &mut self,
        peer: RouterHash,
        addr: SocketAddr,
        token: u64,
        expires: u32,
        sec: u32,
    ) {
        if token == 0 || expires <= sec.saturating_add(MARGIN) {
            return;
        }
        let expires = expires.min(sec.saturating_add(HOLD_MAX));
        self.remove(&(peer, addr));
        if self.tokens.len() >= HELD
            && let Some(first) = self.order.pop_first()
        {
            self.tokens.remove(&first.1);
        }
        self.tokens.insert((peer, addr), (token, expires));
        self.order.insert((expires, (peer, addr)));
    }

    /// A token is used once: it leaves the table when taken.
    pub fn take(&mut self, peer: RouterHash, addr: SocketAddr, sec: u32) -> Option<u64> {
        let (token, expires) = self.remove(&(peer, addr))?;
        (expires > sec.saturating_add(MARGIN)).then_some(token)
    }

    fn remove(&mut self, key: &Key) -> Option<(u64, u32)> {
        let entry = self.tokens.remove(key)?;
        self.order.remove(&(entry.1, *key));
        Some(entry)
    }

    /// Our own address changed: no token issued to the old one holds.
    pub fn clear(&mut self) {
        self.tokens.clear();
        self.order.clear();
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.tokens.len()
    }
}

/// How many Retry messages one /24 or /64 is sent per second.
pub(crate) const PREFIX_PER_SECOND: u8 = 4;
/// Prefixes tracked at once. A new prefix past this waits until a
/// tracked one's second has passed.
pub(super) const PREFIXES: usize = 256;

/// Bounds what a spoofed source prefix can make us send.
#[derive(Default)]
pub(super) struct PrefixRate {
    counts: HashMap<[u8; 8], (Instant, u8)>,
    order: VecDeque<(Instant, [u8; 8])>,
}

impl PrefixRate {
    pub fn allow(&mut self, ip: IpAddr, now: Instant) -> bool {
        while let Some(&(until, key)) = self.order.front()
            && until <= now
        {
            self.order.pop_front();
            if self.counts.get(&key).is_some_and(|(t, _)| *t == until) {
                self.counts.remove(&key);
            }
        }
        let key = tcp::prefix(ip);
        if let Some((_, used)) = self.counts.get_mut(&key) {
            if *used >= PREFIX_PER_SECOND {
                return false;
            }
            *used += 1;
            return true;
        }
        if self.counts.len() >= PREFIXES {
            return false;
        }
        let until = now + Duration::from_secs(1);
        self.counts.insert(key, (until, 1));
        self.order.push_back((until, key));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(n: u8) -> RouterHash {
        RouterHash::new([n; 32])
    }
    fn addr(n: u8) -> SocketAddr {
        SocketAddr::from(([192, 0, 2, n], 9000))
    }

    #[test]
    fn issued_tokens_check_by_recomputation_and_expire() {
        let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(5);
        let mut minter = Minter::default();
        let start = 1_750_000_000;
        minter.rotate(&mut env, start);
        for kind in [Kind::Retry, Kind::Session] {
            let (token, expires) = minter.mint(kind, addr(1), start).unwrap();
            assert!(minter.check(kind, addr(1), token, start));
            assert!(minter.check(kind, addr(1), token, expires - 1));
            assert!(!minter.check(kind, addr(1), token, expires));
            assert!(!minter.check(kind, addr(2), token, start));
            assert!(!minter.check(kind, SocketAddr::from(([192, 0, 2, 1], 9001)), token, start));
        }
        let (retry, _) = minter.mint(Kind::Retry, addr(1), start).unwrap();
        assert!(!minter.check(Kind::Session, addr(1), retry, start));
        // A session token minted at the end of an epoch is still accepted
        // under the next epoch's secret, and not after it expires.
        let late = (start / EPOCH + 1) * EPOCH - 1;
        minter.rotate(&mut env, late);
        let (token, expires) = minter.mint(Kind::Session, addr(1), late).unwrap();
        minter.rotate(&mut env, expires - 1);
        assert!(minter.check(Kind::Session, addr(1), token, expires - 1));
        minter.rotate(&mut env, expires + EPOCH);
        assert!(!minter.check(Kind::Session, addr(1), token, expires - 1));
    }

    #[test]
    fn held_tokens_are_bounded_single_use_and_keyed_by_endpoint() {
        let sec = 1_000_000;
        let mut held = Held::default();
        held.insert(peer(1), addr(1), 7, sec + 600, sec);
        assert_eq!(held.take(peer(1), addr(2), sec), None);
        assert_eq!(held.take(peer(2), addr(1), sec), None);
        assert_eq!(held.take(peer(1), addr(1), sec), Some(7));
        assert_eq!(held.take(peer(1), addr(1), sec), None);
        // Only the last token for an endpoint is kept.
        held.insert(peer(1), addr(1), 8, sec + 600, sec);
        held.insert(peer(1), addr(1), 9, sec + 600, sec);
        assert_eq!(held.len(), 1);
        assert_eq!(held.take(peer(1), addr(1), sec), Some(9));
        // Expired, nearly expired and zero tokens are not kept or used.
        held.insert(peer(1), addr(1), 0, sec + 600, sec);
        held.insert(peer(1), addr(2), 3, sec + MARGIN, sec);
        assert_eq!(held.len(), 0);
        held.insert(peer(1), addr(3), 3, sec + 600, sec);
        assert_eq!(held.take(peer(1), addr(3), sec + 600 - MARGIN), None);
        // Full: the entry that expires first makes room.
        for n in 0..HELD as u32 {
            let p = RouterHash::new({
                let mut h = [0; 32];
                h[..4].copy_from_slice(&n.to_be_bytes());
                h
            });
            held.insert(p, addr(1), 1, sec + 1000 + n, sec);
        }
        held.insert(peer(200), addr(1), 5, sec + 5000, sec);
        assert_eq!(held.len(), HELD);
        assert_eq!(held.take(RouterHash::new([0; 32]), addr(1), sec), None);
        assert_eq!(held.take(peer(200), addr(1), sec), Some(5));
    }

    #[test]
    fn retries_are_bounded_per_prefix_and_in_the_prefixes_tracked() {
        let start = crate::sim::Simulation::new(std::time::UNIX_EPOCH)
            .env(1)
            .now();
        let mut rate = PrefixRate::default();
        let v4 = |c: u8, d: u8| IpAddr::from([198, 51, c, d]);
        for d in 0..PREFIX_PER_SECOND {
            assert!(rate.allow(v4(0, d), start));
        }
        assert!(!rate.allow(v4(0, 200), start));
        assert!(rate.allow(v4(1, 1), start));
        let v6 = |interface: u16| IpAddr::from([0x2001, 0xdb8, 0, 1, 0, 0, 0, interface]);
        for i in 0..PREFIX_PER_SECOND {
            assert!(rate.allow(v6(u16::from(i)), start));
        }
        assert!(!rate.allow(v6(999), start));
        let second = start + Duration::from_secs(1);
        assert!(rate.allow(v4(0, 200), second));
        // The table holds at most PREFIXES prefixes in one second.
        let mut rate = PrefixRate::default();
        for n in 0..PREFIXES {
            assert!(rate.allow(IpAddr::from([10, (n >> 8) as u8, n as u8, 1]), start));
        }
        assert!(!rate.allow(IpAddr::from([11, 0, 0, 1]), start));
        assert!(rate.allow(IpAddr::from([11, 0, 0, 1]), second));
        assert!(rate.counts.len() <= PREFIXES && rate.order.len() <= PREFIXES);
    }
}
