// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SSU2 tokens. A Retry token is a keyed MAC of the peer's address,
//! port, the connection IDs of the request it answers and a time bucket,
//! checked by recomputation, and spent once.
//! Its buckets and secrets follow the monotonic clock: a wall clock
//! that steps back cannot reopen a bucket whose spent tokens were
//! already forgotten. A
//! New Token is a random value stored with the address it was issued
//! to. The tokens peers issue to us are kept in one bounded table.

use super::*;
use crate::budget::{Shrink, ordered_bytes, table_bytes};
use aws_lc_rs::{constant_time, hmac};
use std::{
    collections::{BTreeSet, HashSet},
    net::IpAddr,
};

/// A secret is used for one epoch and still checked during the next.
const EPOCH: u32 = 3600;
/// Tokens received from peers that are kept for later connections.
pub(super) const HELD: usize = 512;
/// A held token is used only when it outlives this many seconds, so
/// the peer still accepts it when the Session Request arrives.
const MARGIN: u32 = 10;
/// A peer may not make us keep its token longer than this.
const HOLD_MAX: u32 = 2 * EPOCH;
/// A Retry token is accepted in the bucket it was minted in and the
/// next: for 8 to 16 seconds.
pub(super) const RETRY_BUCKET: u32 = 8;
/// Retry tokens recorded as spent per bucket. Only a token that verifies
/// is recorded, and one verifies only for the address, port, connection
/// IDs and bucket it was minted for: the sender must have received the
/// Retry at that address, so a spoofed source cannot add one. A full set
/// never refuses a token: one that verifies past it is accepted without
/// being recorded, so hosts that fill a bucket keep no newcomer out. A
/// replay of such a token names the same connection IDs and so the same
/// pending handshake, and each attempt it makes is still charged to the
/// challenge shares and the per-address handshake rate.
pub(super) const SPENT: usize = 1024;

// A Retry token's bucket outlives neither of the secrets it is checked
// under.
const _: () = assert!(2 * RETRY_BUCKET <= EPOCH);

#[derive(Default)]
pub(super) struct Minter {
    // The monotonic instant second zero counts from, set at the first
    // rotation. Buckets and epochs are seconds since it, so they never
    // decrease within a run.
    origin: Option<Instant>,
    // The latest bucket checked. An instant read before an earlier check
    // counts as this bucket, so no check prunes a newer spent set.
    latest: u32,
    // The secrets of the current and the previous epoch.
    keys: [Option<(u32, hmac::Key)>; 2],
    // Tokens already spent, by the bucket they were minted in. Only the
    // two buckets accepted at the last check are kept, so each bucket
    // `check` accepts has a slot to be recorded in.
    spent: [Option<(u32, HashSet<u64>)>; 2],
}

impl Minter {
    /// Seconds since the origin, or None before the first rotation.
    fn seconds(&self, now: Instant) -> Option<u32> {
        let elapsed = now.saturating_duration_since(self.origin?).as_secs();
        Some(u32::try_from(elapsed).unwrap_or(u32::MAX))
    }

    /// Called with the monotonic clock before any mint or check, so the
    /// current epoch always has its own random secret.
    pub fn rotate(&mut self, env: &mut impl Env, now: Instant) {
        let sec = match self.seconds(now) {
            Some(sec) => sec,
            None => {
                self.origin = Some(now);
                0
            }
        };
        let epoch = sec / EPOCH;
        if self.keys[0].as_ref().is_some_and(|(e, _)| *e == epoch) {
            return;
        }
        let previous = self.keys[0]
            .take()
            .filter(|(e, _)| e.checked_add(1) == Some(epoch));
        let secret = Zeroizing::new(random::<32>(env));
        // No token is minted or checked under a secret from a failed
        // draw: the epoch is left without one, so mint and check fail.
        if env.random_failed() {
            self.keys = [None, None];
            return;
        }
        self.keys = [
            Some((epoch, hmac::Key::new(hmac::HMAC_SHA256, &*secret))),
            previous,
        ];
    }

    // The connection IDs are part of the MAC: a peer keeps them from a
    // Retry to the Session Request that answers it, and draws new ones
    // for a new attempt, so a host whose token was spent on a refused
    // attempt is minted a different one at once, while a replay of that
    // request names the spent token again.
    fn mac(key: &hmac::Key, addr: SocketAddr, ids: Ids, bucket: u32) -> [u8; 8] {
        let mut input = [0; 1 + 16 + 2 + 16 + 4];
        input[0] = 1;
        input[1..17].copy_from_slice(&match addr.ip().to_canonical() {
            IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
            IpAddr::V6(v6) => v6.octets(),
        });
        input[17..19].copy_from_slice(&addr.port().to_be_bytes());
        input[19..27].copy_from_slice(&ids.local.to_be_bytes());
        input[27..35].copy_from_slice(&ids.remote.to_be_bytes());
        input[35..].copy_from_slice(&bucket.to_be_bytes());
        let tag = hmac::sign(key, &input);
        let mut token: [u8; 8] = tag.as_ref()[..8].try_into().unwrap();
        // Zero asks for a token in a Session Request and is never one.
        if token == [0; 8] {
            token[7] = 1;
        }
        token
    }

    /// The Retry token for a request from `addr` with `ids`, and the
    /// second since the origin it stops being accepted at.
    pub fn mint(&self, addr: SocketAddr, ids: Ids, now: Instant) -> Option<(u64, u32)> {
        let sec = self.seconds(now)?;
        let (epoch, key) = self.keys[0].as_ref()?;
        if *epoch != sec / EPOCH {
            return None;
        }
        let bucket = sec / RETRY_BUCKET;
        let expires = (bucket + 2).checked_mul(RETRY_BUCKET)?;
        Some((
            u64::from_be_bytes(Self::mac(key, addr, ids, bucket)),
            expires,
        ))
    }

    /// The bucket `token` was minted in, when it is a Retry token this
    /// router issued to `addr` for a request with `ids`, is still
    /// accepted and was not spent. Every candidate is compared, in
    /// constant time.
    pub fn check(&mut self, addr: SocketAddr, ids: Ids, token: u64, now: Instant) -> Option<u32> {
        let current = (self.seconds(now)? / RETRY_BUCKET).max(self.latest);
        self.latest = current;
        self.prune(current);
        let offered = token.to_be_bytes();
        let mut found = None;
        for (_, key) in self.keys.iter().flatten() {
            for bucket in [Some(current), current.checked_sub(1)]
                .into_iter()
                .flatten()
            {
                let matched = constant_time::verify_slices_are_equal(
                    &Self::mac(key, addr, ids, bucket),
                    &offered,
                )
                .is_ok();
                if matched {
                    found = Some(bucket);
                }
            }
        }
        let bucket = found?;
        let unspent = match self.spent.iter().flatten().find(|(b, _)| *b == bucket) {
            Some((_, set)) => !set.contains(&token),
            // After the prune every slot holds an accepted bucket, so one
            // missing from them has a free slot to be recorded in.
            None => self.spent.iter().any(Option::is_none),
        };
        unspent.then_some(bucket)
    }

    /// Records a token `check` accepted, so it is never accepted again,
    /// while its bucket's set has room. A bucket with no slot takes the
    /// one furthest from it.
    pub fn spend(&mut self, bucket: u32, token: u64) {
        if let Some((_, set)) = self.spent.iter_mut().flatten().find(|(b, _)| *b == bucket) {
            if set.len() < SPENT {
                set.insert(token);
            }
            return;
        }
        // A free slot ranks above every held one.
        if let Some(slot) = self
            .spent
            .iter_mut()
            .max_by_key(|slot| slot.as_ref().map_or(u32::MAX, |(b, _)| b.abs_diff(bucket)))
        {
            *slot = Some((bucket, HashSet::from([token])));
        }
    }

    /// Heap bytes the spent sets hold.
    pub fn bytes(&self) -> usize {
        self.spent
            .iter()
            .flatten()
            .map(|(_, set)| table_bytes::<u64>(set.capacity()))
            .sum()
    }

    /// Forgets the spent sets of buckets no longer accepted at `now`.
    pub fn expire(&mut self, now: Instant) {
        if let Some(sec) = self.seconds(now) {
            self.latest = (sec / RETRY_BUCKET).max(self.latest);
            self.prune(self.latest);
        }
    }

    /// When a spent set is next forgotten: once its bucket and the next
    /// have passed.
    pub fn next_release(&self) -> Option<Instant> {
        let origin = self.origin?;
        self.spent
            .iter()
            .flatten()
            .map(|&(bucket, _)| {
                origin + Duration::from_secs(u64::from(bucket + 2) * u64::from(RETRY_BUCKET))
            })
            .min()
    }

    /// Keeps only the buckets `check` accepts at `current`: the current
    /// one and the one before. `current` never decreases, so a bucket
    /// pruned here is never accepted again.
    fn prune(&mut self, current: u32) {
        for slot in &mut self.spent {
            if slot
                .as_ref()
                .is_some_and(|(b, _)| *b != current && Some(*b) != current.checked_sub(1))
            {
                *slot = None;
            }
        }
    }
}

/// Tokens this router issued for one kind of expected connection, one
/// per address. A new token for an address replaces the one before it.
pub(super) struct Issued {
    tokens: HashMap<SocketAddr, (u64, Instant)>,
    expiry: BTreeSet<(Instant, SocketAddr)>,
    cap: usize,
}

impl Issued {
    pub fn new(cap: usize) -> Self {
        Self {
            tokens: HashMap::new(),
            expiry: BTreeSet::new(),
            cap,
        }
    }

    fn prune(&mut self, now: Instant) {
        while let Some(&(until, addr)) = self.expiry.first()
            && until <= now
        {
            self.expiry.pop_first();
            self.tokens.remove(&addr);
        }
    }

    /// Heap bytes the table and its expiry order hold.
    pub fn bytes(&self) -> usize {
        table_bytes::<(SocketAddr, (u64, Instant))>(self.tokens.capacity())
            + ordered_bytes::<(Instant, SocketAddr)>(self.expiry.len())
    }

    /// Forgets expired tokens and gives back spare room.
    pub fn expire(&mut self, now: Instant) {
        self.prune(now);
        self.tokens.shrink();
    }

    /// When the next token expires.
    pub fn next_expiry(&self) -> Option<Instant> {
        self.expiry.first().map(|&(until, _)| until)
    }

    /// Whether a token for `addr` fits: the table has room or already
    /// holds one for it.
    pub fn room(&mut self, addr: SocketAddr, now: Instant) -> bool {
        self.prune(now);
        self.tokens.len() < self.cap || self.tokens.contains_key(&addr)
    }

    /// Stores `token` for `addr` until `until`. When full, the token
    /// that expires first makes room.
    pub fn insert(&mut self, addr: SocketAddr, token: u64, until: Instant, now: Instant) {
        self.prune(now);
        self.remove(addr);
        if self.tokens.len() >= self.cap
            && let Some((_, first)) = self.expiry.pop_first()
        {
            self.tokens.remove(&first);
        }
        self.tokens.insert(addr, (token, until));
        self.expiry.insert((until, addr));
    }

    /// Whether `token` is the live token issued to `addr`, compared in
    /// constant time.
    pub fn matches(&self, addr: SocketAddr, token: u64, now: Instant) -> bool {
        self.tokens.get(&addr).is_some_and(|&(stored, until)| {
            until > now
                && constant_time::verify_slices_are_equal(
                    &stored.to_be_bytes(),
                    &token.to_be_bytes(),
                )
                .is_ok()
        })
    }

    /// A token is used once.
    pub fn remove(&mut self, addr: SocketAddr) {
        if let Some((_, until)) = self.tokens.remove(&addr) {
            self.expiry.remove(&(until, addr));
        }
    }

    pub fn live(&self, addr: SocketAddr, now: Instant) -> bool {
        self.tokens
            .get(&addr)
            .is_some_and(|&(_, until)| until > now)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.tokens.len()
    }

    #[cfg(test)]
    pub fn get(&self, addr: SocketAddr) -> Option<u64> {
        self.tokens.get(&addr).map(|&(token, _)| token)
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

    /// Heap bytes the table and its order hold.
    pub fn bytes(&self) -> usize {
        table_bytes::<(Key, (u64, u32))>(self.tokens.capacity())
            + ordered_bytes::<(u32, Key)>(self.order.len())
    }

    /// Forgets tokens `take` would no longer return at `sec` and gives
    /// back spare room.
    pub fn expire(&mut self, sec: u32) {
        while let Some(&(expires, key)) = self.order.first()
            && expires <= sec.saturating_add(MARGIN)
        {
            self.order.pop_first();
            self.tokens.remove(&key);
        }
        self.tokens.shrink();
    }

    /// The second the next token stops being returned.
    pub fn next_expiry(&self) -> Option<u32> {
        self.order
            .first()
            .map(|&(expires, _)| expires.saturating_sub(MARGIN))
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

/// How many Retry messages one /24 or /64 is sent in the second after
/// its first.
pub(crate) const PREFIX_PER_SECOND: u8 = 4;
/// The smallest datagram answered with a Retry: a 32-byte header, a
/// DateTime and an IPv4 Address block, and a 16-byte tag. A Retry is
/// never larger than the request, and never smaller than this.
pub(crate) const SMALLEST_RETRY: usize = 32 + 7 + 9 + 16;
/// Prefixes tracked at once. An entry lives one second, and the
/// handshake meter admits at most 1.25 seconds of its rate in any second
/// (its burst is 250 ms) plus one datagram, so in any second fewer
/// requests can be answered than this table holds. Spoofed sources
/// cannot fill it, and every answered prefix is counted.
pub(crate) const PREFIXES: usize =
    (crate::udp::HANDSHAKE_KIB as usize * 1024 * 5 / 4) / SMALLEST_RETRY + 1;

/// Datagrams one /24 or /64 is admitted to the tokenless handshake lane
/// in the second after its first: twice the Retry messages it can be
/// sent, leaving room for probes and requests that are not answered.
pub(crate) const HANDSHAKES_PER_SECOND: u8 = 2 * PREFIX_PER_SECOND;
/// Prefixes whose tokenless handshake input is counted at once. Only
/// admitted datagrams are counted, and the handshake meter admits at most
/// 1.25 seconds of its rate in any second plus one datagram, of at least
/// the smallest datagram received, so the table never fills and every
/// admitted prefix is counted.
pub(crate) const HANDSHAKE_PREFIXES: usize =
    (crate::udp::HANDSHAKE_KIB as usize * 1024 * 5 / 4) / crate::udp::SMALLEST_INPUT + 1;

/// Token checks for one /24 or /64 in the second after its first.
pub(crate) const TOKEN_CHECKS_PER_SECOND: u8 = 16;
/// Prefixes whose token checks are counted at once.
pub(crate) const TOKEN_PREFIXES: usize = 1024;

/// Bounds how many Retry messages one victim prefix is sent. A Retry is
/// never larger than the datagram that asked for it, so this bounds
/// reflection, not amplification.
pub(super) type Retries = PrefixRate<PREFIXES, PREFIX_PER_SECOND>;
/// Each prefix's own share of token checks, spent before the check, so
/// tokens that fail from other prefixes cannot use it up.
pub(super) type TokenChecks = PrefixRate<TOKEN_PREFIXES, TOKEN_CHECKS_PER_SECOND>;
/// Each prefix's own share of the tokenless handshake lane, so sources
/// that send past what they can be answered cannot use up the lane for a
/// prefix that has sent nothing.
pub(super) type Handshakes = PrefixRate<HANDSHAKE_PREFIXES, HANDSHAKES_PER_SECOND>;

/// Token checks a second for datagrams whose prefix has used its share
/// or cannot be recorded, shared by all of them. A check is two keyed
/// lookups and at most four HMAC-SHA256 tags over 39 bytes, so this is a
/// few milliseconds of work a second; past it a token datagram is dropped
/// unchecked.
pub(crate) const SHARED_TOKEN_CHECKS_PER_SECOND: u16 = 4096;

/// One allowance of uses a second, shared by every caller.
#[derive(Default)]
pub(super) struct Allowance<const LIMIT: u16> {
    // Uses in the second that ends at the instant held.
    used: Option<(Instant, u16)>,
}

impl<const LIMIT: u16> Allowance<LIMIT> {
    pub fn allow(&mut self, now: Instant) -> bool {
        let (until, used) = self
            .used
            .filter(|(until, _)| *until > now)
            .unwrap_or((now + Duration::from_secs(1), 0));
        if used >= LIMIT {
            return false;
        }
        self.used = Some((until, used + 1));
        true
    }
}

/// The allowance of token checks past the per-prefix shares.
pub(super) type SharedTokenChecks = Allowance<SHARED_TOKEN_CHECKS_PER_SECOND>;

/// What one use of a prefix's share finds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Share {
    /// Counted against the prefix's share.
    Allowed,
    /// The prefix has used its share this second.
    Spent,
    /// The table is full of counts it may not evict, so the prefix is not
    /// counted.
    Unrecorded,
}

/// Counts uses per prefix for one second from its first, up to `LIMIT`.
/// A full table never resets a count that reached its limit: it evicts
/// the oldest entry still below it, and with none, finds the newcomer
/// `Unrecorded`. At most `TABLE` counts and `2 * TABLE` expiry entries
/// are held; past that a newcomer is also `Unrecorded`.
#[derive(Default)]
pub(super) struct PrefixRate<const TABLE: usize, const LIMIT: u8> {
    counts: HashMap<[u8; 8], (Instant, u8)>,
    order: VecDeque<(Instant, [u8; 8])>,
    // Entries that may still be below their limit, oldest first. One
    // that reaches its limit is skipped when found here.
    evictable: VecDeque<(Instant, [u8; 8])>,
}

impl<const TABLE: usize, const LIMIT: u8> PrefixRate<TABLE, LIMIT> {
    /// Whether `ip`'s prefix has a use left now. Nothing is recorded.
    pub fn room(&self, ip: IpAddr, now: Instant) -> bool {
        self.counts
            .get(&tcp::prefix(ip))
            .is_none_or(|&(until, used)| until <= now || used < LIMIT)
    }

    pub fn allow(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.take(ip, now) != Share::Spent
    }

    fn prune(&mut self, now: Instant) {
        while let Some(&(until, key)) = self.order.front()
            && until <= now
        {
            self.order.pop_front();
            if self.counts.get(&key).is_some_and(|(t, _)| *t == until) {
                self.counts.remove(&key);
            }
        }
        while self
            .evictable
            .front()
            .is_some_and(|&(until, _)| until <= now)
        {
            self.evictable.pop_front();
        }
    }

    /// Heap bytes the counts and both queues hold.
    pub fn bytes(&self) -> usize {
        table_bytes::<([u8; 8], (Instant, u8))>(self.counts.capacity())
            + (self.order.capacity() + self.evictable.capacity()) * size_of::<(Instant, [u8; 8])>()
    }

    /// Forgets expired counts and gives back spare room.
    pub fn expire(&mut self, now: Instant) {
        self.prune(now);
        self.counts.shrink();
        self.order.shrink();
        self.evictable.shrink();
    }

    /// When the next count expires.
    pub fn next_expiry(&self) -> Option<Instant> {
        self.order.front().map(|&(until, _)| until)
    }

    pub fn take(&mut self, ip: IpAddr, now: Instant) -> Share {
        self.prune(now);
        let key = tcp::prefix(ip);
        if let Some((_, used)) = self.counts.get_mut(&key) {
            if *used >= LIMIT {
                return Share::Spent;
            }
            *used += 1;
            return Share::Allowed;
        }
        if self.order.len() >= 2 * TABLE || (self.counts.len() >= TABLE && !self.evict()) {
            return Share::Unrecorded;
        }
        let until = now + Duration::from_secs(1);
        self.counts.insert(key, (until, 1));
        self.order.push_back((until, key));
        self.evictable.push_back((until, key));
        Share::Allowed
    }

    /// Removes the oldest entry below its limit. False when every entry
    /// is at its limit.
    fn evict(&mut self) -> bool {
        while let Some((until, key)) = self.evictable.pop_front() {
            let below = |entry: &(Instant, u8)| entry.0 == until && entry.1 < LIMIT;
            if self.counts.get(&key).is_some_and(below) {
                self.counts.remove(&key);
                // Its expiry entry finds no count and is dropped in turn.
                return true;
            }
        }
        false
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

    const IDS: Ids = Ids {
        local: 11,
        remote: 12,
    };

    fn secs(n: u32) -> Duration {
        Duration::from_secs(u64::from(n))
    }

    #[test]
    fn a_retry_token_checks_by_recomputation_once_and_expires() {
        let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(5);
        let origin = env.now();
        let mut minter = Minter::default();
        minter.rotate(&mut env, origin);
        let start = origin + secs(EPOCH / 2);
        minter.rotate(&mut env, start);
        let (token, expires) = minter.mint(addr(1), IDS, start).unwrap();
        let expires = origin + secs(expires);
        assert_eq!(minter.check(addr(2), IDS, token, start), None);
        let other_port = SocketAddr::from(([192, 0, 2, 1], 9001));
        assert_eq!(minter.check(other_port, IDS, token, start), None);
        let last = expires - secs(1);
        let bucket = minter.check(addr(1), IDS, token, last).unwrap();
        // Spent once, it is never accepted again in its lifetime.
        minter.spend(bucket, token);
        assert_eq!(minter.check(addr(1), IDS, token, last), None);
        // Unspent, it is still refused once its two buckets pass.
        let (unspent, _) = minter.mint(addr(3), IDS, last).unwrap();
        assert_eq!(
            minter.check(addr(3), IDS, unspent, expires + secs(RETRY_BUCKET)),
            None
        );
        // A token minted at the end of an epoch is still accepted under
        // the next epoch's secret, and not after that one.
        let late = origin + secs(EPOCH - 1);
        minter.rotate(&mut env, late);
        let (token, expires) = minter.mint(addr(1), IDS, late).unwrap();
        let last = origin + secs(expires - 1);
        minter.rotate(&mut env, last);
        assert!(minter.check(addr(1), IDS, token, last).is_some());
        minter.rotate(&mut env, last + secs(EPOCH));
        assert_eq!(minter.check(addr(1), IDS, token, last), None);
    }

    #[test]
    fn no_retry_token_is_minted_under_a_secret_from_a_failed_draw() {
        let env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(5);
        let start = env.now();
        let mut failed = crate::sim::Failed(env);
        let mut minter = Minter::default();
        minter.rotate(&mut failed, start);
        assert_eq!(minter.mint(addr(1), IDS, start), None);
        // A token minted before the failure is not checked afterwards.
        let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(5);
        let mut minter = Minter::default();
        minter.rotate(&mut env, start);
        let (token, _) = minter.mint(addr(1), IDS, start).unwrap();
        let next = start + secs(EPOCH);
        minter.rotate(&mut crate::sim::Failed(env), next);
        assert_eq!(minter.check(addr(1), IDS, token, next), None);
        assert_eq!(minter.mint(addr(1), IDS, next), None);
    }

    #[test]
    fn a_retry_token_answers_only_the_connection_ids_it_was_minted_for() {
        let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(5);
        let start = env.now();
        let mut minter = Minter::default();
        minter.rotate(&mut env, start);
        let (token, _) = minter.mint(addr(1), IDS, start).unwrap();
        let swapped = Ids {
            local: IDS.remote,
            remote: IDS.local,
        };
        let other = Ids { local: 13, ..IDS };
        assert_eq!(minter.check(addr(1), swapped, token, start), None);
        assert_eq!(minter.check(addr(1), other, token, start), None);
        // A new attempt, with new IDs, in the same bucket, is minted a
        // different token, and spending one leaves the other unspent.
        let (fresh, _) = minter.mint(addr(1), other, start).unwrap();
        assert_ne!(fresh, token);
        let bucket = minter.check(addr(1), IDS, token, start).unwrap();
        minter.spend(bucket, token);
        assert_eq!(minter.check(addr(1), IDS, token, start), None);
        assert!(minter.check(addr(1), other, fresh, start).is_some());
    }

    // Hosts that spend a bucket's whole set keep no newcomer out: its
    // token is accepted without being recorded, the set stays at its
    // bound, and a token that was recorded is still refused.
    #[test]
    fn a_full_spent_set_accepts_a_newcomers_token_and_still_refuses_a_recorded_one() {
        let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(5);
        let start = env.now();
        let mut minter = Minter::default();
        minter.rotate(&mut env, start);
        let peer = |n: usize| {
            let [high, low] = u16::try_from(n).unwrap().to_be_bytes();
            SocketAddr::from(([198, 51, high, low], 9000))
        };
        let ids = |n: usize| Ids {
            local: n as u64,
            remote: 1 << 32 | n as u64,
        };
        let mut recorded = Vec::new();
        for n in 0..SPENT {
            let (token, _) = minter.mint(peer(n), ids(n), start).unwrap();
            let bucket = minter.check(peer(n), ids(n), token, start).unwrap();
            minter.spend(bucket, token);
            recorded.push(token);
        }
        let newcomer = SPENT;
        let (token, _) = minter.mint(peer(newcomer), ids(newcomer), start).unwrap();
        let bucket = minter
            .check(peer(newcomer), ids(newcomer), token, start)
            .expect("the newcomer's token");
        minter.spend(bucket, token);
        let held: usize = minter
            .spent
            .iter()
            .flatten()
            .map(|(_, set)| set.len())
            .sum();
        assert_eq!(held, SPENT);
        for (n, token) in recorded.into_iter().enumerate() {
            assert_eq!(minter.check(peer(n), ids(n), token, start), None, "{n}");
        }
    }

    #[test]
    fn a_spent_token_stays_spent_while_later_buckets_are_checked() {
        let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(5);
        let start = env.now();
        let mut minter = Minter::default();
        minter.rotate(&mut env, start);
        let (token, _) = minter.mint(addr(1), IDS, start).unwrap();
        let bucket = minter.check(addr(1), IDS, token, start).unwrap();
        minter.spend(bucket, token);
        // Both slots hold a bucket, and each later check prunes.
        for n in 1..=3 {
            let at = start + secs(n * RETRY_BUCKET);
            minter.rotate(&mut env, at);
            let (other, _) = minter.mint(addr(2), IDS, at).unwrap();
            let bucket = minter.check(addr(2), IDS, other, at).unwrap();
            minter.spend(bucket, other);
            assert_eq!(minter.check(addr(2), IDS, other, at), None);
            assert_eq!(minter.check(addr(1), IDS, token, at), None);
        }
        // An instant read before the latest check counts as that check's
        // bucket, so the pruned bucket is never accepted again.
        assert_eq!(minter.check(addr(1), IDS, token, start), None);
        assert_eq!(minter.check(addr(1), IDS, token, start - secs(60)), None);
    }

    #[test]
    fn an_issued_token_is_bound_to_its_address_used_once_and_bounded() {
        let now = crate::sim::Simulation::new(std::time::UNIX_EPOCH)
            .env(1)
            .now();
        let later = now + Duration::from_secs(60);
        let mut issued = Issued::new(2);
        issued.insert(addr(1), 7, later, now);
        assert!(!issued.matches(addr(2), 7, now));
        assert!(!issued.matches(addr(1), 8, now));
        assert!(issued.matches(addr(1), 7, now));
        assert!(!issued.matches(addr(1), 7, later));
        issued.remove(addr(1));
        assert!(!issued.matches(addr(1), 7, now));
        // Full: the token that expires first makes room.
        issued.insert(addr(1), 1, later, now);
        issued.insert(addr(2), 2, now + Duration::from_secs(30), now);
        issued.insert(addr(3), 3, later, now);
        assert_eq!(issued.len(), 2);
        assert!(!issued.matches(addr(2), 2, now));
        assert!(issued.matches(addr(1), 1, now) && issued.matches(addr(3), 3, now));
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
    fn token_checks_stop_at_each_prefixs_share_and_churn_keeps_the_table_bounded() {
        let start = crate::sim::Simulation::new(std::time::UNIX_EPOCH)
            .env(1)
            .now();
        let mut checks = TokenChecks::default();
        let ip = |n: usize| IpAddr::from([10, (n >> 8) as u8, n as u8, 1]);
        for _ in 0..TOKEN_CHECKS_PER_SECOND {
            assert!(checks.allow(ip(0), start));
        }
        assert!(!checks.allow(ip(0), start));
        // Prefixes that each use one check evict one another; whatever
        // the churn, the table and its expiry list stay within bounds.
        // Once the expiry list is full, every newcomer in that second is
        // unrecorded, and only those draw on the shared allowance: the
        // checks made in the second are bounded whatever the sender.
        let mut shared = SharedTokenChecks::default();
        let mut checked = 0;
        for n in 1..20 * TOKEN_PREFIXES {
            let check = match checks.take(ip(n), start) {
                Share::Allowed => true,
                Share::Unrecorded => shared.allow(start),
                Share::Spent => unreachable!("each prefix asks once"),
            };
            checked += usize::from(check);
            assert!(checks.counts.len() <= TOKEN_PREFIXES);
            assert!(checks.order.len() <= 2 * TOKEN_PREFIXES);
            assert!(checks.evictable.len() <= 2 * TOKEN_PREFIXES);
        }
        assert_eq!(
            checked,
            2 * TOKEN_PREFIXES - 1 + usize::from(SHARED_TOKEN_CHECKS_PER_SECOND)
        );
        // The spent prefix was never evicted: it is at its limit.
        assert_eq!(checks.take(ip(0), start), Share::Spent);
        // The next second admits newcomers again.
        let next = start + Duration::from_secs(1);
        assert_eq!(checks.take(ip(20 * TOKEN_PREFIXES), next), Share::Allowed);
    }

    #[test]
    fn the_shared_token_checks_stop_at_their_allowance_each_second() {
        let start = crate::sim::Simulation::new(std::time::UNIX_EPOCH)
            .env(1)
            .now();
        let mut shared = SharedTokenChecks::default();
        let allowed = (0..2 * usize::from(SHARED_TOKEN_CHECKS_PER_SECOND))
            .filter(|_| shared.allow(start))
            .count();
        assert_eq!(allowed, usize::from(SHARED_TOKEN_CHECKS_PER_SECOND));
        let almost = start + Duration::from_millis(999);
        assert!(!shared.allow(almost));
        assert!(shared.allow(start + Duration::from_secs(1)));
    }

    #[test]
    fn retries_are_bounded_per_prefix_and_a_full_table_still_admits_a_newcomer() {
        let start = crate::sim::Simulation::new(std::time::UNIX_EPOCH)
            .env(1)
            .now();
        let mut rate = Retries::default();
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
        // A full table admits a new prefix in place of the oldest entry
        // below its limit, never one at its limit, and the new prefix
        // still stops at its own count.
        let spoofed = |n: usize| IpAddr::from([10, (n >> 8) as u8, n as u8, 1]);
        let mut rate = Retries::default();
        for d in 0..PREFIX_PER_SECOND {
            assert!(rate.allow(IpAddr::from([12, 0, 0, d]), start));
        }
        for n in 1..PREFIXES {
            assert!(rate.allow(spoofed(n), start));
        }
        for d in 0..PREFIX_PER_SECOND {
            assert!(rate.allow(IpAddr::from([11, 0, 0, d]), start));
        }
        assert!(!rate.allow(IpAddr::from([11, 0, 0, 200]), start));
        assert!(!rate.allow(IpAddr::from([12, 0, 0, 200]), start));
        assert_eq!(rate.counts.len(), PREFIXES);
        assert!(!rate.counts.contains_key(&tcp::prefix(spoofed(1))));

        // With every entry at its limit, a newcomer is answered but not
        // recorded, and no recorded count is reset.
        let mut rate = Retries::default();
        for n in 0..PREFIXES {
            for _ in 0..PREFIX_PER_SECOND {
                assert!(rate.allow(spoofed(n), start));
            }
        }
        assert!(rate.allow(IpAddr::from([11, 0, 0, 1]), start));
        assert!(
            !rate
                .counts
                .contains_key(&tcp::prefix(IpAddr::from([11, 0, 0, 1])))
        );
        for n in [0, PREFIXES - 1] {
            assert!(!rate.allow(spoofed(n), start));
        }
        assert_eq!(rate.counts.len(), PREFIXES);
    }
}
