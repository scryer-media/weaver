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
/// The most the own-endpoint filter holds: both arrays and the key.
pub(crate) const ENDPOINT_BYTES: usize = ENDPOINT_WORDS * 16 + KEY_BYTES;
/// What every filter holds besides its arrays: the key and the state
/// around it.
pub(crate) const KEY_BYTES: usize = 1024;

// Admission bounds the number of decrypted requests. Use 32 bits per
// token, including refused builds while relaying is disabled.
const fn build_words(starts: u64) -> usize {
    (starts * (BUILD_WINDOW.as_secs() + 2)).div_ceil(2) as usize
}

/// One key in a credit, which counts in 1/65536 of a key.
const KEY: u128 = 1 << 16;
const NANOS: u128 = 1_000_000_000;

/// Adds to `credit` what `per_second` divided by `shares` accrued since
/// `last`, and moves `last` past only the time that was counted, so a
/// fraction too small to count waits for a later call. The credit stays
/// under `cap` and one more key: no more than `cap` whole keys are held,
/// and the fraction toward the next is kept.
fn accrue(
    last: &mut Instant,
    credit: u128,
    now: Instant,
    per_second: u128,
    shares: u128,
    cap: u128,
) -> u128 {
    let elapsed = now.saturating_duration_since(*last).as_nanos();
    let added = elapsed * per_second / (shares * NANOS);
    if added == 0 {
        return credit;
    }
    let total = credit + added;
    let limit = cap + KEY - 1;
    if total >= limit {
        *last = now;
        return limit;
    }
    // Rounded up, so the credit never runs ahead of the time.
    let used = (added * shares * NANOS).div_ceil(per_second);
    *last += Duration::from_nanos(used as u64);
    total
}

/// An inbound tunnel's credit at the endpoint filter, and when it was
/// last refilled. It accrues at the filter's rate divided by
/// the live inbound tunnels, so all tunnels together accrue at most the
/// rate; with more tunnels than the rate a tunnel accrues less than a
/// key a second. It holds at most the whole keys of one second's worth,
/// or one key when that is less, and starts with that much, so a new
/// tunnel records its first packets at once.
#[derive(Default)]
pub(crate) struct Allowance(Option<(Instant, u32)>);

impl Allowance {
    /// Refills from the time since the last refill, then whether one key
    /// is held.
    fn room(&mut self, now: Instant, rate: u32, tunnels: u32) -> bool {
        let tunnels = u128::from(tunnels.max(1));
        let per_second = u128::from(rate) * KEY;
        if per_second == 0 {
            return false;
        }
        let cap = (u128::from(rate) / tunnels).max(1) * KEY;
        let cap = cap.min(u128::from(u32::MAX) - KEY);
        let (last, credit) = self.0.get_or_insert((now, cap as u32));
        let credit_now = accrue(last, u128::from(*credit), now, per_second, tunnels, cap);
        // More live tunnels shrink the cap, credit held from before too.
        *credit = credit_now.min(cap + KEY - 1) as u32;
        u128::from(*credit) >= KEY
    }
    fn spend(&mut self) {
        if let Some((_, credit)) = &mut self.0 {
            *credit = credit.saturating_sub(KEY as u32);
        }
    }
}

/// The filter's credit for all keys, and when it was last refilled. It
/// starts with one second's worth, accrues at the rate and holds at most
/// one second's whole keys, so any span records at most the rate over it
/// and one second more, which the arrays are sized for, and the tunnels'
/// shares, which together accrue at the rate, are not refused.
#[derive(Default)]
struct Second(Option<(Instant, u64)>);

impl Second {
    /// Refills from the time since the last refill, then whether one key
    /// is held.
    fn room(&mut self, now: Instant, rate: u32) -> bool {
        let per_second = u128::from(rate) * KEY;
        if per_second == 0 {
            return false;
        }
        let (last, credit) = self.0.get_or_insert((now, per_second as u64));
        *credit = accrue(last, u128::from(*credit), now, per_second, 1, per_second) as u64;
        u128::from(*credit) >= KEY
    }
    fn spend(&mut self) {
        if let Some((_, credit)) = &mut self.0 {
            *credit = credit.saturating_sub(KEY as u64);
        }
    }

    /// Moves to a new rate: the time so far accrues at the old one, and no
    /// more than a second's worth of the new one is held.
    fn apply(&mut self, now: Instant, old: u32, new: u32) {
        if self.0.is_none() {
            return;
        }
        self.room(now, old);
        if let Some((_, credit)) = &mut self.0 {
            *credit = (*credit).min((u64::from(new) + 1) * KEY as u64 - 1);
        }
    }
}

/// Why a key was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// Seen within the window.
    Replay,
    /// New, but its tunnel's credit or the filter's is spent.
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
    /// live ones: each accrues its equal share of the filter's rate, as a
    /// fraction of a key when there are more tunnels than the rate, so the
    /// shares never sum past the rate and every tunnel keeps recording.
    pub(crate) fn packet(
        &mut self,
        now: Instant,
        body: &[u8; 1024],
        tunnel: &mut Allowance,
        tunnels: usize,
    ) -> std::result::Result<(), Refused> {
        let tunnels = u32::try_from(tunnels.max(1)).unwrap_or(u32::MAX);
        self.0
            .check_at(now, 0, &packet_key(body), Some((tunnel, tunnels)))
    }
}

// Bind the clear IV to the first chained ciphertext block, across all
// tunnels. A simultaneous change in both must not bypass it.
fn packet_key(body: &[u8; 1024]) -> [u8; 16] {
    std::array::from_fn(|i| body[i] ^ body[16 + i])
}

/// One Bloom array of the filter, sixteen bits a key at its capacity.
struct Array {
    bits: Box<[u64]>,
    keys: usize,
    started: Instant,
    // When it stopped taking keys: its rotation, and never later than a
    // window after it started, so the keys it holds are all older.
    ended: Option<Instant>,
    // Keys recorded in the second `second` from its start, and the most
    // recorded in any one second.
    second: u64,
    in_second: u32,
    peak: u32,
    _charge: Charge,
}

impl Array {
    fn new(bits: Box<[u64]>, now: Instant, charge: Charge) -> Self {
        Self {
            bits,
            keys: 0,
            started: now,
            ended: None,
            second: 0,
            in_second: 0,
            peak: 0,
            _charge: charge,
        }
    }

    fn full(&self) -> bool {
        self.keys >= self.bits.len() * 4
    }

    fn locate(&self, n: u32) -> (usize, u64) {
        ((n as usize >> 6) % self.bits.len(), 1 << (n & 63))
    }

    fn holds(&self, ns: &[u32; 8]) -> bool {
        ns.iter().all(|&n| {
            let (index, bit) = self.locate(n);
            self.bits[index] & bit != 0
        })
    }

    fn insert(&mut self, now: Instant, ns: &[u32; 8]) {
        for &n in ns {
            let (index, bit) = self.locate(n);
            self.bits[index] |= bit;
        }
        self.keys += 1;
        let second = now.saturating_duration_since(self.started).as_secs();
        if second != self.second {
            self.second = second;
            self.in_second = 0;
        }
        self.in_second += 1;
        self.peak = self.peak.max(self.in_second);
    }
}

/// Sizing for the relay data filter, whose arrays follow the traffic: each
/// new array is sized at rotation for twice the peak keys a second of the
/// array before it, between `floor` and `max` words. The first holds the
/// floor. One that fills before its window ends starts another early
/// instead of refusing, and the full one keeps its evidence until a
/// window after it stopped.
///
/// The floor is FLOOR_RATE keys a second over a window and its straddle
/// second: 9,616 words, 76,928 bytes, 38,464 keys. `max` is the rate the
/// class allows, as before. Every array, at any size, holds sixteen bits
/// a key at capacity and is probed eight times, so a full one answers a
/// fresh key as seen with probability (1 - e^(-1/2))^8, about 5.7e-4;
/// with at most MAX_ARRAYS held the bound is 2.3e-3, and in the usual
/// two, 1.1e-3.
struct Adaptive {
    bytes_per_second: Option<u64>,
}

/// The relay data filter's admission rate and its smallest and largest
/// array, in words, under the ceiling of the moment.
#[derive(Clone, Copy)]
struct Sizing {
    rate: u64,
    floor: usize,
    max: usize,
}

impl Adaptive {
    fn sizing(&self, budget: &Budget, class: Class) -> Sizing {
        // One IV and up to one complete message per ordinary 1 KiB packet.
        // Sixteen bits per insertion, per window. Reserve one extra second
        // for the two partial admission intervals straddling a rotation.
        let seconds = LIFETIME.as_secs() + 1;
        let ceiling = budget.limit(class) as u64 / 3 / 4 / seconds;
        let rate = self
            .bytes_per_second
            .map_or(ceiling, |n| n.div_ceil(512).max(256))
            .min(ceiling);
        let max = (rate * seconds).div_ceil(4) as usize;
        let floor = ((FLOOR_RATE * seconds).div_ceil(4) as usize).min(max);
        Sizing { rate, floor, max }
    }
}

const FLOOR_RATE: u64 = 64;
const MAX_ARRAYS: usize = 4;

pub(crate) struct Filter {
    // Oldest first; the last takes new keys until it ends. Each is charged
    // as it is allocated.
    arrays: Vec<Array>,
    budget: Budget,
    class: Class,
    // The words of a fixed filter's arrays.
    words: usize,
    window: Duration,
    per_second: Option<u32>,
    second: Second,
    key: Option<hmac::Key>,
    adaptive: Option<Adaptive>,
    _permit: Charge,
}

impl Filter {
    pub(super) fn new(budget: &Budget, bytes_per_second: Option<u64>) -> Result<Self> {
        // The rate and array sizes follow the ceiling, read again at each
        // rotation.
        let adaptive = Adaptive { bytes_per_second };
        let rate = adaptive.sizing(budget, Class::Relay).rate;
        let mut filter = Self::with(budget, Class::Relay, 0, LIFETIME, Some(rate as u32))?;
        filter.adaptive = Some(adaptive);
        Ok(filter)
    }

    /// Takes a new share for the relay data filter. Admission follows it at
    /// once; the array taking keys stays, and the next is sized for it.
    pub(super) fn apply(&mut self, now: Instant, bytes_per_second: Option<u64>) {
        let Some(adaptive) = &mut self.adaptive else {
            return;
        };
        if adaptive.bytes_per_second == bytes_per_second {
            return;
        }
        adaptive.bytes_per_second = bytes_per_second;
        let rate = adaptive.sizing(&self.budget, self.class).rate as u32;
        if let Some(old) = self.per_second.replace(rate) {
            self.second.apply(now, old, rate);
        }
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
        Self::with(budget, class, ENDPOINT_WORDS, LIFETIME, Some(rate as u32))
    }

    pub(in super::super) fn builds(budget: &Budget, class: Class, starts: u64) -> Result<Self> {
        Ok(Self::with(
            budget,
            class,
            build_words(starts),
            BUILD_WINDOW,
            None,
        )?)
    }

    // Only the key is charged here; each array is charged as it is
    // allocated, and given back a window after it stopped taking keys.
    fn with(
        budget: &Budget,
        class: Class,
        words: usize,
        window: Duration,
        per_second: Option<u32>,
    ) -> std::result::Result<Self, crate::budget::Error> {
        let permit = budget.charge(class, KEY_BYTES)?;
        Ok(Self {
            arrays: Vec::new(),
            budget: budget.clone(),
            class,
            words,
            window,
            per_second,
            second: Second::default(),
            key: None,
            adaptive: None,
            _permit: permit,
        })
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
        Self::with(budget, Class::Control, 1, LIFETIME, Some(0)).unwrap()
    }

    /// Gives back every array whose keys are a window or more past their
    /// end, the one taking keys included once its own window has run, so
    /// a quiet filter holds nothing and the next key starts at the floor.
    pub(crate) fn release(&mut self, now: Instant) {
        let window = self.window;
        self.arrays.retain_mut(|a| {
            let ended = match a.ended {
                Some(ended) => ended,
                None if now < a.started + window => return true,
                None => *a.ended.insert(a.started + window),
            };
            now.saturating_duration_since(ended) < window
        });
        if self.arrays.is_empty() {
            self.arrays.shrink_to_fit();
        }
    }

    /// When `release` next gives an array back: a window past its end.
    pub(crate) fn next_release(&self) -> Option<Instant> {
        let window = self.window;
        self.arrays
            .iter()
            .map(|a| a.ended.unwrap_or(a.started + window) + window)
            .min()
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

    // The words the next array takes: a fixed filter's, or for the relay
    // data filter twice the peak of the array before it, or the floor.
    fn next_words(&self, sizing: Sizing) -> usize {
        if self.adaptive.is_none() {
            return self.words;
        }
        let peak = self.arrays.last().map_or(0, |a| u64::from(a.peak));
        let seconds = self.window.as_secs() + 1;
        ((2 * peak * seconds).div_ceil(4) as usize).clamp(sizing.floor, sizing.max)
    }

    /// Closes the array taking keys, gives back those that ended a window
    /// or more ago, and opens one sized by `next_words`. False, with the
    /// arrays as they were, when an adaptive filter holds MAX_ARRAYS live
    /// ones or its class has no room even for the floor.
    fn start_array(&mut self, now: Instant) -> bool {
        let window = self.window;
        let sizing = self
            .adaptive
            .as_ref()
            .map(|a| a.sizing(&self.budget, self.class));
        let words = sizing.map_or(self.words, |sizing| self.next_words(sizing));
        let expired = |a: &Array| {
            let ended = a.ended.unwrap_or_else(|| now.min(a.started + window));
            now.saturating_duration_since(ended) >= window
        };
        let live = self.arrays.iter().filter(|a| !expired(a)).count();
        if self.adaptive.is_some() && live >= MAX_ARRAYS {
            return false;
        }
        // A fixed filter ends its array whatever follows: with no room for
        // the next, keys are refused rather than kept past the window. It
        // reuses an expired array of its size, with its charge. Any other
        // expired array goes back first, so its bytes count.
        if self.adaptive.is_none() {
            self.end_current(now);
        }
        let spare = match self.adaptive {
            Some(_) => None,
            None => self
                .arrays
                .iter()
                .position(|a| a.ended.is_some() && expired(a) && a.bits.len() == words)
                .map(|i| self.arrays.remove(i)),
        };
        self.arrays.retain(|a| a.ended.is_none() || !expired(a));
        let array = match spare {
            Some(mut array) => {
                array.bits.fill(0);
                Array::new(array.bits, now, array._charge)
            }
            None => {
                let fits = |w: usize| self.budget.free(self.class) >= w * 8;
                let words = if sizing.is_none() || fits(words) {
                    words
                } else if let Some(sizing) = sizing
                    && fits(sizing.floor)
                {
                    sizing.floor
                } else {
                    return false;
                };
                let Ok(charge) = self.budget.charge(self.class, words * 8) else {
                    return false;
                };
                Array::new(vec![0; words].into_boxed_slice(), now, charge)
            }
        };
        if let Some(sizing) = sizing {
            self.per_second = Some(sizing.rate as u32);
        }
        self.end_current(now);
        self.arrays.retain(|a| !expired(a));
        self.arrays.push(array);
        true
    }

    // The array taking keys stops: at once, or a window after it started.
    fn end_current(&mut self, now: Instant) {
        if let Some(current) = self.arrays.last_mut()
            && current.ended.is_none()
        {
            current.ended = Some(now.min(current.started + self.window));
        }
    }

    fn check_at(
        &mut self,
        now: Instant,
        scope: u32,
        data: &[u8],
        share: Option<(&mut Allowance, u32)>,
    ) -> std::result::Result<(), Refused> {
        let due = self
            .arrays
            .last()
            .is_none_or(|a| now.saturating_duration_since(a.started) >= self.window);
        if due {
            self.start_array(now);
        }
        // Every caller reaches here through `keyed`.
        let key = self.key.as_ref().expect("keyed filter");
        let mut digest = hmac::Context::with_key(key);
        digest.update(&scope.to_be_bytes());
        digest.update(data);
        let tag = digest.sign();
        let mut ns = [0u32; 8];
        for (n, bytes) in ns.iter_mut().zip(tag.as_ref().as_chunks::<4>().0) {
            *n = u32::from_be_bytes(*bytes);
        }
        if self.arrays.iter().any(|a| a.holds(&ns)) {
            return Err(Refused::Replay);
        }
        // An adaptive filter whose array has filled starts another early;
        // with no room for one the key is not recorded.
        let open = self.arrays.last().is_some_and(|a| a.ended.is_none());
        let full = self.arrays.last().is_some_and(Array::full);
        if !open || (self.adaptive.is_some() && full && !self.start_array(now)) {
            return Err(Refused::Full);
        }
        // A short budget must throttle new traffic instead of erasing live
        // evidence or approaching saturation. Duplicate probes cost no slot,
        // and a key one tunnel cannot record costs no other tunnel's.
        if let Some(rate) = self.per_second {
            let mut share = share;
            let tunnel_room = share
                .as_mut()
                .is_none_or(|(tunnel, tunnels)| tunnel.room(now, rate, *tunnels));
            if !tunnel_room || !self.second.room(now, rate) {
                return Err(Refused::Full);
            }
            self.second.spend();
            if let Some((tunnel, _)) = share {
                tunnel.spend();
            }
        }
        self.arrays
            .last_mut()
            .expect("an open array")
            .insert(now, &ns);
        Ok(())
    }

    /// The bytes charged for the arrays held.
    #[cfg(test)]
    pub(crate) fn array_bytes(&self) -> usize {
        self.arrays.iter().map(|a| a._charge.bytes()).sum()
    }

    /// The words of each array held, oldest first.
    #[cfg(test)]
    fn sizes(&self) -> Vec<usize> {
        self.arrays.iter().map(|a| a.bits.len()).collect()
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
        assert_eq!(endpoints.words * 8, 1024 * 1024);
        // Sixteen bits per key across the window and its straddle second.
        let rate = endpoints.per_second.unwrap();
        assert_eq!(rate, 872);
        assert!(u64::from(rate) * 601 <= ENDPOINT_WORDS as u64 * 4);
        assert_eq!(budget.used(Class::Control) - before, KEY_BYTES);
        assert_eq!(budget.used(Class::Relay), 0);
        drop(endpoints);
        assert_eq!(budget.used(Class::Control), before);
    }

    fn body(n: u8) -> [u8; 1024] {
        let mut body = [0; 1024];
        body[0] = n;
        body
    }

    // A fixed filter charges each array as its first key allocates it and
    // gives it back a window after it stopped, so a quiet filter holds its
    // key alone again. The arrays of both windows are its most.
    #[test]
    fn a_fixed_filter_charges_its_arrays_as_they_are_used_and_gives_them_back() {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH);
        let mut env = sim.env(3);
        let before = budget.used(Class::Control);
        let mut endpoints = Filter::endpoints(&budget, Class::Control).unwrap();
        let array = ENDPOINT_WORDS * 8;
        assert_eq!(endpoints.next_release(), None);
        endpoints.packet(&mut env, &body(1)).unwrap();
        assert_eq!(budget.used(Class::Control) - before, KEY_BYTES + array);
        assert_eq!(endpoints.array_bytes(), array);
        sim.advance(LIFETIME);
        endpoints.packet(&mut env, &body(2)).unwrap();
        assert_eq!(budget.used(Class::Control) - before, ENDPOINT_BYTES);
        assert_eq!(endpoints.packet(&mut env, &body(1)), Err(Error::Replay));
        // The first array expires and is reused for the third window.
        sim.advance(LIFETIME);
        endpoints.packet(&mut env, &body(3)).unwrap();
        assert_eq!(budget.used(Class::Control) - before, ENDPOINT_BYTES);
        assert_eq!(endpoints.packet(&mut env, &body(2)), Err(Error::Replay));
        let release = endpoints.next_release().unwrap();
        assert_eq!(release, env.now() + LIFETIME);
        endpoints.release(release);
        assert_eq!(endpoints.array_bytes(), array);
        let last = endpoints.next_release().unwrap();
        endpoints.release(last);
        assert_eq!(endpoints.next_release(), None);
        assert_eq!(budget.used(Class::Control) - before, KEY_BYTES);
        drop(endpoints);
        assert_eq!(budget.used(Class::Control), before);
    }

    // With no room for its next array a fixed filter refuses keys rather
    // than keep its array taking them past its window.
    #[test]
    fn a_fixed_filter_without_room_for_its_next_array_refuses_keys() {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH);
        let mut env = sim.env(4);
        let mut endpoints = Filter::endpoints(&budget, Class::Control).unwrap();
        let free = budget.free(Class::Control);
        let full = budget.charge(Class::Control, free).unwrap();
        assert_eq!(endpoints.packet(&mut env, &body(1)), Err(Error::Full));
        drop(full);
        endpoints.packet(&mut env, &body(1)).unwrap();
        let full = budget
            .charge(Class::Control, budget.free(Class::Control))
            .unwrap();
        sim.advance(LIFETIME);
        assert_eq!(endpoints.packet(&mut env, &body(2)), Err(Error::Full));
        assert!(endpoints.arrays.iter().all(|a| a.ended.is_some()));
        assert_eq!(endpoints.packet(&mut env, &body(1)), Err(Error::Replay));
        drop(full);
        endpoints.packet(&mut env, &body(2)).unwrap();
    }

    #[test]
    fn each_tunnel_records_its_equal_share_and_the_shares_never_sum_past_the_rate() {
        let budget = Budget::new(64).unwrap();
        let mut next = 0u32;
        let mut body = || {
            next += 1;
            let mut body = [0; 1024];
            body[..4].copy_from_slice(&next.to_be_bytes());
            body
        };
        // By live inbound tunnels: the keys a new tunnel records at once,
        // its share's whole keys or one, and the keys it records over the
        // next ten seconds at 872 a second shared equally: 79.3, 17.4,
        // 10, 9.99 and 2.13 accrue, and a key is recorded only once whole.
        for (tunnels, first, keys) in [
            (110, 7, 79),
            (500, 1, 17),
            (872, 1, 10),
            (873, 1, 9),
            (4096, 1, 2),
        ] {
            let mut env = Simulation::new(UNIX_EPOCH).env(97);
            let start = env.now();
            let mut filter = Filter::endpoints(&budget, Class::Control).unwrap();
            assert_eq!(filter.per_second, Some(872));

            let mut keyed = filter.keyed(&mut env).unwrap();
            // Tunnel `i` is first seen `i` 872ths of a second in, as built
            // tunnels arrive spread out, and offers new packets every
            // 250 ms until one is not recorded, to ten seconds after it was
            // first seen. Offers run in time order across tunnels.
            let mut offers: Vec<_> = (0..tunnels)
                .flat_map(|i| {
                    let first = Duration::from_nanos(i as u64 * 1_000_000_000 / 872);
                    (0..=40u64)
                        .map(move |step| (first + Duration::from_millis(250 * step), step, i))
                })
                .collect();
            offers.sort_unstable();
            let mut allowances: Vec<_> = (0..tunnels).map(|_| Allowance::default()).collect();
            let mut at_once = vec![0u32; tunnels];
            let mut recorded = vec![0u32; tunnels];
            for (at, step, i) in offers {
                let count = if step == 0 {
                    &mut at_once
                } else {
                    &mut recorded
                };
                while keyed.packet(start + at, &body(), &mut allowances[i], tunnels) == Ok(()) {
                    count[i] += 1;
                }
            }
            assert!(
                at_once.iter().all(|&n| n == first),
                "{tunnels}: {at_once:?}"
            );
            assert!(
                recorded.iter().all(|&n| n == keys),
                "{tunnels}: {recorded:?}"
            );
            assert!(recorded.iter().sum::<u32>() <= 872 * 10);
        }
        // Each live inbound tunnel's entry carries one of these.
        println!("size_of::<Allowance>() = {}", size_of::<Allowance>());
    }

    #[test]
    fn sizing_scales_with_bandwidth_and_throttling_keeps_live_evidence() {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH);
        let mut env = sim.env(98);
        let mut small = Filter::new(&budget, Some(1024)).unwrap();
        let large = Filter::new(&budget, None).unwrap();
        let max = |f: &Filter| f.adaptive.as_ref().unwrap().sizing(&f.budget, f.class).max;
        assert!(max(&small) < max(&large));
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

    // Records `n` fresh keys from `from` at the filter's rate, one second
    // of keys at a time, and returns the next unused key. A fresh key a
    // filling array answers as seen is skipped and counted: at sixteen
    // bits a key the rate stays under one in a thousand over a fill.
    fn record(sim: &Simulation, env: &mut impl Env, filter: &mut Filter, from: u32, n: u32) -> u32 {
        let rate = filter.per_second.unwrap();
        let (mut k, mut recorded, mut seen, mut second) = (from, 0, 0, None);
        while recorded < n {
            if second != Some(recorded / rate) {
                second = Some(recorded / rate);
                sim.advance(Duration::from_secs(1));
            }
            match filter.message(env, 1, &k.to_be_bytes()) {
                Ok(()) => recorded += 1,
                Err(Error::Replay) => seen += 1,
                Err(e) => panic!("{k}: {e:?}"),
            }
            k += 1;
        }
        assert!(seen * 1000 < n, "{seen} of {n}");
        k
    }

    #[test]
    fn a_rate_step_within_a_window_starts_a_larger_array_early_and_keeps_the_full_one() {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH);
        let mut env = sim.env(100);
        let before = budget.used(Class::Relay);
        let mut filter = Filter::new(&budget, None).unwrap();
        // Idle, it holds the key's charge alone.
        assert_eq!(budget.used(Class::Relay) - before, 1024);
        let Sizing { floor, max, .. } = filter
            .adaptive
            .as_ref()
            .unwrap()
            .sizing(&filter.budget, filter.class);
        assert_eq!(floor, 9_616);
        let start = env.now();
        filter
            .message(&mut env, 1, &u32::MAX.to_be_bytes())
            .unwrap();
        assert_eq!(filter.sizes(), [floor]);
        // Keys at the full rate fill the floor array well inside a window.
        let capacity = floor as u32 * 4;
        record(&sim, &mut env, &mut filter, 0, capacity);
        assert!(env.now().duration_since(start) < LIFETIME);
        assert_eq!(filter.sizes(), [floor, max]);
        assert_eq!(budget.used(Class::Relay) - before, 1024 + (floor + max) * 8);
        // Nothing was refused, and the full array still answers.
        assert_eq!(
            filter.message(&mut env, 1, &0u32.to_be_bytes()),
            Err(Error::Replay)
        );
        assert_eq!(
            filter.message(&mut env, 1, &u32::MAX.to_be_bytes()),
            Err(Error::Replay)
        );
    }

    #[test]
    fn a_quiet_window_returns_the_filter_to_its_floor() {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH);
        let mut env = sim.env(101);
        let before = budget.used(Class::Relay);
        let mut filter = Filter::new(&budget, None).unwrap();
        let Sizing { floor, max, .. } = filter
            .adaptive
            .as_ref()
            .unwrap()
            .sizing(&filter.budget, filter.class);
        record(&sim, &mut env, &mut filter, 0, floor as u32 * 4 + 1);
        assert_eq!(filter.sizes(), [floor, max]);
        // The busy array's window passes with one key a minute.
        for k in 0..20u32 {
            sim.advance(Duration::from_secs(60));
            let seen = filter.message(&mut env, 2, &k.to_be_bytes());
            assert_eq!(seen, Ok(()), "{k}: {:?}", filter.sizes());
        }
        // Two quiet windows on, only floor arrays are held.
        for k in 20..30u32 {
            sim.advance(Duration::from_secs(60));
            filter.message(&mut env, 2, &k.to_be_bytes()).unwrap();
        }
        assert!(
            filter.sizes().iter().all(|&w| w == floor),
            "{:?}",
            filter.sizes()
        );
        assert!(budget.used(Class::Relay) - before <= 1024 + 2 * floor * 8);
        // With no keys at all, release gives every array back by its
        // deadline, and the next key starts at the floor again.
        let due = filter.next_release().unwrap();
        filter.release(due - Duration::from_millis(1));
        assert!(!filter.sizes().is_empty());
        while let Some(due) = filter.next_release() {
            sim.advance(due.saturating_duration_since(env.now()));
            filter.release(env.now());
        }
        assert!(filter.sizes().is_empty());
        assert_eq!(filter.array_bytes(), 0);
        assert_eq!(budget.used(Class::Relay) - before, 1024);
        filter.message(&mut env, 2, &99u32.to_be_bytes()).unwrap();
        assert_eq!(filter.sizes(), [floor]);
    }
}
