// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Pick tunnel participants from the router directory. Address-scoped
//! lookups never supply a candidate or influence the preferred speed tier.

use super::{Error, Result, eligible, wall};
use crate::{
    Env, RouterHash,
    budget::{Budget, Class},
    directory::{Directory, NETWORK_AGE_SECS, Tier, Transports, Verified},
    recovery::{Profile, Standing},
};
use std::{collections::HashSet, net::IpAddr};

const HOPS: usize = 8;
const COLD: usize = 2;
/// A never-confirmed peer whose record is older than the network's own
/// age limit ranks after one published within it.
const STALE: usize = 3;
const OCCUPIED: usize = 4;
const FAILED: usize = 5;
const CONSTRAINED: usize = 6;
const SHARED: usize = 7;
/// A hop on leave after it refused a build is drawn only when the other
/// candidates of the sample cannot complete the path: a small network
/// still builds through it.
const DECLINED: usize = 8;
const TIERS: usize = DECLINED + 1;

/// Prefer successful, responsive peers. Cold peers remain available for
/// bootstrap, ahead of peers with more failures than successes. Random
/// draws within a tier avoid ordering routers by their exact timings.
/// One pick in four is a cold peer drawn uniformly, so the proven tiers
/// do not feed only themselves and new peers earn a history.
fn tier(profile: Option<Profile>) -> usize {
    let profile = profile.unwrap_or_default();
    if profile.failures > profile.successes {
        FAILED
    } else if profile.successes == 0 {
        COLD
    } else if profile.last_response_ms.is_some_and(|ms| ms <= 1_000) {
        0
    } else {
        1
    }
}

/// The share of a sample each of the fast, good and unknown tiers gets, in
/// hundredths: for client tunnels, and for exploratory ones. Failing
/// routers are drawn only once the others are used up.
const WEIGHTS: [[u32; 3]; 2] = [[50, 35, 15], [10, 30, 60]];
/// A tier with fewer routers than this is drawn together with the next.
const MERGE_BELOW: usize = 64;
/// The most candidates one path draws.
const SAMPLE: usize = 128;
// A pool this small is listed once and drawn without repeats; a larger one
// is drawn by slot, a repeat drawn again.
const LISTED: usize = 2 * SAMPLE;

/// Tiers drawn as one: their routers, uniformly, with the tiers' summed
/// weight.
struct Pool {
    tiers: Vec<Tier>,
    weight: u32,
    len: usize,
    listed: Option<Vec<u32>>,
    drawn: usize,
}

impl Pool {
    fn left(&self) -> usize {
        self.len - self.drawn
    }

    fn draw(
        &mut self,
        dir: &Directory,
        env: &mut impl Env,
        taken: &mut HashSet<u32>,
    ) -> Option<u32> {
        if let Some(listed) = &mut self.listed {
            let slot = listed.swap_remove(index(env, listed.len()));
            self.drawn += 1;
            taken.insert(slot);
            return Some(slot);
        }
        // Over LISTED routers and at most SAMPLE drawn, a draw repeats
        // less than half the time.
        for _ in 0..32 {
            let mut k = index(env, self.len);
            let slot = self.tiers.iter().find_map(|&t| {
                let bits = dir.tier(t);
                if k < bits.len() {
                    bits.select(k)
                } else {
                    k -= bits.len();
                    None
                }
            })?;
            if taken.insert(slot) {
                self.drawn += 1;
                return Some(slot);
            }
        }
        // Treat a pool that keeps repeating as used up.
        self.drawn = self.len;
        None
    }
}

/// Up to `most` distinct hop-capable routers, drawn by tier: each draw
/// picks a pool by weight, then a router of it uniformly. A record not in
/// memory is asked back from the store and left out of this sample.
fn sample<'a>(
    dir: &'a Directory,
    env: &mut impl Env,
    client: bool,
    most: usize,
) -> Vec<&'a Verified> {
    let weights = WEIGHTS[usize::from(!client)];
    let mut pools: Vec<Pool> = Vec::with_capacity(4);
    let mut open: Option<Pool> = None;
    for (tier, weight) in [Tier::Fast, Tier::Good, Tier::Unknown]
        .into_iter()
        .zip(weights)
    {
        let pool = open.get_or_insert_with(|| Pool {
            tiers: Vec::with_capacity(3),
            weight: 0,
            len: 0,
            listed: None,
            drawn: 0,
        });
        pool.tiers.push(tier);
        pool.weight += weight;
        pool.len += dir.tier(tier).len();
        if pool.len >= MERGE_BELOW {
            pools.extend(open.take());
        }
    }
    if let Some(rest) = open {
        match pools.last_mut() {
            Some(last) => {
                last.tiers.extend(rest.tiers);
                last.weight += rest.weight;
                last.len += rest.len;
            }
            None => pools.push(rest),
        }
    }
    pools.push(Pool {
        tiers: vec![Tier::Failing],
        weight: 0,
        len: dir.tier(Tier::Failing).len(),
        listed: None,
        drawn: 0,
    });
    for pool in &mut pools {
        if pool.len <= LISTED {
            let mut listed = Vec::with_capacity(pool.len);
            for &t in &pool.tiers {
                listed.extend(dir.tier(t).iter());
            }
            pool.listed = Some(listed);
        }
    }
    let total: usize = pools.iter().map(|p| p.len).sum();
    let mut taken = HashSet::with_capacity(most.min(total));
    let mut out = Vec::with_capacity(most.min(total));
    while taken.len() < most {
        let weight: u32 = pools
            .iter()
            .filter(|p| p.left() > 0)
            .map(|p| p.weight)
            .sum();
        let chosen = if weight > 0 {
            let mut w = index(env, weight as usize) as u32;
            pools.iter_mut().filter(|p| p.left() > 0).find(|p| {
                if w < p.weight {
                    true
                } else {
                    w -= p.weight;
                    false
                }
            })
        } else {
            pools.iter_mut().find(|p| p.left() > 0)
        };
        let Some(pool) = chosen else { break };
        let Some(slot) = pool.draw(dir, env, &mut taken) else {
            continue;
        };
        if let Some(peer) = dir.at_slot(slot) {
            out.push(peer);
        }
    }
    out
}

fn index(env: &mut impl Env, len: usize) -> usize {
    let mut draw = [0; 8];
    env.fill(&mut draw);
    ((u128::from(u64::from_be_bytes(draw)) * len as u128) >> 64) as usize
}

/// A single inbound hop is also the return link to a hidden router. Only
/// consider authenticated neighbors, without dialing a published gateway.
/// A neighbor on leave after a refusal comes after every other.
pub(crate) fn one_hop_inbound<'a>(
    dir: &'a Directory,
    local: RouterHash,
    env: &mut impl Env,
    linked: impl Iterator<Item = RouterHash>,
    avoid: &Avoid<'_, impl Fn(RouterHash) -> bool>,
    declined: impl Fn(RouterHash) -> bool,
) -> Result<Vec<&'a Verified>> {
    let Avoid {
        opposite,
        occupied,
        client,
        ..
    } = *avoid;
    let now = wall(env)?;
    let cutoff = dir.hop_cutoff();
    let mut choice = None;
    let mut best = (true, true, true, true);
    let mut seen = 0;
    for hash in linked.take(128) {
        if hash == local || opposite.first() == Some(&hash) {
            continue;
        }
        let Some(peer) = dir.get(&hash) else { continue };
        let rank = (
            declined(hash),
            opposite.contains(&hash),
            peer.constrained(now, client),
            occupied.contains(&hash),
        );
        // The gateway is where senders arrive: it publishes IPv4.
        if rank > best
            || !eligible(peer, now)
            || peer.published_ms() < cutoff
            || peer.transports().published & Transports::V4 == 0
        {
            continue;
        }
        if rank < best {
            best = rank;
            seen = 0;
        }
        seen += 1;
        if index(env, seen) == 0 {
            choice = Some(peer);
        }
    }
    choice.map(|peer| vec![peer]).ok_or(Error::Path)
}

/// More links than these and a new tunnel's hop next to us is one we are
/// already linked to: outbound, inbound. i2pd uses 100 and 25
/// (`TunnelPool.cpp:616-618`) for routers that hold hundreds of links;
/// Weaver holds about 50 to 60.
pub(crate) const LINKED_FIRST_HOP: [usize; 2] = [40, 25];

/// Which hops of a path a linked router comes first for.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LinkedFirst {
    /// The hop next to us, above `LINKED_FIRST_HOP` links.
    AboveCount,
    /// The hop next to us at any link count: the router has no exploratory
    /// tunnel this way yet.
    Near,
    /// Also an inbound path's gateway, for a build sent straight to it:
    /// that build waits on both links.
    BothEnds,
}

/// The links a path's hop next to us may be taken from.
pub(crate) struct Linked<I, U> {
    /// How many links there are.
    pub held: usize,
    /// Reads them; at most 128 are read.
    pub hashes: I,
    /// The caller's own checks on a linked router.
    pub usable: U,
    pub first: LinkedFirst,
}

/// A random linked router for the hop next to us, as i2pd's
/// `GetRandomPeer` in `StandardSelectPeers`: current enough to build
/// through, not the opposite path's first hop, and for a one-hop tunnel on
/// IPv4, publishing IPv4 when inbound. With `near`, the hop already chosen
/// next to us, it is the gateway of that inbound path instead: publishing
/// IPv4, in another network, and able to reach `near` when that is next.
fn linked_hop(
    dir: &Directory,
    local: RouterHash,
    env: &mut impl Env,
    count: usize,
    avoid: &Avoid<'_, impl Fn(RouterHash) -> bool>,
    linked: &Linked<impl Iterator<Item = RouterHash> + Clone, impl Fn(RouterHash) -> bool>,
    near: Option<&Verified>,
) -> Option<RouterHash> {
    let inbound = avoid.direction == Direction::Inbound;
    let now = wall(env).ok()?;
    let mut choice = None;
    let mut seen = 0;
    for hash in linked.hashes.clone().take(128) {
        if hash == local || avoid.opposite.first() == Some(&hash) || !(linked.usable)(hash) {
            continue;
        }
        let Some(peer) = dir.get(&hash) else { continue };
        let t = peer.transports();
        if !eligible(peer, now)
            || count == 1
                && (t.supported & Transports::V4 == 0
                    || inbound && t.published & Transports::V4 == 0)
            || near.is_some_and(|near| {
                hash == near.hash()
                    || t.published & Transports::V4 == 0
                    || count == 2 && !Transports::link(t, near.transports())
                    || !diverse(&[peer, near])
            })
        {
            continue;
        }
        seen += 1;
        if index(env, seen) == 0 {
            choice = Some(hash);
        }
    }
    choice
}

/// `choose_avoiding` with the hop next to us taken from our links, as
/// i2pd's `StandardSelectPeers`: above `LINKED_FIRST_HOP` links it is a
/// linked router, as it is at any count when `LinkedFirst` says so, and
/// then for the gateway too when it asks for both ends. A path that finds no
/// hop is tried once without each, then once over a linked router at any
/// link count.
pub(crate) fn choose_near<'a, F: Fn(RouterHash) -> bool + Clone>(
    dir: &'a Directory,
    local: RouterHash,
    count: usize,
    env: &mut impl Env,
    budget: &Budget,
    profile: impl Fn(RouterHash) -> Standing,
    (avoid, linked): (
        Avoid<'_, F>,
        Linked<impl Iterator<Item = RouterHash> + Clone, impl Fn(RouterHash) -> bool>,
    ),
) -> Result<Vec<&'a Verified>> {
    let inbound = avoid.direction == Direction::Inbound;
    let wanted = match linked.first {
        LinkedFirst::AboveCount => linked.held > LINKED_FIRST_HOP[usize::from(inbound)],
        LinkedFirst::Near | LinkedFirst::BothEnds => true,
    };
    let fixed = if wanted {
        linked_hop(dir, local, env, count, &avoid, &linked, None)
    } else {
        None
    };
    let gateway = match linked.first {
        LinkedFirst::BothEnds if inbound && count > 1 => fixed
            .and_then(|near| dir.get(&near))
            .and_then(|near| linked_hop(dir, local, env, count, &avoid, &linked, Some(near))),
        LinkedFirst::AboveCount | LinkedFirst::Near | LinkedFirst::BothEnds => None,
    };
    let attempt = |env: &mut _, fixed, gateway| {
        let avoid = Avoid {
            fixed,
            gateway,
            ..avoid.clone()
        };
        choose_avoiding(dir, local, count, env, budget, &profile, avoid)
    };
    let mut path = attempt(&mut *env, fixed, gateway);
    if path.is_err() && gateway.is_some() {
        path = attempt(&mut *env, fixed, None);
    }
    if path.is_err() && fixed.is_some() {
        path = attempt(&mut *env, None, None);
    }
    if path.is_err()
        && let Some(hop) =
            linked_hop(dir, local, env, count, &avoid, &linked, None).filter(|h| Some(*h) != fixed)
    {
        path = attempt(&mut *env, Some(hop), None);
    }
    path
}

#[derive(Clone)]
pub(crate) struct Avoid<'a, F> {
    pub opposite: &'a [RouterHash],
    pub occupied: &'a HashSet<RouterHash>,
    pub cooling: F,
    pub direction: Direction,
    /// A client tunnel: D routers count as constrained, as i2pd's
    /// `IsHighCongestion(true)`.
    pub client: bool,
    /// The hop next to us, already chosen: the first of an outbound path,
    /// the last of an inbound one.
    pub fixed: Option<RouterHash>,
    /// The gateway of an inbound path of two hops or more, already chosen
    /// beside `fixed`.
    pub gateway: Option<RouterHash>,
}

/// Which end of a path is ours. A path is in delivery order either way.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    /// We send to the first hop; the last is the outbound endpoint.
    Outbound,
    /// Other routers send to the first hop, the gateway; the last sends
    /// to us.
    Inbound,
}

/// As i2pd's `GetRandomRouter` and `StandardSelectPeers`
/// (`NetDb.cpp:1209-1231`, `TunnelPool.cpp:602-650`): each hop can open a
/// link to the next, never only NAT to NAT; we can reach an outbound
/// path's first hop, and its endpoint is on IPv4; an inbound gateway
/// publishes IPv4, and its last hop can reach us when we publish.
fn fits(
    pos: usize,
    hop: Transports,
    slots: &[Option<&Verified>],
    local: Transports,
    direction: Direction,
) -> bool {
    let last = slots.len() - 1;
    if pos > 0
        && let Some(prev) = slots[pos - 1]
        && !Transports::link(prev.transports(), hop)
    {
        return false;
    }
    if pos < last
        && let Some(next) = slots[pos + 1]
        && !Transports::link(hop, next.transports())
    {
        return false;
    }
    match direction {
        Direction::Outbound => {
            (pos > 0 || Transports::link(local, hop))
                && (pos < last || hop.supported & Transports::V4 != 0)
        }
        Direction::Inbound => {
            (pos > 0 || hop.published & Transports::V4 != 0)
                && (pos < last || local.reachable == 0 || Transports::link(hop, local))
        }
    }
}

/// A complete path of 1 to 8 distinct remote peers in delivery order,
/// sampled without replacement. A failed bounded draw goes back to the
/// build scheduler without relaxing any path exclusions.
/// Try hops on the opposite path only after exhausting other candidates.
/// Its first hop can never be our first hop, even in a small network.
pub(crate) fn choose_avoiding<'a>(
    dir: &'a Directory,
    local: RouterHash,
    count: usize,
    env: &mut impl Env,
    budget: &Budget,
    profile: impl Fn(RouterHash) -> Standing,
    Avoid {
        opposite,
        occupied,
        cooling,
        direction,
        client,
        fixed,
        gateway,
    }: Avoid<'_, impl Fn(RouterHash) -> bool>,
) -> Result<Vec<&'a Verified>> {
    if !(1..=HOPS).contains(&count) || count > dir.len() || dir.len() > dir.limit() {
        return Err(Error::Path);
    }
    let now = wall(env)?;
    let cutoff = dir.hop_cutoff();
    let near = if direction == Direction::Inbound {
        count - 1
    } else {
        0
    };
    let mut ends = [None; 2];
    for (end, (pos, hash)) in ends.iter_mut().zip([(near, fixed), (0, gateway)]) {
        if let Some(hash) = hash {
            *end = Some((pos, dir.get(&hash).ok_or(Error::Path)?));
        }
    }
    let sample = dir.len().min(SAMPLE);
    let _scratch = budget.charge(
        Class::Control,
        256 + 4 * LISTED * size_of::<u32>()
            + sample * (64 + 3 * size_of::<&Verified>() + 2 * TIERS * size_of::<&Verified>()),
    )?;
    let mut tiers: [Vec<&Verified>; TIERS] = std::array::from_fn(|_| Vec::with_capacity(sample));
    for peer in self::sample(dir, env, client, sample) {
        let hash = peer.hash();
        if hash != local
            && !cooling(hash)
            && peer.published_ms() >= cutoff
            && ends.iter().flatten().all(|(_, end)| end.hash() != hash)
        {
            let standing = profile(hash);
            let rank = if standing.declined {
                DECLINED
            } else if opposite.contains(&hash) {
                SHARED
            } else if peer.constrained(now, client) {
                CONSTRAINED
            } else if count == 1 && occupied.contains(&hash) {
                tier(standing.profile).max(OCCUPIED)
            } else {
                match tier(standing.profile) {
                    COLD if now.saturating_sub(peer.published_ms()) > NETWORK_AGE_SECS * 1000 => {
                        STALE
                    }
                    rank => rank,
                }
            };
            tiers[rank].push(peer);
        }
    }
    let ours = dir.local_transports();
    // Fill the positions in a random order, so the speed tier drawn first
    // does not reliably sit at the first hop. A fill that runs out of
    // candidates (a hop placed before its neighbours that no neighbour can
    // reach, or only the opposite path's first hop left for ours) is tried
    // again on the same sample from each end whose order it did not have:
    // first growing from the end that is pinned, the outbound endpoint or
    // the inbound gateway, then growing from the other end.
    let straight: [usize; HOPS] = std::array::from_fn(|i| i);
    let mut reversed = straight;
    reversed[..count].reverse();
    let retries = match direction {
        Direction::Outbound => [reversed, straight],
        Direction::Inbound => [straight, reversed],
    };
    let mut order = straight;
    for last in (1..count).rev() {
        order.swap(last, index(env, last + 1));
    }
    let mut fill = |order: &[usize], mut tiers: [Vec<&'a Verified>; TIERS]| {
        let mut slots: [Option<&Verified>; HOPS] = [None; HOPS];
        let mut used = Networks::default();
        let mut deferred: Vec<(usize, &Verified)> = Vec::with_capacity(sample);
        // A linked hop needs no reachability from us: the link is there.
        for (pos, peer) in ends.into_iter().flatten() {
            if !used.admit(peer) {
                return Err(Error::Path);
            }
            slots[pos] = Some(peer);
        }
        for &pos in order {
            if slots[pos].is_some() {
                continue;
            }
            loop {
                let explore =
                    index(env, 4) == 0 && tiers[COLD..=STALE].iter().any(|t| !t.is_empty());
                let range = if explore { COLD..=STALE } else { 0..=TIERS - 1 };
                let Some(rank) = range.into_iter().find(|&t| !tiers[t].is_empty()) else {
                    return Err(Error::Path);
                };
                let peer = tiers[rank].swap_remove(index(env, tiers[rank].len()));
                if count == 1 && opposite.first() == Some(&peer.hash()) {
                    continue;
                }
                if !eligible(peer, now) {
                    continue;
                }
                // Our first hop can never be the opposite path's first hop.
                // A candidate that fits another position waits for it.
                if pos == 0 && opposite.first() == Some(&peer.hash())
                    || !fits(pos, peer.transports(), &slots[..count], ours, direction)
                {
                    deferred.push((rank, peer));
                    continue;
                }
                if used.admit(peer) {
                    slots[pos] = Some(peer);
                    break;
                }
            }
            for (rank, peer) in deferred.drain(..) {
                tiers[rank].push(peer);
            }
        }
        Ok(slots)
    };
    let mut filled = fill(&order[..count], tiers.clone());
    for retry in retries {
        if filled.is_err() && retry[..count] != order[..count] {
            filled = fill(&retry[..count], tiers.clone());
        }
    }
    let slots = &filled?[..count];
    let mut path: Vec<&Verified> = slots.iter().map(|p| p.unwrap()).collect();
    // Spread parallel gateways: move a first hop that already serves
    // another path, when a swap keeps every link. Reuse is allowed only
    // as a preference fallback.
    if occupied.contains(&path[0].hash())
        && let Some(j) = (1..count).find(|&j| {
            let (a, b) = (path[0], path[j]);
            if occupied.contains(&b.hash())
                || opposite.first() == Some(&b.hash())
                || fixed.is_some() && (j == near || near == 0)
            {
                return false;
            }
            let mut swapped: [Option<&Verified>; HOPS] = [None; HOPS];
            for (k, p) in path.iter().enumerate() {
                swapped[k] = Some(*p);
            }
            swapped.swap(0, j);
            let view = &swapped[..count];
            fits(0, b.transports(), view, ours, direction)
                && fits(j, a.transports(), view, ours, direction)
        })
    {
        path.swap(0, j);
    }
    Ok(path)
}

/// Repeat the check on explicitly supplied build paths as well.
pub(super) fn diverse(peers: &[&Verified]) -> bool {
    let mut used = Networks::default();
    (1..=HOPS).contains(&peers.len()) && peers.iter().all(|peer| used.admit(peer))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Prefix {
    V4(u16),
    V6(u32),
}

// Java's default IPv4 /16 and IPv6 /32 also cover i2pd's /24 and /56.
// Compare all published addresses across transports. An IPv4-mapped
// address must collide with its native IPv4 representation.
fn prefix(host: &[u8]) -> Option<Prefix> {
    let ip = std::str::from_utf8(host)
        .ok()?
        .parse::<IpAddr>()
        .ok()?
        .to_canonical();
    if ip.is_unspecified() || ip.is_multicast() || ip.is_loopback() {
        return None;
    }
    Some(match ip {
        IpAddr::V4(v4) => Prefix::V4((v4.to_bits() >> 16) as u16),
        IpAddr::V6(v6) => Prefix::V6((v6.to_bits() >> 96) as u32),
    })
}

// A signed RouterInfo has at most 16 addresses. Only selected hops need
// stored prefixes, and a rejected candidate must leave no prefixes behind.
#[derive(Default)]
struct Networks<'a> {
    prefixes: [[Option<Prefix>; 16]; HOPS],
    len: usize,
    families: [Option<&'a [u8]>; HOPS],
    hops: usize,
}

impl<'a> Networks<'a> {
    fn admit(&mut self, peer: &'a Verified) -> bool {
        let info = peer.view();
        let family = info
            .options()
            .get(b"family")
            .filter(|name| !name.is_empty());
        if let Some(name) = family
            && self.families[..self.hops]
                .iter()
                .flatten()
                .any(|f| f.eq_ignore_ascii_case(name))
        {
            return false;
        }
        let mut end = self.len;
        for address in info.addresses() {
            let Some(host) = address.options.get(b"host") else {
                continue;
            };
            let Some(network) = prefix(host) else {
                return false;
            };
            if self.prefixes.as_flattened()[..self.len].contains(&Some(network)) {
                return false;
            }
            let Some(slot) = self.prefixes.as_flattened_mut().get_mut(end) else {
                return false;
            };
            *slot = Some(network);
            end += 1;
        }
        if end == self.len {
            return false;
        }
        self.len = end;
        self.families[self.hops] = family;
        self.hops += 1;
        true
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{ROUTER_INFO_MAX, directory::MAX_AGE_SECS, sim::Simulation};
    use bytes::Bytes;
    use std::collections::HashMap;
    use std::time::{Duration, UNIX_EPOCH};
    use weaver_i2p_proto::{
        noise::X25519,
        record::{LocalAddress, LocalRouterInfo},
    };

    pub(crate) const LOCAL: RouterHash = RouterHash::new([5; 32]);
    pub(crate) const NOW: u64 = 1_800_000_000_000;

    /// An outbound path with no link held and no hop avoided.
    pub(crate) fn outbound<'a>(
        dir: &'a Directory,
        local: RouterHash,
        count: usize,
        env: &mut impl Env,
        budget: &Budget,
        profile: impl Fn(RouterHash) -> Standing,
    ) -> Result<Vec<&'a Verified>> {
        choose_near(
            dir,
            local,
            count,
            env,
            budget,
            profile,
            (
                Avoid {
                    opposite: &[],
                    occupied: &HashSet::new(),
                    cooling: |_| false,
                    direction: Direction::Outbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
                Linked {
                    held: 0,
                    hashes: std::iter::empty(),
                    usable: |_| true,
                    first: LinkedFirst::AboveCount,
                },
            ),
        )
    }

    fn known(profile: Option<Profile>) -> Standing {
        Standing {
            profile,
            declined: false,
        }
    }

    fn env() -> crate::sim::SimEnv {
        Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW)).env(17)
    }

    pub(crate) fn peer(seed: u8, hosts: &[&str], family: &[u8], caps: &[u8]) -> Verified {
        published(seed, hosts, family, caps, NOW)
    }

    fn published(seed: u8, hosts: &[&str], family: &[u8], caps: &[u8], at: u64) -> Verified {
        let opts: Vec<_> = hosts
            .iter()
            .map(|host| {
                [
                    (b"host".as_slice(), host.as_bytes()),
                    (b"port".as_slice(), b"17321".as_slice()),
                    (b"s".as_slice(), b"AAAA".as_slice()),
                    (b"v".as_slice(), b"2".as_slice()),
                ]
            })
            .collect();
        let addresses: Vec<_> = opts
            .iter()
            .map(|options| LocalAddress {
                transport: b"NTCP2",
                cost: 3,
                options,
            })
            .collect();
        let mut buf = [0; ROUTER_INFO_MAX];
        let wire = LocalRouterInfo {
            padding: &[42; 32],
            encryption_key: &X25519::new(&[seed; 32]).unwrap().public_key().unwrap(),
            addresses: &addresses,
            published_ms: at,
            options: &[
                (b"caps", caps),
                (b"family", family),
                (b"netId", b"77"),
                (b"router.version", crate::tunnels::ROUTER_VERSION.as_bytes()),
            ],
        }
        .sign(&[seed; 32], &mut buf)
        .unwrap();
        Verified::parse(Bytes::copy_from_slice(wire), NOW).unwrap()
    }

    #[test]
    fn excludes_all_shared_prefixes_and_families_including_secondary_addresses() {
        let a = peer(1, &["192.0.2.1", "2001:db8::1"], b"test", b"XR");
        let b = peer(2, &["198.51.100.1", "2001:db8:aaaa::1"], b"", b"XR");
        let c = peer(3, &["::ffff:192.0.20.1"], b"", b"XR");
        let d = peer(4, &["203.0.113.1"], b"TEST", b"XR");
        let e = peer(5, &["198.51.100.2"], b"", b"XR");
        assert!(!diverse(&[&a, &b]));
        assert!(!diverse(&[&a, &c]));
        assert!(!diverse(&[&a, &d]));
        let mut networks = Networks::default();
        assert!(networks.admit(&a));
        assert!(!networks.admit(&b));
        assert!(networks.admit(&e));
    }

    // 80 routers in each of the fast, good and unknown tiers, and how a
    // sample's draws split across them.
    fn tiered(sizes: [usize; 4]) -> (Directory, HashMap<RouterHash, Tier>) {
        let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
        let mut tiers = HashMap::new();
        let mut seed = 0u8;
        for (tier, n) in [Tier::Fast, Tier::Good, Tier::Unknown, Tier::Failing]
            .into_iter()
            .zip(sizes)
        {
            for _ in 0..n {
                seed += 1;
                let row = peer(seed, &["192.0.2.1"], b"", b"XR");
                let hash = row.hash();
                dir.direct(row).unwrap();
                dir.put_in_tier(&hash, tier);
                tiers.insert(hash, tier);
            }
        }
        (dir, tiers)
    }

    fn shares(dir: &Directory, tiers: &HashMap<RouterHash, Tier>, client: bool) -> [usize; 4] {
        let mut env = env();
        let mut counts = [0; 4];
        for _ in 0..500 {
            let drawn = sample(dir, &mut env, client, 8);
            assert_eq!(drawn.len(), 8);
            let distinct: HashSet<_> = drawn.iter().map(|p| p.hash()).collect();
            assert_eq!(distinct.len(), 8);
            for peer in drawn {
                counts[tiers[&peer.hash()] as usize] += 1;
            }
        }
        // Percent of the 4,000 draws.
        counts.map(|n| n * 100 / 4000)
    }

    #[test]
    fn a_sample_draws_each_tier_by_its_weight_and_failing_routers_last() {
        let (dir, tiers) = tiered([80, 80, 80, 0]);
        let [fast, good, unknown, _] = shares(&dir, &tiers, true);
        assert!((45..=55).contains(&fast), "{fast}");
        assert!((30..=40).contains(&good), "{good}");
        assert!((10..=20).contains(&unknown), "{unknown}");
        let [fast, good, unknown, _] = shares(&dir, &tiers, false);
        assert!((6..=14).contains(&fast), "{fast}");
        assert!((25..=35).contains(&good), "{good}");
        assert!((55..=65).contains(&unknown), "{unknown}");
        // A fast tier under 64 routers is drawn with the good one, each
        // router of the two alike.
        let (dir, tiers) = tiered([16, 144, 80, 0]);
        let [fast, good, unknown, _] = shares(&dir, &tiers, true);
        assert!((7..=11).contains(&fast), "{fast}");
        assert!((74..=80).contains(&good), "{good}");
        assert!((10..=20).contains(&unknown), "{unknown}");
        // Failing routers fill a sample only past every other router.
        let (dir, tiers) = tiered([0, 0, 3, 2]);
        let mut env = env();
        let drawn = sample(&dir, &mut env, true, 3);
        assert!(drawn.iter().all(|p| tiers[&p.hash()] == Tier::Unknown));
        let drawn = sample(&dir, &mut env, true, 4);
        let failing = drawn.iter().filter(|p| tiers[&p.hash()] == Tier::Failing);
        assert_eq!((drawn.len(), failing.count()), (4, 1));
    }

    #[test]
    fn single_inbound_hop_needs_a_return_link_distinct_from_the_carrier() {
        let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
        let first = peer(1, &["192.0.2.1"], b"", b"XR");
        let second = peer(2, &["198.51.100.1"], b"", b"XR");
        let third = peer(3, &["203.0.113.1"], b"", b"XR");
        let other = third.hash();
        let opposite = [first.hash(), second.hash()];
        for record in [first, second, third] {
            dir.direct(record).unwrap();
        }
        let mut env = env();
        let mut pick = |links: &[RouterHash]| {
            one_hop_inbound(
                &dir,
                LOCAL,
                &mut env,
                links.iter().copied(),
                &Avoid {
                    opposite: &opposite,
                    occupied: &HashSet::new(),
                    cooling: |_| false,
                    direction: Direction::Inbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
                |_| false,
            )
            .map(|path| path[0].hash())
        };
        assert!(matches!(pick(&[opposite[0]]), Err(Error::Path)));
        assert_eq!(pick(&opposite).unwrap(), opposite[1]);
        assert_eq!(pick(&[opposite[1], other]).unwrap(), other);
        assert_eq!(pick(&[other, opposite[1]]).unwrap(), other);
    }

    #[test]
    fn parallel_gateways_prefer_fresh_capacity_but_reuse_before_congested_fallback() {
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        let busy = peer(1, &["192.0.2.1"], b"", b"XR");
        let free = peer(2, &["198.51.100.1"], b"", b"XR");
        let severe = peer(3, &["203.0.113.1"], b"", b"XER");
        let limited = peer(4, &["198.18.0.1"], b"", b"KR");
        assert!(severe.constrained(NOW, false));
        assert!(!severe.constrained(NOW + 15 * 60 * 1000, false));
        assert!(limited.constrained(NOW + 15 * 60 * 1000, false));
        // A D router is congested for client tunnels only, as i2pd.
        let moderate = peer(5, &["198.19.0.1"], b"", b"XDR");
        assert!(moderate.constrained(NOW, true));
        assert!(!moderate.constrained(NOW, false));
        let (a, b, c, d) = (busy.hash(), free.hash(), severe.hash(), limited.hash());
        for record in [busy, free, severe, limited] {
            dir.direct(record).unwrap();
        }
        let mut env = env();
        let occupied = HashSet::from([a]);
        let mut pick = |count, blocked: &[RouterHash]| {
            choose_avoiding(
                &dir,
                LOCAL,
                count,
                &mut env,
                &budget,
                |h| {
                    known((h != b).then_some(Profile {
                        successes: 5,
                        failures: 0,
                        last_response_ms: Some(50),
                    }))
                },
                Avoid {
                    opposite: &[],
                    occupied: &occupied,
                    cooling: |h| blocked.contains(&h),
                    direction: Direction::Outbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
            )
            .unwrap()[0]
                .hash()
        };
        assert_eq!(pick(1, &[]), b);
        assert_eq!(pick(2, &[]), b);
        assert_eq!(pick(1, &[b]), a);
        assert_eq!(pick(1, &[a, b, d]), c);
        for (links, expected) in [(vec![a, b, c, d], b), (vec![c, a], a), (vec![d], d)] {
            let path = one_hop_inbound(
                &dir,
                LOCAL,
                &mut env,
                links.into_iter(),
                &Avoid {
                    opposite: &[],
                    occupied: &occupied,
                    cooling: |_| false,
                    direction: Direction::Inbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
                |_| false,
            )
            .unwrap();
            assert_eq!(path[0].hash(), expected);
        }
    }

    #[test]
    fn prefers_disjoint_paths_and_never_reuses_the_opposite_first_hop() {
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        let first = peer(1, &["192.0.2.1"], b"", b"XR");
        let opposite = [first.hash()];
        dir.direct(first).unwrap();
        let mut env = env();
        let mut pick = |dir: &Directory, count| {
            choose_avoiding(
                dir,
                LOCAL,
                count,
                &mut env,
                &budget,
                |_| known(None),
                Avoid {
                    opposite: &opposite,
                    occupied: &HashSet::new(),
                    cooling: |_| false,
                    direction: Direction::Outbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
            )
            .map(|peers| peers.into_iter().map(Verified::hash).collect::<Vec<_>>())
        };
        assert!(matches!(pick(&dir, 1), Err(Error::Path)));
        dir.direct(peer(2, &["198.51.100.1"], b"", b"XR")).unwrap();
        assert_ne!(pick(&dir, 2).unwrap()[0], opposite[0]);
        dir.direct(peer(3, &["203.0.113.1"], b"", b"XR")).unwrap();
        assert!(!pick(&dir, 2).unwrap().contains(&opposite[0]));
    }

    #[test]
    fn a_stranded_outbound_fill_is_tried_again_from_the_first_hop() {
        let budget = Budget::new(64).unwrap();
        // Draws of zero fill two hops as [1, 0] and three as [1, 2, 0]; the
        // endpoint's order is [1, 0] and [2, 1, 0]. Each leaves only the
        // opposite path's first hop for ours.
        let mut env = crate::sim::Failed(env());
        for count in [2, 3] {
            let mut dir = Directory::new(budget.clone()).unwrap();
            let mut hashes = Vec::new();
            for (seed, host) in (1u8..).zip(["192.0.2.1", "198.51.100.1", "203.0.113.1"]) {
                if hashes.len() < count {
                    let record = peer(seed, &[host], b"", b"XR");
                    hashes.push(record.hash());
                    dir.direct(record).unwrap();
                }
            }
            let path = choose_avoiding(
                &dir,
                LOCAL,
                count,
                &mut env,
                &budget,
                |_| known(None),
                Avoid {
                    opposite: &hashes[..1],
                    occupied: &HashSet::new(),
                    cooling: |_| false,
                    direction: Direction::Outbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
            )
            .unwrap();
            assert_eq!(path.len(), count);
            assert_ne!(path[0].hash(), hashes[0]);
            assert!(path.iter().any(|hop| hop.hash() == hashes[0]));
        }
    }

    #[test]
    fn cooling_disjoint_peer_cannot_starve_a_three_router_directory() {
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        let first = peer(1, &["192.0.2.1"], b"", b"XR");
        let second = peer(2, &["198.51.100.1"], b"", b"XR");
        let third = peer(3, &["203.0.113.1"], b"", b"XR");
        let opposite = [first.hash(), second.hash()];
        let disjoint = third.hash();
        for record in [first, second, third] {
            dir.direct(record).unwrap();
        }
        // The rows' Control share; selection adds nothing to it.
        let rows = budget.used(Class::Control);
        let mut env = env();
        let mut pick = |blocked: &[RouterHash]| {
            choose_avoiding(
                &dir,
                LOCAL,
                2,
                &mut env,
                &budget,
                |hash| {
                    assert!(!blocked.contains(&hash));
                    known(None)
                },
                Avoid {
                    opposite: &opposite,
                    occupied: &HashSet::new(),
                    cooling: |hash| blocked.contains(&hash),
                    direction: Direction::Outbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
            )
            .map(|path| [path[0].hash(), path[1].hash()])
        };
        // A post-selection check would reject every draw during cooldown.
        assert!(pick(&[]).unwrap().contains(&disjoint));
        assert_eq!(pick(&[disjoint]).unwrap(), [opposite[1], opposite[0]]);
        assert!(matches!(pick(&[disjoint, opposite[1]]), Err(Error::Path)));
        assert!(pick(&[]).unwrap().contains(&disjoint));
        assert_eq!(budget.used(Class::Control), rows);
    }

    #[test]
    fn insufficient_diversity_never_relaxes_the_rules() {
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        for (seed, host, caps) in [
            (1, "192.0.2.1", "XR"),
            (2, "192.0.3.2", "XR"),
            (3, "198.51.100.2", "HU"),
            (4, "invalid.example", "XR"),
        ] {
            dir.bootstrap(peer(seed, &[host], b"", caps.as_bytes()))
                .unwrap();
        }
        // The rows' Control share; selection adds nothing to it.
        let rows = budget.used(Class::Control);
        let mut env = env();
        for count in [0, 2, 9, usize::MAX] {
            assert!(matches!(
                outbound(&dir, LOCAL, count, &mut env, &budget, |_| known(None)),
                Err(Error::Path)
            ));
            assert_eq!(budget.used(Class::Control), rows);
        }
        let _full = budget
            .charge(Class::Control, budget.limit(Class::Control) - rows)
            .unwrap();
        assert!(matches!(
            outbound(&dir, LOCAL, 1, &mut env, &budget, |_| known(None)),
            Err(Error::Budget(_))
        ));
    }

    #[test]
    fn prefers_responsive_peers_but_can_bootstrap_and_never_selects_self_or_stale_peers() {
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        let fast = peer(1, &["192.0.2.1"], b"", b"XR");
        let slow = peer(2, &["198.51.100.1"], b"", b"XR");
        let new = peer(3, &["203.0.113.1"], b"", b"XR");
        let (a, b, c) = (fast.hash(), slow.hash(), new.hash());
        for item in [fast, slow, new] {
            dir.direct(item).unwrap();
        }
        // The rows' Control share; selection adds nothing to it.
        let rows = budget.used(Class::Control);
        let profile = |hash| {
            known((hash != c).then_some(Profile {
                successes: 2,
                failures: 0,
                last_response_ms: Some(if hash == a { 300 } else { 3000 }),
            }))
        };
        let mut env = env();
        // The fast proven peer wins every pick not reserved for a cold one.
        let mut picks = std::collections::HashMap::new();
        for _ in 0..400 {
            let best = outbound(&dir, LOCAL, 1, &mut env, &budget, profile).unwrap();
            *picks.entry(best[0].hash()).or_insert(0) += 1;
        }
        assert_eq!(picks.get(&b), None);
        assert!((60..140).contains(&picks[&c]), "{picks:?}");
        assert_eq!(picks[&a] + picks[&c], 400);
        let warm = |hash| {
            known(Some(Profile {
                successes: 2,
                failures: 0,
                last_response_ms: Some(if hash == a { 300 } else { 3000 }),
            }))
        };
        let next = outbound(&dir, a, 1, &mut env, &budget, warm).unwrap();
        assert_ne!(next[0].hash(), a);
        let unproven = outbound(&dir, LOCAL, 1, &mut env, &budget, |hash| {
            known(profile(hash).profile.map(|mut p| {
                p.failures = u32::MAX;
                p
            }))
        })
        .unwrap();
        assert_eq!(unproven[0].hash(), c);
        let cold = outbound(&dir, LOCAL, 3, &mut env, &budget, |_| known(None)).unwrap();
        assert_eq!(cold.len(), 3);
        assert!(diverse(&cold));
        assert_eq!(budget.used(Class::Control), rows);
        let mut later = Simulation::new(
            UNIX_EPOCH + Duration::from_millis(NOW) + Duration::from_secs(MAX_AGE_SECS + 1),
        )
        .env(9);
        assert!(matches!(
            outbound(&dir, LOCAL, 1, &mut later, &budget, profile),
            Err(Error::Path)
        ));
    }

    #[test]
    fn a_never_confirmed_peer_published_within_the_network_age_ranks_first() {
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        let old = NOW - (NETWORK_AGE_SECS + 1) * 1000;
        let stale = published(1, &["192.0.2.1"], b"", b"XR", old);
        let edge = published(
            2,
            &["198.51.100.1"],
            b"",
            b"XR",
            NOW - NETWORK_AGE_SECS * 1000,
        );
        let (stale_hash, edge_hash) = (stale.hash(), edge.hash());
        // A record kept from an earlier run may be older than a day.
        dir.restore(stale).unwrap();
        dir.direct(edge).unwrap();
        let (stale, edge) = (stale_hash, edge_hash);
        let mut env = env();
        for _ in 0..64 {
            let path = outbound(&dir, LOCAL, 1, &mut env, &budget, |_| known(None)).unwrap();
            assert_eq!(path[0].hash(), edge);
        }
        // With no recent one left, the older record still builds.
        let path = outbound(&dir, LOCAL, 2, &mut env, &budget, |_| known(None)).unwrap();
        assert!(path.iter().any(|p| p.hash() == stale));
    }

    #[test]
    fn accepts_exactly_eight_independent_networks() {
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        for id in 1..=8 {
            let host = format!("10.{id}.0.1");
            dir.bootstrap(peer(id, &[&host], b"", b"XR")).unwrap();
        }
        let path = outbound(&dir, LOCAL, 8, &mut env(), &budget, |_| known(None)).unwrap();
        assert_eq!(path.len(), 8);
        assert!(diverse(&path));
    }

    /// An SSU2 router: published at `host` with a port, otherwise reached
    /// only through an introducer.
    fn ssu(seed: u8, host: &str, published: bool) -> Verified {
        let mut options: Vec<(&[u8], &[u8])> = vec![
            (b"caps", b"4"),
            (b"host", host.as_bytes()),
            (b"i", b"AAAA"),
            (b"s", b"AAAA"),
            (b"v", b"2"),
        ];
        options.push(if published {
            (b"port", b"17321")
        } else {
            (b"ih0", b"AAAA")
        });
        options.sort();
        let options = &options[..];
        let mut buf = [0; ROUTER_INFO_MAX];
        let wire = LocalRouterInfo {
            padding: &[42; 32],
            encryption_key: &X25519::new(&[seed; 32]).unwrap().public_key().unwrap(),
            addresses: &[LocalAddress {
                transport: b"SSU2",
                cost: 3,
                options,
            }],
            published_ms: NOW,
            options: &[
                (b"caps", b"XR"),
                (b"netId", b"77"),
                (b"router.version", crate::tunnels::ROUTER_VERSION.as_bytes()),
            ],
        }
        .sign(&[seed; 32], &mut buf)
        .unwrap();
        Verified::parse(Bytes::copy_from_slice(wire), NOW).unwrap()
    }

    fn draws(
        dir: &Directory,
        count: usize,
        direction: Direction,
        runs: usize,
    ) -> Vec<Vec<&Verified>> {
        let budget = Budget::new(64).unwrap();
        let mut env = env();
        (0..runs)
            .filter_map(|_| {
                choose_avoiding(
                    dir,
                    LOCAL,
                    count,
                    &mut env,
                    &budget,
                    |_| known(None),
                    Avoid {
                        opposite: &[],
                        occupied: &HashSet::new(),
                        cooling: |_| false,
                        direction,
                        client: false,
                        fixed: None,
                        gateway: None,
                    },
                )
                .ok()
            })
            .collect()
    }

    #[test]
    fn ipv4_only_and_ipv6_only_routers_are_never_adjacent_and_an_endpoint_is_on_ipv4() {
        let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
        for seed in 1..=8u8 {
            dir.direct(peer(seed, &[&format!("{}.0.2.1", 10 + seed)], b"", b"XR"))
                .unwrap();
            dir.direct(peer(
                seed + 100,
                &[&format!("2{seed:x}00:db8::1")],
                b"",
                b"XR",
            ))
            .unwrap();
        }
        let v4 = |p: &Verified| p.transports().published & Transports::V4 != 0;
        for direction in [Direction::Outbound, Direction::Inbound] {
            let paths = draws(&dir, 3, direction, 64);
            assert_eq!(paths.len(), 64);
            for path in &paths {
                for pair in path.windows(2) {
                    assert_eq!(v4(pair[0]), v4(pair[1]));
                }
                if direction == Direction::Outbound {
                    assert!(v4(path[2]));
                }
                if direction == Direction::Inbound {
                    assert!(v4(path[0]));
                }
            }
        }
    }

    #[test]
    fn a_router_that_publishes_no_address_is_never_an_inbound_gateway() {
        let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
        for seed in 1..=4u8 {
            dir.direct(ssu(seed, &format!("{}.0.2.1", 10 + seed), true))
                .unwrap();
            dir.direct(ssu(seed + 100, &format!("{}.0.2.1", 50 + seed), false))
                .unwrap();
        }
        let hidden = |p: &Verified| p.transports().published == 0;
        assert!(
            dir.iter()
                .any(|p| hidden(p) && p.transports().reachable != 0)
        );
        let inbound = draws(&dir, 2, Direction::Inbound, 64);
        assert_eq!(inbound.len(), 64);
        assert!(inbound.iter().all(|p| !hidden(p[0])));
        // It still serves behind a published hop.
        assert!(inbound.iter().any(|p| hidden(p[1])));
        let outbound = draws(&dir, 2, Direction::Outbound, 64);
        assert!(outbound.iter().any(|p| p.iter().any(|h| hidden(h))));
        // A one-hop inbound tunnel over a linked router follows the same rule.
        let mut env = env();
        let linked: Vec<_> = dir.iter().map(Verified::hash).collect();
        for _ in 0..32 {
            let path = one_hop_inbound(
                &dir,
                LOCAL,
                &mut env,
                linked.iter().copied(),
                &Avoid {
                    opposite: &[RouterHash::new([9; 32])],
                    occupied: &HashSet::new(),
                    cooling: |_| false,
                    direction: Direction::Inbound,
                    client: false,
                    fixed: None,
                    gateway: None,
                },
                |_| false,
            )
            .unwrap();
            assert!(!hidden(path[0]));
        }
    }

    /// An NTCP2 router at `host` with no port: it can dial out on IPv4,
    /// and nobody can reach it.
    fn unported(seed: u8, host: &str) -> Verified {
        let options: &[(&[u8], &[u8])] =
            &[(b"host", host.as_bytes()), (b"s", b"AAAA"), (b"v", b"2")];
        let mut buf = [0; ROUTER_INFO_MAX];
        let wire = LocalRouterInfo {
            padding: &[42; 32],
            encryption_key: &X25519::new(&[seed; 32]).unwrap().public_key().unwrap(),
            addresses: &[LocalAddress {
                transport: b"NTCP2",
                cost: 3,
                options,
            }],
            published_ms: NOW,
            options: &[
                (b"caps", b"XR"),
                (b"netId", b"77"),
                (b"router.version", crate::tunnels::ROUTER_VERSION.as_bytes()),
            ],
        }
        .sign(&[seed; 32], &mut buf)
        .unwrap();
        Verified::parse(Bytes::copy_from_slice(wire), NOW).unwrap()
    }

    fn near(
        dir: &Directory,
        env: &mut impl Env,
        count: usize,
        direction: Direction,
        held: usize,
        linked: &[RouterHash],
    ) -> Result<Vec<RouterHash>> {
        near_first(
            dir,
            env,
            count,
            direction,
            held,
            linked,
            LinkedFirst::AboveCount,
        )
    }

    fn near_first(
        dir: &Directory,
        env: &mut impl Env,
        count: usize,
        direction: Direction,
        held: usize,
        linked: &[RouterHash],
        first: LinkedFirst,
    ) -> Result<Vec<RouterHash>> {
        let budget = Budget::new(64).unwrap();
        choose_near(
            dir,
            LOCAL,
            count,
            env,
            &budget,
            |_| known(None),
            (
                Avoid {
                    opposite: &[],
                    occupied: &HashSet::new(),
                    cooling: |_| false,
                    direction,
                    client: true,
                    fixed: None,
                    gateway: None,
                },
                Linked {
                    held,
                    hashes: linked.iter().copied(),
                    usable: |_| true,
                    first,
                },
            ),
        )
        .map(|path| path.into_iter().map(Verified::hash).collect())
    }

    #[test]
    fn the_hop_next_to_us_is_a_linked_router_above_40_links_outbound_and_25_inbound() {
        let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
        for seed in 1..=12u8 {
            dir.direct(peer(seed, &[&format!("{}.0.2.1", 10 + seed)], b"", b"XR"))
                .unwrap();
        }
        let linked = peer(1, &["11.0.2.1"], b"", b"XR").hash();
        let mut env = env();
        for (direction, at, threshold) in [
            (Direction::Outbound, 0, LINKED_FIRST_HOP[0]),
            (Direction::Inbound, 2, LINKED_FIRST_HOP[1]),
        ] {
            let mut above = 0;
            let mut at_threshold = 0;
            for _ in 0..64 {
                let path = near(&dir, &mut env, 3, direction, threshold + 1, &[linked]).unwrap();
                above += usize::from(path[at] == linked);
                let path = near(&dir, &mut env, 3, direction, threshold, &[linked]).unwrap();
                at_threshold += usize::from(path[at] == linked);
            }
            assert_eq!(above, 64);
            assert!(at_threshold < 32);
            // With no tunnel this way yet, any link count is enough.
            for _ in 0..64 {
                let path = near_first(
                    &dir,
                    &mut env,
                    3,
                    direction,
                    1,
                    &[linked],
                    LinkedFirst::Near,
                )
                .unwrap();
                assert_eq!(path[at], linked);
            }
        }
        assert_eq!(LINKED_FIRST_HOP, [40, 25]);
    }

    #[test]
    fn a_path_with_no_reachable_first_hop_is_built_over_a_linked_router_at_any_link_count() {
        let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
        let held = unported(1, "11.0.2.1");
        let hash = held.hash();
        dir.direct(held).unwrap();
        dir.direct(unported(2, "12.0.2.1")).unwrap();
        let mut env = env();
        assert!(matches!(
            near(&dir, &mut env, 1, Direction::Outbound, 1, &[]),
            Err(Error::Path)
        ));
        for _ in 0..16 {
            assert_eq!(
                near(&dir, &mut env, 1, Direction::Outbound, 1, &[hash]).unwrap(),
                [hash]
            );
        }
        // A one-hop inbound gateway still publishes IPv4, linked or not.
        assert!(near(&dir, &mut env, 1, Direction::Inbound, 1, &[hash]).is_err());
    }
}
