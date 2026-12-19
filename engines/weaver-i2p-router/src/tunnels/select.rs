// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Pick tunnel participants from the router directory. Address-scoped
//! lookups never supply a candidate or influence the preferred speed tier.

use super::{Error, Result, eligible, wall};
use crate::{
    Env, RouterHash,
    budget::{Budget, Class},
    directory::{Directory, NETWORK_AGE_SECS, Verified},
    recovery::{Profile, Standing},
};
use std::{collections::HashSet, net::IpAddr};
use weaver_i2p_proto::routing::MAX_PEERS;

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

fn index(env: &mut impl Env, len: usize) -> usize {
    let mut draw = [0; 8];
    env.fill(&mut draw);
    ((u128::from(u64::from_be_bytes(draw)) * len as u128) >> 64) as usize
}

/// Return a complete path of 1–8 distinct remote peers in delivery order.
/// Sample without replacement. A failed bounded draw goes back to the
/// build scheduler without relaxing any path exclusions.
pub fn choose<'a, S: Into<Standing>>(
    dir: &'a Directory,
    local: RouterHash,
    count: usize,
    env: &mut impl Env,
    budget: &Budget,
    profile: impl Fn(RouterHash) -> S,
) -> Result<Vec<&'a Verified>> {
    choose_avoiding(
        dir,
        local,
        count,
        env,
        budget,
        profile,
        Avoid {
            opposite: &[],
            occupied: &HashSet::new(),
            cooling: |_| false,
        },
    )
}

/// A single inbound hop is also the return link to a hidden router. Only
/// consider authenticated neighbors, without dialing a published gateway.
/// A neighbor on leave after a refusal comes after every other.
pub(crate) fn one_hop_inbound<'a>(
    dir: &'a Directory,
    local: RouterHash,
    env: &mut impl Env,
    linked: impl Iterator<Item = RouterHash>,
    opposite: &[RouterHash],
    occupied: &HashSet<RouterHash>,
    declined: impl Fn(RouterHash) -> bool,
) -> Result<Vec<&'a Verified>> {
    let now = wall(env)?;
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
            peer.constrained(now),
            occupied.contains(&hash),
        );
        if rank > best || !eligible(peer, now) {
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

pub(crate) struct Avoid<'a, F> {
    pub opposite: &'a [RouterHash],
    pub occupied: &'a HashSet<RouterHash>,
    pub cooling: F,
}

/// Try hops on the opposite path only after exhausting other candidates.
/// Its first hop can never be our first hop, even in a small network.
pub(crate) fn choose_avoiding<'a, S: Into<Standing>>(
    dir: &'a Directory,
    local: RouterHash,
    count: usize,
    env: &mut impl Env,
    budget: &Budget,
    profile: impl Fn(RouterHash) -> S,
    Avoid {
        opposite,
        occupied,
        cooling,
    }: Avoid<'_, impl Fn(RouterHash) -> bool>,
) -> Result<Vec<&'a Verified>> {
    if !(1..=HOPS).contains(&count) || count > dir.len() || dir.len() > MAX_PEERS {
        return Err(Error::Path);
    }
    let now = wall(env)?;
    let sample = dir.len().min(128);
    let _scratch = budget.charge(
        Class::Control,
        256 + sample * (64 + TIERS * size_of::<&Verified>()),
    )?;
    let mut tiers: [Vec<&Verified>; TIERS] = std::array::from_fn(|_| Vec::with_capacity(sample));
    let mut selected = std::collections::HashSet::with_capacity(sample);
    for end in dir.len() - sample..dir.len() {
        let draw = index(env, end + 1);
        let i = if selected.insert(draw) {
            draw
        } else {
            selected.insert(end);
            end
        };
        let peer = dir.at(i);
        let hash = peer.hash();
        if hash != local && !cooling(hash) {
            let standing: Standing = profile(hash).into();
            let rank = if standing.declined {
                DECLINED
            } else if opposite.contains(&hash) {
                SHARED
            } else if peer.constrained(now) {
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
    let mut path = Vec::with_capacity(count);
    let mut used = Networks::default();
    loop {
        let explore = index(env, 4) == 0 && tiers[COLD..=STALE].iter().any(|t| !t.is_empty());
        let Some(candidates) = (if explore {
            tiers[COLD..=STALE].iter_mut().find(|t| !t.is_empty())
        } else {
            tiers.iter_mut().find(|t| !t.is_empty())
        }) else {
            return Err(Error::Path);
        };
        let peer = candidates.swap_remove(index(env, candidates.len()));
        if count == 1 && opposite.first() == Some(&peer.hash()) {
            continue;
        }
        if eligible(peer, now) && used.admit(peer) {
            path.push(peer);
            if path.len() == count {
                // Speed tier must not reliably identify the first hop.
                for last in (1..count).rev() {
                    path.swap(last, index(env, last + 1));
                }
                // Spread parallel gateways across the shuffled path.
                // Reuse is allowed only as a preference fallback.
                let usable = |p: &&Verified| opposite.first() != Some(&p.hash());
                if let Some(first) = path
                    .iter()
                    .position(|p| usable(p) && !occupied.contains(&p.hash()))
                    .or_else(|| path.iter().position(usable))
                {
                    path.swap(0, first);
                    return Ok(path);
                }
                return Err(Error::Path);
            }
        }
    }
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
    use std::time::{Duration, UNIX_EPOCH};
    use weaver_i2p_proto::{
        noise::X25519,
        record::{LocalAddress, LocalRouterInfo},
    };

    pub(crate) const LOCAL: RouterHash = RouterHash::new([5; 32]);
    pub(crate) const NOW: u64 = 1_800_000_000_000;

    fn env() -> impl Env {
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
                &opposite,
                &HashSet::new(),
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
        assert!(severe.constrained(NOW));
        assert!(!severe.constrained(NOW + 15 * 60 * 1000));
        assert!(limited.constrained(NOW + 15 * 60 * 1000));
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
                    (h != b).then_some(Profile {
                        successes: 5,
                        failures: 0,
                        last_response_ms: Some(50),
                    })
                },
                Avoid {
                    opposite: &[],
                    occupied: &occupied,
                    cooling: |h| blocked.contains(&h),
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
                &[],
                &occupied,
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
                |_| None,
                Avoid {
                    opposite: &opposite,
                    occupied: &HashSet::new(),
                    cooling: |_| false,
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
                    None
                },
                Avoid {
                    opposite: &opposite,
                    occupied: &HashSet::new(),
                    cooling: |hash| blocked.contains(&hash),
                },
            )
            .map(|path| [path[0].hash(), path[1].hash()])
        };
        // A post-selection check would reject every draw during cooldown.
        assert!(pick(&[]).unwrap().contains(&disjoint));
        assert_eq!(pick(&[disjoint]).unwrap(), [opposite[1], opposite[0]]);
        assert!(matches!(pick(&[disjoint, opposite[1]]), Err(Error::Path)));
        assert!(pick(&[]).unwrap().contains(&disjoint));
        assert_eq!(budget.used(Class::Control), 0);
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
        let mut env = env();
        for count in [0, 2, 9, usize::MAX] {
            assert!(matches!(
                choose(&dir, LOCAL, count, &mut env, &budget, |_| None),
                Err(Error::Path)
            ));
            assert_eq!(budget.used(Class::Control), 0);
        }
        let _full = budget
            .charge(Class::Control, budget.limit(Class::Control))
            .unwrap();
        assert!(matches!(
            choose(&dir, LOCAL, 1, &mut env, &budget, |_| None),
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
        let profile = |hash| {
            (hash != c).then_some(Profile {
                successes: 2,
                failures: 0,
                last_response_ms: Some(if hash == a { 300 } else { 3000 }),
            })
        };
        let mut env = env();
        // The fast proven peer wins every pick not reserved for a cold one.
        let mut picks = std::collections::HashMap::new();
        for _ in 0..400 {
            let best = choose(&dir, LOCAL, 1, &mut env, &budget, profile).unwrap();
            *picks.entry(best[0].hash()).or_insert(0) += 1;
        }
        assert_eq!(picks.get(&b), None);
        assert!((60..140).contains(&picks[&c]), "{picks:?}");
        assert_eq!(picks[&a] + picks[&c], 400);
        let warm = |hash| {
            Some(Profile {
                successes: 2,
                failures: 0,
                last_response_ms: Some(if hash == a { 300 } else { 3000 }),
            })
        };
        let next = choose(&dir, a, 1, &mut env, &budget, warm).unwrap();
        assert_ne!(next[0].hash(), a);
        let unproven = choose(&dir, LOCAL, 1, &mut env, &budget, |hash| {
            profile(hash).map(|mut p| {
                p.failures = u32::MAX;
                p
            })
        })
        .unwrap();
        assert_eq!(unproven[0].hash(), c);
        let cold = choose(&dir, LOCAL, 3, &mut env, &budget, |_| None).unwrap();
        assert_eq!(cold.len(), 3);
        assert!(diverse(&cold));
        assert_eq!(budget.used(Class::Control), 0);
        let mut later = Simulation::new(
            UNIX_EPOCH + Duration::from_millis(NOW) + Duration::from_secs(MAX_AGE_SECS + 1),
        )
        .env(9);
        assert!(matches!(
            choose(&dir, LOCAL, 1, &mut later, &budget, profile),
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
            let path = choose(&dir, LOCAL, 1, &mut env, &budget, |_| None).unwrap();
            assert_eq!(path[0].hash(), edge);
        }
        // With no recent one left, the older record still builds.
        let path = choose(&dir, LOCAL, 2, &mut env, &budget, |_| None).unwrap();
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
        let path = choose(&dir, LOCAL, 8, &mut env(), &budget, |_| None).unwrap();
        assert_eq!(path.len(), 8);
        assert!(diverse(&path));
    }
}
