// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Pick tunnel participants from the router directory. Address-scoped
//! lookups never supply a candidate or influence the preferred speed tier.

use super::{Error, Result, eligible, wall};
use crate::{
    Env, RouterHash,
    budget::{Budget, Class},
    directory::{Directory, Verified},
    recovery::Profile,
};
use std::net::IpAddr;
use weaver_i2p_proto::routing::MAX_PEERS;

const HOPS: usize = 8;
const TIERS: usize = 4;

/// Prefer successful, responsive peers. Cold peers remain available for
/// bootstrap, ahead of peers with more failures than successes. Random
/// draws within a tier avoid ordering routers by their exact timings.
fn tier(profile: Option<Profile>) -> usize {
    let profile = profile.unwrap_or_default();
    if profile.failures > profile.successes {
        3
    } else if profile.successes == 0 {
        2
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
pub fn choose<'a>(
    dir: &'a Directory,
    local: RouterHash,
    count: usize,
    env: &mut impl Env,
    budget: &Budget,
    profile: impl Fn(RouterHash) -> Option<Profile>,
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
        if peer.hash() != local {
            tiers[tier(profile(peer.hash()))].push(peer);
        }
    }
    let mut path = Vec::with_capacity(count);
    let mut used = Networks::default();
    for mut candidates in tiers {
        for _ in 0..candidates.len() {
            let peer = candidates.swap_remove(index(env, candidates.len()));
            if eligible(peer, now) && used.admit(peer) {
                path.push(peer);
                if path.len() == count {
                    // Speed tier must not reliably identify the first hop.
                    for last in (1..count).rev() {
                        path.swap(last, index(env, last + 1));
                    }
                    return Ok(path);
                }
            }
        }
    }
    Err(Error::Path)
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
mod tests {
    use super::*;
    use crate::{ROUTER_INFO_MAX, directory::MAX_AGE_SECS, sim::Simulation};
    use bytes::Bytes;
    use std::time::{Duration, UNIX_EPOCH};
    use weaver_i2p_proto::{
        noise::X25519,
        record::{LocalAddress, LocalRouterInfo},
    };

    const LOCAL: RouterHash = RouterHash::new([5; 32]);
    const NOW: u64 = 1_800_000_000_000;

    fn env() -> impl Env {
        Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW)).env(17)
    }

    fn peer(seed: u8, hosts: &[&str], family: &[u8], caps: &[u8]) -> Verified {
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
            published_ms: NOW,
            options: &[
                (b"caps", caps),
                (b"family", family),
                (b"netId", b"77"),
                (b"router.version", b"0.9.71"),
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
        let best = choose(&dir, LOCAL, 1, &mut env, &budget, profile).unwrap();
        assert_eq!(best[0].hash(), a);
        let next = choose(&dir, a, 1, &mut env, &budget, profile).unwrap();
        assert_eq!(next[0].hash(), b);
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
