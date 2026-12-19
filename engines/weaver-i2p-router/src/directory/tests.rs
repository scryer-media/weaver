// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};

fn peer(seed: u8, ms: u64, caps: &[u8]) -> Verified {
    signed(seed, ms, caps, &[])
}

fn signed(seed: u8, ms: u64, caps: &[u8], addresses: &[LocalAddress<'_>]) -> Verified {
    let wire = LocalRouterInfo {
        padding: &[20; 32],
        encryption_key: &[21; 32],
        addresses,
        published_ms: ms,
        options: &[(b"caps", caps), (b"netId", b"77")],
    }
    .sign(&[seed; 32], &mut [0; ROUTER_INFO_MAX])
    .map(Bytes::copy_from_slice)
    .unwrap();
    Verified::parse(wire, ms).unwrap()
}

pub(super) fn floodfill(seed: u8, ms: u64) -> Verified {
    use crate::tcp::record::I2P;
    use base64::Engine;

    let iv = I2P.encode([1; 16]);
    let key = I2P.encode([7; 32]);
    let addr = LocalAddress {
        cost: 3,
        transport: b"NTCP2",
        options: &[
            (b"host", b"192.0.2.1"),
            (b"i", iv.as_bytes()),
            (b"port", b"17321"),
            (b"s", key.as_bytes()),
            (b"v", b"2"),
        ],
    };
    signed(seed, ms, b"Xf", &[addr])
}

pub(super) fn ipv4(generation: Generation) -> crate::Capabilities {
    crate::Capabilities {
        generation,
        route: Some(crate::RouteKey([1; 32])),
        ipv4: Some(crate::FamilyCaps {
            inbound: None,
            udp_payload_max: None,
            ..Default::default()
        }),
        ipv6: None,
    }
}

#[test]
fn admission_order_marks_what_was_present_when_a_test_began() {
    let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
    let before = peer(1, 300_000, b"X").hash();
    assert!(dir.direct(peer(1, 300_000, b"X")).unwrap());
    let since = dir.sequence();
    assert!(dir.admitted(&before).is_some_and(|at| at < since));
    // A record stored after the test began is not older than it.
    let stored = peer(2, 300_000, b"X").hash();
    assert!(dir.direct(peer(2, 300_000, b"X")).unwrap());
    assert!(dir.admitted(&stored).is_some_and(|at| at >= since));
    // A newer record of a router already present keeps its place.
    assert!(dir.direct(peer(1, 300_001, b"X")).unwrap());
    assert!(dir.admitted(&before).is_some_and(|at| at < since));
    assert_eq!(dir.admitted(&peer(3, 300_000, b"X").hash()), None);
}

#[test]
fn signed_record_accepts_two_minutes_of_clock_skew_without_extending_maximum_age() {
    let record = peer(7, 300_000, b"Xf");
    let parse = |now| Verified::parse(record.wire().clone(), now);
    assert!(parse(180_000).is_ok());
    assert!(matches!(parse(179_999), Err(Error::Date)));
    assert!(parse(300_000 + MAX_AGE_SECS * 1000).is_ok());
    assert!(matches!(
        parse(300_001 + MAX_AGE_SECS * 1000),
        Err(Error::Date)
    ));
}

#[test]
fn only_our_own_store_brings_back_a_record_older_than_twenty_seven_hours() {
    let published = 300_000;
    let at = |seed, age_ms: u64| {
        let record = peer(seed, published, b"X");
        Verified::parse(record.wire().clone(), published + age_ms).unwrap()
    };
    let limit = NETWORK_AGE_SECS * 1000;
    let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
    assert!(dir.direct(at(1, limit)).unwrap());
    assert!(dir.bootstrap(at(2, limit)).unwrap());
    assert!(matches!(dir.direct(at(3, limit + 1)), Err(Error::Date)));
    assert!(matches!(dir.bootstrap(at(4, limit + 1)), Err(Error::Date)));
    dir.restore(at(5, MAX_AGE_SECS * 1000)).unwrap();
    assert_eq!(dir.len(), 3);
    assert!(dir.contains(&peer(5, published, b"X").hash()));
}

#[test]
fn replacement_and_eviction_keep_distance_index_and_delta_consistent() {
    let budget = Budget::new(64).unwrap();
    let mut dir = Directory(Records::new(budget.clone(), 2, None).unwrap());
    let a = peer(1, 1000, b"Xf");
    let b = peer(2, 2000, b"Xf");
    let (ah, bh) = (a.hash(), b.hash());
    dir.restore(a).unwrap();
    dir.restore(b).unwrap();
    assert!(dir.changes().is_empty());
    assert!(!dir.bootstrap(peer(2, 1000, b"R")).unwrap());
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(3), 2).unwrap().len(), 2);
    dir.direct(peer(1, 3000, b"R")).unwrap();
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(3), 2).unwrap(), [bh]);
    let c = peer(3, 4000, b"Xf");
    let ch = c.hash();
    dir.bootstrap(c).unwrap();
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(4), 2).unwrap(), [ch]);
    assert_eq!(dir.source(&ah), Some(Source::Direct));
    let delta = dir.changes();
    assert_eq!(delta.routers.len(), 2);
    assert_eq!(delta.routers_removed, [bh]);
    dir.saved();
    dir.expire(MAX_AGE_SECS * 1000 + 4000);
    assert_eq!(dir.changes().routers_removed, [ah]);
    assert!(dir.contains(&ch));
    drop(dir);
    assert_eq!(budget.used(Class::Directory), 0);
}

#[test]
fn first_reachable_seed_survives_newer_incompatible_rows_and_persists_at_capacity() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory(Records::new(budget, 3, Some(ipv4(Generation(1)))).unwrap());
    let old = peer(1, 2000, b"Xf");
    let removed = old.hash();
    dir.restore(old).unwrap();
    dir.restore(peer(2, 3000, b"Xf")).unwrap();
    dir.restore(peer(3, 4000, b"Xf")).unwrap();
    assert!(!dir.has_direct_floodfill());
    let seed = floodfill(4, 1000);
    let key = seed.hash();
    assert!(dir.bootstrap(seed).unwrap());
    assert!(dir.has_direct_floodfill());
    let delta = dir.changes();
    assert_eq!(delta.routers_removed, [removed]);
    assert_eq!(delta.routers.len(), 1);
    assert_eq!(delta.routers[0].hash, key);
    dir.saved();
    assert!(dir.changes().is_empty());
    assert!(dir.bootstrap(peer(5, 5000, b"Xf")).unwrap());
    assert!(dir.contains(&key));
    assert_eq!(dir.len(), 3);
    assert!(!dir.changes().routers_removed.contains(&key));
    assert!(dir.direct(peer(4, 6000, b"R")).unwrap());
    assert!(!dir.has_direct_floodfill());
    assert_eq!(dir.source(&key), Some(Source::Direct));
}

#[test]
fn pinned_rows_behind_the_only_dialable_floodfill_survive_slot_rotation() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::routed(budget.clone(), ipv4(Generation(1))).unwrap();
    let seed = floodfill(1, 1000);
    let key = seed.hash();
    dir.bootstrap(seed).unwrap();
    for id in 2..=crate::driver::MIN_KNOWN {
        dir.direct(peer(id as u8, 3000, b"R")).unwrap();
    }
    dir.saved();
    let pinned = [80, 81].map(|id| {
        let row = peer(id, 2000, b"R");
        let hash = row.hash();
        dir.direct(row).unwrap();
        hash
    });
    let _wires = dir.checkpoint_wires();
    assert_eq!(_wires.len(), pinned.len());
    let class = Class::Directory;
    let free = budget.general_limit(class) - budget.used(class);
    let _held = budget.charge(class, free).unwrap();
    for id in 82..=84 {
        assert!(dir.direct(peer(id, 4000, b"R")).unwrap());
        assert!(dir.has_direct_floodfill() && dir.contains(&key));
        assert!(pinned.iter().all(|hash| dir.contains(hash)));
        assert_eq!(dir.len(), crate::driver::MIN_KNOWN + pinned.len());
    }
}

#[test]
fn exploration_falls_back_to_dialable_records_and_keeps_existing_links() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::routed(budget, ipv4(Generation(1))).unwrap();
    let target = [33; 32];
    let now = UnixSeconds(10);
    let mut seeds = HashMap::new();
    for seed in 1..=10 {
        let record = peer(seed, 1000, b"Xf");
        seeds.insert(record.hash(), seed);
        dir.direct(record).unwrap();
    }
    let all = dir.closest(&target, now, 10).unwrap();
    for &key in &all[8..] {
        dir.direct(floodfill(seeds[&key], 2000)).unwrap();
    }
    assert_eq!(dir.closest(&target, now, 10).unwrap(), all);
    assert_eq!(
        dir.exploration_peers(&target, now, 8, |_| false).unwrap(),
        all[8..]
    );
    assert_eq!(
        dir.exploration_peers(&target, now, 8, |h| *h == all[2])
            .unwrap(),
        [all[2]]
    );
    let first = dir.0.floodfills[0];
    assert!(dir.0.remove(first));
    for (i, hash) in dir.0.floodfills.iter().enumerate() {
        let row = &dir.0.rows[hash];
        assert_eq!(row.floodfill_index, Some(i));
        assert_eq!(row.direct_floodfill, i < dir.0.direct_floodfills);
    }
    assert!(dir.0.remove(dir.0.floodfills[0]));
    assert!(!dir.has_direct_floodfill());
}
