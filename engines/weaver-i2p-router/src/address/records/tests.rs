// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

impl Cache {
    pub(in super::super) fn insert(
        &mut self,
        budget: &Budget,
        record: &lease::Verified<'_>,
        now: u32,
    ) -> Result<()> {
        self.learn(budget, record, now, true)
    }
}

#[test]
fn a_destination_from_a_failed_draw_is_never_built() {
    let env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(74);
    let mut failed = crate::sim::Failed(env);
    assert!(matches!(Keys::generate(&mut failed), Err(Error::Random)));
}

#[test]
fn indexed_cache_preserves_eviction_and_expiry_order_at_capacity() {
    use std::collections::BTreeSet;
    const N: usize = 512;
    let mut cache = Cache::new();
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(73);
    let keys = Keys::generate(&mut env).unwrap();
    let now = 1_800_000_000;
    let wire = keys
        .sign(
            &[Lease {
                gateway: crate::RouterHash::new([2; 32]),
                tunnel: 5,
                expires: now + 600,
            }],
            now,
        )
        .unwrap();
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    let each = Peer::held(&record);
    let budget = Budget::new(64).unwrap();
    let mut order = BTreeSet::new();
    let mut expiry = BTreeSet::new();
    for round in 0..3u32 {
        let hash = |i: u32| {
            let mut key = [0; 32];
            key[..4].copy_from_slice(&(i + round * 512).to_be_bytes());
            DestHash::new(key)
        };
        for i in 0..N as u32 {
            let charge = budget.charge(Class::Directory, PEER_BYTES).unwrap();
            let end = now + 1 + i % 29;
            let local = i % 5 == 0;
            cache.install(
                hash(i),
                Peer::from_row(Row::of(&record, end), local, charge),
            );
            order.insert((local, cache.tick, hash(i)));
            expiry.insert((end, hash(i)));
        }
        for i in 0..N as u32 {
            let key = hash((i * 31) % 512);
            let row = &cache.rows[&key];
            order.remove(&(row.local, row.used, key));
            let local = cache.get(key, now).unwrap().local || i % 7 == 0;
            if local {
                cache.protect(key);
            }
            order.insert((local, cache.tick, key));
            assert!(cache.order.first().copied() == order.first().map(|&(l, t, h)| ((l, t), h)));
        }
        let full = cache.rows.capacity();
        while let Some(&(at, key)) = expiry.first() {
            assert!(cache.expiry.first().copied() == Some((at, key)));
            while let Some(&(due, key)) = expiry.first()
                && due == at
            {
                expiry.pop_first();
                let row = &cache.rows[&key];
                assert!(order.remove(&(row.local, row.used, key)));
            }
            cache.expire(at);
            assert_eq!(cache.rows.len(), expiry.len());
            assert_eq!(
                budget.used(crate::budget::Class::Directory),
                expiry.len() * each
            );
            if expiry.len() <= N / 4 {
                assert!(cache.rows.capacity() < full);
            }
            assert!(cache.order.first().copied() == order.first().map(|&(l, t, h)| ((l, t), h)));
        }
        assert!(cache.rows.is_empty());
        assert_eq!(cache.rows.capacity(), 0);
        assert_eq!(cache.deadline(), None);
        assert_eq!(budget.used(crate::budget::Class::Directory), 0);
    }
}

// An address holds no Directory bytes for rows it has not learned: each
// row is charged from the class as it is learned, and a full class lets
// none in.
#[test]
fn an_address_charges_each_row_from_the_class_as_it_learns_it() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(74);
    let now = 1_800_000_000;
    let records: Vec<_> = (0..5)
        .map(|_| {
            Keys::generate(&mut env)
                .unwrap()
                .sign(
                    &[Lease {
                        gateway: crate::RouterHash::new([2; 32]),
                        tunnel: 5,
                        expires: now + 600,
                    }],
                    now,
                )
                .unwrap()
        })
        .collect();
    let budget = Budget::configured(64).unwrap();
    // The router directory charges general bytes until it is refused.
    let mut router = Vec::new();
    let mut size = 1 << 20;
    while size > 0 {
        match budget.charge(Class::Directory, size) {
            Ok(charge) => router.push(charge),
            Err(_) => size /= 2,
        }
    }
    let record = |i: usize| {
        lease::LeaseSet::parse(&records[i])
            .unwrap()
            .verify(now)
            .unwrap()
    };
    let mut cache = Cache::new();
    assert!(matches!(
        cache.learn(&budget, &record(0), now, false),
        Err(Error::Records)
    ));
    drop(router);
    for i in 0..5 {
        let before = budget.used(Class::Directory);
        cache.learn(&budget, &record(i), now, false).unwrap();
        assert_eq!(
            budget.used(Class::Directory) - before,
            Peer::held(&record(i))
        );
    }
    assert_eq!(cache.rows.len(), 5);
    cache.expire(now + 600);
    assert_eq!(budget.used(Class::Directory), 0);
}

#[test]
fn a_lease_within_51_s_of_its_end_is_picked_only_when_no_other_is_live() {
    use weaver_i2p_proto::RouterHash;
    let lease = |tunnel, expires| Lease {
        gateway: RouterHash::new([tunnel as u8; 32]),
        tunnel,
        expires,
    };
    let now = 1_000;
    let leases = [lease(1, now + 51), lease(2, now + 52), lease(3, now + 600)];
    let picked = |turn| pick(&leases, now, 0, turn).unwrap().tunnel;
    assert_eq!([picked(0), picked(1), picked(2)], [2, 3, 2]);
    let ending = [lease(1, now + 40), lease(2, now + 10), lease(3, now)];
    for turn in 0..3 {
        assert_eq!(pick(&ending, now, u32::MAX, turn).unwrap().tunnel, 1);
    }
    assert!(pick(&[lease(1, now)], now, 0, 0).is_none());
}

fn signed(env: &mut impl Env, now: u32, leases: u32) -> Bytes {
    let leases: Vec<_> = (0..leases)
        .map(|tunnel| Lease {
            gateway: crate::RouterHash::new([2 + tunnel as u8; 32]),
            tunnel: 5 + tunnel,
            expires: now + 600,
        })
        .collect();
    Keys::generate(env).unwrap().sign(&leases, now).unwrap()
}

// The row count is the address's share of the Directory bytes. At the
// limit a new record displaces the oldest row without a live stream; with
// every row pinned it is refused, and every pinned row stays.
#[test]
fn an_address_holds_its_share_of_peer_records_and_keeps_pinned_ones() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(75);
    let now = 1_800_000_000;
    let budget = Budget::configured(64).unwrap();
    let address = budget.address();
    let limit = budget.lease_rows_per_address();
    assert_eq!(
        limit,
        budget.general_limit(Class::Directory) / 2 / PEER_BYTES
    );
    let mut cache = Cache::new();
    let mut held = Vec::new();
    for _ in 0..limit {
        let wire = signed(&mut env, now, 1);
        let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
        cache.learn(&budget, &record, now, true).unwrap();
        held.push(record.hash());
    }
    assert_eq!(cache.rows.len(), limit);
    // One past the limit displaces the least recently used row.
    let wire = signed(&mut env, now, 1);
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    cache.learn(&budget, &record, now, true).unwrap();
    assert!(cache.get(held[0], now).is_none());
    held[0] = record.hash();
    for &peer in &held {
        assert!(cache.pin(&budget, peer));
    }
    let used = budget.used(Class::Directory);
    let wire = signed(&mut env, now, 1);
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    assert!(matches!(
        cache.learn(&budget, &record, now, true),
        Err(Error::Records)
    ));
    assert_eq!(budget.used(Class::Directory), used);
    assert_eq!(cache.rows.len(), limit);
    assert!(held.iter().all(|&peer| cache.get(peer, now).is_some()));
    // At its last stream's end a row may leave for room again.
    assert!(cache.unpin(&budget, held[1]));
    cache.learn(&budget, &record, now, true).unwrap();
    assert!(cache.get(held[1], now).is_none());
    // A pinned row still leaves when its leases end.
    cache.expire(now + 600);
    assert!(cache.rows.is_empty());
    drop(address);
}

// The pinned set's table is charged to Directory as it grows, and given
// back as its peers' last streams end.
#[test]
fn the_pinned_set_is_charged_and_given_back() {
    let budget = Budget::configured(64).unwrap();
    let idle = budget.used(Class::Directory);
    let mut cache = Cache::new();
    let peers: Vec<DestHash> = (0..=255).map(|n| DestHash::new([n; 32])).collect();
    for &peer in &peers {
        assert!(cache.pin(&budget, peer));
    }
    let held = table_bytes::<DestHash>(cache.pinned.capacity());
    assert!(held > 0);
    assert_eq!(cache.pins.bytes(), held);
    assert_eq!(budget.used(Class::Directory), idle + held);
    for &peer in &peers {
        assert!(cache.unpin(&budget, peer));
    }
    assert_eq!(cache.pinned.capacity(), 0);
    assert_eq!(cache.pins.bytes(), 0);
    assert_eq!(budget.used(Class::Directory), idle);
}

// A row is charged what it holds, not the largest record's charge.
#[test]
fn a_peer_record_is_charged_what_it_holds() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(76);
    let now = 1_800_000_000;
    let budget = Budget::configured(64).unwrap();
    let mut cache = Cache::new();
    let before = budget.used(Class::Directory);
    let wire = signed(&mut env, now, 2);
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    cache.learn(&budget, &record, now, false).unwrap();
    let row = budget.used(Class::Directory) - before;
    assert_eq!(row, Peer::held(&record));
    assert!(row * 2 < PEER_BYTES);
    // A validated lookup reply holds its wire bytes' charge until its row
    // is charged what it holds, in the cache.
    let wire = signed(&mut env, now, 2);
    let target = lease::LeaseSet::parse(&wire)
        .unwrap()
        .verify(now)
        .unwrap()
        .hash();
    let charge = budget.charge(Class::Directory, wire.len()).unwrap();
    let validated = Validated::verify(target, &wire, now, charge).unwrap();
    assert_eq!(validated.row.held(), row);
    let before = budget.used(Class::Directory);
    let mut cache = Cache::new();
    cache.accept(&budget, target, validated, now).unwrap();
    assert_eq!(budget.used(Class::Directory), before - wire.len() + row);
}

// A newer record that cannot be charged leaves the row it would replace,
// pinned or not, as it was.
#[test]
fn a_refused_replacement_keeps_the_row_it_would_replace() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(77);
    let now = 1_800_000_000;
    let budget = Budget::new(64).unwrap();
    let keys = Keys::generate(&mut env).unwrap();
    let leases = |count: u32, expires| -> Vec<Lease> {
        (0..count)
            .map(|tunnel| Lease {
                gateway: crate::RouterHash::new([2 + tunnel as u8; 32]),
                tunnel: 5 + tunnel,
                expires,
            })
            .collect()
    };
    for pinned in [false, true] {
        let mut cache = Cache::new();
        let old = keys.sign(&leases(1, now + 600), now).unwrap();
        let old = lease::LeaseSet::parse(&old).unwrap().verify(now).unwrap();
        let hash = old.hash();
        cache.learn(&budget, &old, now, true).unwrap();
        if pinned {
            assert!(cache.pin(&budget, hash));
        }
        let newer = keys.sign(&leases(8, now + 700), now + 1).unwrap();
        let newer = lease::LeaseSet::parse(&newer).unwrap().verify(now).unwrap();
        assert!(Peer::held(&newer) > Peer::held(&old));
        let free = budget.general_limit(Class::Directory) - budget.used(Class::Directory);
        let fill = budget.charge(Class::Directory, free).unwrap();
        let used = budget.used(Class::Directory);
        assert!(matches!(
            cache.learn(&budget, &newer, now, true),
            Err(Error::Records)
        ));
        assert_eq!(budget.used(Class::Directory), used);
        let row = cache.get(hash, now).unwrap();
        assert_eq!((row.published, row.expires), (now, now + 600));
        assert_eq!(cache.pinned(&hash), pinned);
        drop(fill);
        cache.learn(&budget, &newer, now, true).unwrap();
        let row = cache.get(hash, now).unwrap();
        assert_eq!((row.published, row.expires), (now + 1, now + 700));
        assert_eq!(cache.rows.len(), 1);
        assert_eq!(
            budget.used(Class::Directory),
            Peer::held(&newer) + cache.pins.bytes()
        );
    }
}
