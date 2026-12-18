// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

const NOW: u64 = 20_000;
const GEN: Generation = Generation(3);
const FLOOD: RouterHash = RouterHash::new([13; 32]);
const LOCAL: RouterHash = RouterHash::new([16; 32]);

// Ed25519 RouterInfo for network 77, published at 10,000 ms. The second
// gzip member is independently compressed after flipping one signature bit.
const GOOD: &str = concat!(
    "H4sIAAAAAAAAE2Nmxg9YRwFF4JVXTvKjOUFc+74GVAvrHf051b1s3b591ZOc5F5lirhd0mFl",
    "YGFgB2IwUBcAEtyseaklnim2TObm1lWHTivZ1xye7PH4f9AL9om/epMm+tyZzzi3btsxtle7",
    "jtts1FdZ96NM8JfAaeabn5Ju8U6/uvdsvZzoXBmJ9a1FldOYAccHup/eAQAA",
);
const BAD: &str = concat!(
    "H4sIAAAAAAAAE2Nmxg9YRwFF4JVXTvKjOUFc+74GVAvrHf051b1s3b591ZOc5F5lirhd0mFl",
    "YGFgB2IwUBcAEtyseaklnim2TObm1lWHTivZ1xye7PH4f9AL9om/epMm+tyZzzi3btsxtle7",
    "jtts1FdZ96NM8JfAaeabn5Ju8U6/uvdsvZzoXBmJ9a1FldOYAFE3vejeAQAA",
);

fn target() -> RouterHash {
    RouterHash::new(
        STANDARD
            .decode("s2Rj1hP+ezSurmjOMFsHEOxAlMehfg6Brj7sJJMNdwQ=")
            .unwrap()
            .try_into()
            .unwrap(),
    )
}

fn message(header: Header, kind: MessageType, payload: &[u8]) -> Vec<u8> {
    Message {
        kind,
        id: 456,
        expiration_ms: NOW + 10_000,
        payload,
    }
    .encode(header, 4096)
    .unwrap()
}

fn store(header: Header, fixture: &str) -> Vec<u8> {
    let gzip = STANDARD.decode(fixture).unwrap();
    let mut data = target().as_bytes().to_vec();
    data.extend_from_slice(&[0; 5]);
    data.extend_from_slice(&(gzip.len() as u16).to_be_bytes());
    data.extend_from_slice(&gzip);
    message(header, MessageType::DatabaseStore, &data)
}

fn path(id: u8) -> Tunnels {
    Tunnels {
        owner: DestHash::new([id; 32]),
        generation: GEN,
        outbound: NonZeroU32::new(99).unwrap(),
        inbound: NonZeroU32::new(100).unwrap(),
        gateway: RouterHash::new([33; 32]),
        gateway_tunnel: NonZeroU32::new(101).unwrap(),
    }
}

fn direct(dir: &mut Directory) -> Direct {
    let pending = dir
        .0
        .lookup
        .reserve(&dir.0.budget, FLOOD, target(), GEN, NOW)
        .unwrap();
    Direct {
        handle: dir.0.lookup.commit(pending),
        local: LOCAL,
    }
}

fn peer() -> Peer {
    Peer {
        hash: FLOOD,
        generation: GEN,
    }
}

#[tokio::test]
async fn routed_recovery_and_verified_lookup_survive_full_destination_and_reseed_pools() {
    use crate::directory::tests::{floodfill, ipv4};
    use crate::driver::MIN_KNOWN;

    let budget = Budget::configured(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let mut dir = Directory::routed(budget.clone(), ipv4(GEN)).unwrap();
    let names = crate::names::Names::new(&budget).unwrap();
    let mut destinations: Vec<_> = (1..=16)
        .map(|id| AddressDirectory::new(path(id).owner, GEN, budget.clone()).unwrap())
        .collect();
    let class = Class::Directory;
    let reseed = budget
        .reseed(class, crate::bootstrap::DIRECTORY_BYTES)
        .unwrap();
    let remaining = budget.limit(class) - budget.used(class) - DIRECT_BYTES;
    let pressure = budget.charge(class, remaining).unwrap();
    assert!(matches!(
        destinations[0].tunnel_lookup(path(1), FLOOD, target(), 1, NOW),
        Err(Error::Budget(_))
    ));
    let baseline = budget.used(class);
    for id in 1..=MIN_KNOWN {
        assert!(dir.bootstrap(floodfill(id as u8, 1000)).unwrap());
    }
    assert_eq!(dir.len(), MIN_KNOWN);
    assert_eq!(budget.used(class), baseline);
    dir.saved();
    let now = crate::directory::MAX_AGE_SECS * 1000 + 1001;
    dir.expire(now);
    assert!(dir.is_empty());
    assert_eq!(dir.changes().routers_removed.len(), MIN_KNOWN);
    dir.saved();
    let seed = floodfill(99, now);
    let peer = Peer {
        hash: seed.hash(),
        generation: GEN,
    };
    assert!(dir.bootstrap(seed).unwrap());
    assert!(dir.has_direct_floodfill());
    let mut request = dir
        .queue_on(peer, LOCAL, target(), 1, now, |_| Ok(()))
        .unwrap();
    let wire = store(Header::Short, GOOD);
    let mut message = Message::parse(Header::Short, &wire, 4096).unwrap();
    message.expiration_ms = now + 10_000;
    let wire = message.encode(Header::Short, 4096).unwrap();
    let checked = request
        .reply(peer, LOCAL, &wire, now)
        .unwrap()
        .verify(&workers)
        .await
        .unwrap();
    assert!(matches!(
        dir.finish_lookup(checked, GEN, now),
        Ok(Outcome::Stored { changed: true })
    ));
    assert_eq!(dir.source(&target()), Some(Source::RouterLookup));
    assert_eq!(budget.used(class), baseline);
    assert!(budget.snapshot().get(class).high_water <= budget.limit(class));
    drop((dir, names, destinations, pressure, reseed));
    assert_eq!(budget.used(class), 0);
}

#[tokio::test]
async fn same_target_and_tunnel_ids_cannot_cross_owners_or_persist() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let router = Directory::new(budget.clone()).unwrap();
    let a = path(1);
    let b = path(2);
    let mut one = AddressDirectory::new(a.owner, GEN, budget.clone()).unwrap();
    let mut two = AddressDirectory::new(b.owner, GEN, budget).unwrap();
    assert!(one.tunnel_lookup(b, FLOOD, target(), 1, NOW).is_err());
    let mut r1 = one.tunnel_lookup(a, FLOOD, target(), 1, NOW).unwrap();
    let mut r2 = two.tunnel_lookup(b, FLOOD, target(), 1, NOW).unwrap();
    assert!(r1.delivery(b, NOW).is_err());
    let (peer, wire) = r1.delivery(a, NOW).unwrap();
    assert_eq!(peer, FLOOD);
    let request = Message::parse(Header::Standard, wire, wire.len()).unwrap();
    assert_eq!(request.kind, MessageType::DatabaseLookup);
    assert_eq!(&request.payload[..32], target().as_bytes());
    assert_eq!(&request.payload[32..64], a.gateway.as_bytes());
    assert_eq!(&request.payload[64..], &[9, 0, 0, 0, 101, 0, 0]);

    let wire = store(Header::Standard, GOOD);
    assert!(r1.reply(b.owner, GEN, b.inbound, &wire, NOW).is_err());
    assert!(r1.reply(a.owner, GEN, a.outbound, &wire, NOW).is_err());
    assert!(
        r1.reply(a.owner, Generation(4), a.inbound, &wire, NOW)
            .is_err()
    );
    let wrong = r2
        .reply(b.owner, GEN, b.inbound, &wire, NOW)
        .unwrap()
        .verify(&workers)
        .await
        .unwrap();
    assert!(matches!(
        one.finish_lookup(wrong, GEN, NOW),
        Err(Error::Unsolicited)
    ));
    two.cancel_lookup(&r2).unwrap();

    let reply = r1.reply(a.owner, GEN, a.inbound, &wire, NOW).unwrap();
    assert!(r1.reply(a.owner, GEN, a.inbound, &wire, NOW).is_err());
    let checked = reply.verify(&workers).await.unwrap();
    assert!(matches!(
        one.finish_lookup(checked, GEN, NOW),
        Ok(Outcome::Stored { changed: true })
    ));
    assert_eq!(one.source(&target()), Some(Source::Address(a.owner)));
    assert!(!two.contains(&target()));
    assert!(!router.contains(&target()));
    assert!(router.changes().routers.is_empty());
}

#[tokio::test]
async fn direct_delivery_checks_requestor_peer_generation_identity_and_signature() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let mut dir = Directory::new(budget).unwrap();
    let mut request = direct(&mut dir);
    let wire = store(Header::Short, GOOD);
    let mut unrelated = wire.clone();
    unrelated[Header::Short.size()] ^= 1;
    assert!(request.reply(peer(), LOCAL, &unrelated, NOW).is_err());
    assert!(request.reply(peer(), FLOOD, &wire, NOW).is_err());
    assert!(
        request
            .reply(
                Peer {
                    hash: LOCAL,
                    ..peer()
                },
                LOCAL,
                &wire,
                NOW
            )
            .is_err()
    );
    assert!(
        request
            .reply(
                Peer {
                    generation: Generation(4),
                    ..peer()
                },
                LOCAL,
                &wire,
                NOW
            )
            .is_err()
    );
    let bad = request
        .reply(peer(), LOCAL, &store(Header::Short, BAD), NOW)
        .unwrap();
    assert!(matches!(bad.verify(&workers).await, Err(Error::Record)));
    assert!(dir.is_empty());
    dir.cancel_lookup(&request).unwrap();
    let mut request = direct(&mut dir);
    let checked = request
        .reply(peer(), LOCAL, &wire, NOW)
        .unwrap()
        .verify(&workers)
        .await
        .unwrap();
    dir.finish_lookup(checked, GEN, NOW).unwrap();
    assert_eq!(dir.source(&target()), Some(Source::RouterLookup));
    assert_eq!(dir.changes().routers.len(), 1);
}

#[tokio::test]
async fn stale_worker_results_cannot_replace_newer_requests() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let mut dir = Directory::new(budget.clone()).unwrap();
    let baseline = budget.used(Class::Directory);
    let wire = store(Header::Short, GOOD);
    for cause in 0..4 {
        let mut request = direct(&mut dir);
        let checked = request
            .reply(peer(), LOCAL, &wire, NOW)
            .unwrap()
            .verify(&workers)
            .await
            .unwrap();
        match cause {
            0 => {
                dir.cancel_lookup(&request).unwrap();
                let other = direct(&mut dir);
                assert!(dir.finish_lookup(checked, GEN, NOW).is_err());
                assert!(dir.cancel_lookup(&request).is_err());
                dir.cancel_lookup(&other).unwrap();
            }
            1 => assert!(dir.finish_lookup(checked, Generation(4), NOW).is_err()),
            2 => assert!(dir.finish_lookup(checked, GEN, NOW + LIFETIME_MS).is_err()),
            _ => {
                dir.clear();
                assert!(dir.finish_lookup(checked, GEN, NOW).is_err());
            }
        }
        assert!(dir.is_empty());
        assert_eq!(budget.used(Class::Directory), baseline);
    }
}

#[tokio::test]
async fn wire_clock_grace_is_inclusive_and_does_not_extend_the_local_deadline() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let mut dir = Directory::new(budget).unwrap();
    let mut request = direct(&mut dir);
    let wire = store(Header::Short, GOOD);
    let mut msg = Message::parse(Header::Short, &wire, 4096).unwrap();
    msg.expiration_ms = 1_000;
    let old = msg.encode(Header::Short, 4096).unwrap();
    assert!(matches!(
        request.reply(peer(), LOCAL, &old, 61_001),
        Err(Error::Date)
    ));
    let checked = request
        .reply(peer(), LOCAL, &old, 61_000)
        .unwrap()
        .verify(&workers)
        .await
        .unwrap();
    assert!(matches!(
        dir.finish_lookup(checked, GEN, 61_001),
        Err(Error::Date)
    ));
    let mut request = direct(&mut dir);
    assert!(matches!(
        request.reply(peer(), LOCAL, &wire, NOW + LIFETIME_MS),
        Err(Error::Date)
    ));
}

#[tokio::test]
async fn referrals_are_bounded_untrusted_and_bound_to_sender() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let mut dir = Directory::new(budget).unwrap();
    let mut request = direct(&mut dir);
    let response = |count: u8, sender: RouterHash| {
        let mut body = target().as_bytes().to_vec();
        body.push(count);
        body.resize(33 + usize::from(count) * 32, 7);
        body.extend_from_slice(sender.as_bytes());
        message(Header::Short, MessageType::DatabaseSearchReply, &body)
    };
    assert!(
        request
            .reply(peer(), LOCAL, &response(1, LOCAL), NOW)
            .is_err()
    );
    assert!(
        request
            .reply(peer(), LOCAL, &response(17, FLOOD), NOW)
            .is_err()
    );
    let checked = request
        .reply(peer(), LOCAL, &response(16, FLOOD), NOW)
        .unwrap()
        .verify(&workers)
        .await
        .unwrap();
    let Outcome::Referrals(refs) = dir.finish_lookup(checked, GEN, NOW).unwrap() else {
        panic!()
    };
    assert_eq!(refs, vec![RouterHash::new([7; 32])]);
    assert!(dir.is_empty());
}

#[test]
fn bounded_pending_entries_expire_and_return_credit() {
    let budget = Budget::new(64).unwrap();
    let route = path(3);
    let mut dir = AddressDirectory::new(route.owner, GEN, budget.clone()).unwrap();
    let base = budget.used(Class::Directory);
    for id in 0..MAX_PENDING as u8 {
        let target = RouterHash::new([id; 32]);
        dir.tunnel_lookup(route, FLOOD, target, 1, NOW).unwrap();
    }
    assert!(matches!(
        dir.tunnel_lookup(route, FLOOD, target(), 2, NOW),
        Err(Error::Full)
    ));
    dir.expire_lookups(NOW + LIFETIME_MS);
    assert_eq!(budget.used(Class::Directory), base);
}
