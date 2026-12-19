// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use weaver_i2p_proto::{noise::X25519, ratchet::payload::Block};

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

const KEY: [u8; 32] = [21; 32];
const TAG: [u8; 8] = [22; 8];

fn floodfill_key() -> X25519 {
    X25519::new(&[23; 32]).unwrap()
}

fn seal() -> Seal {
    Seal {
        router_key: floodfill_key().public_key().unwrap(),
        ephemeral: Zeroizing::new([24; 32]),
        key: Zeroizing::new(KEY),
        tag: TAG,
        id: 1,
        padding: 5,
    }
}

/// The lookup a floodfill reads, sealed as the lookup was asked to be.
fn sealed_lookup(via: Tunnels, wanted: RouterHash) -> Vec<u8> {
    let mut payload = target_and(wanted, via).to_vec();
    payload.extend_from_slice(&KEY);
    payload.push(1);
    payload.extend_from_slice(&TAG);
    let inner = Message {
        kind: MessageType::DatabaseLookup,
        id: 1,
        expiration_ms: NOW + LIFETIME_MS,
        payload: &payload,
    }
    .encode(Header::Standard, 512)
    .unwrap();
    lease::wrap(
        &inner,
        &floodfill_key().public_key().unwrap(),
        &[24; 32],
        (NOW / 1000) as u32,
        1,
        NOW + LIFETIME_MS,
        &[0; 5],
    )
    .unwrap()
}

fn target_and(wanted: RouterHash, via: Tunnels) -> [u8; 71] {
    let mut head = [0; 71];
    head[..32].copy_from_slice(wanted.as_bytes());
    head[32..64].copy_from_slice(via.gateway.as_bytes());
    head[64] = 0x19;
    head[65..69].copy_from_slice(&via.gateway_tunnel.get().to_be_bytes());
    head
}

/// The floodfill's answer, sealed under the lookup's reply key and tag.
fn answer(wire: &[u8]) -> Vec<u8> {
    let inner = Message::parse(Header::Standard, wire, wire.len()).unwrap();
    let sealed = weaver_i2p_proto::ratchet::one_time(&KEY, &TAG, &[Block::Clove(inner)]).unwrap();
    let mut body = (sealed.len() as u32).to_be_bytes().to_vec();
    body.extend_from_slice(&sealed);
    message(Header::Standard, MessageType::Garlic, &body)
}

fn parsed(wire: &[u8]) -> Message<'_> {
    Message::parse(Header::Standard, wire, wire.len()).unwrap()
}

fn path(id: u8) -> Tunnels {
    Tunnels {
        owner: DestHash::new([id; 32]),
        generation: GEN,
        outbound: TunnelId::fixture(99),
        inbound: TunnelId::fixture(100),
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
    let floors = 4 * crate::budget::ADDRESS_DIRECTORY;
    let remaining = budget.limit(class) - budget.used(class) - DIRECT_BYTES - floors;
    let pressure = budget.charge(class, remaining).unwrap();
    assert!(matches!(
        destinations[0].tunnel_lookup(path(1), FLOOD, target(), seal(), NOW),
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
    // A lookup answer must be current, so sign one now.
    let found = floodfill(98, now);
    let mut request = dir
        .queue_on(peer, LOCAL, found.hash(), 1, now, |_| Ok(()))
        .unwrap();
    let gzip = weaver_i2p_proto::ssu2::packet::gzip_record(found.wire()).unwrap();
    let mut data = found.hash().as_bytes().to_vec();
    data.extend_from_slice(&[0; 5]);
    data.extend_from_slice(&(gzip.len() as u16).to_be_bytes());
    data.extend_from_slice(&gzip);
    let wire = Message {
        kind: MessageType::DatabaseStore,
        id: 456,
        expiration_ms: now + 10_000,
        payload: &data,
    }
    .encode(Header::Short, 4096)
    .unwrap();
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
    assert_eq!(dir.source(&found.hash()), Some(Source::RouterLookup));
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
    assert!(one.tunnel_lookup(b, FLOOD, target(), seal(), NOW).is_err());
    let mut r1 = one.tunnel_lookup(a, FLOOD, target(), seal(), NOW).unwrap();
    let mut r2 = two.tunnel_lookup(b, FLOOD, target(), seal(), NOW).unwrap();
    assert!(r1.delivery(b, NOW).is_err());
    let (peer, wire) = r1.delivery(a, NOW).unwrap();
    assert_eq!(peer, FLOOD);
    assert_eq!(wire, &sealed_lookup(a, target())[..]);

    let wire = answer(&store(Header::Standard, GOOD));
    let wire = parsed(&wire);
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
        dir.tunnel_lookup(route, FLOOD, target, seal(), NOW)
            .unwrap();
    }
    assert!(matches!(
        dir.tunnel_lookup(route, FLOOD, target(), seal(), NOW),
        Err(Error::Full)
    ));
    dir.expire_lookups(NOW + LIFETIME_MS);
    assert_eq!(budget.used(Class::Directory), base);
}

#[tokio::test]
async fn a_tunnel_lookup_is_sealed_garlic_and_a_plaintext_answer_confirms_nothing() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let a = path(1);
    let mut dir = AddressDirectory::new(a.owner, GEN, budget).unwrap();
    let mut request = dir.tunnel_lookup(a, FLOOD, target(), seal(), NOW).unwrap();
    let (_, wire) = request.delivery(a, NOW).unwrap();
    assert_eq!(parsed(wire).kind, MessageType::Garlic);
    assert_eq!(wire, &sealed_lookup(a, target())[..]);
    // Neither the target nor the reply key is visible to the tunnels.
    assert!(
        !wire
            .windows(32)
            .any(|w| w == target().as_bytes() || w == KEY)
    );

    let plain = store(Header::Standard, GOOD);
    assert!(
        request
            .reply(a.owner, GEN, a.inbound, &parsed(&plain), NOW)
            .is_err()
    );
    let mut referral = target().as_bytes().to_vec();
    referral.push(1);
    referral.extend_from_slice(&[7; 32]);
    referral.extend_from_slice(FLOOD.as_bytes());
    let plain = message(
        Header::Standard,
        MessageType::DatabaseSearchReply,
        &referral,
    );
    assert!(
        request
            .reply(a.owner, GEN, a.inbound, &parsed(&plain), NOW)
            .is_err()
    );
    let sealed = answer(&store(Header::Standard, GOOD));
    let checked = request
        .reply(a.owner, GEN, a.inbound, &parsed(&sealed), NOW)
        .unwrap()
        .verify(&workers)
        .await
        .unwrap();
    assert!(matches!(
        dir.finish_lookup(checked, GEN, NOW),
        Ok(Outcome::Stored { changed: true })
    ));
}

#[tokio::test]
async fn an_exploratory_lookup_lists_the_known_routers_near_the_key_and_takes_16_referrals() {
    use crate::directory::tests::{floodfill, peer as router};
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let mut dir = Directory::new(budget).unwrap();
    let flood = floodfill(99, NOW);
    let from = Peer {
        hash: flood.hash(),
        generation: GEN,
    };
    assert!(dir.bootstrap(flood).unwrap());
    for seed in 1..=20 {
        assert!(dir.bootstrap(router(seed, NOW, b"X")).unwrap());
    }
    let key = RouterHash::new([42; 32]);
    let mut sent = Vec::new();
    let mut request = dir
        .explore_on(from, LOCAL, key, 1, NOW, |wire| {
            sent = wire;
            Ok(())
        })
        .unwrap();
    let lookup = Message::parse(Header::Short, &sent, sent.len()).unwrap();
    assert_eq!(lookup.kind, MessageType::DatabaseLookup);
    let body = lookup.payload;
    assert_eq!(&body[..32], key.as_bytes());
    assert_eq!(&body[32..64], LOCAL.as_bytes());
    // Exploratory, answered directly, listing the 16 known routers
    // nearest the key.
    assert_eq!(body[64], 0x0c);
    assert_eq!(u16::from_be_bytes([body[65], body[66]]), 16);
    let listed: Vec<_> = body[67..]
        .chunks_exact(32)
        .map(|h| RouterHash::new(h.try_into().unwrap()))
        .collect();
    let known: Vec<_> = dir.iter().map(Verified::hash).collect();
    assert_eq!(
        listed,
        routing::closest(key.as_bytes(), NOW / 1000, &known, 16).unwrap()
    );
    // The floodfill names 16 routers this directory lacks; all are taken.
    let mut reply = key.as_bytes().to_vec();
    reply.push(16);
    for i in 0..16u8 {
        reply.extend_from_slice(&[100 + i; 32]);
    }
    reply.extend_from_slice(from.hash.as_bytes());
    let wire = message(Header::Short, MessageType::DatabaseSearchReply, &reply);
    let checked = request
        .reply(from, LOCAL, &wire, NOW)
        .unwrap()
        .verify(&workers)
        .await
        .unwrap();
    let Outcome::Referrals(refs) = dir.finish_lookup(checked, GEN, NOW).unwrap() else {
        panic!()
    };
    assert_eq!(refs.len(), 16);
    assert!(refs.iter().all(|hash| !dir.contains(hash)));
}
