// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    relay::data::replay::Filter,
    sim::{SimEnv, Simulation},
};
use bytes::Bytes;
use weaver_i2p_proto::{
    build::participate,
    noise::X25519,
    record::{LocalAddress, LocalRouterInfo},
};

const NOW: u64 = 1_800_000_000_000;
const ADDRESS: Owner = Owner::Address(DestHash::new([3; 32]));

struct Peer {
    hash: RouterHash,
    key: X25519,
    wire: Vec<u8>,
    blocked: bool,
}

impl sealed::Authenticated for Peer {}

impl Transport for Peer {
    fn generation(&self) -> Generation {
        Generation(1)
    }

    fn peer(&self) -> RouterHash {
        self.hash
    }

    fn enqueue(&mut self, _: &impl Env, wire: Vec<u8>) -> Result<()> {
        if self.blocked {
            return Err(Error::Full);
        }
        self.wire = wire;
        Ok(())
    }

    fn enqueue_shared(&mut self, env: &impl Env, wire: &Bytes) -> Result<()> {
        self.enqueue(env, wire.to_vec())
    }
}

impl Peer {
    fn fixture() -> (Verified, Self) {
        let key = X25519::new(&[45; 32]).unwrap();
        let mut buf = [0; crate::ROUTER_INFO_MAX];
        let signed = LocalRouterInfo {
            encryption_key: &key.public_key().unwrap(),
            padding: &[27; 32],
            published_ms: NOW,
            addresses: &[LocalAddress {
                cost: 3,
                transport: b"NTCP2",
                options: &[(b"host", b"192.0.2.1"), (b"port", b"19777"), (b"v", b"2")],
            }],
            options: &[
                (b"caps", b"XR"),
                (b"netId", b"77"),
                (b"router.version", b"0.9.71"),
            ],
        }
        .sign(&[73; 32], &mut buf)
        .unwrap();
        let record = Verified::parse(Bytes::copy_from_slice(signed), NOW).unwrap();
        let link = Self {
            hash: record.hash(),
            key,
            wire: Vec::new(),
            blocked: false,
        };
        (record, link)
    }

    fn reply(&self, code: u8) -> Vec<u8> {
        let request = Message::parse(Header::Short, &self.wire, 2048).unwrap();
        let output = participate::Request::open(&request, self.peer(), &self.key, NOW)
            .unwrap()
            .respond_with_bandwidth(build::Code::from_wire(code), &[23; 199], NOW, 0)
            .unwrap();
        Message {
            kind: output.kind,
            id: output.id,
            expiration_ms: NOW + 120_000,
            payload: &output.payload,
        }
        .encode(Header::Short, 2048)
        .unwrap()
    }
}

fn msg(bytes: &[u8]) -> Message<'_> {
    Message::parse(Header::Short, bytes, 2048).unwrap()
}

#[test]
fn active_directions_are_scoped_to_one_owner_and_pruned_at_expiry() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(54);
    let mut pool = pool();
    let (record, mut link) = Peer::fixture();
    let mut establish = |pool: &mut Pool, owner, via| {
        let id = pool
            .build(&mut env, owner, &[&record], via, &mut link)
            .unwrap();
        assert_eq!(pool.snapshot().pending, 1);
        let reply = link.reply(0);
        assert!(pool.finish(&env, &link, via, &msg(&reply)).unwrap() == id);
        assert!(matches!(
            pool.finish(&env, &link, via, &msg(&reply)),
            Err(Error::Unknown)
        ));
        id
    };
    let inbound = establish(&mut pool, ADDRESS, None);
    establish(&mut pool, ADDRESS, Some(inbound));
    establish(&mut pool, Owner::Router, None);
    let second = establish(&mut pool, ADDRESS, None);
    assert!(pool.ready(ADDRESS));
    assert!(!pool.ready(Owner::Router));
    assert_eq!(
        pool.snapshot(),
        Snapshot {
            attempted: 4,
            success: 4,
            inbound: 3,
            outbound: 1,
            ..Snapshot::default()
        }
    );
    pool.remove(second);
    assert!(pool.ready(ADDRESS));
    pool.remove(inbound);
    assert_eq!(pool.snapshot().inbound, 1);
    assert_eq!(pool.snapshot().outbound, 1);
    assert!(!pool.ready(Owner::Router));
    assert!(!pool.ready(ADDRESS));
    sim.advance(LIFETIME);
    pool.expire(env.now());
    assert!(pool.owners.is_empty());
    assert_eq!(
        pool.snapshot(),
        Snapshot {
            attempted: 4,
            success: 4,
            ..Snapshot::default()
        }
    );
}

#[test]
fn starting_a_build_leaves_due_timers_for_owner_notifications() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(83);
    let mut pool = pool();
    let (record, mut link) = Peer::fixture();
    let active = pool
        .build(&mut env, ADDRESS, &[&record], None, &mut link)
        .unwrap();
    pool.finish(&env, &link, None, &msg(&link.reply(0)))
        .unwrap();
    sim.advance(LIFETIME - BUILD_LIMIT);
    let other = Owner::Address(DestHash::new([4; 32]));
    pool.build(&mut env, other, &[&record], None, &mut link)
        .unwrap();
    pool.expire_observed(env.now(), |_| panic!("expired too early"), |_| {});

    // Both deadlines pass between maintenance and the next build.
    sim.advance(BUILD_LIMIT);
    let fresh = pool
        .build_routed(
            &mut env,
            Owner::Router,
            &[&record],
            BuildRoute::Bootstrap,
            &mut link,
        )
        .unwrap();
    assert_eq!(pool.next_expiry(), Some(env.now()));
    assert!(matches!(
        pool.gateway(active, ADDRESS, env.now()),
        Err(Error::Expired)
    ));
    let mut changed = Vec::new();
    let mut ended = Vec::new();
    pool.expire_observed(
        env.now(),
        |owner| changed.push(owner),
        |inbound| ended.push(inbound),
    );
    pool.expire_observed(env.now(), |_| panic!("duplicate expiry"), |_| {});
    changed.sort_unstable();
    assert_eq!(changed, [ADDRESS, other]);
    // Only the built tunnel reached its end; the pending build timed out.
    assert_eq!(ended.len(), 1);
    assert_eq!(pool.snapshot().timeout, 1);
    assert_eq!(pool.active_count(), 0);
    assert!(pool.pending(fresh));
    assert_eq!(pool.next_expiry(), Some(env.now() + BUILD_LIMIT));
}

#[test]
fn immediate_failures_cancel_and_both_expiry_paths_count_once() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(91);
    let mut pool = pool();
    let baseline = pool.budget.used(Class::Control);
    let (record, mut link) = Peer::fixture();
    let mut start =
        |pool: &mut Pool, link: &mut Peer| pool.build(&mut env, ADDRESS, &[&record], None, link);
    link.blocked = true;
    assert!(matches!(start(&mut pool, &mut link), Err(Error::Full)));
    link.blocked = false;
    let cancelled = start(&mut pool, &mut link).unwrap();
    let old = link.reply(0);
    pool.remove(cancelled);
    pool.remove(cancelled);
    start(&mut pool, &mut link).unwrap();
    start(&mut pool, &mut link).unwrap();
    let late = link.reply(0);
    assert_eq!(pool.snapshot().pending, 2);
    // The reply and tag tables are charged with the pending builds.
    assert!(pool.indices.bytes() > 0);
    assert!(matches!(
        pool.finish(&env, &link, None, &msg(&old)),
        Err(Error::Unknown)
    ));
    sim.advance(BUILD_LIMIT);
    assert!(matches!(
        pool.finish(&env, &link, None, &msg(&late)),
        Err(Error::Expired)
    ));
    pool.expire(env.now());
    pool.expire(env.now());
    assert_eq!(pool.next_expiry(), None);
    assert_eq!(pool.indices.bytes(), 0);
    assert_eq!(pool.budget.used(Class::Control), baseline);
    assert_eq!(
        pool.snapshot(),
        Snapshot {
            attempted: 4,
            timeout: 2,
            other_errors: 2,
            consecutive_failures: 2,
            ..Snapshot::default()
        }
    );
}

#[test]
fn peer_expiration_cannot_advance_the_local_timeout_counter() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(9);
    let mut pool = pool();
    let (record, mut link) = Peer::fixture();
    pool.build(&mut env, ADDRESS, &[&record], None, &mut link)
        .unwrap();
    let wire = link.reply(0);
    let mut reply = msg(&wire);
    reply.expiration_ms = NOW - 60_001;
    assert!(matches!(
        pool.finish(&env, &link, None, &reply),
        Err(Error::Build(build::Error::Expired))
    ));
    assert_eq!(
        pool.snapshot(),
        Snapshot {
            attempted: 1,
            other_errors: 1,
            ..Snapshot::default()
        }
    );

    pool.build(&mut env, ADDRESS, &[&record], None, &mut link)
        .unwrap();
    let wire = link.reply(0);
    let mut reply = msg(&wire);
    reply.expiration_ms = NOW - 60_000;
    pool.finish(&env, &link, None, &reply).unwrap();
    let stats = pool.snapshot();
    assert_eq!(stats.success, 1);
    assert_eq!(stats.other_errors, 1);
    assert_eq!(stats.timeout, 0);
}

#[test]
fn only_verified_refusals_count_as_rejections() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(43);
    let mut pool = pool();
    let (record, mut link) = Peer::fixture();
    for altered in [false, true] {
        let id = pool
            .build(&mut env, ADDRESS, &[&record], None, &mut link)
            .unwrap();
        let mut wire = link.reply(30);
        assert!(matches!(
            pool.finish(&env, &link, Some(id), &msg(&wire)),
            Err(Error::Scope)
        ));
        assert_eq!(pool.snapshot().pending, 1);
        if altered {
            // Keep the I2NP framing valid and corrupt every build record.
            for slot in wire[Header::Short.size() + 1..].as_chunks_mut::<218>().0 {
                slot[217] ^= 1;
            }
        }
        let mut refusal = None;
        let Err(error) =
            pool.finish_observed(&env, &link, None, &msg(&wire), |owner, build, peer| {
                refusal = peer
                    .and_then(|replies| replies.iter().find_map(|(hop, class)| class.map(|_| hop)))
                    .map(|peer| (owner, build, peer));
            })
        else {
            panic!("unexpected acceptance");
        };
        assert!(refusal == (!altered).then_some((ADDRESS, id, record.hash())));
        assert_eq!(
            matches!(error, Error::Build(build::Error::Rejected { .. })),
            !altered
        );
        pool.remove(id);
    }
    assert_eq!(
        pool.snapshot(),
        Snapshot {
            attempted: 2,
            rejected: 1,
            other_errors: 1,
            consecutive_failures: 1,
            ..Snapshot::default()
        }
    );
    pool.build(&mut env, ADDRESS, &[&record], None, &mut link)
        .unwrap();
    pool.finish(&env, &link, None, &msg(&link.reply(0)))
        .unwrap();
    assert_eq!(pool.snapshot().consecutive_failures, 0);
    assert_eq!(pool.snapshot().rejected, 1);
    assert_eq!(pool.snapshot().success, 1);
}

#[test]
fn inbound_build_hides_the_gateway_and_authenticates_the_direct_reply() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(82);
    let (gateway, mut last) = Peer::fixture();
    let (_, mut carrier) = Peer::fixture();
    carrier.hash = RouterHash::new([17; 32]);
    let layer = || Layer::new(&[1; 32], &[2; 32]).unwrap();
    for scope in [Owner::Router, ADDRESS] {
        let mut pool = pool();
        let outbound = id(20);
        pool.install(
            outbound,
            Path {
                owner: scope,
                gateway: Gateway {
                    router: carrier.hash,
                    tunnel: id(21),
                },
                hops: vec![carrier.hash],
                inbound: false,
                until: env.now() + LIFETIME,
                layers: vec![layer()],
                recorded: Default::default(),
                slot: SLOTS,
                _charge: pool.budget.charge(Class::Control, 1024).unwrap(),
            },
        );
        let route = BuildRoute::Inbound(outbound);
        assert!(matches!(
            pool.build_routed(
                &mut env,
                ADDRESS,
                &[&gateway],
                BuildRoute::Bootstrap,
                &mut last,
            ),
            Err(Error::Scope)
        ));
        assert!(matches!(
            pool.build_routed(&mut env, ADDRESS, &[&gateway], route, &mut last),
            Err(Error::Path)
        ));
        if scope == ADDRESS {
            assert!(matches!(
                pool.build_routed(&mut env, Owner::Router, &[&gateway], route, &mut carrier),
                Err(Error::Scope)
            ));
        }
        let pending = pool
            .build_routed(&mut env, ADDRESS, &[&gateway], route, &mut carrier)
            .unwrap();
        let packet = msg(&carrier.wire);
        assert_eq!(packet.kind, MessageType::TunnelData);
        assert_eq!(&packet.payload[..4], &21u32.to_be_bytes());
        let mut body = <[u8; 1024]>::try_from(&packet.payload[4..]).unwrap();
        layer().encrypt(&mut body).unwrap();
        let Some(Fragment::First {
            delivery: Delivery::Router(to),
            id: None,
            data,
        }) = tunnel::parse(&body).unwrap().next()
        else {
            panic!("expected a router delivery")
        };
        assert_eq!(to, gateway.hash());
        let request = Message::parse(Header::Standard, data, 2048).unwrap();
        assert_eq!(request.kind, MessageType::Garlic);
        last.wire = request.encode(Header::Short, 2048).unwrap();
        let reply = last.reply(0);
        pool.remove(outbound);
        assert!(matches!(
            pool.finish(&env, &carrier, None, &msg(&reply)),
            Err(Error::Scope)
        ));
        assert!(matches!(
            pool.finish(&env, &last, Some(outbound), &msg(&reply)),
            Err(Error::Scope)
        ));
        assert!(pool.pending(pending));
        assert!(pool.finish(&env, &last, None, &msg(&reply)).unwrap() == pending);
        assert_eq!(
            pool.gateway(pending, ADDRESS, env.now()).unwrap().router,
            gateway.hash()
        );
    }
}

#[test]
fn builds_carry_no_bandwidth_options_at_any_traffic_level() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(58);
    let mut pool = pool();
    let mut replay = Filter::endpoints(&pool.budget, Class::Control).unwrap();
    let (record, mut link) = Peer::fixture();
    let (inbound, layer) = inbound_from(&mut pool, &link, env.now());
    // Builds one tunnel, as the hop that reads its own record sees it.
    let renew = |pool: &mut Pool, env: &mut SimEnv, link: &mut Peer, via| {
        let id = pool.build(env, ADDRESS, &[&record], via, link).unwrap();
        let request = msg(&link.wire);
        let hop = participate::Request::open(&request, link.peer(), &link.key, NOW).unwrap();
        assert!(hop.bandwidth() == participate::Bandwidth::default());
        let reply = link.reply(0);
        assert!(pool.finish(env, link, via, &msg(&reply)).unwrap() == id);
        id
    };
    let mut outbound = renew(&mut pool, &mut env, &mut link, Some(inbound));
    let mut payload = [0; 900];
    payload[..4].copy_from_slice(&896u32.to_be_bytes());
    let sent = Message {
        kind: MessageType::Data,
        id: 5,
        expiration_ms: NOW + 60_000,
        payload: &payload,
    }
    .encode(Header::Standard, 2048)
    .unwrap();
    let mut number = 0;
    for cells in [0, 1, 40, 4000] {
        // One busy tunnel each way.
        let mut delivered = 0;
        for _ in 0..cells {
            number += 1;
            let mut packet = tunnel_data(&mut env, inbound, &layer, number);
            let keyed = replay.keyed(&mut env).unwrap();
            pool.receive(&env, keyed, &link, &mut packet, |_, _, _| delivered += 1)
                .unwrap();
            let to = Delivery::Router(RouterHash::new([9; 32]));
            let mut packets = pool
                .packets(ADDRESS, outbound, env.now(), to, &sent)
                .unwrap();
            packets.queue_next(&mut env, &mut link).unwrap();
            assert!(packets.is_empty());
        }
        assert_eq!(delivered, cells);
        // The next pair is built while the busy one is in use.
        let next = renew(&mut pool, &mut env, &mut link, None);
        pool.remove(next);
        let next = renew(&mut pool, &mut env, &mut link, Some(inbound));
        pool.remove(std::mem::replace(&mut outbound, next));
    }
}

/// An inbound path whose last hop is `last`, under one layer.
fn inbound_from(pool: &mut Pool, last: &Peer, now: Instant) -> (TunnelId, Layer) {
    inbound_at(pool, last, now, 30)
}

/// As `inbound_from`, as tunnel `n`.
fn inbound_at(pool: &mut Pool, last: &Peer, now: Instant, n: u32) -> (TunnelId, Layer) {
    let tunnel = id(n);
    pool.install(
        tunnel,
        Path {
            owner: ADDRESS,
            gateway: Gateway {
                router: RouterHash::new([18; 32]),
                tunnel: id(n + 1),
            },
            hops: vec![last.hash],
            inbound: true,
            until: now + LIFETIME,
            layers: vec![Layer::new(&[4; 32], &[5; 32]).unwrap()],
            recorded: Default::default(),
            slot: SLOTS,
            _charge: pool.budget.charge(Class::Control, 1024).unwrap(),
        },
    );
    (tunnel, Layer::new(&[4; 32], &[5; 32]).unwrap())
}

/// One TunnelData for `tunnel` carrying a local message, as its last hop
/// sends it: a fresh IV from `env`, under the hop's layer.
fn tunnel_data(env: &mut impl Env, tunnel: TunnelId, layer: &Layer, n: u32) -> [u8; 1028] {
    let mut payload = [0; 8];
    payload[..4].copy_from_slice(&4u32.to_be_bytes());
    payload[4..].copy_from_slice(&n.to_be_bytes());
    let wire = Message {
        kind: MessageType::Data,
        id: n,
        expiration_ms: NOW + 60_000,
        payload: &payload,
    }
    .encode(Header::Standard, 2048)
    .unwrap();
    let mut packet = [0; 1028];
    let (head, body) = packet.split_first_chunk_mut::<4>().unwrap();
    head.copy_from_slice(&tunnel.0.get().to_be_bytes());
    let body: &mut [u8; 1024] = body.try_into().unwrap();
    let fragment = Fragment::First {
        delivery: Delivery::Local,
        id: None,
        data: &wire,
    };
    tunnel::pack_with_id(&[fragment], body, |b| env.fill(b)).unwrap();
    layer.encrypt(body).unwrap();
    packet
}

#[test]
fn a_tunnel_message_delivered_twice_by_the_path_reaches_the_consumer_once() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(83);
    let mut pool = pool();
    let mut replay = Filter::endpoints(&pool.budget, Class::Control).unwrap();
    let (_, last) = Peer::fixture();
    let (tunnel, layer) = inbound_from(&mut pool, &last, env.now());
    let sent = tunnel_data(&mut env, tunnel, &layer, 7);
    let mut delivered = Vec::new();
    let mut packet = sent;
    let keyed = replay.keyed(&mut env).unwrap();
    pool.receive(&env, keyed, &last, &mut packet, |_, _, msg| {
        delivered.push(msg.id)
    })
    .unwrap();
    // The same bytes again, in a new frame from the same hop, minutes on.
    sim.advance(Duration::from_secs(500));
    let mut packet = sent;
    let keyed = replay.keyed(&mut env).unwrap();
    assert!(matches!(
        pool.receive(&env, keyed, &last, &mut packet, |_, _, msg| {
            delivered.push(msg.id)
        }),
        Err(Error::Replay)
    ));
    // Nothing past the IV was decrypted.
    assert_eq!(packet, sent);
    assert_eq!(delivered, [7]);
}

#[test]
fn an_honest_stream_past_the_filter_rate_is_all_delivered() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(84);
    let mut pool = pool();
    let mut replay = Filter::endpoints(&pool.budget, Class::Control).unwrap();
    let (_, last) = Peer::fixture();
    let (tunnel, layer) = inbound_from(&mut pool, &last, env.now());
    // Every message inside one second, past what the filter records.
    let rate = replay.per_second().unwrap();
    let count = rate + 500;
    let mut sent = Vec::new();
    let mut delivered = 0u32;
    for n in 0..count {
        let packet = tunnel_data(&mut env, tunnel, &layer, n + 1);
        sent.push(packet);
        let mut packet = packet;
        let keyed = replay.keyed(&mut env).unwrap();
        pool.receive(&env, keyed, &last, &mut packet, |_, _, _| delivered += 1)
            .unwrap();
    }
    assert_eq!(delivered, count);
    // The first `rate` were recorded; a repeat of one is still refused.
    let mut packet = sent[0];
    let keyed = replay.keyed(&mut env).unwrap();
    assert!(matches!(
        pool.receive(&env, keyed, &last, &mut packet, |_, _, _| delivered += 1),
        Err(Error::Replay)
    ));
}

#[test]
fn one_tunnel_flooded_past_the_whole_allowance_leaves_another_recording() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(86);
    let mut pool = pool();
    let mut replay = Filter::endpoints(&pool.budget, Class::Control).unwrap();
    let (_, hostile) = Peer::fixture();
    let (_, mut honest) = Peer::fixture();
    honest.hash = RouterHash::new([19; 32]);
    let now = env.now();
    let (flooded, flooded_layer) = inbound_at(&mut pool, &hostile, now, 30);
    let (quiet, quiet_layer) = inbound_at(&mut pool, &honest, now, 40);
    // Within one second, more new packets than the whole filter records.
    let count = replay.per_second().unwrap() + 100;
    let mut delivered = 0u32;
    for n in 0..count {
        let mut packet = tunnel_data(&mut env, flooded, &flooded_layer, n + 1);
        let keyed = replay.keyed(&mut env).unwrap();
        pool.receive(&env, keyed, &hostile, &mut packet, |_, _, _| delivered += 1)
            .unwrap();
    }
    assert_eq!(delivered, count);
    // The other tunnel still records: its repeat, the same second, is refused.
    let sent = tunnel_data(&mut env, quiet, &quiet_layer, 1);
    let mut packet = sent;
    let keyed = replay.keyed(&mut env).unwrap();
    pool.receive(&env, keyed, &honest, &mut packet, |_, _, _| delivered += 1)
        .unwrap();
    let mut packet = sent;
    let keyed = replay.keyed(&mut env).unwrap();
    assert!(matches!(
        pool.receive(&env, keyed, &honest, &mut packet, |_, _, _| delivered += 1),
        Err(Error::Replay)
    ));
    assert_eq!(delivered, count + 1);
}

#[test]
fn a_tunnel_message_past_an_unrecording_filter_is_delivered_each_time() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(85);
    let mut pool = pool();
    let mut replay = Filter::unrecording(&pool.budget);
    let (_, last) = Peer::fixture();
    let (tunnel, layer) = inbound_from(&mut pool, &last, env.now());
    let sent = tunnel_data(&mut env, tunnel, &layer, 7);
    let mut delivered = Vec::new();
    for _ in 0..2 {
        let mut packet = sent;
        let keyed = replay.keyed(&mut env).unwrap();
        pool.receive(&env, keyed, &last, &mut packet, |_, _, msg| {
            delivered.push(msg.id)
        })
        .unwrap();
    }
    // Past the filter the tunnel layer hands both copies on; the layer
    // that reads the message refuses the second.
    assert_eq!(delivered, [7, 7]);
}
