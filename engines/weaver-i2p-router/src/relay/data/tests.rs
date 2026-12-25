// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::sim::{SimEnv, Simulation};
use std::time::{Duration, UNIX_EPOCH};

const LOCAL: RouterHash = RouterHash::new([1; 32]);
const PEER: RouterHash = RouterHash::new([2; 32]);
const WALL: u64 = 1_800_000_000_000;

fn setup() -> (Simulation, SimEnv, Data) {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(WALL));
    let env = sim.env(51);
    (
        sim,
        env,
        Data::new(Budget::new(64).unwrap(), LOCAL, None).unwrap(),
    )
}

fn hop(role: Role, id: u32) -> Hop {
    Hop::new(
        id,
        role,
        PEER,
        id + 1,
        build::Layer {
            layer_key: [id as u8; 32].into(),
            iv_key: [id as u8 + 32; 32].into(),
        },
    )
    .unwrap()
}

fn message(kind: MessageType, payload: &[u8]) -> Message<'_> {
    Message {
        kind,
        id: 73,
        expiration_ms: WALL + 60_000,
        payload,
    }
}

fn standard_wire(len: usize) -> Vec<u8> {
    let mut payload = vec![0xa5; len - 16];
    payload[..4].copy_from_slice(&((len - 20) as u32).to_be_bytes());
    message(MessageType::Garlic, &payload)
        .encode(Header::Standard, 65535)
        .unwrap()
}

fn wrapped(id: u32, wire: &[u8]) -> Vec<u8> {
    let mut bytes = id.to_be_bytes().to_vec();
    bytes.extend_from_slice(&(wire.len() as u16).to_be_bytes());
    bytes.extend_from_slice(wire);
    bytes
}

fn short(forward: &Forward) -> Message<'_> {
    Message::parse(Header::Short, &forward.wire, 65535).unwrap()
}

fn packed(env: &mut impl Env, endpoint: &Hop, fragments: &[Fragment<'_>]) -> Vec<u8> {
    let mut body = [0; 1024];
    tunnel::pack(fragments, &mut body, |b| env.fill(b)).unwrap();
    endpoint.layer.decrypt(&mut body).unwrap();
    let mut packet = endpoint.receive_id.to_be_bytes().to_vec();
    packet.extend_from_slice(&body);
    packet
}

fn pass(
    state: &mut Data,
    env: &mut impl Env,
    hop: &Hop,
    fragments: &[Fragment<'_>],
) -> Result<Vec<Forward>> {
    let packet = packed(env, hop, fragments);
    state.process(env, hop, &message(MessageType::TunnelData, &packet))
}

impl Data {
    fn process(
        &mut self,
        env: &mut impl Env,
        hop: &Hop,
        message: &Message<'_>,
    ) -> Result<Vec<Forward>> {
        let mut unlimited = crate::relay::Bucket::new(env.now(), None);
        self.process_limited(env, hop, message, &mut unlimited)
    }
}

#[test]
fn gateway_limit_debits_whole_tunnel_packets_and_retries_after_refill() {
    let (sim, mut env, mut data) = setup();
    let gateway = hop(Role::Gateway, 7);
    let mut limit = crate::relay::Bucket::new(env.now(), Some(1000));
    let mut send = |size| {
        let payload = wrapped(7, &standard_wire(size));
        let msg = message(MessageType::TunnelGateway, &payload);
        data.process_limited(&mut env, &gateway, &msg, &mut limit)
            .map(|frames| frames.len())
    };
    // Two frames exceed the initial 1500 bytes. The next tiny message
    // must wait for both the 548 byte deficit and its own 1024 byte frame.
    assert_eq!(send(1001), Ok(2));
    assert_eq!(send(24), Err(Error::Full));
    sim.advance(Duration::from_millis(1571));
    assert_eq!(send(24), Err(Error::Full));
    sim.advance(Duration::from_millis(1));
    assert_eq!(send(24), Ok(1));
    assert_eq!(send(25), Err(Error::Full));
}

#[test]
fn inbound_gateway_and_participant_restore_every_byte_at_fragment_boundaries() {
    let (_, mut env, mut data) = setup();
    let baseline = data.budget.used(Class::Relay);
    let gateway = hop(Role::Gateway, 7);
    let participant = hop(Role::Participant, 8);
    for (size, count) in [(1000, 1), (1001, 2), (MAX_STANDARD, 64)] {
        let wire = standard_wire(size);
        let body = wrapped(7, &wire);
        let msg = message(MessageType::TunnelGateway, &body);
        let frames = data.process(&mut env, &gateway, &msg).unwrap();
        assert_eq!(frames.len(), count);
        assert!(matches!(
            data.process(&mut env, &gateway, &msg),
            Err(Error::Replay)
        ));
        let mut restored = Vec::new();
        for (i, frame) in frames.iter().enumerate() {
            assert_eq!(frame.to, PEER);
            let next = short(frame);
            assert_eq!(next.kind, MessageType::TunnelData);
            assert_eq!(&next.payload[..4], &8u32.to_be_bytes());
            let out = data.process(&mut env, &participant, &next).unwrap();
            assert_eq!(out.len(), 1);
            let at_owner = short(&out[0]);
            assert_eq!(&at_owner.payload[..4], &9u32.to_be_bytes());
            let mut packet: [u8; 1024] = at_owner.payload[4..].try_into().unwrap();
            participant.layer.decrypt(&mut packet).unwrap();
            gateway.layer.decrypt(&mut packet).unwrap();
            let mut fragments = tunnel::parse(&packet).unwrap();
            match fragments.next().unwrap() {
                Fragment::First {
                    delivery: Delivery::Local,
                    id,
                    data,
                } => {
                    assert_eq!(i, 0);
                    assert_eq!(id, (count > 1).then_some(73));
                    restored.extend_from_slice(data);
                }
                Fragment::Follow {
                    id,
                    number,
                    last,
                    data,
                } => {
                    assert_eq!(id, 73);
                    assert_eq!(usize::from(number), i);
                    assert_eq!(last, i + 1 == count);
                    restored.extend_from_slice(data);
                }
                _ => panic!(),
            }
            assert!(fragments.next().is_none());
        }
        assert_eq!(restored, wire);
        let held = frames[0].wire.clone();
        drop(frames);
        assert!(data.budget.used(Class::Relay) > baseline);
        drop(held);
        assert_eq!(relay_held(&data), baseline);
    }
    let large = wrapped(7, &standard_wire(MAX_STANDARD + 1));
    assert!(matches!(
        data.process(
            &mut env,
            &gateway,
            &message(MessageType::TunnelGateway, &large)
        ),
        Err(Error::Message)
    ));
}

#[test]
fn endpoint_forwards_in_reverse_arrival_order_without_crossing_tunnels() {
    let (_, mut env, mut data) = setup();
    let baseline = data.budget.used(Class::Relay);
    let endpoint = hop(Role::Endpoint, 7);
    let other = hop(Role::Endpoint, 8);
    let wire = standard_wire(1700);
    let head = Fragment::First {
        delivery: Delivery::Router(PEER),
        id: Some(73),
        data: &wire[..800],
    };
    let tail = Fragment::Follow {
        id: 73,
        number: 1,
        last: true,
        data: &wire[800..],
    };
    assert!(
        pass(&mut data, &mut env, &endpoint, &[tail])
            .unwrap()
            .is_empty()
    );
    assert!(
        pass(&mut data, &mut env, &other, &[head])
            .unwrap()
            .is_empty()
    );
    assert!(
        pass(&mut data, &mut env, &endpoint, &[tail])
            .unwrap()
            .is_empty()
    );
    let out = pass(&mut data, &mut env, &endpoint, &[head]).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].to, PEER);
    assert_eq!(
        short(&out[0]).encode(Header::Standard, 65535).unwrap(),
        wire
    );
    drop(out);
    assert_eq!(data.remove(8), 1);
    assert_eq!(data.fragments.next_deadline(), None);
    assert_eq!(relay_held(&data), baseline);
    assert_eq!(data.budget.used(Class::Reassembly), 0);
}

#[test]
fn endpoint_can_reach_one_distinct_local_gateway() {
    let (_, mut env, mut data) = setup();
    let endpoint = hop(Role::Endpoint, 7);
    let payload = standard_wire(900);
    let wire = message(MessageType::Data, &payload[16..])
        .encode(Header::Standard, 900)
        .unwrap();
    let deliver = |delivery| Fragment::First {
        delivery,
        id: None,
        data: &wire,
    };
    for delivery in [
        Delivery::Local,
        Delivery::Router(LOCAL),
        Delivery::Router(ZERO),
        Delivery::Tunnel {
            gateway: LOCAL,
            id: 7,
        },
    ] {
        assert!(matches!(
            pass(&mut data, &mut env, &endpoint, &[deliver(delivery)]),
            Err(Error::Delivery)
        ));
    }
    let request = deliver(Delivery::Tunnel {
        gateway: LOCAL,
        id: 9,
    });
    let out = pass(&mut data, &mut env, &endpoint, &[request]).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].to, LOCAL);
    let wrapped_msg = short(&out[0]);
    assert_eq!(wrapped_msg.kind, MessageType::TunnelGateway);
    assert_eq!(wrapped_msg.payload, wrapped(9, &wire));
    let frames = data
        .process(&mut env, &hop(Role::Gateway, 9), &wrapped_msg)
        .unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].to, PEER);
    assert_eq!(short(&frames[0]).kind, MessageType::TunnelData);
    assert!(matches!(
        pass(&mut data, &mut env, &endpoint, &[request]),
        Err(Error::Replay)
    ));
    let recursive = wrapped_msg.encode(Header::Standard, 65535).unwrap();
    let nested = wrapped(9, &recursive);
    assert!(matches!(
        data.process(
            &mut env,
            &hop(Role::Gateway, 9),
            &message(MessageType::TunnelGateway, &nested)
        ),
        Err(Error::Delivery)
    ));
}

#[test]
fn duplicate_iv_is_global_even_if_the_tunnel_and_both_blocks_change() {
    let (sim, mut env, mut data) = setup();
    let mut payload = [3; 1028];
    payload[..4].copy_from_slice(&7u32.to_be_bytes());
    let input = message(MessageType::TunnelData, &payload);
    data.process(&mut env, &hop(Role::Participant, 7), &input)
        .unwrap();
    payload[..4].copy_from_slice(&8u32.to_be_bytes());
    payload[4] ^= 1;
    payload[20] ^= 1;
    for seconds in [0, 600, 599, 1] {
        sim.advance(Duration::from_secs(seconds));
        let mut input = message(MessageType::TunnelData, &payload);
        input.expiration_ms = tcp::wall(&env).unwrap() + 60_000;
        let outcome = data.process(&mut env, &hop(Role::Participant, 8), &input);
        if seconds == 1 {
            assert!(outcome.is_ok());
        } else {
            assert!(matches!(outcome, Err(Error::Replay)));
        }
    }
}

#[test]
fn a_relayed_packet_and_the_same_body_at_an_own_endpoint_are_independent() {
    let (_, mut env, mut data) = setup();
    let budget = Budget::new(64).unwrap();
    let mut endpoints = replay::Filter::endpoints(&budget, Class::Control).unwrap();
    // Relayed in tunnel 7, the body is still new at an own endpoint.
    let mut payload = [3; 1028];
    payload[..4].copy_from_slice(&7u32.to_be_bytes());
    data.process(
        &mut env,
        &hop(Role::Participant, 7),
        &message(MessageType::TunnelData, &payload),
    )
    .unwrap();
    let body: [u8; 1024] = payload[4..].try_into().unwrap();
    let now = env.now();
    assert_eq!(
        endpoints
            .keyed(&mut env)
            .unwrap()
            .packet(now, &body, &mut replay::Allowance::default(), 1),
        Ok(())
    );
    // Seen first at an own endpoint, a body is still relayed once.
    let mut other: [u8; 1028] = std::array::from_fn(|i| i as u8);
    other[..4].copy_from_slice(&8u32.to_be_bytes());
    let body: [u8; 1024] = other[4..].try_into().unwrap();
    assert_eq!(
        endpoints
            .keyed(&mut env)
            .unwrap()
            .packet(now, &body, &mut replay::Allowance::default(), 1),
        Ok(())
    );
    let relayed = |data: &mut Data, env: &mut SimEnv| {
        data.process(
            env,
            &hop(Role::Participant, 8),
            &message(MessageType::TunnelData, &other),
        )
    };
    assert!(relayed(&mut data, &mut env).is_ok());
    // Each filter still refuses its own repeat.
    assert!(matches!(relayed(&mut data, &mut env), Err(Error::Replay)));
    assert_eq!(
        endpoints
            .keyed(&mut env)
            .unwrap()
            .packet(now, &body, &mut replay::Allowance::default(), 1),
        Err(replay::Refused::Replay)
    );
}

#[test]
fn expired_or_malformed_envelopes_never_forward() {
    let (_, mut env, mut data) = setup();
    let gateway = hop(Role::Gateway, 7);
    let wire = standard_wire(100);
    let mut body = wrapped(7, &wire);
    let mut input = message(MessageType::TunnelGateway, &body);
    assert!(matches!(
        data.process(&mut env, &hop(Role::Participant, 7), &input),
        Err(Error::Delivery)
    ));
    assert!(matches!(
        data.process(&mut env, &hop(Role::Gateway, 8), &input),
        Err(Error::Delivery)
    ));
    input.expiration_ms = WALL - 60_000;
    assert!(fresh(&input, WALL).is_ok());
    for expiration in [WALL - 60_001, WALL + MAX_LIFETIME_MS + 1] {
        input.expiration_ms = expiration;
        assert!(matches!(
            data.process(&mut env, &gateway, &input),
            Err(Error::Expired)
        ));
    }
    for offset in [4, 6 + 15] {
        body[offset] ^= 1;
        assert!(matches!(
            data.process(
                &mut env,
                &gateway,
                &message(MessageType::TunnelGateway, &body)
            ),
            Err(Error::Message)
        ));
        body[offset] ^= 1;
    }
    let mut expired = wire.clone();
    expired[5..13].copy_from_slice(&(WALL - 60_001).to_be_bytes());
    let bad = wrapped(7, &expired);
    assert!(matches!(
        data.process(
            &mut env,
            &gateway,
            &message(MessageType::TunnelGateway, &bad)
        ),
        Err(Error::Expired)
    ));
}

#[test]
fn assembly_limit_conflicts_and_stale_duplicates_release_only_relay_memory() {
    let (sim, mut env, mut data) = setup();
    let endpoint = hop(Role::Endpoint, 7);
    let baseline = data.budget.used(Class::Relay);
    let part = |id, number, last| Fragment::Follow {
        id,
        number,
        last,
        data: &[9; 32],
    };
    let first = part(1, 2, false);
    pass(&mut data, &mut env, &endpoint, &[first]).unwrap();
    assert!(matches!(
        pass(&mut data, &mut env, &endpoint, &[part(1, 1, true)]),
        Err(Error::Fragment)
    ));
    assert_eq!(relay_held(&data), baseline);
    let mut wire = standard_wire(33);
    wire[1..5].copy_from_slice(&52u32.to_be_bytes());
    let head = Fragment::First {
        delivery: Delivery::Router(PEER),
        id: Some(1),
        data: &wire,
    };
    assert!(matches!(
        pass(&mut data, &mut env, &endpoint, &[head, part(1, 1, true)]),
        Err(Error::Fragment)
    ));
    let reserved = data
        .budget
        .charge(Class::Relay, data.budget.free(Class::Relay))
        .unwrap();
    assert!(matches!(
        pass(&mut data, &mut env, &endpoint, &[first]),
        Err(Error::Budget(_))
    ));
    drop(reserved);
    assert_eq!(data.fragments.next_deadline(), None);
    for id in 1..=32 {
        pass(&mut data, &mut env, &endpoint, &[part(id, 2, false)]).unwrap();
    }
    assert!(matches!(
        pass(&mut data, &mut env, &endpoint, &[part(33, 2, false)]),
        Err(Error::Full)
    ));
    let until = data.next_deadline().unwrap();
    sim.advance(Duration::from_secs(29));
    pass(&mut data, &mut env, &endpoint, &[first]).unwrap();
    assert_eq!(data.expire(env.now()), 0);
    assert_eq!(data.next_deadline(), Some(until));
    sim.advance(Duration::from_secs(1));
    assert_eq!(data.expire(env.now()), 32);
    assert_eq!(relay_held(&data), baseline);
    assert_eq!(data.budget.used(Class::Reassembly), 0);
}

#[test]
fn new_tunnel_can_assemble_after_other_tunnels_exhaust_the_table() {
    let (_, mut env, mut data) = setup();
    let baseline = data.budget.used(Class::Relay);
    for id in 1..=900 {
        let fragment = Fragment::Follow {
            id,
            number: 1,
            last: false,
            data: &[2; 900],
        };
        data.fragments
            .accept(&data.budget, id, env.now(), fragment)
            .unwrap();
    }
    assert!(data.take_evictions() > 0);
    assert_eq!(data.remove(1), 0);
    assert_eq!(data.remove(900), 1);
    let endpoint = hop(Role::Endpoint, 3);
    let wire = standard_wire(1200);
    let head = Fragment::First {
        delivery: Delivery::Router(PEER),
        id: Some(73),
        data: &wire[..600],
    };
    let tail = Fragment::Follow {
        id: 73,
        number: 1,
        last: true,
        data: &wire[600..],
    };
    pass(&mut data, &mut env, &endpoint, &[head]).unwrap();
    let frames = pass(&mut data, &mut env, &endpoint, &[tail]).unwrap();
    assert_eq!(frames.len(), 1);
    drop(frames);
    data.expire(env.now() + Duration::from_secs(30));
    assert_eq!(relay_held(&data), baseline);
}

#[test]
fn relay_byte_pressure_evicts_other_tunnel_and_preserves_active_head() {
    let (_, env, mut data) = setup();
    let now = env.now();
    let part = |number| Fragment::Follow {
        id: 1,
        number,
        last: false,
        data: &[3; 900],
    };
    for tunnel in 1..=2 {
        data.fragments
            .accept(&data.budget, tunnel, now, part(1))
            .unwrap();
    }
    let budget = &data.budget;
    let held = budget
        .charge(
            Class::Relay,
            budget.limit(Class::Relay) - budget.used(Class::Relay),
        )
        .unwrap();
    data.fragments.accept(budget, 1, now, part(2)).unwrap();
    assert_eq!(data.take_evictions(), 1);
    assert_eq!(data.remove(1), 1);
    assert_eq!(data.remove(2), 0);
    drop(held);
}

// Relay bytes held past the replay filter's arrays, which stay with the
// traffic they record.
fn relay_held(data: &Data) -> usize {
    data.budget.used(Class::Relay) - data.replay.array_bytes()
}
