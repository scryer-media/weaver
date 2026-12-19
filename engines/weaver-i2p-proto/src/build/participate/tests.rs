// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::build::{self, Direction, ENTROPY_LEN, Hop, nonce};

mod long;

const SECS: u64 = 1_800_000_000;
const NOW: u64 = SECS * 1000;
const REPLY: u32 = 0x1234_5678;
const CREATOR: RouterHash = RouterHash::new([71; 32]);

fn key(i: u8) -> X25519 {
    X25519::new(&[i; 32]).unwrap()
}

fn hop(i: u8) -> Hop {
    Hop {
        hash: RouterHash::new([i; 32]),
        receive_id: u32::from(i) + 10,
        public_key: key(i).public_key().unwrap(),
    }
}

fn message(kind: MessageType, id: u32, payload: &[u8]) -> Message<'_> {
    Message {
        kind,
        id,
        payload,
        expiration_ms: NOW + 15_000,
    }
}

fn entropy() -> [u8; ENTROPY_LEN] {
    std::array::from_fn(|i| (i * 37 + 43) as u8)
}

#[test]
fn mixed_roles_recover_the_creators_keys_through_cover_and_both_wrappers() {
    let hops = [hop(1), hop(2), hop(3)];
    for inbound in [false, true] {
        for count in [4, 5, 8] {
            let direction = if inbound {
                Direction::Inbound {
                    local: CREATOR,
                    receive_id: 88,
                }
            } else {
                Direction::Outbound {
                    gateway: CREATOR,
                    tunnel_id: 88,
                }
            };
            let (creator, mut wire) =
                build::Request::create(&hops, direction, SECS, REPLY, count, &entropy()).unwrap();
            let mut kind = MessageType::ShortTunnelBuild;
            let mut id = 10;
            if inbound {
                wire = build::wrap_inbound(
                    &message(kind, id, &wire),
                    &hops[0].public_key,
                    &[99; 32],
                    SECS,
                )
                .unwrap();
                kind = MessageType::Garlic;
            }
            let mut installed = Vec::new();
            for (i, hop) in hops.iter().enumerate() {
                let request =
                    Request::open(&message(kind, id, &wire), hop.hash, &key(i as u8 + 1), NOW)
                        .unwrap();
                let role = match (inbound, i) {
                    (true, 0) => Role::Gateway,
                    (false, 2) => Role::Endpoint,
                    _ => Role::Participant,
                };
                assert_eq!(request.role(), role);
                assert_eq!(request.receive_id(), hop.receive_id);
                assert_eq!(request.next(), hops.get(i + 1).map_or(CREATOR, |h| h.hash));
                assert_eq!(
                    request.next_id(),
                    hops.get(i + 1).map_or(88, |h| h.receive_id)
                );
                let reply_id = request.reply_id();
                let output = request
                    .respond(build::Code::Agree, &[88; 199], NOW)
                    .unwrap();
                if role == Role::Endpoint {
                    assert_eq!(output.kind, MessageType::Garlic);
                    assert_eq!(output.tunnel, Some(88));
                    assert_ne!(output.id, reply_id);
                    assert_eq!(output.payload[4..12], creator.garlic_tag().unwrap());
                } else {
                    assert_eq!(output.kind, MessageType::ShortTunnelBuild);
                    assert_eq!(output.tunnel, None);
                    assert_eq!(output.id, reply_id);
                }
                installed.push(output.layer.unwrap());
                wire = output.payload;
                kind = output.kind;
                id = output.id;
            }
            let recovered = creator.finish(&message(kind, id, &wire), NOW).unwrap();
            assert_eq!(installed.len(), recovered.len());
            for (sent, received) in installed.iter().zip(recovered) {
                assert!(sent.layer_key == received.layer_key);
                assert!(sent.iv_key == received.iv_key);
            }
        }
    }
}

#[test]
fn randomized_demand_uses_only_authenticated_positive_grants_and_honors_refusals() {
    let hops = [hop(1), hop(2), hop(3)];
    let direction = Direction::Outbound {
        gateway: CREATOR,
        tunnel_id: 55,
    };
    for (rate, capacity, expected) in [
        (7000, [Some(80); 3], Ok(None)),
        (50_000, [None; 3], Ok(None)),
        (50_000, [Some(60), None, Some(55)], Ok(Some(55))),
        (
            50_000,
            [Some(60), Some(1), Some(55)],
            Err(Error::Rejected {
                hop: 1,
                code: build::Code::Bandwidth,
            }),
        ),
    ] {
        let (creator, mut wire) = build::Request::create_with_bandwidth(
            &hops,
            direction,
            SECS,
            REPLY,
            4,
            &entropy(),
            rate,
        )
        .unwrap();
        let mut kind = MessageType::ShortTunnelBuild;
        let mut id = 7;
        let mut previous = None;
        for (i, h) in hops.iter().enumerate() {
            let mut request =
                Request::open(&message(kind, id, &wire), h.hash, &key(i as u8 + 1), NOW).unwrap();
            let options = request.bandwidth();
            if rate > 7000 {
                assert!((30..=50).contains(&options.minimum.unwrap()));
                assert!((70..90).contains(&options.requested.unwrap()));
                assert!(options.limit.is_none());
                assert!(previous != Some(options));
                previous = Some(options);
            } else {
                assert!(options == Bandwidth::default());
            }
            if capacity[i].is_none() {
                // A participant that ignores optional request properties.
                request.bandwidth = Bandwidth::default();
            }
            let reply = request
                .respond_with_bandwidth(
                    build::Code::Agree,
                    &[91; 199],
                    NOW,
                    capacity[i].unwrap_or_default(),
                )
                .unwrap();
            wire = reply.payload;
            id = reply.id;
            kind = reply.kind;
        }
        let result = creator.finish_with_bandwidth(&message(kind, id, &wire), NOW);
        assert_eq!(result.map(|(_, grant)| grant), expected);
    }
}

#[test]
fn malformed_or_below_minimum_grants_are_invalid() {
    for fields in [
        b"\x01b=\x010;".as_slice(),
        b"\x01b=\x019;",
        b"\x01b=\x02+9;",
        b"\x01b=\x01",
    ] {
        assert_eq!(options::grant(fields, 10), Err(Error::InvalidReply));
    }
    assert_eq!(options::grant(b"\x01b=\x0210;", 10), Ok(Some(10)));
    assert_eq!(options::grant(b"\x01x=\x011;", 10), Ok(None));
}

#[test]
fn refusal_is_authenticated_through_the_remaining_hops_and_local_gateway() {
    let hops = [hop(1), hop(2)];
    let out = Direction::Outbound {
        gateway: hops[1].hash,
        tunnel_id: 55,
    };
    for rejected in [0, 1] {
        let (creator, mut wire) =
            build::Request::create(&hops, out, SECS, REPLY, 4, &entropy()).unwrap();
        let mut id = 0;
        let mut kind = MessageType::ShortTunnelBuild;
        for (i, h) in hops.iter().enumerate() {
            let request =
                Request::open(&message(kind, id, &wire), h.hash, &key(i as u8 + 1), NOW).unwrap();
            let status = if rejected == i {
                build::Code::Bandwidth
            } else {
                build::Code::Agree
            };
            let reply = request.respond(status, &[91; 199], NOW).unwrap();
            assert_eq!(reply.layer.is_some(), rejected != i);
            wire = reply.payload;
            id = reply.id;
            kind = reply.kind;
        }
        assert_eq!(kind, MessageType::OutboundTunnelBuildReply);
        assert_eq!(id, REPLY);
        let result = creator.finish(&message(kind, id, &wire), NOW);
        assert!(
            matches!(result, Err(Error::Rejected { hop, code: build::Code::Bandwidth }) if hop == rejected)
        );
    }
}

fn body() -> [u8; 154] {
    let mut body = [0; 154];
    body[3] = 1;
    body[7] = 2;
    body[8..40].copy_from_slice(CREATOR.as_bytes());
    body[40] = 0x80;
    body[44..48].copy_from_slice(&((SECS / 60) as u32).to_be_bytes());
    body[48..52].copy_from_slice(&600u32.to_be_bytes());
    body[52..56].copy_from_slice(&REPLY.to_be_bytes());
    body
}

fn encrypted(body: &[u8; 154]) -> Vec<u8> {
    let h = hop(1);
    let mut clear = body.to_vec();
    let (public, _) = build::encrypt(&h.public_key, &[75; 32], &mut clear).unwrap();
    let mut wire = vec![1];
    wire.extend_from_slice(&h.hash.as_bytes()[..16]);
    wire.extend_from_slice(&public);
    wire.extend_from_slice(&clear);
    wire
}

fn open(wire: &[u8]) -> Result<Request, Error> {
    let msg = message(MessageType::ShortTunnelBuild, 11, wire);
    Request::open(&msg, hop(1).hash, &key(1), NOW)
}

#[test]
fn replay_key_survives_different_slot_message_id_and_cover() {
    let wire = encrypted(&body());
    let expected = open(&wire).unwrap().duplicate_key();
    let mut moved = vec![3];
    moved.resize(1 + WIDTH, 42);
    moved.extend_from_slice(&wire[1..]);
    moved.resize(1 + 3 * WIDTH, 77);
    let msg = message(MessageType::ShortTunnelBuild, 42, &moved);
    let actual = Request::open(&msg, hop(1).hash, &key(1), NOW).unwrap();
    assert!(actual.duplicate_key() == expected);
    moved[1..1 + WIDTH].copy_from_slice(&wire[1..]);
    assert!(matches!(open(&moved), Err(Error::InvalidPath)));
}

#[test]
fn drop_truncated_misaddressed_or_modified_records_before_returning_any_route() {
    let wire = encrypted(&body());
    for n in 0..wire.len() {
        assert!(open(&wire[..n]).is_err());
    }
    for i in [0, 1, 17, 49, 218] {
        let mut altered = wire.clone();
        altered[i] ^= 1;
        assert!(open(&altered).is_err());
    }
    for (i, value) in [
        (3, 0),
        (7, 0),
        (40, 0xc0),
        (40, 1),
        (41, 1),
        (42, 1),
        (51, 0),
        (57, 97),
    ] {
        let mut plain = body();
        plain[i] = value;
        assert!(matches!(open(&encrypted(&plain)), Err(Error::InvalidPath)));
    }
    let mut looping = body();
    looping[8..40].copy_from_slice(hop(1).hash.as_bytes());
    assert!(open(&encrypted(&looping)).is_err());
}

#[test]
fn encrypted_minutes_and_outer_expiration_are_independent() {
    for delta in [-9, -8, 5, 6] {
        let mut plain = body();
        let minute = ((SECS / 60) as i32 + delta) as u32;
        plain[44..48].copy_from_slice(&minute.to_be_bytes());
        assert_eq!(open(&encrypted(&plain)).is_ok(), (-8..=5).contains(&delta));
    }
    let wire = encrypted(&body());
    let request = open(&wire).unwrap();
    assert!(
        open(&wire)
            .unwrap()
            .respond(build::Code::Agree, &[0; 199], NOW + 75_000)
            .is_ok()
    );
    assert!(matches!(
        request.respond(build::Code::Agree, &[0; 199], NOW + 75_001),
        Err(Error::Expired)
    ));
    let msg = message(MessageType::ShortTunnelBuild, 19, &wire);
    let wrapped = build::wrap_inbound(&msg, &hop(1).public_key, &[27; 32], SECS - 301).unwrap();
    let outer = message(MessageType::Garlic, 20, &wrapped);
    assert!(matches!(
        Request::open(&outer, hop(1).hash, &key(1), NOW),
        Err(Error::Expired)
    ));
}

#[test]
fn unsupported_cipher_or_insufficient_bandwidth_never_installs_a_layer() {
    let mut plain = body();
    plain[43] = 1;
    let request = open(&encrypted(&plain)).unwrap();
    assert!(!request.supported());
    assert!(
        request
            .respond(build::Code::Agree, &[7; 199], NOW)
            .unwrap()
            .layer
            .is_none()
    );
    plain[43] = 0;
    let options = b"\x01l=\x0290;\x01m=\x0220;\x01r=\x0240;";
    plain[57] = options.len() as u8;
    plain[58..58 + options.len()].copy_from_slice(options);
    for available in [19, 20, 30, 90] {
        let request = open(&encrypted(&plain)).unwrap();
        assert_eq!(request.bandwidth().limit, Some(90));
        let key = request.pending.reply_key.clone();
        let ad = request.pending.ad;
        let output = request
            .respond_with_bandwidth(build::Code::Agree, &[7; 199], NOW, available)
            .unwrap();
        let mut reply = output.payload[1..].to_vec();
        ChaChaPoly::new(&key)
            .unwrap()
            .open(nonce(0), &ad, &mut reply)
            .unwrap();
        assert_eq!(output.layer.is_some(), available >= 20);
        if available < 20 {
            assert_eq!(reply[201], 30);
            assert_eq!(&reply[..2], &[0, 0]);
        } else {
            assert_eq!(reply[201], 0);
            assert_eq!(&reply[..6], b"\x00\x07\x01b=\x02");
            assert_eq!(&reply[6..8], available.min(40).to_string().as_bytes());
        }
    }
    plain[69] = b'8';
    assert!(open(&encrypted(&plain)).is_err());
}
