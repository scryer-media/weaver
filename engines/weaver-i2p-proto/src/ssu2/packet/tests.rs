// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{RouterHash, noise::ChaChaPoly};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use std::net::{IpAddr, SocketAddr};

const INTRO: [u8; 32] = [17; 32];
const HEADER: [u8; 32] = [18; 32];
const PAYLOAD: [u8; 32] = [19; 32];
const SEED: [u8; 32] = [20; 32];
const INTRODUCER: RouterHash = RouterHash::new([21; 32]);
const TARGET: RouterHash = RouterHash::new([22; 32]);

fn address() -> SocketAddr {
    SocketAddr::new(IpAddr::from([192, 0, 2, 1]), 1234)
}

fn public() -> [u8; 32] {
    Ed25519KeyPair::from_seed_unchecked(&SEED)
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap()
}

#[test]
fn header_samples_use_counter_one_and_leave_payload_intact() {
    // RFC 8439 section 2.3.2, with both samples set to the same nonce.
    let key = std::array::from_fn(|i| i as u8);
    let sample = [0, 0, 0, 9, 0, 0, 0, 0x4a, 0, 0, 0, 0];
    for form in [Header::Short, Header::Long, Header::Handshake] {
        let mut wire = vec![0; form.size()];
        wire.extend_from_slice(&sample);
        wire.extend_from_slice(&sample);
        let initial = wire.clone();
        mask(&mut wire, form, &key, &key).unwrap();
        let expected = [0x10, 0xf1, 0xe7, 0xe4, 0xd1, 0x3b, 0x59, 0x15];
        assert_eq!(&wire[..8], &expected);
        assert_eq!(&wire[8..16], &expected);
        assert_eq!(&wire[form.size()..], &initial[form.size()..]);
        if form != Header::Short {
            assert_ne!(&wire[16..form.size()], &initial[16..form.size()]);
        }
        mask(&mut wire, form, &key, &key).unwrap();
        assert_eq!(wire, initial);
        wire.pop();
        assert_eq!(mask(&mut wire, form, &key, &key), Err(Error::Size));
    }
}

#[test]
fn data_packet_authenticates_header_and_little_endian_packet_number() {
    let cipher = Data::new(&INTRO, &HEADER, &PAYLOAD).unwrap();
    let ack = Block::Ack {
        through: 10,
        count: 2,
        ranges: &[1, 2, 2, 3],
    };
    let mut wire = cipher
        .seal_payload(123, 0x01020304, true, &encode(&[ack]).unwrap())
        .unwrap();
    assert_eq!(destination(&wire, &INTRO), Ok(123));
    let mut plain = wire.clone();
    mask(&mut plain, Header::Short, &INTRO, &HEADER).unwrap();
    assert_eq!(
        &plain[..16],
        &[0, 0, 0, 0, 0, 0, 0, 123, 1, 2, 3, 4, 6, 1, 0, 0]
    );
    let mut payload = plain[16..].to_vec();
    ChaChaPoly::new(&PAYLOAD)
        .unwrap()
        .open(
            [0, 0, 0, 0, 4, 3, 2, 1, 0, 0, 0, 0],
            &plain[..16],
            &mut payload,
        )
        .unwrap();
    assert_eq!(payload, [12, 0, 9, 0, 0, 0, 10, 2, 1, 2, 2, 3]);
    for index in 0..wire.len() {
        let mut bad = wire.clone();
        bad[index] ^= 1;
        assert!(cipher.open(&mut bad).is_err());
    }
    let opened = cipher.open(&mut wire).unwrap();
    assert_eq!(opened.number, 0x01020304);
    assert!(opened.immediate);
    assert!(opened.blocks == [ack]);
    assert_eq!(opened.payload, payload);
}

#[test]
fn tiny_data_is_padded_once_and_allocation_is_bounded() {
    let cipher = Data::new(&INTRO, &HEADER, &PAYLOAD).unwrap();
    for (n, blocks) in [
        &[][..],
        &[Block::Padding(&[9])],
        &[Block::DateTime(123)],
        [Block::Options(&[])].as_slice(),
    ]
    .into_iter()
    .enumerate()
    {
        let mut wire = cipher
            .seal_payload(5, n as u32, false, &encode(blocks).unwrap())
            .unwrap();
        assert!((40..=42).contains(&wire.len()));
        let opened = cipher.open(&mut wire).unwrap();
        assert!(matches!(opened.blocks.last(), Some(Block::Padding(_))));
    }
    let largest = Block::Padding(&[0; MAX_DATA - 3]);
    assert_eq!(
        cipher
            .seal_payload(5, 9, false, &encode(&[largest]).unwrap())
            .unwrap()
            .len(),
        MAX_PACKET
    );
    let over = encode(&[Block::Padding(&[0; MAX_DATA - 2])]).unwrap();
    assert_eq!(
        cipher.seal_payload(5, 10, false, &over).err(),
        Some(Error::Size)
    );
    assert_eq!(blocks(&[0; MAX_PAYLOAD + 1]).err(), Some(Error::Size));
    assert_eq!(
        blocks(&[1, 0, 0].repeat(MAX_BLOCKS + 1)).err(),
        Some(Error::Size)
    );
}

#[test]
fn ack_spans_do_not_underflow_or_expand_unacknowledged_gaps() {
    let ranges = ack_ranges(10, 2, &[1, 2, 2, 3])
        .unwrap()
        .collect::<Vec<_>>();
    assert_eq!(ranges, [8..=10, 5..=6, 0..=2]);
    let spans = ack_ranges(511, 255, &[255, 0, 0, 1])
        .unwrap()
        .collect::<Vec<_>>();
    assert_eq!(spans, [256..=511, 0..=0]);
    assert_eq!(
        ack_ranges(u32::MAX, 0, &[]).unwrap().next(),
        Some(u32::MAX..=u32::MAX)
    );
    for ranges in [&[0][..], &[1, 2], &[0, 0], &[2, 0, 1, 0]] {
        assert!(ack_ranges(2, 0, ranges).is_err());
    }
    assert!(ack_ranges(0, 1, &[]).is_err());
    assert!(blocks(&[12, 0, 7, 0, 0, 0, 1, 1, 1, 1]).is_err());
}

#[test]
fn fragments_keep_the_short_header_and_follow_on_bit_layout() {
    let first = [20, 0, 0, 0, 3, 0, 0, 0, 4, 1];
    let list = [
        Block::First(&first),
        Block::Follow {
            id: 3,
            number: 127,
            last: true,
            data: &[7],
        },
    ];
    let wire = encode(&list).unwrap();
    assert_eq!(&wire[13..], &[5, 0, 6, 255, 0, 0, 0, 3, 7]);
    assert!(blocks(&wire).unwrap() == list);
    assert!(encode(&[Block::First(&first[..9])]).is_err());
    for number in [0, 128, 255] {
        assert!(
            encode(&[Block::Follow {
                id: 3,
                number,
                last: false,
                data: &[7]
            }])
            .is_err()
        );
    }
}

#[test]
fn extension_lengths_and_terminal_order_checked_for_entire_payload() {
    let ipv6 = SocketAddr::new(IpAddr::from([8; 16]), 4567);
    let items = [
        Block::Address(address()),
        Block::Address(ipv6),
        Block::DateTime(22),
        Block::RouterInfo {
            flags: 2,
            fragment: 1,
            data: &[3, 4],
        },
        Block::RelayTagRequest,
        Block::RelayTag(45),
        Block::NewToken {
            expires: 88,
            token: 99,
        },
        Block::Unknown {
            kind: 88,
            data: &[1, 2],
        },
        Block::PathChallenge(&[8]),
        Block::PathResponse(&[8]),
        Block::FirstPacket(33),
        Block::Congestion(&[0]),
        Block::Termination {
            received: 12,
            reason: crate::termination::Termination::Padding,
            data: &[],
        },
        Block::Padding(&[]),
    ];
    let wire = encode(&items).unwrap();
    assert_eq!(&wire[..9], &[13, 0, 6, 4, 210, 192, 0, 2, 1]);
    assert!(blocks(&wire).unwrap() == items);
    assert_eq!(encode(&[items[12], items[0]]).err(), Some(Error::Order));
    assert_eq!(encode(&[items[13], items[13]]).err(), Some(Error::Order));
    assert!(
        encode(&[Block::Unknown {
            kind: 0,
            data: &[0; 4]
        }])
        .is_err()
    );
    assert!(blocks(&[13, 0, 4, 0, 0, 0, 0]).is_err());
    assert!(blocks(&[2, 0, 3, 0, 0x11, 9]).is_err());
    assert!(blocks(&wire[..wire.len() - 1]).is_err());
}

#[test]
fn relay_transcripts_bind_both_routers_and_survive_forwarding() {
    let request = RelayRequest {
        nonce: 22,
        tag: 11,
        timestamp: 14,
        version: 4,
        address: address(),
        signature: [0; 64],
    }
    .sign(&SEED, INTRODUCER, TARGET)
    .unwrap();
    request.verify(&public(), INTRODUCER, TARGET).unwrap();
    assert_eq!(
        request.verify(&public(), TARGET, INTRODUCER),
        Err(Error::Signature)
    );
    let sent = encode(&[Block::RelayRequest(request)]).unwrap();
    let intro = encode(&[Block::RelayIntro {
        initiator: TARGET,
        request,
    }])
    .unwrap();
    assert_eq!(&sent[4..], &intro[36..]);
    let response = RelayResponse {
        code: RelayCode::Accept,
        nonce: 22,
        timestamp: 18,
        version: 2,
        address: Some(address()),
        signature: [0; 64],
        token: Some(99),
    }
    .sign(&SEED, INTRODUCER)
    .unwrap();
    response.verify(&public(), INTRODUCER).unwrap();
    let rejected = RelayResponse {
        code: RelayCode::BobSignature,
        address: None,
        token: None,
        ..response
    }
    .sign(&SEED, INTRODUCER)
    .unwrap();
    rejected.verify(&public(), INTRODUCER).unwrap();
    let list = [
        Block::DateTime(18),
        Block::Address(address()),
        Block::RelayResponse(response),
    ];
    let mut packet = seal_probe(&INTRO, 77, 4, 45, 909, &list).unwrap();
    assert_eq!(destination(&packet, &INTRO).unwrap(), (22 << 32) | 22);
    assert!(open_probe(&INTRO, 77, &mut packet).unwrap().blocks == list);
    assert!(
        encode(&[Block::RelayResponse(RelayResponse {
            token: None,
            ..response
        })])
        .is_err()
    );
    assert!(encode(&[Block::RelayResponse(rejected)]).is_ok());
}

#[test]
fn relay_and_peer_test_codes_round_trip_every_byte() {
    for byte in 0..=u8::MAX {
        let relay = RelayCode::from_wire(byte);
        let test = PeerTestCode::from_wire(byte);
        assert_eq!((relay.wire(), test.wire()), (byte, byte));
        assert_eq!(relay.from_introducer(), (1..=63).contains(&byte));
        assert_eq!(test.from_bob(), (1..=63).contains(&byte));
        // A named code is never read as unknown.
        assert_eq!(RelayCode::from_wire(RelayCode::Unknown(byte).wire()), relay);
    }
}

#[test]
fn peer_test_messages_are_one_to_seven_and_nothing_else_parses() {
    for byte in 0..=u8::MAX {
        let message = PeerTestMessage::from_wire(byte);
        assert_eq!(
            message.map(PeerTestMessage::wire),
            (1..=7).contains(&byte).then_some(byte)
        );
        assert_eq!(
            message.map(PeerTestMessage::out_of_session),
            (1..=7).contains(&byte).then_some(byte >= 5)
        );
    }
    let request = PeerTest {
        message: PeerTestMessage::Request,
        code: PeerTestCode::Accept,
        router: None,
        nonce: 31,
        timestamp: 5,
        address: address(),
        signature: Some([0; 64]),
    };
    let mut body = Vec::new();
    request.write(&mut body);
    assert!(PeerTest::parse(&body).unwrap() == request);
    for byte in [0, 8, u8::MAX] {
        body[0] = byte;
        assert_eq!(PeerTest::parse(&body).err(), Some(Error::Block));
    }
}

#[test]
fn peer_test_messages_bind_nonce_route_and_signature_context() {
    let request = PeerTest {
        message: PeerTestMessage::Request,
        code: PeerTestCode::Accept,
        router: None,
        nonce: 31,
        timestamp: 5,
        address: address(),
        signature: None,
    };
    assert!(encode(&[Block::PeerTest(request)]).is_err());
    let signed = request.sign(&SEED, INTRODUCER, None).unwrap();
    let forwarded = PeerTest {
        message: PeerTestMessage::Forward,
        router: Some(TARGET),
        ..signed
    };
    forwarded.verify(&public(), INTRODUCER, None).unwrap();
    assert!(encode(&[Block::PeerTest(forwarded)]).is_ok());
    let response = PeerTest {
        message: PeerTestMessage::CharlieAnswer,
        ..request
    }
    .sign(&SEED, INTRODUCER, Some(TARGET))
    .unwrap();
    assert!(response.verify(&public(), INTRODUCER, None).is_err());
    for message in [
        PeerTestMessage::Probe,
        PeerTestMessage::ProbeReply,
        PeerTestMessage::ProbeResult,
    ] {
        let reply = message == PeerTestMessage::ProbeReply;
        let test = PeerTest {
            message,
            ..if reply { signed } else { response }
        };
        let list = [
            Block::DateTime(11),
            Block::Address(address()),
            Block::PeerTest(test),
            Block::Padding(&[]),
        ];
        let mut packet = seal_probe(&INTRO, 77, 2, message.wire().into(), 12, &list).unwrap();
        let repeated = (31u64 << 32) | 31;
        let expected = if reply { !repeated } else { repeated };
        assert_eq!(destination(&packet, &INTRO), Ok(expected));
        assert_eq!(
            open_probe(&INTRO, 2, &mut packet.clone()).err(),
            Some(Error::Header)
        );
        let opened = open_probe(&INTRO, 77, &mut packet).unwrap();
        assert_eq!(opened.dest, expected);
        assert!(!opened.immediate);
        assert!(opened.blocks == list);
    }
}

// A compressed record takes the bytes it holds, not the payload limit, and
// reads back whole, from one byte to the largest record.
#[test]
fn a_compressed_record_holds_only_its_own_bytes() {
    use std::io::Read;
    let mut noise = Vec::new();
    let mut block = [9u8; 32];
    while noise.len() < crate::ROUTER_INFO_MAX {
        let next = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &block);
        block.copy_from_slice(next.as_ref());
        noise.extend_from_slice(&block);
    }
    noise.truncate(crate::ROUTER_INFO_MAX);
    let cases: [&[u8]; 3] = [&[7], &[8; crate::ROUTER_INFO_MAX], &noise];
    // The compressed length is the deflate backend's own; what is pinned is
    // that the buffer holds that and no more.
    for case in cases {
        let gzip = gzip_record(case).unwrap();
        assert_eq!(gzip.len(), gzip.capacity());
        let mut back = Vec::new();
        flate2::read::GzDecoder::new(&gzip[..])
            .read_to_end(&mut back)
            .unwrap();
        assert_eq!(back, case);
    }
    assert_eq!(gzip_record(&[]), Err(Error::Size));
    assert_eq!(
        gzip_record(&[0; crate::ROUTER_INFO_MAX + 1]),
        Err(Error::Size)
    );
}
