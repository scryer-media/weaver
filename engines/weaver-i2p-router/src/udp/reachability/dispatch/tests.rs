// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{ROUTER_INFO_MAX, budget::Budget, sim::Simulation, udp::data::Data};
use std::time::{Duration, UNIX_EPOCH};
use weaver_i2p_proto::router_store::inflate;

#[test]
fn compressed_record_precedes_control_and_respects_exact_payload_limit() {
    let gzip = packet::gzip_record(&[8; ROUTER_INFO_MAX]).unwrap();
    let info = Block::RouterInfo {
        flags: 2,
        fragment: 1,
        data: &gzip,
    };
    let control = Block::RelayTag(7);
    let size = info.wire_len() + control.wire_len();
    for (room, expected) in [(size, 1), (size - 1, 2)] {
        let mut packets = Vec::new();
        finish(info, control, room, |blocks| {
            let wire = packet::encode(blocks).unwrap();
            assert!(wire.len() <= room);
            packets.push(wire);
            Ok(())
        })
        .unwrap();
        assert_eq!(packets.len(), expected);
        let joined = packets.concat();
        assert!(packet::blocks(&joined).unwrap() == [info, control]);
    }
    assert!(finish(info, control, info.wire_len() - 1, |_| panic!()).is_err());
    assert!(packet::gzip_record(&[]).is_err());
    assert!(packet::gzip_record(&[0; ROUTER_INFO_MAX + 1]).is_err());
}

#[test]
fn incompressible_record_crosses_the_smallest_link_before_control() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let mut env = sim.env(3);
    let mut input = [0; ROUTER_INFO_MAX];
    env.fill(&mut input);
    let hash = RouterHash::new([6; 32]);
    let gzip = packet::gzip_record(&input).unwrap();
    let message = store(&mut env, hash, &gzip).unwrap();
    let mut data = Data::new(Budget::new(64).unwrap(), 1232, 1, 1).unwrap();
    let mut assembled = Vec::new();
    let mut seen = false;
    let mut number = 0;
    let control = Block::RelayTag(7);
    send_store(&message, control, 1200, |blocks| {
        assert!(!seen);
        let wire = packet::encode(blocks).unwrap();
        assert!(wire.len() <= 1200);
        let decoded = packet::blocks(&wire).unwrap();
        number += 1;
        assembled.extend(data.input(
            number,
            true,
            &decoded,
            env.now(),
            tcp::wall(&env).unwrap(),
        )?);
        if decoded.last() == Some(&control) {
            assert_eq!(assembled.len(), 1);
            seen = true;
        }
        Ok(())
    })
    .unwrap();
    assert!(seen);
    assert_eq!(number, 3);
    let parsed = Message::parse(Header::Short, &assembled[0].bytes, packet::MAX_PAYLOAD).unwrap();
    assert_eq!(parsed.kind, MessageType::DatabaseStore);
    assert_eq!(&parsed.payload[..32], hash.as_bytes());
    assert_eq!(&parsed.payload[32..37], &[0; 5]);
    assert_eq!(&parsed.payload[37..39], &(gzip.len() as u16).to_be_bytes());
    let mut actual = [0; ROUTER_INFO_MAX];
    assert_eq!(
        inflate(&parsed.payload[39..], &mut actual).unwrap(),
        input.len()
    );
    assert_eq!(actual, input);
    assert!(store(&mut env, hash, &[0; packet::MAX_PAYLOAD]).is_err());
    assert!(send_store(&message, control, 1199, |_| panic!()).is_err());
}
