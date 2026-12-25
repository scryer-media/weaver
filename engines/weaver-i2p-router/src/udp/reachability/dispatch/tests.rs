// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    AddressSource, Family, FamilyCaps, ROUTER_INFO_MAX, RouteKey, RouterNet,
    budget::Budget,
    directory::Verified,
    recovery::tests::test_identity,
    sim::{SimEnv, SimNet, Simulation},
    udp::{
        Event,
        data::{Data, Fragments},
    },
};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};
use weaver_i2p_proto::{record::LocalRouterInfo, router_store::inflate};

async fn open(sim: &Simulation, addr: SocketAddr) -> (Hub, SimEnv, Arc<SimNet>, Verified) {
    let mut env = sim.env(addr.port().into());
    let key = RouteKey([9; 32]);
    let net = Arc::new(sim.router(
        addr,
        key,
        FamilyCaps {
            udp_payload_max: Some(1280),
            inbound: Some((addr, AddressSource::Forwarded)),
            ..Default::default()
        },
    ));
    let (signed, secret, keys) = test_identity(&mut env, &net.capabilities().borrow());
    let info = Verified::parse(signed.clone(), tcp::wall(&env).unwrap()).unwrap();
    let tcp = tcp::Tcp::new(
        net.clone(),
        key,
        &env,
        Budget::new(64).unwrap(),
        tcp::Limits::default(),
        signed.clone(),
        secret,
    )
    .await
    .unwrap();
    let hub = Hub::open(&tcp, Family::V4, 8, signed, keys)
        .await
        .unwrap()
        .unwrap();
    (hub, env, net, info)
}

#[tokio::test]
async fn prepared_intro_is_bounded_ordered_and_bound_to_its_record_and_route() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let from = SocketAddr::from(([192, 0, 2, 1], 12001));
    let to = SocketAddr::from(([192, 0, 2, 2], 12002));
    let (mut sender, mut env, net, local) = open(&sim, from).await;
    let (mut peer, mut clock, _, remote) = open(&sim, to).await;
    let generation = sender.generation();
    let mut directory = Directory::new(Budget::new(64).unwrap()).unwrap();
    let target = remote.hash();
    directory.direct(remote).unwrap();
    let grant = Action::Grant { from, token: 7 };
    peer.dispatch_prepared(
        &mut clock,
        generation,
        &directory,
        [grant].into_iter(),
        None,
    )
    .unwrap();
    let connect = Action::Connect {
        target,
        to,
        token: 7,
    };
    sender
        .dispatch_prepared(
            &mut env,
            generation,
            &directory,
            [connect].into_iter(),
            None,
        )
        .unwrap();
    let (a, b) = tokio::try_join!(sender.next(&mut env), peer.next(&mut clock)).unwrap();
    assert!(matches!(a, Event::Connected { .. }));
    assert!(matches!(b, Event::Connected { .. }));

    let now = tcp::wall(&env).unwrap();
    let mut out = [0; ROUTER_INFO_MAX];
    let padding = [b'X'; 224];
    let record = LocalRouterInfo {
        encryption_key: &[2; 32],
        padding: &[3; 32],
        published_ms: now,
        addresses: &[],
        options: &[
            (b"a", &padding),
            (b"b", &padding),
            (b"c", &padding),
            (b"d", &padding),
            (b"netId", b"77"),
        ],
    };
    let wire = Bytes::copy_from_slice(record.sign(&[1; 32], &mut out).unwrap());
    let info = Verified::parse(wire.clone(), now).unwrap();
    let initiator = info.hash();
    directory.direct(info).unwrap();
    let request = packet::RelayRequest {
        nonce: 5,
        tag: 9,
        timestamp: (now / 1000) as u32,
        version: 2,
        address: from,
        signature: [0; 64],
    }
    .sign(&[1; 32], local.hash(), target)
    .unwrap();
    let block = Block::RelayIntro { initiator, request };
    let intro = || Action::Control {
        to: target,
        block,
        record: Some(initiator),
    };
    let prepared = Action::prepare_record(&[intro()], wire.clone()).unwrap();
    let stale = Action::prepare_record(&[intro()], Bytes::from(vec![9; wire.len()])).unwrap();
    let overflow = (0..BATCH + 1).map(|_| intro());
    assert!(matches!(
        sender.dispatch_prepared(&mut env, generation, &directory, overflow, Some(&prepared)),
        Err(Error::Full)
    ));
    assert!(matches!(
        sender.dispatch_prepared(
            &mut env,
            generation,
            &directory,
            [intro()].into_iter(),
            Some(&stale)
        ),
        Err(Error::Packet)
    ));
    let actions = [intro(), Action::send(target, Block::RelayTag(4))];
    sender
        .dispatch_prepared(
            &mut env,
            generation,
            &directory,
            actions.into_iter(),
            Some(&prepared),
        )
        .unwrap();
    sender.flush(&mut env).await.unwrap();
    let Event::Control { payload, .. } = peer.next(&mut clock).await.unwrap() else {
        panic!()
    };
    let blocks = packet::blocks(&payload).unwrap();
    assert!(
        matches!(blocks.as_slice(), [Block::RouterInfo { flags: 2, .. }, next] if *next == block)
    );
    assert_eq!(crate::udp::forwarded(blocks[0], now).unwrap().wire(), &wire);
    let Event::Control { payload, .. } = peer.next(&mut clock).await.unwrap() else {
        panic!()
    };
    assert!(matches!(
        packet::blocks(&payload).unwrap().as_slice(),
        [Block::RelayTag(4), Block::Padding(_)]
    ));
    net.change(None);
    assert!(matches!(
        sender.dispatch_prepared(
            &mut env,
            generation,
            &directory,
            [intro()].into_iter(),
            Some(&prepared)
        ),
        Err(Error::Route(_))
    ));
}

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
    let mut data = Data::new(Budget::new(64).unwrap(), 1232, 1, &Fragments::default()).unwrap();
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
