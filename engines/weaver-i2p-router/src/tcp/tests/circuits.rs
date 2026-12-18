// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    directory::Verified,
    tunnels::{Owner, Pool, TunnelId},
};
use weaver_i2p_proto::tunnel::Delivery;

#[test]
#[ignore = "requires the isolated reference routers"]
fn private_tunnels_i2pd() {
    circuit("i2pd", false)
}

#[test]
#[ignore = "requires the isolated reference routers"]
fn private_tunnels_java() {
    circuit("java", false)
}

mod measure;

#[test]
#[ignore = "manual paired measurements on isolated network 77"]
fn private_measure_i2pd() {
    circuit("i2pd", true)
}

fn circuit(name: &'static str, measure: bool) {
    let (net, wire) = pipe::peer(name);
    let peer = Verified::parse(wire.into(), wall(&Lab).unwrap()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(exercise(name, net, peer, measure));
}

pub(super) async fn next(link: &mut Link, kind: MessageType) -> Vec<Vec<u8>> {
    loop {
        let batch = link
            .receive(&Lab, |blocks| {
                let mut incoming = Vec::new();
                for block in blocks {
                    match block {
                        Block::I2np(wire) => {
                            let msg = Message::parse(Header::Short, wire, 65535).unwrap();
                            if msg.kind == kind {
                                incoming.push(wire.to_vec());
                            }
                        }
                        Block::Termination { reason, .. } => {
                            panic!("peer disconnected with reason {reason}")
                        }
                        _ => {}
                    }
                }
                incoming
            })
            .await
            .unwrap();
        if !batch.is_empty() {
            return batch;
        }
    }
}

async fn tunneled(pool: &mut Pool, link: &mut Link, inbound: TunnelId) -> Vec<u8> {
    let mut result = None;
    while result.is_none() {
        for packet in next(link, MessageType::TunnelData).await {
            let data = Message::parse(Header::Short, &packet, 1037).unwrap();
            let mut body: [u8; 1028] = data.payload.try_into().unwrap();
            pool.receive(&Lab, link, &mut body, |owner, id, msg| {
                assert_eq!(owner, Owner::Router);
                assert!(id == inbound);
                result = Some(msg.encode(Header::Standard, 65535).unwrap());
            })
            .unwrap();
        }
    }
    result.unwrap()
}

async fn exercise(name: &str, net: Arc<dyn RouterNet>, peer: Verified, measure: bool) {
    if measure {
        measure::idle(net.clone()).await;
    }
    let mut env = Lab;
    let (local, key) = identity(&mut env, None);
    let budget = Budget::new(64).unwrap();
    let tcp = Tcp::new(
        net,
        ROUTE,
        &env,
        budget.clone(),
        Limits::default(),
        local,
        key,
    )
    .await
    .unwrap();
    let entropy = Entropy::draw(&mut env);
    let mut link = tcp.connect_verified(&env, &peer, entropy).await.unwrap();
    let mut pool = Pool::new(tcp.hash(), link.generation(), budget, 8).unwrap();
    let owner = Owner::Router;
    let inbound = pool
        .build(&mut env, owner, &[&peer], None, &mut link)
        .unwrap();
    link.flush(&env).await.unwrap();
    let wire = next(&mut link, MessageType::ShortTunnelBuild)
        .await
        .pop()
        .unwrap();
    let reply = Message::parse(Header::Short, &wire, 2048).unwrap();
    assert!(pool.finish(&env, &link, None, &reply).unwrap() == inbound);
    eprintln!("{name} accepted inbound build");
    let outbound = pool
        .build(&mut env, owner, &[&peer], Some(inbound), &mut link)
        .unwrap();
    link.flush(&env).await.unwrap();
    let response = tunneled(&mut pool, &mut link, inbound).await;
    let reply = Message::parse(Header::Standard, &response, 2048).unwrap();
    assert!(pool.finish(&env, &link, Some(inbound), &reply).unwrap() == outbound);
    eprintln!("{name} accepted outbound build via inbound tunnel");
    let back = pool.gateway(inbound, owner, env.now()).unwrap();
    let destination = Delivery::Tunnel {
        gateway: back.router,
        id: back.tunnel.get().get(),
    };
    if measure {
        return measure::run(&mut pool, &mut link, inbound, back.tunnel).await;
    }
    let mut payload = [0; 12];
    env.fill(&mut payload[..4]);
    payload[4..].copy_from_slice(&wall(&env).unwrap().to_be_bytes());
    let message = Message {
        kind: MessageType::DeliveryStatus,
        id: 97,
        expiration_ms: wall(&env).unwrap() + 60_000,
        payload: &payload,
    };
    let wire = message.encode(Header::Standard, 128).unwrap();
    let mut packets = pool
        .packets(owner, outbound, env.now(), destination, &wire)
        .unwrap();
    packets.queue_next(&mut env, &mut link).unwrap();
    assert!(packets.is_empty());
    link.flush(&env).await.unwrap();
    let returned = tunneled(&mut pool, &mut link, inbound).await;
    let status = Message::parse(Header::Standard, &returned, 128).unwrap();
    assert_eq!(status.kind, MessageType::DeliveryStatus);
    assert!(status.payload == payload);
    eprintln!("{name} delivered test message through both tunnels");
    let mut data = [0; 2804];
    data[..4].copy_from_slice(&2800u32.to_be_bytes());
    env.fill(&mut data[4..]);
    let message = Message {
        kind: MessageType::Garlic,
        id: 98,
        expiration_ms: wall(&env).unwrap() + 60_000,
        payload: &data,
    };
    let wire = message.encode(Header::Standard, 4096).unwrap();
    let mut packets = pool
        .packets(owner, outbound, env.now(), destination, &wire)
        .unwrap();
    let mut sent = 0;
    while !packets.is_empty() {
        packets.queue_next(&mut env, &mut link).unwrap();
        link.flush(&env).await.unwrap();
        sent += 1;
    }
    assert_eq!(sent, 3);
    let returned = tunneled(&mut pool, &mut link, inbound).await;
    let response = Message::parse(Header::Standard, &returned, 4096).unwrap();
    assert_eq!(response.kind, MessageType::Garlic);
    assert!(response.payload == data);
    eprintln!("{name} reassembled and returned 2800 bytes in three packets");
    pool.expire(env.now() + Duration::from_secs(600));
    assert_eq!(pool.active_count(), 0);
}
