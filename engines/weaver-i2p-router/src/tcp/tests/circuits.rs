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
    circuit("i2pd", Mode::Probe)
}

#[test]
#[ignore = "requires the isolated reference routers"]
fn private_tunnels_java() {
    circuit("java", Mode::Probe)
}

/// lab.py transit and lab.py restart run this: it returns once every router
/// named in `WEAVER_I2P_LAB_PEERS` has accepted a one-hop transit build.
#[test]
#[ignore = "run by lab.py transit against the isolated reference routers"]
fn private_transit_ready() {
    let names = std::env::var("WEAVER_I2P_LAB_PEERS").expect("lab.py names the routers");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for name in names.split(',') {
        let name = match name {
            "i2pd" => "i2pd",
            "java" => "java",
            "east" => "east",
            "west" => "west",
            "north" => "north",
            _ => panic!("unknown reference router {name}"),
        };
        runtime.block_on(transit_ready(name));
    }
}

/// Sends one inbound build through `name` at a time, until it agrees. A
/// refused request is repeated at i2pd's pool interval of five seconds.
async fn transit_ready(name: &'static str) {
    let (net, wire) = pipe::peer(name);
    let peer = Verified::parse(wire.into(), wall(&Lab).unwrap()).unwrap();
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
    let mut refused = 0_u32;
    loop {
        pool.build(&mut env, Owner::Router, &[&peer], None, &mut link)
            .unwrap();
        link.flush(&env).await.unwrap();
        let wire = next(&mut link, MessageType::ShortTunnelBuild)
            .await
            .pop()
            .unwrap();
        let reply = Message::parse(Header::Short, &wire, 2048).unwrap();
        match pool.finish(&env, &link, None, &reply) {
            Ok(_) => break,
            Err(crate::tunnels::Error::Build(weaver_i2p_proto::build::Error::Rejected {
                hop: 0,
                code,
            })) => {
                refused += 1;
                eprintln!("{name} refused transit: {code:?}");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
            Err(error) => panic!("{name} build failed: {error:?}"),
        }
    }
    println!("{name} accepts transit after {refused} refusals");
}

mod measure;

#[test]
#[ignore = "manual paired measurements with up-multi on isolated network 77"]
fn private_measure_i2pd() {
    circuit("i2pd", Mode::Burst)
}

#[test]
#[ignore = "manual paired measurements with up-multi on isolated network 77"]
fn private_measure_java() {
    circuit("java", Mode::Paced)
}

#[test]
#[ignore = "manual loss measurement with up-multi on isolated network 77"]
fn private_measure_java_burst() {
    circuit("java", Mode::Burst)
}

enum Mode {
    Probe,
    Paced,
    Burst,
}

fn circuit(name: &'static str, mode: Mode) {
    let (net, wire) = pipe::peer(name);
    let peer = Verified::parse(wire.into(), wall(&Lab).unwrap()).unwrap();
    let (net, gateway) = if !matches!(mode, Mode::Probe) {
        let (east, wire) = pipe::peer("east");
        let gateway = Verified::parse(wire.into(), wall(&Lab).unwrap()).unwrap();
        assert_ne!(gateway.hash(), peer.hash());
        (
            Arc::new(measure::Peers(net, east)) as Arc<dyn RouterNet>,
            Some(gateway),
        )
    } else {
        (net, None)
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut limits = Limits::default();
    if matches!(mode, Mode::Paced) {
        limits.outbound_kib = Some(16);
        eprintln!("Java transit with a 16 KiB/s sender limit");
    }
    runtime.block_on(exercise(name, net, peer, gateway, limits));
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
                            panic!("peer disconnected with reason {reason:?}")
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

async fn tunneled(
    pool: &mut Pool,
    replay: &mut crate::relay::data::replay::Filter,
    link: &mut Link,
    inbound: TunnelId,
) -> Vec<u8> {
    let mut result = None;
    while result.is_none() {
        for packet in next(link, MessageType::TunnelData).await {
            let data = Message::parse(Header::Short, &packet, 1037).unwrap();
            let mut body: [u8; 1028] = data.payload.try_into().unwrap();
            pool.receive(
                &Lab,
                replay.keyed(&mut Lab).unwrap(),
                link,
                &mut body,
                |owner, id, msg| {
                    assert_eq!(owner, Owner::Router);
                    assert!(id == inbound);
                    assert!(result.is_none(), "multiple replies to one request");
                    result = Some(msg.encode(Header::Standard, 65535).unwrap());
                },
            )
            .unwrap();
        }
    }
    result.unwrap()
}

async fn exercise(
    name: &str,
    net: Arc<dyn RouterNet>,
    peer: Verified,
    gateway: Option<Verified>,
    limits: Limits,
) {
    if gateway.is_some() && name == "i2pd" {
        measure::idle(net.clone()).await;
    }
    let mut env = Lab;
    let (local, key) = identity(&mut env, None);
    let budget = Budget::new(64).unwrap();
    let tcp = Tcp::new(net, ROUTE, &env, budget.clone(), limits, local, key)
        .await
        .unwrap();
    let entropy = Entropy::draw(&mut env);
    let first = gateway.as_ref().unwrap_or(&peer);
    let mut link = tcp.connect_verified(&env, first, entropy).await.unwrap();
    let mut replay =
        crate::relay::data::replay::Filter::endpoints(&budget, crate::budget::Class::Control)
            .unwrap();
    let mut pool = Pool::new(tcp.hash(), link.generation(), budget, 8).unwrap();
    let owner = Owner::Router;
    let inbound = pool
        .build(&mut env, owner, &[first], None, &mut link)
        .unwrap();
    link.flush(&env).await.unwrap();
    let wire = next(&mut link, MessageType::ShortTunnelBuild)
        .await
        .pop()
        .unwrap();
    let reply = Message::parse(Header::Short, &wire, 2048).unwrap();
    assert!(pool.finish(&env, &link, None, &reply).unwrap() == inbound);
    let mut endpoint = if gateway.is_some() {
        eprintln!("east accepted inbound build");
        let entropy = Entropy::draw(&mut env);
        Some(tcp.connect_verified(&env, &peer, entropy).await.unwrap())
    } else {
        eprintln!("{name} accepted inbound build");
        None
    };
    let send = endpoint.as_mut().unwrap_or(&mut link);
    let outbound = pool
        .build(&mut env, owner, &[&peer], Some(inbound), send)
        .unwrap();
    send.flush(&env).await.unwrap();
    let response = tunneled(&mut pool, &mut replay, &mut link, inbound).await;
    let reply = Message::parse(Header::Standard, &response, 2048).unwrap();
    assert!(pool.finish(&env, &link, Some(inbound), &reply).unwrap() == outbound);
    eprintln!("{name} accepted outbound build via inbound tunnel");
    let back = pool.gateway(inbound, owner, env.now()).unwrap();
    let destination = Delivery::Tunnel {
        gateway: back.router,
        id: back.tunnel.get().get(),
    };
    if let Some(mut send) = endpoint {
        return measure::run(
            name,
            &mut pool,
            &mut replay,
            &mut send,
            &mut link,
            (inbound, outbound),
            destination,
        )
        .await;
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
    let returned = tunneled(&mut pool, &mut replay, &mut link, inbound).await;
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
    let returned = tunneled(&mut pool, &mut replay, &mut link, inbound).await;
    let response = Message::parse(Header::Standard, &returned, 4096).unwrap();
    assert_eq!(response.kind, MessageType::Garlic);
    assert!(response.payload == data);
    eprintln!("{name} reassembled and returned 2800 bytes in three packets");
    pool.expire(env.now() + Duration::from_secs(600));
    assert_eq!(pool.active_count(), 0);
}
