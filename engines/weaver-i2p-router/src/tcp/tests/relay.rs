// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    Family,
    relay::{Options, Relay},
    tunnels::Pool,
};
mod provider;

#[tokio::test]
#[ignore = "isolated network 77, run serially with no other lab"]
async fn private_relay() {
    for name in ["i2pd", "java"] {
        let run = exercise(name).await;
        provider::down().await.unwrap();
        run.unwrap();
    }
}

async fn exercise(name: &'static str) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut env = Lab;
    let caps = Capabilities {
        generation: Generation(1),
        route: Some(ROUTE),
        ipv4: Some(FamilyCaps {
            udp_payload_max: Some(1360),
            inbound: Some((provider::LOCAL, AddressSource::Forwarded)),
        }),
        ipv6: None,
    };
    let (signed, key, secret) = crate::recovery::relay_identity(&mut env, &caps);
    let (net, remote) = provider::start(name, &signed).await?;
    assert_eq!(*net.capabilities().borrow(), caps);
    let budget = Budget::new(64)?;
    let limits = Limits {
        links: 8,
        inbound_kib: Some(256),
        outbound_kib: Some(256),
    };
    let tcp = Tcp::new(net, ROUTE, &env, budget.clone(), limits, signed, key).await?;
    let _udp = crate::udp::Socket::open(&tcp, Family::V4)
        .await?
        .ok_or("no UDP port")?;
    let mut relay = Relay::new(&tcp, secret, Some(Options::default()), limits, env.now())?;
    let entropy = Entropy::draw(&mut env);
    let mut link = tcp.connect(&env, remote, entropy).await?;
    let mut pool = Pool::new(tcp.hash(), link.generation(), budget, 8)?;
    eprintln!("{name} relay link established");
    let request = provider::build(name);
    tokio::pin!(request);
    let mut session = None;
    loop {
        tokio::select! {
            result=&mut request,if session.is_none()=>{
                session=Some(result?);
                eprintln!("{name} accepted SAM session");
            }
            result=link.receive(&env,|blocks|blocks.filter_map(|b|match b{
                Block::I2np(bytes)=>Some(bytes.to_vec()),_=>None
            }).collect::<Vec<_>>())=>{
                for packet in result?{
                    let msg=Message::parse(Header::Short,&packet,65535).unwrap();
                    eprintln!("{name} input {:?}",msg.kind);
                    match msg.kind{
                        MessageType::ShortTunnelBuild | MessageType::VariableTunnelBuild | MessageType::TunnelBuild|MessageType::Garlic=>{
                            let accepted=match relay.request(&mut env,&mut pool,&link,&msg).await{
                                Err(crate::relay::Error::Peer)=>{eprintln!("rejected a loop");continue}
                                result=>result?,
                            };
                            eprintln!("{name} {:?} accepted {accepted}",msg.kind);
                        }
                        MessageType::TunnelData|MessageType::TunnelGateway=>relay.forward(&mut env,&mut pool,&link,&msg).await?,
                        _=>continue
                    }
                    while let Some((priority,to))=relay.next(env.now()){
                        eprintln!("out {priority:?} to requester {}",to==link.peer());
                        if !relay.send(&env,&mut link)?{break}
                        link.flush(&env).await?;
                    }
                }
            }
        }
        use weaver_i2p_proto::build::participate::Role;
        if session.is_some() && relay.has_role(Role::Endpoint) && relay.has_role(Role::Gateway) {
            eprintln!(
                "{name} built {} tunnels, {} transit bytes forwarded",
                relay.active(),
                relay.counters().sent
            );
            break;
        }
    }
    Ok(())
}
