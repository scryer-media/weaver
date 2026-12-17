// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Manual paired observation, never a timing assertion. The client and
//! hop do different work. Throughput belongs to the whole path.
use super::*;

async fn sample() {
    let out = tokio::process::Command::new("python3")
        .args(["-B", "tests/interop/measure.py"])
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    eprint!("{}", String::from_utf8_lossy(&out.stdout));
}

pub(super) async fn run(pool: &mut Pool, link: &mut Link, inbound: TunnelId, gateway: TunnelId) {
    const MESSAGES: u32 = 1024;
    let mut env = Lab;
    let mut data = [0u8; 2804];
    data[..4].copy_from_slice(&2800u32.to_be_bytes());
    env.fill(&mut data[4..]);
    eprintln!("quiescent samples");
    sample().await;
    sample().await;
    eprintln!("start load");
    sample().await;
    let start = env.now();
    for id in 1000..1000 + MESSAGES {
        data[4..8].copy_from_slice(&id.to_be_bytes());
        let wire = Message {
            kind: MessageType::Garlic,
            id,
            expiration_ms: wall(&env).unwrap() + 60_000,
            payload: &data,
        }
        .encode(Header::Standard, 4096)
        .unwrap();
        // Put a complete message at the real gateway. Its three encrypted
        // tunnel packets must all return and reassemble at the owner.
        let mut body = Vec::with_capacity(wire.len() + 6);
        body.extend_from_slice(&gateway.get().get().to_be_bytes());
        body.extend_from_slice(&(wire.len() as u16).to_be_bytes());
        body.extend_from_slice(&wire);
        let packet = Message {
            kind: MessageType::TunnelGateway,
            id: id + MESSAGES,
            expiration_ms: wall(&env).unwrap() + 60_000,
            payload: &body,
        }
        .encode(Header::Short, 4096)
        .unwrap();
        link.queue(&[Block::I2np(&packet)]).unwrap();
        link.flush(&env).await.unwrap();
        let reply = tunneled(pool, link, inbound).await;
        let msg = Message::parse(Header::Standard, &reply, 4096).unwrap();
        assert_eq!(msg.kind, MessageType::Garlic);
        assert_eq!(msg.id, id);
        assert!(msg.payload == data);
        if (id - 999).is_power_of_two() {
            eprintln!("verified {} round trips", id - 999);
        }
    }
    let seconds = start.elapsed().as_secs_f64();
    sample().await;
    eprintln!(
        "{MESSAGES} verified 2800-byte round trips in {seconds:.6} s, {:.1} payload KiB/s each way",
        f64::from(MESSAGES) * 2800.0 / 1024.0 / seconds
    );
}
