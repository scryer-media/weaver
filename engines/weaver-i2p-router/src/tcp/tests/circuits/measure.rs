// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Manual paired observation, never a timing assertion. The client and
//! hop do different work. Throughput belongs to the whole path.
use super::*;
use std::process::Stdio;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};

fn sampler() -> Command {
    let mut cmd = Command::new("python3");
    cmd.args(["-B", "tests/interop/measure.py"])
        .kill_on_drop(true);
    cmd
}

pub(super) async fn idle(net: Arc<dyn RouterNet>) {
    // Run the actual event loop before opening the benchmark link.
    // Empty directory, no accepted seed sources and no address requests.
    let empty = Arc::new(crate::acceptance::Empty::default());
    let mut router =
        crate::driver::Router::new(net, empty.clone(), empty, Budget::new(64).unwrap()).unwrap();
    let mut env = Lab;
    let mut active = router
        .start(&mut env, Limits::default(), false)
        .await
        .unwrap();
    let (_handle, requests) = active.addresses(1).unwrap();
    let (_stop, stopping) = watch::channel(false);
    let (status, _) = watch::channel(active.diagnostics(Owner::Router));
    let mut idle = sampler();
    let start = env.now();
    tokio::select! {
        biased;
        result = active.drive(&mut env, requests, vec![], stopping, &status) => {
            panic!("idle driver exited: {result:?}")
        }
        result = idle.status() => assert!(result.unwrap().success()),
    }
    eprintln!(
        "idle driver maintenance wakeups={} over {:.6} s",
        active.diagnostics(Owner::Router).maintenance_wakeups,
        start.elapsed().as_secs_f64()
    );
}

const MESSAGES: u32 = 1024;

async fn transfer(
    pool: &mut Pool,
    link: &mut Link,
    inbound: TunnelId,
    gateway: TunnelId,
    ids: std::ops::Range<u32>,
) {
    let mut env = Lab;
    let mut data = [0u8; 2804];
    data[..4].copy_from_slice(&2800u32.to_be_bytes());
    env.fill(&mut data[4..]);
    for id in ids {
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
    }
}

pub(super) async fn run(pool: &mut Pool, link: &mut Link, inbound: TunnelId, gateway: TunnelId) {
    transfer(pool, link, inbound, gateway, 984..1000).await;
    eprintln!("verified warmup");
    let mut monitor = sampler()
        .arg(MESSAGES.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut control = monitor.stdin.take().unwrap();
    control.write_all(b"+").await.unwrap();
    assert_eq!(
        monitor.stdout.as_mut().unwrap().read_u8().await.unwrap(),
        b'+'
    );
    let start = Lab.now();
    transfer(pool, link, inbound, gateway, 1000..1000 + MESSAGES).await;
    let seconds = start.elapsed().as_secs_f64();
    control.write_all(b"-").await.unwrap();
    assert!(monitor.wait().await.unwrap().success());
    eprintln!(
        "{MESSAGES} verified 2800-byte round trips in {seconds:.6} s, {:.1} payload KiB/s each way",
        f64::from(MESSAGES) * 2800.0 / 1024.0 / seconds
    );
}
