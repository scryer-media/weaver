// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Origin comparison on network 77. The peer, payload, outstanding bytes,
//! tunnel settings and application rate limit are common to both trials.
//! Hop selection, physical transport and host versus guest placement can
//! differ. The host sample includes the Rust client, the guest sample does
//! not. Report observations separately, never a relative speed estimate.

use crate::{
    DestHash, NETWORK,
    address::{Options, RouterHandle, Shape},
    tcp::tests::torrent::multi,
};
use aws_lc_rs::digest::{SHA256, digest};
use std::{path::Path, process::Stdio, time::Instant};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
};
use weaver_tunnel::i2p::Destination;

const FRAME: usize = 8192;
const WAVE: usize = 4 * FRAME;
const WARMUP: usize = 4;

struct Helper {
    child: Child,
    tx: ChildStdin,
    rx: BufReader<ChildStdout>,
}

impl Helper {
    fn new(script: &str, role: &str) -> Self {
        let mut child = Command::new("python3")
            .current_dir(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .ancestors()
                    .find(|dir| dir.ends_with("weaver-i2p-router"))
                    .unwrap()
                    .join("tests/interop"),
            )
            .args(["-B", script, role])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self {
            tx: child.stdin.take().unwrap(),
            rx: BufReader::new(child.stdout.take().unwrap()),
            child,
        }
    }

    async fn ready(&mut self) {
        assert_eq!(self.rx.read_u8().await.unwrap(), b'+');
    }

    async fn end(mut self) {
        drop(self.tx);
        assert!(self.child.wait().await.unwrap().success());
    }
}

fn payload() -> Vec<u8> {
    let mut data = vec![0; WAVE];
    for (i, chunk) in data.as_chunks_mut::<32>().0.iter_mut().enumerate() {
        chunk.copy_from_slice(digest(&SHA256, &(i as u32).to_be_bytes()).as_ref());
    }
    data
}

async fn transfer(
    role: &str,
    count: usize,
    mut tx: impl AsyncWrite + Unpin,
    mut rx: impl AsyncRead + Unpin,
) {
    let mut data = payload();
    let mut echo = vec![0; WAVE];
    let mut latencies = Vec::with_capacity(count);
    eprintln!("origin={role} stream=ready warmup_waves={WARMUP} planned_waves={count}");
    let mut sampler = Helper::new("compare.py", role);
    // Complete the warmup before opening the measurement interval.
    let mut start = Instant::now();
    for wave in 0..count + WARMUP {
        if wave == WARMUP {
            sampler.tx.write_all(b"+").await.unwrap();
            sampler.ready().await;
            start = Instant::now();
        }
        for (index, frame) in data.as_chunks_mut::<FRAME>().0.iter_mut().enumerate() {
            frame[..4].copy_from_slice(&((wave * 4 + index) as u32).to_be_bytes());
        }
        let sent = Instant::now();
        let result = async {
            tx.write_all(&data).await?;
            tx.flush().await?;
            rx.read_exact(&mut echo).await
        }
        .await;
        if result.is_err() || echo != data {
            panic!(
                "origin={role} verified_waves={} unverified_waves={} failure={:?}",
                latencies.len(),
                count - latencies.len(),
                result.err()
            );
        }
        if wave >= WARMUP {
            latencies.push(sent.elapsed().as_secs_f64() * 1000.0);
            let verified = latencies.len();
            if verified.is_multiple_of(128) {
                eprintln!(
                    "origin={role} verified_waves={verified}/{count} verified_payload_bytes={}",
                    verified * WAVE
                );
            }
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    let bytes = (count * WAVE) as u64;
    sampler.tx.write_u64(bytes).await.unwrap();
    sampler.end().await;
    tx.write_all(b"+").await.unwrap();
    tx.flush().await.unwrap();
    latencies.sort_unstable_by(f64::total_cmp);
    let percentile = |p: usize| latencies[(count * p).div_ceil(100) - 1];
    eprintln!(
        "origin={role} peer=java shape=2x2 quantity=1 variance=0 warmup={WARMUP} \
         verified_payload_bytes={bytes} unverified_bytes=0 wave_bytes={WAVE} \
         elapsed_s={elapsed:.6} goodput_KiB_s={:.3} wave_rtt_ms_p50={:.3} \
         wave_rtt_ms_p95={:.3} wave_rtt_ms_p99={:.3}",
        bytes as f64 / (1024.0 * elapsed),
        percentile(50),
        percentile(95),
        percentile(99)
    );
}

async fn receiver() -> (Helper, String, DestHash) {
    let mut peer = Helper::new("compare.py", "receiver");
    let mut remote = String::new();
    (&mut peer.rx)
        .take(2048)
        .read_line(&mut remote)
        .await
        .unwrap();
    let target = Destination::from_base64(remote.trim_end()).unwrap();
    let hash = target.hash().0;
    let mut published = Helper::new("lab.py", "published");
    published
        .tx
        .write_all(
            data_encoding::BASE32_NOPAD
                .encode(&hash)
                .to_ascii_lowercase()
                .as_bytes(),
        )
        .await
        .unwrap();
    published.end().await;
    (peer, remote, DestHash::new(hash))
}

async fn compare(handle: RouterHandle, count: usize) {
    let (mut peer, remote, hash) = receiver().await;
    let waves = format!("{}\n", count + WARMUP);
    peer.tx.write_all(waves.as_bytes()).await.unwrap();
    peer.ready().await;
    let mut reference = Helper::new("compare.py", "origin");
    reference.tx.write_all(remote.as_bytes()).await.unwrap();
    reference.tx.write_all(waves.as_bytes()).await.unwrap();
    reference.ready().await;
    transfer("i2pd", count, &mut reference.tx, &mut reference.rx).await;
    peer.ready().await;
    reference.end().await;

    let shape = Shape {
        quantity: 1,
        length: 2,
        variance: 0,
    };
    let address = handle
        .open_address(Options {
            inbound: shape,
            outbound: shape,
        })
        .await
        .unwrap();
    peer.tx.write_all(waves.as_bytes()).await.unwrap();
    peer.ready().await;
    let stream = address.connect_hash(hash, 0).await.unwrap();
    let (mut rx, mut tx) = tokio::io::split(stream);
    transfer("weaver", count, &mut tx, &mut rx).await;
    peer.ready().await;
    peer.tx.write_all(b"QUIT\n").await.unwrap();
    peer.end().await;
}

#[test]
#[ignore = "requires the isolated up-multi lab on network 77"]
fn private_origin_comparison() {
    assert_eq!(NETWORK, 77);
    let count = std::env::var("WEAVER_I2P_COMPARE_WAVES")
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(1024);
    assert!((1..=65536 - WARMUP).contains(&count));
    multi::with_driver(None, |handle| compare(handle, count));
}

#[test]
#[ignore = "sustained default tunnels through two pool replacements in the isolated up-load lab"]
fn private_default_renewal() {
    assert_eq!(NETWORK, 77);
    multi::observe_driver(
        None,
        crate::udp::fixture::Carrier::Sidecar,
        |handle, mut status| async move {
            let (mut peer, _, target) = receiver().await;
            let address = handle.open_address(Options::default()).await.unwrap();
            let full =
                |b: &crate::tunnels::Snapshot| b.inbound == 5 && b.outbound == 5 && b.pending == 0;
            let start = status.wait_for(|s| full(&s.builds)).await.unwrap().builds;
            peer.tx.write_all(b"RENEW\n").await.unwrap();
            peer.ready().await;
            let mut stream = address.connect_hash(target, 0).await.unwrap();
            let mut data = payload();
            let mut echo = vec![0; WAVE];
            let began = Instant::now();
            let mut after = 0;
            let mut draining = false;
            let mut renewed = 0;
            for wave in 1..=65536u32 {
                // First octet is zero. The peer recognizes '+' only between waves.
                data[..4].copy_from_slice(&wave.to_be_bytes());
                // The peer sends no control byte until we acknowledge the last
                // echo. Watch its pipe while the stream can still be waiting.
                let result = tokio::select! {
                    biased;
                    early = peer.rx.read_u8() => Err(if early.is_err() {
                        "peer_closed"
                    } else {
                        "unexpected_peer_signal"
                    }),
                    io = async {
                        stream.write_all(&data).await.map_err(|_| "write")?;
                        stream.flush().await.map_err(|_| "flush")?;
                        stream.read_exact(&mut echo).await.map_err(|_| "read")?;
                        (echo == data).then_some(()).ok_or("corrupt_echo")
                    } => io,
                };
                let now = status.borrow().builds;
                let replacements = now.success - start.success;
                if let Err(failure) = result {
                    panic!(
                        "default failure={failure} wave={wave} verified_waves={} verified_bytes={} \
                         replacements={replacements} rejected={} expired={} elapsed_s={:.3}",
                        wave - 1,
                        u64::from(wave - 1) * WAVE as u64,
                        now.rejected,
                        now.timeout,
                        began.elapsed().as_secs_f64()
                    );
                }
                // Count a renewal only after the old receive-only leases
                // have expired. A successful build alone proves no delivery.
                draining |= now.inbound > start.inbound;
                if draining && full(&now) && replacements >= (renewed + 1) * 10 {
                    renewed += 1;
                    draining = false;
                }
                if full(&now) && renewed >= 2 {
                    after += 1;
                } else {
                    after = 0;
                }
                if wave.is_multiple_of(256) || after == 4 {
                    eprintln!(
                        "default verified_waves={wave} replacements={replacements} renewed={renewed} rejected={} expired={} elapsed_s={:.3}",
                        now.rejected,
                        now.timeout,
                        began.elapsed().as_secs_f64()
                    );
                }
                if after == 4 {
                    break;
                }
            }
            assert_eq!(after, 4);
            stream.write_all(b"+").await.unwrap();
            stream.flush().await.unwrap();
            peer.ready().await;
            peer.tx.write_all(b"QUIT\n").await.unwrap();
            peer.end().await;
        },
    );
}
