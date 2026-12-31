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
    tcp::tests::{LabRouter, torrent::multi},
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

async fn read_echo(
    rx: &mut (impl AsyncRead + Unpin),
    mut rest: &mut [u8],
    mut last: Instant,
) -> std::io::Result<std::time::Duration> {
    let mut gap = std::time::Duration::ZERO;
    while !rest.is_empty() {
        let n = rx.read(rest).await?;
        if n == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
        }
        let now = Instant::now();
        gap = gap.max(now - last);
        last = now;
        rest = &mut rest[n..];
    }
    Ok(gap)
}

async fn transfer(
    origin: Origin,
    endpoint: &str,
    count: usize,
    mut tx: impl AsyncWrite + Unpin,
    mut rx: impl AsyncRead + Unpin,
) {
    let mut data = payload();
    let mut echo = vec![0; WAVE];
    let mut latencies = Vec::with_capacity(count);
    let mut max_gap = std::time::Duration::ZERO;
    eprintln!("origin={origin} stream=ready warmup_waves={WARMUP} planned_waves={count}");
    let mut sampler = Helper::new("compare.py", origin.name());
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
            read_echo(&mut rx, &mut echo, sent).await
        }
        .await;
        if result.is_err() || echo != data {
            panic!(
                "origin={origin} verified_waves={} unverified_waves={} failure={:?}",
                latencies.len(),
                count - latencies.len(),
                result.err()
            );
        }
        if wave >= WARMUP {
            max_gap = max_gap.max(result.unwrap());
            latencies.push(sent.elapsed().as_secs_f64() * 1000.0);
            let verified = latencies.len();
            if verified.is_multiple_of(128) {
                eprintln!(
                    "origin={origin} verified_waves={verified}/{count} verified_payload_bytes={}",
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
        "origin={origin} peer={endpoint} shape=2x2 quantity=1 variance=0 warmup={WARMUP} \
         verified_payload_bytes={bytes} unverified_bytes=0 wave_bytes={WAVE} \
         elapsed_s={elapsed:.6} goodput_KiB_s={:.3} wave_rtt_ms_p50={:.3} \
         wave_rtt_ms_p95={:.3} wave_rtt_ms_p99={:.3} max_echo_gap_ms={:.3}",
        bytes as f64 / (1024.0 * elapsed),
        percentile(50),
        percentile(95),
        percentile(99),
        max_gap.as_secs_f64() * 1000.0
    );
}

/// The router a compared stream starts from, as `compare.py` names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Origin {
    I2pd,
    Java,
    Weaver,
}

impl Origin {
    const ALL: [Self; 3] = [Self::I2pd, Self::Java, Self::Weaver];

    fn name(self) -> &'static str {
        match self {
            Self::I2pd => "i2pd",
            Self::Java => "java",
            Self::Weaver => "weaver",
        }
    }

    fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|origin| origin.name() == name)
    }
}

impl std::fmt::Display for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(self.name())
    }
}

#[derive(Clone, Copy)]
enum Echo {
    Java,
    East,
    Matched,
    EastViaJava,
}

async fn receiver(endpoint: Echo) -> (Helper, String, DestHash) {
    let role = match endpoint {
        Echo::Java => "receiver",
        Echo::East | Echo::Matched => "east",
        Echo::EastViaJava => "transit",
    };
    let mut peer = Helper::new("compare.py", role);
    let mut remote = String::new();
    (&mut peer.rx)
        .take(2048)
        .read_line(&mut remote)
        .await
        .unwrap();
    let target = Destination::from_base64(remote.trim_end()).unwrap();
    let hash = *target.hash().as_bytes();
    let action = match endpoint {
        Echo::Java => "published",
        _ => "published-multi",
    };
    let mut published = Helper::new("lab.py", action);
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

async fn compare(
    handle: RouterHandle,
    count: usize,
    echo: Echo,
    mut status: tokio::sync::watch::Receiver<crate::driver::Diagnostics>,
) {
    let endpoint = match echo {
        Echo::EastViaJava => "east_via_java",
        Echo::Matched => "east_matched",
        Echo::East => "east",
        Echo::Java => "java",
    };
    let (mut peer, remote, hash) = receiver(echo).await;
    let waves = format!("{}\n", count + WARMUP);
    let mut origins = vec![Origin::I2pd, Origin::Weaver];
    if matches!(echo, Echo::East) {
        origins.insert(1, Origin::Java);
    }
    // Rotate the first sender between trials under changing host load.
    if let Ok(first) = std::env::var("WEAVER_I2P_COMPARE_FIRST") {
        let first = Origin::named(&first).expect("WEAVER_I2P_COMPARE_FIRST names an origin");
        let start = origins.iter().position(|&origin| origin == first).unwrap();
        origins.rotate_left(start);
    }
    for origin in origins {
        if origin == Origin::Weaver {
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
            let stream = address
                .connect_first(
                    hash,
                    0,
                    weaver_i2p_proto::session::Caller::SHARED,
                    weaver_i2p_proto::session::FirstBytes::NONE,
                )
                .await
                .unwrap()
                .stream;
            let (mut rx, mut tx) = tokio::io::split(stream);
            transfer(origin, endpoint, count, &mut tx, &mut rx).await;
            peer.ready().await;
            // Sample before the final address can wind down. The counter
            // includes connection setup and warmup for this one origin.
            status.borrow_and_update();
            status.changed().await.unwrap();
            eprintln!(
                "origin=weaver session_stream_resend_bytes={}",
                status.borrow().stream_resend_bytes
            );
            continue;
        }
        let action = if origin == Origin::Java {
            "java-origin"
        } else if matches!(echo, Echo::Matched) {
            "matched-origin"
        } else {
            "origin"
        };
        peer.tx.write_all(waves.as_bytes()).await.unwrap();
        peer.ready().await;
        let mut reference = Helper::new("compare.py", action);
        reference.tx.write_all(remote.as_bytes()).await.unwrap();
        reference.tx.write_all(waves.as_bytes()).await.unwrap();
        reference.ready().await;
        transfer(
            origin,
            endpoint,
            count,
            &mut reference.tx,
            &mut reference.rx,
        )
        .await;
        peer.ready().await;
        reference.end().await;
    }

    peer.tx.write_all(b"QUIT\n").await.unwrap();
    peer.end().await;
}

#[test]
#[ignore = "requires the isolated up-multi lab on network 77"]
fn private_origin_comparison() {
    run_comparison(Echo::Java);
}

#[test]
#[ignore = "stock up-multi lab, Java transit for a remote one-hop tunnel pair"]
fn private_transit_comparison() {
    run_comparison(Echo::EastViaJava);
}

#[test]
#[ignore = "compare all three origins against a fourth router on isolated network 77"]
fn private_all_origins() {
    run_comparison(Echo::East);
}

#[test]
#[ignore = "two common i2pd relays, separate echo destination on isolated network 77"]
fn private_matched_i2pd() {
    run_comparison(Echo::Matched);
}

fn run_comparison(echo: Echo) {
    assert_eq!(NETWORK, 77);
    let count = std::env::var("WEAVER_I2P_COMPARE_WAVES")
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(1024);
    assert!((1..=65536 - WARMUP).contains(&count));
    multi::observe_peers(
        None,
        crate::udp::fixture::Carrier::Sidecar,
        |router| {
            !matches!(echo, Echo::Matched) || matches!(router, LabRouter::West | LabRouter::North)
        },
        |handle, status| compare(handle, count, echo, status),
    );
}

#[test]
#[ignore = "three simultaneous streams over one tunnel pair in the stock up-multi lab"]
fn private_shared_tunnel() {
    stream_pool::<3, 8>(1, false);
}

#[test]
#[ignore = "one stream with three available tunnel pairs in the stock up-multi lab"]
fn private_single_stream_pool() {
    stream_pool::<1, 24>(3, false);
}

#[test]
#[ignore = "three streams, three local tunnel pairs, one stock remote pair on network 77"]
fn private_shared_pool() {
    stream_pool::<3, 8>(3, false);
}

#[test]
#[ignore = "stock remote bottleneck, pinned local relays on network 77"]
fn private_shared_remote_limit() {
    stream_pool::<3, 8>(1, true);
}

fn stream_pool<const STREAMS: usize, const WAVES: usize>(quantity: u8, pinned: bool) {
    use futures::future::join_all;

    assert_eq!(NETWORK, 77);
    multi::observe_peers(
        None,
        crate::udp::fixture::Carrier::Sidecar,
        |router| !pinned || matches!(router, LabRouter::West | LabRouter::North),
        |handle, mut status| async move {
            let (mut peer, _, target) = receiver(Echo::EastViaJava).await;
            let shape = Shape {
                quantity,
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
            let expected = usize::from(quantity) + 2;
            status
                .wait_for(|s| s.builds.inbound == expected && s.builds.outbound == expected)
                .await
                .unwrap();
            let prefix = if STREAMS == 3 { "SHARED " } else { "" };
            let command = format!("{prefix}{}\n", WAVES + WARMUP);
            peer.tx.write_all(command.as_bytes()).await.unwrap();
            let mut streams = Vec::with_capacity(STREAMS);
            for _ in 0..STREAMS {
                peer.ready().await;
                streams.push(
                    address
                        .connect_first(
                            target,
                            0,
                            weaver_i2p_proto::session::Caller::SHARED,
                            weaver_i2p_proto::session::FirstBytes::NONE,
                        )
                        .await
                        .unwrap()
                        .stream,
                );
            }
            let mut sampler = Helper::new("compare.py", "weaver");
            for (start, count) in [(0, WARMUP), (WARMUP, WAVES)] {
                if start > 0 {
                    sampler.tx.write_all(b"+").await.unwrap();
                    sampler.ready().await;
                }
                let began = Instant::now();
                let batch = join_all(streams.iter_mut().enumerate().map(|(i, stream)| {
                    let status = &status;
                    let mut frame = payload();
                    frame[4] = i as u8;
                    async move {
                        let mut echo = vec![0; WAVE];
                        let mut gap = std::time::Duration::ZERO;
                        for wave in start..start + count {
                            frame[..4].copy_from_slice(&(wave as u32).to_be_bytes());
                            let sent = Instant::now();
                            let result = async {
                                stream.write_all(&frame).await?;
                                stream.flush().await?;
                                read_echo(stream, &mut echo, sent).await
                            }
                            .await;
                            gap = gap.max(result.unwrap_or_else(|err| {
                                panic!(
                                    "stream={i} wave={wave} error={:?} sampled_resend_bytes={}",
                                    err.kind(),
                                    status.borrow().stream_resend_bytes
                                )
                            }));
                            assert!(echo == frame, "shared echo mismatch");
                            eprintln!("stream={i} verified_waves={} max_gap_s={:.3} sampled_resend_bytes={}",
                                wave + 1, gap.as_secs_f64(), status.borrow().stream_resend_bytes);
                        }
                        (began.elapsed().as_secs_f64(), gap.as_secs_f64())
                    }
                }));
                let results = tokio::select! {
                    result = batch => result,
                    _ = peer.rx.read_u8() => panic!(
                        "receiver ended before final acknowledgment, sampled_resend_bytes={}",
                        status.borrow().stream_resend_bytes
                    ),
                };
                if start > 0 {
                    let elapsed = began.elapsed().as_secs_f64();
                    let bytes = WAVES * WAVE * STREAMS;
                    sampler.tx.write_u64(bytes as u64).await.unwrap();
                    eprintln!(
                        "shared streams={STREAMS} quantity={quantity} verified_bytes={bytes} goodput_KiB_s={:.3} per_stream_elapsed_gap_s={results:?}",
                        bytes as f64 / (1024.0 * elapsed)
                    );
                }
            }
            sampler.end().await;
            for mut stream in streams {
                stream.write_all(b"+").await.unwrap();
                stream.flush().await.unwrap();
            }
            peer.ready().await;
            peer.tx.write_all(b"QUIT\n").await.unwrap();
            peer.end().await;
            status.borrow_and_update();
            status.changed().await.unwrap();
            eprintln!(
                "shared session_stream_resend_bytes={}",
                status.borrow().stream_resend_bytes
            );
        },
    );
}

#[test]
#[ignore = "sustained default tunnels through two pool replacements in the isolated up-load lab"]
fn private_default_renewal() {
    assert_eq!(NETWORK, 77);
    multi::observe_driver(
        None,
        crate::udp::fixture::Carrier::Sidecar,
        |handle, mut status| async move {
            let (mut peer, _, target) = receiver(Echo::Java).await;
            let address = handle.open_address(Options::default()).await.unwrap();
            let full =
                |b: &crate::tunnels::Snapshot| b.inbound == 5 && b.outbound == 5 && b.pending == 0;
            let start = status.wait_for(|s| full(&s.builds)).await.unwrap().builds;
            peer.tx.write_all(b"RENEW\n").await.unwrap();
            peer.ready().await;
            let mut stream = address
                .connect_first(
                    target,
                    0,
                    weaver_i2p_proto::session::Caller::SHARED,
                    weaver_i2p_proto::session::FirstBytes::NONE,
                )
                .await
                .unwrap()
                .stream;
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
