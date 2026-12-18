// SPDX-License-Identifier: GPL-3.0-or-later
//! Compare two WebRTC streams in a disposable, offline ARM64 Android emulator.
//! Run ./pair download, ./pair upload and ./pair idle beside ./lt_stream.
//! Direction refers to Weaver. Both processes share one loopback transfer.
//! This excludes BitTorrent and disk I/O. Sample CPU separately with getrusage.
//! For throughput take three runs in each direction, alternating which goes
//! first. Divide CPU seconds by 1/16 GiB and take the median for each endpoint.
//!
//! Cross-compile usage.c with the NDK for both binaries. Link this file with
//! rustc --edition 2024 --target aarch64-linux-android -C opt-level=3 -C lto=thin
//! -C panic=abort -C linker=<NDK clang> -C link-arg=usage.o --extern
//! weaver_webrtc=<rlib> and -L dependency=<dir> for each host and target
//! dependency directory from a locked release build of weaver-webrtc.
//! Use a kernel exposing nr_wakeups in /proc/self/task/*/sched for idle.
use std::{
    io::{Read, Write},
    net::{Ipv4Addr, UdpSocket},
    process::{Command, Stdio},
    time::{Instant, SystemTime},
};
use weaver_webrtc::{
    connection::{Connection, Setup, State},
    dtls::Identity,
    ice::SentOffer,
    sdp::{Allowed, Description},
};
unsafe extern "C" {
    fn begin_sample(idle: i32);
    fn end_sample(client: i32);
}
fn random<const N: usize>() -> [u8; N] {
    let mut b = [0; N];
    std::fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut b)
        .unwrap();
    b
}
fn main() {
    let mode = std::env::args().nth(1).unwrap();
    assert!(matches!(mode.as_str(), "upload" | "download" | "idle"));
    eprintln!("mode={mode}");
    let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    // Only the SDP model sees these synthetic addresses. The connected
    // socket sends to a fixed IPv4 loopback address in both directions.
    let local = Allowed::check(
        ([11, 0, 0, 1], udp.local_addr().unwrap().port()).into(),
        |_| true,
    )
    .unwrap();
    let id = Identity::generate(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64,
    )
    .unwrap();
    let ours = Description::local(random(), id.fingerprint(), None, &[local]);
    let mut peer = Command::new("./lt_stream")
        .arg(&mode)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let pipe = peer.stdin.as_mut().unwrap();
    let s = ours.encode().replace("11.0.0.1", "127.0.0.1");
    pipe.write_all(&(s.len() as u32).to_le_bytes()).unwrap();
    pipe.write_all(s.as_bytes()).unwrap();
    let mut len = [0; 4];
    let input = peer.stdout.as_mut().unwrap();
    input.read_exact(&mut len).unwrap();
    let len = u32::from_le_bytes(len) as usize;
    assert!(len < 65536);
    let mut buf = vec![0; len];
    input.read_exact(&mut buf).unwrap();
    let raw = String::from_utf8(buf)
        .unwrap()
        .replace("127.0.0.1", "11.0.0.2");
    let remote = Description::parse(&raw, true).unwrap();
    assert_eq!(remote.candidates.len(), 1);
    let addr = remote.candidates[0].address;
    assert_eq!(addr.ip(), Ipv4Addr::new(11, 0, 0, 2));
    let other = Allowed::check(addr, |a| a == addr).unwrap();
    udp.connect((Ipv4Addr::LOCALHOST, addr.port())).unwrap();
    let mut conn = Connection::offered(
        SentOffer::new(ours),
        remote,
        Setup {
            identity: &id,
            entropy: random(),
            now: Instant::now(),
            budget: Default::default(),
        },
        |a| a == addr,
    )
    .unwrap();
    const TOTAL: usize = 64 << 20;
    let mut block = (0..16384).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let mut opened = false;
    let mut ready = false;
    let mut started = false;
    let mut idle_done = false;
    let mut transferred = 0usize;
    let mut idle_records = 0;
    let mut responses = std::collections::HashSet::<[u8; 12]>::new();
    let mut packet = Vec::new();
    let mut recv = [0; 2048];
    'main: loop {
        let now = Instant::now();
        conn.timeout(now);
        if let State::Closed(r) = conn.state() {
            panic!("{r:?} at {transferred}");
        }
        if !opened && conn.state() == State::Open {
            opened = true;
            conn.admitted();
        }
        while let Some(data) = conn.read() {
            if !ready {
                assert_eq!(data.as_ref(), b"R");
                ready = true;
                continue;
            }
            if mode == "download" && transferred < TOTAL {
                let mut bytes = &data[..];
                while !bytes.is_empty() {
                    let index = (transferred / block.len()) as u32;
                    block[..4].copy_from_slice(&index.to_le_bytes());
                    let offset = transferred % block.len();
                    let n = bytes.len().min(block.len() - offset);
                    assert_eq!(&bytes[..n], &block[offset..offset + n]);
                    transferred += n;
                    bytes = &bytes[n..];
                }
                if transferred == TOTAL {
                    assert!(conn.write((&b"D"[..]).into()).is_none());
                }
            } else {
                assert_eq!(data.as_ref(), b"A");
                assert!(if mode == "idle" {
                    idle_done
                } else {
                    transferred == TOTAL
                });
                if !idle_done {
                    unsafe {
                        end_sample(0);
                    }
                }
                break 'main;
            }
        }
        // Mark the sample boundaries via the pipe to keep signalling out
        // of the idle data channel. Discard setup through the first reply.
        if ready && !started && (mode != "idle" || responses.len() == 1) {
            started = true;
            unsafe {
                begin_sample(i32::from(mode == "idle"));
            }
            pipe.write_all(b"S").unwrap();
        }
        if started && mode == "upload" {
            while transferred < TOTAL {
                let index = (transferred / block.len()) as u32;
                block[..4].copy_from_slice(&index.to_le_bytes());
                let end = block.len() - (transferred % block.len());
                let pending = conn.write(block[block.len() - end..].to_vec().into());
                transferred += end - pending.as_ref().map_or(0, |x| x.len());
                if pending.is_some() {
                    break;
                }
            }
        }
        if started && mode == "idle" && responses.len() == 5 && !idle_done {
            unsafe {
                end_sample(0);
            }
            idle_done = true;
            pipe.write_all(b"I").unwrap();
        }
        while let Some(to) = conn
            .check(&mut packet, now)
            .or_else(|| conn.transmit(&mut packet, now))
        {
            assert_eq!(to, other);
            udp.send(&packet).unwrap();
        }
        if let Some(due) = conn.deadline() {
            let remaining = due.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                continue;
            }
            udp.set_read_timeout(Some(remaining)).unwrap();
        } else {
            udp.set_read_timeout(None).unwrap();
        }
        match udp.recv(&mut recv) {
            Ok(n) => {
                if ready
                    && mode == "idle"
                    && !idle_done
                    && n >= 20
                    && recv[..2] == [1, 1]
                    && recv[4..8] == [33, 18, 164, 66]
                {
                    responses.insert(recv[8..20].try_into().unwrap());
                }
                if mode == "idle" && started && !idle_done {
                    // Encrypted records may also carry SCTP control chunks.
                    idle_records += usize::from(recv[0] == 23);
                }
                conn.receive(&mut recv[..n], other, Instant::now());
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(e) => panic!("{e}"),
        }
    }
    drop(peer.stdin.take());
    assert!(peer.wait().unwrap().success());
    eprintln!(
        "verified {transferred} bytes, {} responses, {idle_records} incoming idle DTLS data records, dropped {} resends {}",
        responses.len(),
        conn.counters().dropped_packets,
        conn.counters().retransmissions
    );
}
