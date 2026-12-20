// SPDX-License-Identifier: GPL-3.0-or-later
//! One external channel at a time, via e2e/webtorrent/peer.py --chromium --echo.
//! The adapter carries the signalling and datagrams over stdio. No sockets here.
use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use std::{
    io::{Read, Write},
    sync::mpsc::{self, RecvTimeoutError},
    time::{Instant, SystemTime},
};
use weaver_webrtc::{
    connection::{Connection, Setup, State},
    dtls::Identity,
    ice::SentOffer,
    sdp::{Allowed, Description},
};

fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    SystemRandom::new().fill(&mut bytes).unwrap();
    bytes
}

fn send(frame: &[u8]) {
    let mut out = std::io::stdout().lock();
    out.write_all(&u32::try_from(frame.len()).unwrap().to_be_bytes())
        .unwrap();
    out.write_all(frame).unwrap();
    out.flush().unwrap();
}

fn signal(sdp: &Description) {
    send(sdp.encode().replace("11.0.0.1", "127.0.0.1").as_bytes());
}

fn byte(offset: usize) -> u8 {
    let n = (offset as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (n ^ (n >> 13) ^ (n >> 48)) as u8
}

#[test]
#[ignore = "paired external echo adapter required on stdin and stdout"]
fn offline_echo() {
    const TOTAL: usize = 1 << 30;
    const BLOCK: usize = 16384;
    let offer = std::env::var("RTC_OFFER").unwrap() == "1";
    let (tx, rx) = mpsc::sync_channel(128);
    std::thread::spawn(move || {
        let mut input = std::io::stdin().lock();
        let mut len = [0u8; 4];
        while input.read_exact(&mut len).is_ok() {
            let len = u32::from_be_bytes(len) as usize;
            if !(1..=65536).contains(&len) {
                break;
            }
            let mut body = vec![0; len];
            if input.read_exact(&mut body).is_err() || tx.send(body).is_err() {
                break;
            }
        }
    });
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    let identity = Identity::generate(now.as_secs() as i64).unwrap();
    let local = Allowed::check(([11, 0, 0, 1], 6881).into(), |_| true).unwrap();
    let ours = Description::local(random(), identity.fingerprint(), None, &[local]);
    println!("READY");
    send(format!("{{\"echo\":true,\"offer\":{offer}}}").as_bytes());
    if offer {
        signal(&ours);
    }
    let raw = String::from_utf8(rx.recv().unwrap())
        .unwrap()
        .replace("127.0.0.1", "11.0.0.2");
    let remote = Description::parse(&raw, offer).unwrap();
    assert_eq!(remote.candidates.len(), 1);
    let addr = remote.candidates[0].address;
    let other = Allowed::check(addr, |a| a.ip() == std::net::Ipv4Addr::new(11, 0, 0, 2)).unwrap();
    let setup = Setup {
        identity: &identity,
        entropy: random(),
        now: Instant::now(),
        budget: Default::default(),
    };
    let mut channel = if offer {
        Connection::offered(SentOffer::new(ours), remote, setup, |a| a == addr).unwrap()
    } else {
        let (conn, answer) = Connection::answer(remote, &[local], setup, |a| a == addr).unwrap();
        signal(&answer);
        conn
    };
    let (mut sent, mut received, mut pending) = (0, 0, None);
    let mut open = false;
    let mut packet = Vec::with_capacity(1500);
    while received < TOTAL {
        let now = Instant::now();
        channel.timeout(now);
        match channel.state() {
            State::Open => {
                if !open {
                    channel.admitted();
                    open = true;
                }
                while sent < TOTAL && sent - received < 4 * BLOCK {
                    let end = (sent / BLOCK + 1) * BLOCK;
                    let data = pending
                        .take()
                        .unwrap_or_else(|| (sent..end).map(byte).collect::<Vec<_>>().into());
                    pending = channel.write(data);
                    sent = end - pending.as_ref().map_or(0, |b| b.len());
                    if pending.is_some() {
                        break;
                    }
                }
            }
            State::Closed(reason) => panic!("closed at {received} bytes: {reason:?}"),
            _ => {}
        }
        while let Some(to) = channel
            .check(&mut packet, now)
            .or_else(|| channel.transmit(&mut packet, now))
        {
            assert_eq!(to, other);
            send(&packet);
        }
        // Wake on either a datagram or the protocol's own next timer.
        let mut data = match channel.deadline() {
            Some(at) => match rx.recv_timeout(at.saturating_duration_since(Instant::now())) {
                Ok(data) => data,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => panic!("adapter exited"),
            },
            None => rx.recv().unwrap(),
        };
        assert!(data.len() <= 1500 && data != b"CLOSED");
        channel.receive(&mut data, other, Instant::now());
        while let Some(bytes) = channel.read() {
            assert!(received + bytes.len() <= sent);
            for value in bytes {
                assert_eq!(value, byte(received), "echo mismatch at {received}");
                received += 1;
            }
        }
    }
    assert_eq!(sent, TOTAL);
    send(b"VERIFIED");
    while rx.recv().unwrap() != b"VERIFIED" {}
}
