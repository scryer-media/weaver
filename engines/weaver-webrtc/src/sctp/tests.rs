// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Applicable protocol rules and the packet-level checks that exercise them.
//!
//! | RFC | Requirement | Test |
//! |-----|-------------|------|
//! | 9260 §§3, 6.8 | ports, tag, lengths, padding, CRC32C | pion_init_and_checksum |
//! | 9260 §5 | simultaneous INIT, opaque cookies, retries | crossed_starts_and_cookies |
//! | 9260 §§6-8 | TSN wrap, SACK gaps, duplicate removal, T3 | loss_and_reordering, retransmit_and_backoff |
//! | 9260 §6.2 | window exhaustion, partial delivery | larger_than_window, tiny_pieces |
//! | 9260 §7 | initial burst and reduction after loss | retransmit_and_backoff |
//! | 9260 §7.2.1 | growth only while the window is full | slow_start_doubles_each_round_trip, an_unfilled_window_does_not_grow |
//! | 9260 §7.2.2 | one packet per window | avoidance_adds_one_packet_each_round_trip |
//! | 9260 §7.2.4 | a loss is decided once per send pass | a_gap_filled_later_in_the_same_batch_is_not_a_loss, a_gap_that_outlives_its_batch_is_one_loss |
//! | 9260 §§3, 8 | heartbeat, unknown action bits, ABORT | controls_and_limits |
//! | 9260 §9 | ordered shutdown, timer guard | reset_then_shutdown |
//! | 8261 | one DTLS association, no address negotiation | pion_init_and_checksum |
//! | 9653 | only negotiated zero, mandatory INIT and COOKIE ECHO CRC | crossed_starts_and_cookies |
//! | 6525 | sequence, last TSN, response, deferred reset | reset_then_shutdown, deferred_peer_reset |
//! | 3758 | FORWARD TSN preserves reliable bytes | refused_channels, forward_preserves_received_data |
//! | 9260 §6 | reneged SACK gaps count against the window | withdrawn_last_gap |
//! | 8831 §§6.2-6.7 | binary PPID, nonempty DATA, ordered only | binary_and_text, refused_channels |
//! | 8832 §§5-6 | OPEN first, DTLS parity, ACK, reliable type | crossed_starts_and_cookies, refused_channels |
//! | 8832 §§5-6 | OPEN lengths, UTF-8, channel type, parity | fragmented_open |
//! | 8841 §6 | respect peer message limit | peer_message_limit |
//!
//! Multihoming, independent path liveness, SCTP-AUTH and address changes
//! do not apply to the DTLS encapsulation. Multiple simultaneous channels,
//! interleaving and sending abandoned messages are outside this subset.

use super::*;

fn config(offerer: bool, client: bool) -> Config {
    let mut entropy = [if offerer { 0x36 } else { 0x79 }; 24];
    entropy[4..8].copy_from_slice(&(u32::MAX - 3).to_be_bytes());
    Config {
        offerer,
        dtls_client: client,
        local_port: 5000,
        remote_port: 5000,
        max_message_size: 0,
        entropy,
    }
}

fn packet(a: &mut Association, now: Instant) -> Vec<u8> {
    let mut out = [0; MTU];
    let n = a.transmit(&mut out, now).expect("a packet is due");
    out[..n].to_vec()
}

fn transfer(a: &mut Association, b: &mut Association, now: Instant) -> Vec<u8> {
    let mut p = packet(a, now);
    b.receive(&mut p, now);
    p
}

#[test]
fn firefox_binary_before_channel_ack_waits_for_confirmation() {
    let now = Instant::now();
    let greeting = Data {
        sid: 1,
        ssn: 0,
        tsn: Tsn(1),
        ppid: 53,
        flags: BEGIN | END,
        bytes: &[19; 68],
    };
    for ack in [channel::ACK, &[2, 1]] {
        let mut a = Association::new(config(true, false), now).unwrap();
        a.establish().unwrap();
        let window = a.rx.advertise();
        let mut expected = Vec::new();
        // Firefox's ondatachannel handler sent the handshake, bitfield
        // and unchoke before the browser sent its ordered DCEP ACK.
        for (ssn, bytes) in [(0, greeting.bytes), (1, &[5; 8]), (2, &[1; 5])] {
            a.data(
                Data {
                    ssn,
                    tsn: Tsn(u32::from(ssn) + 1),
                    bytes,
                    ..greeting
                },
                now,
            )
            .unwrap();
            expected.extend_from_slice(bytes);
            assert_eq!(a.state(), State::Opening);
            assert_eq!(a.rx.advertise(), window - expected.len());
            assert!(a.read().is_none());
        }
        let result = a.data(
            Data {
                ssn: 3,
                tsn: Tsn(4),
                ppid: 50,
                bytes: ack,
                ..greeting
            },
            now,
        );
        if ack == channel::ACK {
            result.unwrap();
            assert_eq!(a.state(), State::Open);
            assert_eq!(a.read().unwrap().as_ref(), expected);
        } else {
            assert_eq!(result, Err(Reason::Channel));
        }
        assert!(a.read().is_none());
    }
}

#[test]
fn pion_padded_channel_ack() {
    for (bytes, accepted) in [
        (b"\x02\0\0\0".as_slice(), true),
        (b"\x02\0\0\x01", false),
        (b"\x02\0", false),
        (b"\x02", true),
    ] {
        let mut channel = channel::Channel::new(true, true);
        let result = channel.receive(Data {
            sid: 0,
            ssn: 0,
            tsn: Tsn(1),
            ppid: 50,
            flags: BEGIN | END,
            bytes,
        });
        assert_eq!(matches!(result, Ok(Action::Opened)), accepted);
    }
}

fn pair(now: Instant, client: bool) -> (Association, Association) {
    let mut a = Association::new(config(true, client), now).unwrap();
    let mut b = Association::new(config(false, !client), now).unwrap();
    let mut first = packet(&mut a, now);
    assert_eq!(first[12], INIT);
    assert_ne!(u32_at(&first, 8), 0);
    b.receive(&mut first, now);
    assert_eq!(transfer(&mut b, &mut a, now)[12], INIT);
    for kind in [INIT_ACK, COOKIE_ECHO, COOKIE_ACK, DATA, SACK] {
        let mut left = packet(&mut a, now);
        if kind == DATA {
            b.receive(&mut left, now);
            assert_eq!(left[12], DATA);
            assert_eq!(u16_at(&left, 20), u16::from(!client));
            assert_eq!(u32_at(&left, 24), 50);
            assert_eq!(left[28], 3);
            assert_eq!(transfer(&mut b, &mut a, now)[12], SACK);
            let right = transfer(&mut b, &mut a, now);
            assert_eq!(right[28], 2);
            assert_eq!(right[12], DATA);
            continue;
        }
        assert_eq!(left[12], kind);
        if kind == SACK {
            b.receive(&mut left, now);
            break;
        }
        if kind == COOKIE_ECHO {
            assert_ne!(u32_at(&left, 8), 0);
        } else {
            assert_eq!(u32_at(&left, 8), 0);
        }
        assert_eq!(transfer(&mut b, &mut a, now)[12], kind);
        b.receive(&mut left, now);
    }
    for peer in [&a, &b] {
        assert_eq!(peer.state(), State::Open);
        assert_eq!(peer.deadline(), None);
    }
    (a, b)
}

#[test]
fn generated_binary_messages_preserve_bytes_across_packet_boundaries() {
    let now = Instant::now();
    for client in [true, false] {
        for limit in [1, MTU - 28, MTU, 2 * (MTU - 28)] {
            for len in limit..limit + 4 {
                let (mut a, mut b) = pair(now, client);
                let payload: Vec<_> = (0..len).map(|i| (i % 251) as u8).collect();
                assert!(a.write(Bytes::copy_from_slice(&payload)).is_none());
                let mut buf = [0; MTU];
                while let Some(n) = a.transmit(&mut buf, now) {
                    b.receive(&mut buf[..n], now);
                }
                let received: Vec<u8> = std::iter::from_fn(|| b.read()).flatten().collect();
                assert_eq!(received, payload);
            }
        }
    }
}

#[test]
fn asymmetric_stream_counts() {
    let now = Instant::now();
    for (sends, receives) in [(3, 7), (7, 3), (2048, 4096)] {
        let mut a = Association::new(config(true, true), now).unwrap();
        let mut b = Association::new(config(false, false), now).unwrap();
        let mut init = packet(&mut a, now);
        put16(&mut init, 24, sends);
        put16(&mut init, 26, receives);
        let body = init.len() - 16;
        a.header.finish(&mut init, INIT, 0, body);
        b.receive(&mut init, now);
        assert_eq!(packet(&mut b, now)[12], INIT);
        let ack = packet(&mut b, now);
        assert_eq!(ack[12], INIT_ACK);
        assert_eq!(u16_at(&ack, 24), receives.min(1024));
        assert_eq!(u16_at(&ack, 26), 1024);
        // A bidirectional channel needs an identifier valid in both directions.
        assert_eq!(b.streams, sends.min(receives).min(1024));
    }
}

#[test]
fn stale_cookie_error_applies_only_while_awaiting_ack() {
    let now = Instant::now();
    let mut a = Association::new(config(true, true), now).unwrap();
    let mut b = Association::new(config(false, false), now).unwrap();
    assert_eq!(transfer(&mut a, &mut b, now)[12], INIT);
    assert_eq!(packet(&mut b, now)[12], INIT);
    assert_eq!(transfer(&mut b, &mut a, now)[12], INIT_ACK);
    b.error(3, &50u32.to_be_bytes());
    assert_eq!(transfer(&mut b, &mut a, now)[12], ERROR);
    assert_eq!(packet(&mut a, now)[12], COOKIE_ECHO);
    b.error(3, &[]);
    transfer(&mut b, &mut a, now);
    assert_eq!(a.state(), State::Opening);
    b.error(3, &50u32.to_be_bytes());
    transfer(&mut b, &mut a, now);
    assert_eq!(a.state(), State::Closed(Reason::Timeout));
    assert!(a.deadline().is_none());

    let (mut a, mut b) = pair(now, true);
    b.error(3, &50u32.to_be_bytes());
    assert_eq!(transfer(&mut b, &mut a, now)[12], ERROR);
    assert_eq!(a.state(), State::Open);
}

#[test]
fn cookie_echo_cannot_beat_a_due_setup_timer() {
    let now = Instant::now();
    let mut a = Association::new(config(true, true), now).unwrap();
    let mut b = Association::new(config(false, false), now).unwrap();
    transfer(&mut a, &mut b, now);
    assert_eq!(packet(&mut b, now)[12], INIT);
    assert_eq!(transfer(&mut b, &mut a, now)[12], INIT_ACK);
    let mut echo = packet(&mut a, now);
    assert_eq!(echo[12], COOKIE_ECHO);
    let expired = now + Duration::from_secs(30);
    b.receive(&mut echo, expired);
    assert!(!b.established);
    assert_eq!(packet(&mut b, expired)[12], ABORT);
}

#[test]
fn setup_expiry_rejects_late_cookie_echo() {
    let now = Instant::now();
    let mut a = Association::new(config(true, true), now).unwrap();
    let mut b = Association::new(config(false, false), now).unwrap();
    assert_eq!(transfer(&mut a, &mut b, now)[12], INIT);
    assert_eq!(packet(&mut b, now)[12], INIT);
    assert_eq!(transfer(&mut b, &mut a, now)[12], INIT_ACK);
    let mut echo = packet(&mut a, now);
    assert_eq!(echo[12], COOKIE_ECHO);
    let expired = now + Duration::from_secs(30);
    b.timeout(expired);
    b.receive(&mut echo, expired);
    assert!(!b.established);
    assert_eq!(packet(&mut b, expired)[12], ABORT);
    assert_eq!(b.state(), State::Closed(Reason::Timeout));
}

#[test]
fn singleton_chunk_bundling_rules() {
    use crc_turbo::{CrcAlgorithm, checksum};

    let now = Instant::now();
    let mut a = Association::new(config(true, true), now).unwrap();
    let mut b = Association::new(config(false, false), now).unwrap();
    let init = transfer(&mut a, &mut b, now);
    assert_eq!(transfer(&mut b, &mut a, now)[12], INIT);
    let ack = packet(&mut a, now);
    let mut complete = vec![0; 16];
    a.header.finish(&mut complete, SHUTDOWN_COMPLETE, 0, 0);
    let mut heartbeat = vec![0; 20];
    heartbeat[16..].copy_from_slice(&[0, 1, 0, 4]);
    a.header.finish(&mut heartbeat, HEARTBEAT, 0, 4);
    for (mut single, kind) in [
        (init, INIT),
        (ack, INIT_ACK),
        (complete, SHUTDOWN_COMPLETE),
        (heartbeat.clone(), HEARTBEAT),
    ] {
        assert_eq!(single[12], kind);
        assert!(b.header.accepts(&mut single, b.tag, true));
        for (first, second) in [(&single, &heartbeat), (&heartbeat, &single)] {
            // Preserve the leading chunk's verification tag. Recompute CRC
            // after concatenation so only the bundling restriction can fail.
            let mut joined = [first.as_slice(), &second[12..]].concat();
            joined[8..12].fill(0);
            let crc = checksum(CrcAlgorithm::Crc32Iscsi, &joined) as u32;
            joined[8..12].copy_from_slice(&crc.to_le_bytes());
            assert_eq!(
                b.header.accepts(&mut joined, b.tag, true),
                kind == HEARTBEAT
            );
        }
    }
}

#[test]
fn user_abort_is_distinct_from_an_unspecified_peer_abort() {
    let now = Instant::now();
    let reason = |body: &[u8]| {
        let (a, mut b) = pair(now, true);
        let mut p = [0; 64];
        p[16..16 + body.len()].copy_from_slice(body);
        let n = a.header.finish(&mut p, ABORT, 0, body.len());
        b.receive(&mut p[..n], now);
        assert!(next_packet(&mut b, now).is_none());
        let State::Closed(why) = b.state() else {
            panic!("abort ignored")
        };
        why
    };
    assert_eq!(reason(&[]), Reason::PeerAbort);
    assert_eq!(reason(&[0, 12, 0, 8]), Reason::PeerAbort);
    let user = reason(&[0, 12, 0, 4]);
    assert_eq!(user, Reason::PeerUserAbort);
    assert_eq!(reason(&[0, 13, 0, 4, 0, 12, 0, 4]), user);
    assert_eq!(reason(&[0, 13, 0, 8, 0, 12, 0, 4]), Reason::PeerAbort);
    assert_eq!(reason(&[0, 12, 0, 6, 1, 2]), user);
}

#[test]
fn reflected_abort_and_shutdown_complete_tags() {
    let now = Instant::now();
    for kind in [ABORT, SHUTDOWN_COMPLETE] {
        let (a, mut b) = pair(now, true);
        let mut control = [0; 20];
        if kind == SHUTDOWN_COMPLETE {
            put32(&mut control, 16, b.tx.last.0);
            a.header.finish(&mut control, SHUTDOWN, 0, 4);
            b.receive(&mut control, now);
            assert_eq!(packet(&mut b, now)[12], SHUTDOWN_ACK);
        }
        let before = b.state();
        assert_ne!(a.tag, b.tag);
        for (tag, reflected) in [(b.tag, 1), (a.tag, 0), (a.tag, 1)] {
            let h = Header { tag, ..a.header };
            let n = h.finish(&mut control, kind, reflected, 0);
            b.receive(&mut control[..n], now);
            if tag != a.tag || reflected == 0 {
                assert_eq!(b.state(), before);
            }
        }
        let reason = if kind == ABORT {
            Reason::PeerAbort
        } else {
            Reason::Shutdown
        };
        assert_eq!(b.state(), State::Closed(reason));
    }
}

#[test]
fn crossed_starts_and_cookies() {
    let now = Instant::now();
    pair(now, true);
    pair(now, false);
    let mut a = Association::new(config(true, true), now).unwrap();
    let mut b = Association::new(config(false, false), now).unwrap();
    let mut first = packet(&mut a, now);
    let retry = a.deadline().unwrap();
    a.timeout(retry);
    assert_eq!(packet(&mut a, retry), first);
    b.receive(&mut first, retry);
    packet(&mut b, retry);
    transfer(&mut b, &mut a, retry);
    let mut echo = packet(&mut a, retry);
    assert_eq!(echo[12], COOKIE_ECHO);
    let original = echo.clone();
    echo[8..12].fill(0);
    b.receive(&mut echo, retry);
    assert!(!b.established);
    echo[16] ^= 1;
    a.header.finish(&mut echo, COOKIE_ECHO, 0, 16);
    b.receive(&mut echo, retry);
    assert!(!b.established);
    let again = a.deadline().unwrap();
    a.timeout(again);
    assert_eq!(transfer(&mut a, &mut b, again), original);
    assert_eq!(packet(&mut b, again)[12], COOKIE_ACK);
    let again = a.deadline().unwrap();
    a.timeout(again);
    transfer(&mut a, &mut b, again);
    transfer(&mut b, &mut a, again);
    assert_eq!(transfer(&mut a, &mut b, again)[12], DATA);
    assert_eq!(b.state(), State::Open);
}

#[test]
fn pion_init_and_checksum() {
    // Wire vector from Pion SCTP TestPacketUnmarshal (including AUTH offer).
    let mut p = [
        0x13, 0x88, 0x13, 0x88, 0, 0, 0, 0, 0x81, 0x46, 0x9d, 0xfc, 1, 0, 0, 0x56, 0x55, 0xb9,
        0x64, 0xa5, 0, 2, 0, 0, 4, 0, 8, 0, 0xe8, 0x6d, 0x10, 0x30, 0xc0, 0, 0, 4, 0x80, 8, 0, 9,
        0xc0, 0x0f, 0xc1, 0x80, 0x82, 0, 0, 0, 0x80, 2, 0, 0x24, 0x9f, 0xeb, 0xbb, 0x5c, 0x50,
        0xc9, 0xbf, 0x75, 0x9c, 0xb1, 0x2c, 0x57, 0x4f, 0xa4, 0x5a, 0x51, 0xba, 0x60, 0x17, 0x78,
        0x27, 0x94, 0x5c, 0x31, 0xe6, 0x5d, 0x5b, 9, 0x47, 0xe2, 0x22, 6, 0x80, 4, 0, 6, 0, 1, 0,
        0, 0x80, 3, 0, 6, 0x80, 0xc1, 0, 0,
    ];
    let now = Instant::now();
    let mut a = Association::new(config(false, true), now).unwrap();
    for i in 0..p.len() {
        a.receive(&mut p[..i], now);
        p[i] ^= 1;
        a.receive(&mut p, now);
        p[i] ^= 1;
        assert!(a.peer_first.is_none());
    }
    a.receive(&mut p, now);
    assert_eq!(a.peer_first, Some(Tsn(0xe86d1030)));
    assert!(!a.header.zero);
    assert!(a.resets);
    packet(&mut a, now);
    let ack = packet(&mut a, now);
    assert_eq!(ack[12], INIT_ACK);
    assert_eq!(u32_at(&ack, 4), 0x55b964a5);
    assert_ne!(u32_at(&ack, 8), 0);
}

fn inject(a: &mut Association, now: Instant, flags: u8, ppid: u32, bytes: &[u8]) {
    let sid = a.channel.sid.unwrap();
    a.data(
        Data {
            tsn: a.rx.cumulative.next(),
            sid,
            ssn: 1,
            ppid,
            flags,
            bytes,
        },
        now,
    )
    .unwrap();
}

#[test]
fn larger_than_window() {
    let now = Instant::now();
    let (_, mut b) = pair(now, false);
    let bytes = [0xa5; 1024];
    for i in 0..32 {
        inject(&mut b, now, if i == 0 { BEGIN } else { 0 }, 53, &bytes);
    }
    assert_eq!(u32_at(&packet(&mut b, now), 20), 0);
    let last = b.rx.cumulative;
    inject(&mut b, now, 0, 53, &bytes);
    assert_eq!(b.rx.cumulative, last);
    assert_eq!(b.read().unwrap().as_ref(), bytes);
    assert_eq!(u32_at(&packet(&mut b, now), 20), 1024);
    for i in 32..256 {
        inject(&mut b, now, if i == 255 { END } else { 0 }, 53, &bytes);
        assert_eq!(b.read().unwrap().as_ref(), bytes);
        packet_if_due(&mut b, now + Duration::from_secs(i));
    }
    assert_eq!(b.rx.cumulative, last.plus(224));
    assert_eq!(b.state(), State::Open);
}

fn packet_if_due(a: &mut Association, now: Instant) {
    let mut out = [0; MTU];
    while a.transmit(&mut out, now).is_some() {}
}

#[test]
#[ignore = "explicit, fill the receive pool one byte at a time"]
fn full_receive_budget_with_one_byte_pieces() {
    use crate::budget::{Budget, Class};
    let pool = Budget::default();
    let sessions: [_; 8] = std::array::from_fn(|_| pool.session());
    let now = Instant::now();
    let mut peers = Vec::new();
    let mut allocated = 0;
    let windows = Class::Receive.maximum() / (2 * MAX_WINDOW);
    for i in 0..windows {
        let grant = sessions[i % 8]
            .reserve(Class::Receive, 2 * MAX_WINDOW)
            .unwrap();
        let mut rx = Receiver::new();
        assert_eq!(rx.grant(grant.amount()), grant.amount());
        assert_eq!(rx.advertise(), MAX_WINDOW);
        for index in 0..MAX_WINDOW {
            let piece = Data {
                sid: 0,
                ssn: 0,
                ppid: 53,
                flags: if index == 0 { BEGIN } else { 0 },
                tsn: rx.cumulative.next(),
                bytes: &[7],
            };
            assert!(rx.accept(piece, now, Duration::ZERO));
            rx.deliver(piece.bytes);
        }
        assert_eq!(rx.advertise(), 0);
        assert!(rx.allocated() <= grant.amount());
        allocated += rx.allocated();
        peers.push((rx, grant));
    }
    assert!(sessions[0].reserve(Class::Receive, 1).is_none());
    assert!(sessions[0].reserve(Class::Packet, 1600).is_some());
    assert!(allocated <= Class::Receive.maximum());
    eprintln!("{windows} full windows, one-byte pieces: {allocated} receive bytes");
    for (mut rx, _) in peers {
        let mut n = 0;
        while let Some(data) = rx.read() {
            assert!(data.iter().all(|b| *b == 7));
            n += data.len();
        }
        assert_eq!(n, MAX_WINDOW);
    }
    assert!(
        sessions[0]
            .reserve(Class::Receive, Class::Receive.maximum())
            .is_some()
    );
}

#[test]
fn receive_storage_fits_the_grant_across_fragmentation_and_shrink() {
    for width in [801, 1, 799, 800, 1124, 1450] {
        let mut rx = Receiver::new();
        let mut remaining = rx.advertise();
        let bytes = [0; 1450];
        while remaining > 0 {
            let n = remaining.min(width);
            rx.deliver(&bytes[..n]);
            remaining -= n;
        }
        assert!(rx.allocated() <= MIN_GRANT, "{width}: {}", rx.allocated());
    }

    let now = Instant::now();
    let mut rx = Receiver::new();
    rx.grant(2 * MAX_WINDOW);
    rx.advertise();
    let piece = Data {
        sid: 0,
        ssn: 0,
        ppid: 53,
        flags: BEGIN,
        tsn: Tsn(MAX_PIECES as u32),
        bytes: &[7],
    };
    assert!(!rx.accept(piece, now, Duration::ZERO));
    assert!(rx.forward(piece.tsn).is_some());
    for _ in 1..MAX_WINDOW {
        let next = Data {
            tsn: rx.cumulative.next(),
            ..piece
        };
        assert!(rx.accept(next, now, Duration::ZERO));
        rx.deliver(next.bytes);
    }
    assert!(rx.allocated() <= 2 * MAX_WINDOW);
    while rx.read().is_some() {}
    assert_eq!(rx.grant(MIN_GRANT), MIN_GRANT);
    assert!(rx.allocated() <= MIN_GRANT, "{}", rx.allocated());
}

#[test]
fn tiny_pieces() {
    let now = Instant::now();
    let (_, mut b) = pair(now, true);
    assert_eq!(
        b.grant(usize::MAX, usize::MAX),
        (2 * MAX_WINDOW, MAX_WINDOW)
    );
    assert_eq!(u32_at(&packet(&mut b, now), 20) as usize, MAX_WINDOW);
    assert_eq!(b.grant(0, 0), (2 * MAX_WINDOW, MIN_GRANT));
    for i in 0..MAX_WINDOW {
        inject(&mut b, now, if i == 0 { BEGIN } else { 0 }, 53, &[7]);
    }
    assert_eq!(u32_at(&packet(&mut b, now), 20), 0);
    let mut received = 0;
    let mut buffers = 0;
    while let Some(data) = b.read() {
        buffers += 1;
        received += data.len();
    }
    assert_eq!(received, MAX_WINDOW);
    assert!(buffers <= MAX_WINDOW.div_ceil(1600));
    assert_eq!(b.grant(0, 0), (MIN_GRANT, MIN_GRANT));
}

#[test]
fn retransmit_and_backoff() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    assert!(a.write(Bytes::from(vec![8; MIN_GRANT])).is_none());
    let dropped = packet(&mut a, now);
    let mut packets = vec![];
    while let Some(p) = next_packet(&mut a, now) {
        packets.push(p);
    }
    assert_eq!(packets.len(), 9);
    assert_eq!(a.window_pressure(), (false, true));
    for (i, p) in packets.iter_mut().take(3).enumerate() {
        b.receive(p, now);
        let ack = transfer(&mut b, &mut a, now);
        assert_eq!(u16_at(&ack, 28), 2);
        assert_eq!(u16_at(&ack, 30), 2 + i as u16);
    }
    assert_eq!(packet(&mut a, now), dropped);
    let mut deadline = a.deadline().unwrap();
    for _ in 0..5 {
        a.timeout(deadline);
        assert_eq!(packet(&mut a, deadline), dropped);
        let next = a.deadline().unwrap();
        assert!(next > deadline);
        deadline = next;
    }
    a.timeout(deadline);
    assert_eq!(packet(&mut a, deadline)[12], ABORT);
    assert_eq!(a.state(), State::Closed(Reason::Retransmissions));
}

// Each probe is answered by a SACK that still shows a closed window. More
// probes than the loss budget allows go out and the association stays open.
#[test]
fn window_probes_do_not_spend_the_loss_budget() {
    let mut now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let mut sack = [0; 28];
    put32(&mut sack, 16, a.tx.last.0);
    b.header.finish(&mut sack, SACK, 0, 12);
    a.receive(&mut sack, now);
    a.write(Bytes::from_static(b"pending"));
    let probe = packet(&mut a, now);
    assert_eq!(u16_at(&probe, 14), 17);
    for _ in 0..7 {
        now = a.deadline().unwrap();
        a.timeout(now);
        assert_eq!(packet(&mut a, now), probe);
        a.receive(&mut sack, now);
    }
    put32(&mut sack, 20, 32768);
    a.receive(&mut sack, now);
    // It is lost once more, and what follows it shows that.
    assert_eq!(packet(&mut a, now), probe);
    transfer(&mut a, &mut b, now);
    transfer(&mut b, &mut a, now);
    assert_eq!(transfer(&mut a, &mut b, now), probe);
    transfer(&mut b, &mut a, now);
    assert_eq!(b.read().unwrap(), "pending");
    assert!(a.tx.empty());
}

// A peer that closed its window and then fell silent: the unanswered probes
// count as retransmissions and end the association at the same limit.
#[test]
fn unanswered_window_probes_end_the_association() {
    let mut now = Instant::now();
    let (mut a, b) = pair(now, true);
    let mut sack = [0; 28];
    put32(&mut sack, 16, a.tx.last.0);
    b.header.finish(&mut sack, SACK, 0, 12);
    a.receive(&mut sack, now);
    a.write(Bytes::from_static(b"pending"));
    let probe = packet(&mut a, now);
    assert_eq!(u16_at(&probe, 14), 17);
    for _ in 0..5 {
        now = a.deadline().unwrap();
        a.timeout(now);
        assert_eq!(packet(&mut a, now), probe);
        assert_eq!(a.state(), State::Open);
    }
    now = a.deadline().unwrap();
    a.timeout(now);
    assert_eq!(packet(&mut a, now)[12], ABORT);
    assert_eq!(a.state(), State::Closed(Reason::Retransmissions));
}

fn next_packet(a: &mut Association, now: Instant) -> Option<Vec<u8>> {
    let mut buf = [0; MTU];
    let len = a.transmit(&mut buf, now)?;
    Some(buf[..len].to_vec())
}

#[test]
fn data_probe_grows_only_the_confirmed_path_and_retries_at_base_size() {
    for zero in [false, true] {
        let now = Instant::now();
        let (mut a, mut b) = pair(now, true);
        a.header.zero = zero;
        let payload = Bytes::from(vec![0x52; 8192]);
        assert!(a.write(payload.clone()).is_none());
        let mut buf = [0; 1500];
        let n = a.transmit(&mut buf, now).unwrap();
        assert_eq!(n, 1408);
        // Pion discards a packet containing an unrecognized PAD chunk.
        assert_eq!(buf[MTU], DATA);
        assert_eq!(usize::from(u16_at(&buf, MTU + 2)), n - MTU);
        b.receive(&mut buf[..n], now);
        let at = now + Duration::from_millis(20);
        assert_eq!(transfer(&mut b, &mut a, at)[12], SACK);
        let n = a.transmit(&mut buf, at).unwrap();
        assert_eq!(n, 1408);
        assert_eq!(buf[MTU], DATA);
        let first = u32_at(&buf, 16);
        let second = u32_at(&buf, MTU + 4);
        assert_eq!(second, first.wrapping_add(1));
        // The larger datagram is lost. Both TSNs must still be independently
        // recoverable on a smaller path, with exactly the original payload.
        a.path_changed();
        let mut at = a.deadline().unwrap();
        a.timeout(at);
        for tsn in [first, second] {
            let n = a.transmit(&mut buf, at).unwrap();
            assert!(n <= MTU);
            assert_eq!(u32_at(&buf, 16), tsn);
            b.receive(&mut buf[..n], at);
            at += Duration::from_millis(20);
            assert_eq!(transfer(&mut b, &mut a, at)[12], SACK);
        }
        let got: Vec<u8> = std::iter::from_fn(|| b.read()).flatten().collect();
        assert_eq!(got, payload[..2 * (1408 - 44)]);
        let n = a.transmit(&mut buf, at).unwrap();
        assert_eq!(n, 1408);
        assert_eq!(buf[MTU], DATA);
    }
}

struct Sent {
    len: usize,
    /// Of the first chunk.
    tsn: Tsn,
    lost: bool,
}

/// Send what `a` holds until all of it has arrived, 20 ms each way. `lose`
/// is asked about every datagram from `a`.
fn carry(
    a: &mut Association,
    b: &mut Association,
    now: &mut Instant,
    mut lose: impl FnMut(&[u8]) -> bool,
) -> Vec<Sent> {
    let mut sent = Vec::new();
    let mut buf = [0; 1500];
    while !a.tx.empty() {
        let mut arriving = Vec::new();
        while let Some(n) = a.transmit(&mut buf, *now) {
            let lost = lose(&buf[..n]);
            sent.push(Sent {
                len: n,
                tsn: Tsn(u32_at(&buf, 16)),
                lost,
            });
            if !lost {
                arriving.push(buf[..n].to_vec());
            }
        }
        *now += Duration::from_millis(20);
        let mut answers = Vec::new();
        for mut datagram in arriving {
            b.receive(&mut datagram, *now);
            answers.extend(next_packet(b, *now));
            while b.read().is_some() {}
        }
        if let Some(at) = b.deadline() {
            *now = at.max(*now);
            b.timeout(*now);
        }
        answers.extend(std::iter::from_fn(|| next_packet(b, *now)));
        *now += Duration::from_millis(20);
        if answers.is_empty() {
            *now = a.deadline().unwrap().max(*now);
            a.timeout(*now);
        }
        for mut answer in answers {
            a.receive(&mut answer, *now);
        }
    }
    sent
}

#[test]
fn a_path_that_loses_each_probe_keeps_the_base_size() {
    let mut now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let mut sent = Vec::new();
    for _ in 0..3 {
        assert!(a.write(Bytes::from(vec![1; 60 * 1024])).is_none());
        sent.extend(carry(&mut a, &mut b, &mut now, |datagram| {
            datagram.len() > MTU
        }));
    }
    // One at a time, each chunk of one is sent again before the next.
    let probes: Vec<_> = (0..sent.len()).filter(|&i| sent[i].len > MTU).collect();
    assert_eq!(probes.len(), 3);
    for (i, &probe) in probes.iter().enumerate() {
        let end = probes.get(i + 1).copied().unwrap_or(sent.len());
        for tsn in [sent[probe].tsn, sent[probe].tsn.next()] {
            assert!(sent[probe + 1..end].iter().any(|sent| sent.tsn == tsn));
        }
    }
    assert!(sent.len() > probes[2] + 40);
}

#[test]
fn a_loss_during_the_first_probe_still_ends_at_the_large_size() {
    #[derive(Clone, Copy)]
    enum Lost {
        /// A datagram that left before the probe.
        Before,
        /// The first probes themselves.
        Probes(usize),
    }
    for lost in [Lost::Before, Lost::Probes(1), Lost::Probes(2)] {
        let mut now = Instant::now();
        let (mut a, mut b) = pair(now, true);
        // Too little to probe with.
        assert!(a.write(Bytes::from_static(&[1; 100])).is_none());
        let mut first = [0; 1500];
        let n = a.transmit(&mut first, now).unwrap();
        assert!(n < MTU);
        if matches!(lost, Lost::Probes(_)) {
            b.receive(&mut first[..n], now);
        }
        assert!(a.write(Bytes::from(vec![2; 60 * 1024])).is_none());
        let mut probes = 0;
        let sent = carry(&mut a, &mut b, &mut now, |datagram| {
            probes += usize::from(datagram.len() > MTU);
            matches!(lost, Lost::Probes(n) if datagram.len() > MTU && probes <= n)
        });
        match lost {
            // Its retransmission leaves while the probe is unanswered.
            Lost::Before => {
                assert_eq!(sent[0].len, 1408);
                let tsn = sent[0].tsn.prev();
                assert_eq!(sent.iter().filter(|sent| sent.tsn == tsn).count(), 1);
            }
            Lost::Probes(n) => {
                assert_eq!(sent.iter().filter(|sent| sent.lost).count(), n);
            }
        }
        assert!(sent.iter().filter(|sent| sent.len == 1408).count() > 10);
        assert!(a.write(Bytes::from(vec![3; 8192])).is_none());
        let mut buf = [0; 1500];
        assert_eq!(a.transmit(&mut buf, now), Some(1408));
    }
}

#[test]
fn a_proven_packet_size_outlives_lost_packets() {
    let mut now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    assert!(a.write(Bytes::from(vec![1; 32 * 1024])).is_none());
    carry(&mut a, &mut b, &mut now, |_| false);

    // Each time, more large datagrams are lost together than would show a
    // black hole one by one, and a later one arrives.
    let mut last = None;
    for _ in 0..4 {
        assert!(a.write(Bytes::from(vec![2; 48 * 1024])).is_none());
        let mut seen = 0;
        let sent = carry(&mut a, &mut b, &mut now, |datagram| {
            seen += 1;
            datagram.len() == 1408 && (2..7).contains(&seen)
        });
        let lost: Vec<_> = sent.iter().filter(|sent| sent.lost).collect();
        assert!(lost.len() > 3);
        let newest = sent
            .iter()
            .map(|sent| sent.tsn)
            .fold(lost[0].tsn, |a, b| if b.after(a) { b } else { a });
        // A chunk sent again travels alone.
        let mut fresh = sent[0].tsn.prev();
        for &Sent { len, tsn, .. } in &sent {
            if tsn.after(fresh) {
                fresh = tsn;
            } else {
                assert!(len <= MTU);
            }
        }
        assert_eq!(fresh, newest);
        let end = sent.iter().rposition(|sent| sent.lost).unwrap();
        assert!(sent[end + 1..].iter().any(|sent| sent.len == 1408));
        last = Some(newest);
    }
    // The next datagram with enough to say is a large one at once.
    assert!(a.write(Bytes::from(vec![3; 8192])).is_none());
    let mut buf = [0; 1500];
    assert_eq!(a.transmit(&mut buf, now), Some(1408));
    assert!(Tsn(u32_at(&buf, 16)).after(last.unwrap()));
}

#[test]
fn a_black_hole_ends_the_large_size_after_three_losses_in_a_row() {
    let mut now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    assert!(a.write(Bytes::from(vec![1; 32 * 1024])).is_none());
    let sent = carry(&mut a, &mut b, &mut now, |_| false);
    assert!(sent.iter().any(|sent| sent.len == 1408));

    // The path now drops every datagram above the base size.
    let mut sent = Vec::new();
    for _ in 0..2 {
        assert!(a.write(Bytes::from(vec![2; 60 * 1024])).is_none());
        sent.extend(carry(&mut a, &mut b, &mut now, |datagram| {
            datagram.len() > MTU
        }));
    }
    // One run of large datagrams between retransmissions for each loss
    // counted, then one probe.
    let (mut runs, mut retried) = (Vec::new(), true);
    let mut fresh = sent[0].tsn.prev();
    for &Sent { len, tsn, .. } in &sent {
        if !tsn.after(fresh) {
            retried = true;
            continue;
        }
        fresh = tsn;
        if len > MTU {
            if std::mem::take(&mut retried) {
                runs.push(0);
            }
            *runs.last_mut().unwrap() += 1;
        }
    }
    assert_eq!(runs.len(), 4);
    assert_eq!(runs[3], 1);
    let end = sent.iter().rposition(|sent| sent.len > MTU).unwrap();
    assert!(sent[end + 1..].len() > 10);

    // The base size stands until the path changes, and is then probed.
    let mut buf = [0; 1500];
    assert!(a.write(Bytes::from(vec![3; 8192])).is_none());
    assert_eq!(a.transmit(&mut buf, now), Some(MTU));
    a.path_changed();
    assert_eq!(a.transmit(&mut buf, now), Some(1408));
}

#[test]
fn recovery_whole_window_one_expiry() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let payload = Bytes::from(vec![0x61; 10 * (MTU - 28)]);
    assert!(a.write(payload.clone()).is_none());
    let lost: Vec<_> = std::iter::from_fn(|| next_packet(&mut a, now)).collect();
    assert_eq!(lost.len(), 10);
    // So is the probe for it.
    let probe = a.deadline().unwrap();
    a.timeout(probe);
    assert_eq!(packet(&mut a, probe), lost[9]);
    assert!(next_packet(&mut a, probe).is_none());
    let mut at = a.deadline().unwrap();
    a.timeout(at);
    let mut recovered = 0;
    while recovered < lost.len() {
        let start = recovered;
        while let Some(mut p) = next_packet(&mut a, at) {
            assert_eq!(p, lost[recovered]);
            b.receive(&mut p, at);
            recovered += 1;
        }
        assert!(
            recovered > start,
            "stalled after {recovered} retransmissions"
        );
        if start == 0 {
            assert_eq!(recovered, 1, "T3 reduces cwnd to one MTU");
        }
        // Only receiver ACK deadlines may advance the clock from here.
        at = b.deadline().unwrap();
        while let Some(mut ack) = next_packet(&mut b, at) {
            assert_eq!(ack[12], SACK);
            a.receive(&mut ack, at);
        }
    }
    let received: Vec<u8> = std::iter::from_fn(|| b.read()).flatten().collect();
    assert_eq!(received.as_slice(), payload.as_ref());
    assert!(a.tx.empty());
}

#[test]
fn recovery_sacks_ignore_control_throttle() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let mut heartbeat = [0; 24];
    heartbeat[16..].copy_from_slice(&[0, 1, 0, 8, 1, 2, 3, 4]);
    a.header.finish(&mut heartbeat, HEARTBEAT, 0, 8);
    for _ in 0..60 {
        b.receive(&mut heartbeat, now);
        if let Some(reply) = next_packet(&mut b, now) {
            assert_eq!(reply[12], HEARTBEAT_ACK);
        }
    }
    let mut sacks = 0;
    for _ in 0..201 {
        assert!(a.write(Bytes::from_static(b"x")).is_none());
        transfer(&mut a, &mut b, now);
        if let Some(mut ack) = next_packet(&mut b, now) {
            assert_eq!(ack[12], SACK);
            sacks += 1;
            a.receive(&mut ack, now);
        }
    }
    assert_eq!(sacks, 100, "one SACK per two in-order datagrams");
    let due = now + Duration::from_millis(20);
    assert_eq!(b.deadline(), Some(due));
    assert_eq!(transfer(&mut b, &mut a, due)[12], SACK);
    assert!(a.tx.empty());
}

#[test]
fn recovery_forward_cannot_skip_reliable_bytes() {
    let now = Instant::now();
    for claimed_sid in [None, Some(2)] {
        let (a, mut b) = pair(now, true);
        let base = b.rx.cumulative;
        for (offset, flags, bytes) in [(1, BEGIN, b"one".as_slice()), (3, END, b"three")] {
            let mut p = [0; 36];
            put32(&mut p, 16, base.plus(offset).0);
            put16(&mut p, 20, a.tx.sid);
            put16(&mut p, 22, 1);
            put32(&mut p, 24, 53);
            p[28..28 + bytes.len()].copy_from_slice(bytes);
            let n = a.header.finish(&mut p, DATA, flags, 12 + bytes.len());
            b.receive(&mut p[..n], now);
        }
        assert_eq!(b.read().unwrap(), "one");
        let mut forward = [0; 24];
        put32(&mut forward, 16, base.plus(2).0);
        if let Some(sid) = claimed_sid {
            put16(&mut forward, 20, sid);
        }
        let n = a.header.finish(
            &mut forward,
            FORWARD_TSN,
            0,
            if claimed_sid.is_some() { 8 } else { 4 },
        );
        b.receive(&mut forward[..n], now);
        assert!(
            b.read().is_none(),
            "delivered bytes after a missing reliable fragment"
        );
        assert_eq!(b.rx.cumulative, base.next());
        assert_eq!(packet(&mut b, now)[12], ABORT);
        assert_eq!(b.state(), State::Closed(Reason::Protocol));
    }
}

#[test]
fn controls_and_limits() {
    let now = Instant::now();
    let (a, mut b) = pair(now, true);
    let mut p = [0; 24];
    p[16..].copy_from_slice(&[0, 1, 0, 8, 3, 4, 5, 6]);
    a.header.finish(&mut p, HEARTBEAT, 0, 8);
    let mut replies = 0;
    for _ in 0..100 {
        b.receive(&mut p, now);
        if let Some(r) = next_packet(&mut b, now) {
            assert_eq!(r[12], HEARTBEAT_ACK);
            assert_eq!(r[16..], p[16..]);
            replies += 1;
        }
    }
    // Setup SACKs do not consume the control reply allowance.
    assert_eq!(replies, 50);
    let next = b.deadline().unwrap();
    packet_if_due(&mut b, next);
    a.header.finish(&mut p, 0xf0, 0, 8);
    b.receive(&mut p, next);
    let err = packet(&mut b, next);
    assert_eq!(err[12], ERROR);
    assert_eq!(u16_at(&err, 16), 6);
    a.header.finish(&mut p, ABORT, 0, 8);
    b.receive(&mut p, next);
    assert_eq!(b.state(), State::Closed(Reason::PeerAbort));
}

#[test]
fn empty_binary_message_spends_one_byte_without_inserting_stream_data() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    assert!(a.write(Bytes::new()).is_none());
    assert!(next_packet(&mut a, now).is_none());
    assert!(a.write_empty_message());
    let empty = transfer(&mut a, &mut b, now);
    assert_eq!(empty[13], BEGIN | END);
    assert_eq!(u16_at(&empty, 14), 17);
    assert_eq!(u32_at(&empty, 24), 57);
    assert_eq!(empty[28], 0);
    assert!(b.read().is_none());
    let data = Bytes::from(vec![9; MIN_GRANT]);
    assert_eq!(a.write(data).unwrap().len(), 1);
    assert!(!a.write_empty_message());
    let next = transfer(&mut a, &mut b, now);
    assert_eq!(u16_at(&next, 22), u16_at(&empty, 22).wrapping_add(1));
    assert_eq!(u32_at(&next, 24), 53);
    let bytes = b.read().unwrap();
    assert!(bytes.iter().all(|&byte| byte == 9));
    a.close(now);
    assert!(!a.write_empty_message());
}

#[test]
fn binary_and_text() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    a.tx.channel(b"test");
    let mut p = packet(&mut a, now);
    put32(&mut p, 24, 51);
    b.receive(&mut p, now);
    assert_eq!(packet(&mut b, now)[12], ABORT);
    assert_eq!(b.state(), State::Closed(Reason::Text));
    let (mut a, mut b) = pair(now, false);
    a.write(Bytes::from_static(b"hello"));
    let mut p = packet(&mut a, now);
    assert_eq!(u32_at(&p, 24), 53);
    let mut bad = p.clone();
    bad[4] ^= 1;
    b.receive(&mut bad, now);
    assert!(b.read().is_none());
    b.receive(&mut p, now);
    b.receive(&mut p, now);
    assert_eq!(b.read().unwrap(), "hello");
    assert!(b.read().is_none());
}

#[test]
fn ports_crc_and_empty_data() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    a.write(Bytes::from_static(b"one"));
    let mut p = packet(&mut a, now);
    let h = Header {
        zero: false,
        ..a.header
    };
    for wrong in [
        Header { source: 5001, ..h },
        Header {
            destination: 5001,
            ..h
        },
    ] {
        wrong.finish(&mut p, DATA, BEGIN | END, 15);
        b.receive(&mut p, now);
        assert!(b.read().is_none());
    }
    h.finish(&mut p, DATA, BEGIN | END, 15);
    assert_ne!(u32_at(&p, 8), 0);
    p[28] ^= 1;
    b.receive(&mut p, now);
    assert!(b.read().is_none());
    p[28] ^= 1;
    b.receive(&mut p, now);
    assert_eq!(b.read().unwrap(), "one");
    let tsn = b.rx.cumulative.next().0;
    put32(&mut p, 16, tsn);
    let n = h.finish(&mut p, DATA, BEGIN | END, 12);
    b.receive(&mut p[..n], now);
    // An empty DATA chunk is answered with No User Data naming its TSN.
    let abort = packet(&mut b, now);
    assert_eq!(abort[12], ABORT);
    assert_eq!(u16_at(&abort, 14), 12);
    assert_eq!(&abort[16..20], &[0, 9, 0, 8]);
    assert_eq!(u32_at(&abort, 20), tsn);
    assert_eq!(b.state(), State::Closed(Reason::Protocol));
}

// Every INIT parameter whose type asks for a report is returned: each in its
// own Unrecognized Parameter in the INIT-ACK, and together in one ERROR cause
// for an INIT-ACK. A skipped silent type is not reported, and a type that stops
// processing is the last one read.
#[test]
fn every_reported_init_parameter_is_returned() {
    let now = Instant::now();
    let params: [&[u8]; 6] = [
        &[0xc0, 1, 0, 5, 9],
        &[0xc0, 2, 0, 8, 1, 2, 3, 4],
        &[0x80, 3, 0, 4],
        &[0xc0, 4, 0, 6, 5, 6],
        &[0x40, 5, 0, 4],
        &[0xc0, 6, 0, 4],
    ];
    let expected = [params[0], params[1], params[3], params[4]];
    let extend = |packet: &mut Vec<u8>| {
        for param in params {
            packet.resize(packet.len().next_multiple_of(4), 0);
            packet.extend(param);
        }
    };
    let mut a = Association::new(config(true, true), now).unwrap();
    let mut b = Association::new(config(false, false), now).unwrap();
    let mut init = packet(&mut a, now);
    extend(&mut init);
    let body = init.len() - 16;
    a.header.finish(&mut init, INIT, 0, body);
    b.receive(&mut init, now);
    assert_eq!(packet(&mut b, now)[12], INIT);
    let mut ack = packet(&mut b, now);
    assert_eq!(ack[12], INIT_ACK);
    let mut reported = Vec::new();
    let mut rest = &ack[32..];
    while let Some((param, next)) = take(rest) {
        if u16_at(param, 0) == 8 {
            reported.push(param[4..].to_vec());
        }
        rest = next;
    }
    assert_eq!(reported, expected);

    ack.truncate(16 + usize::from(u16_at(&ack, 14)));
    extend(&mut ack);
    let body = ack.len() - 16;
    b.header.finish(&mut ack, INIT_ACK, 0, body);
    a.receive(&mut ack, now);
    let error = std::iter::from_fn(|| next_packet(&mut a, now))
        .find(|p| p[12] == ERROR)
        .unwrap();
    assert_eq!(u16_at(&error, 16), 8);
    let mut cause = &error[20..16 + usize::from(u16_at(&error, 18))];
    for param in expected {
        let (raw, next) = take(cause).unwrap();
        assert_eq!(raw, param);
        cause = next;
    }
    assert!(cause.is_empty());
}

#[test]
fn unknown_chunks_before_data() {
    let now = Instant::now();
    for kind in [0x3f, 0x7f, 0xbf, 0xff] {
        let (mut a, mut b) = pair(now, true);
        a.write(Bytes::from_static(b"one"));
        let mut data = packet(&mut a, now);
        data.splice(12..12, [kind, 0, 0, 4]);
        b.receive(&mut data, now);
        assert_eq!(b.read().is_some(), kind & 0x80 != 0);
        let report = next_packet(&mut b, now).is_some_and(|p| p[12] == ERROR);
        assert_eq!(report, kind & 0x40 != 0);
    }
}

#[test]
fn fragment_boundaries_advance_the_stream_sequence_only_on_end() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let data = Bytes::from(vec![7; MTU]);
    assert!(a.write(data.clone()).is_none());
    assert!(a.write(Bytes::from_static(b"next")).is_none());
    let first = transfer(&mut a, &mut b, now);
    assert_eq!(first[13], BEGIN);
    assert!(b.channel.fragmented());
    assert_eq!(b.read().unwrap(), &data[..MTU - 28]);
    let last = transfer(&mut a, &mut b, now);
    assert_eq!(last[13], END);
    assert_eq!(u16_at(&first, 22), u16_at(&last, 22));
    assert!(!b.channel.fragmented());
    assert_eq!(b.read().unwrap(), &data[MTU - 28..]);
    let next = transfer(&mut a, &mut b, now);
    assert_eq!(next[13], BEGIN | END);
    assert_eq!(u16_at(&next, 22), u16_at(&last, 22).wrapping_add(1));
    assert_eq!(b.read().unwrap(), "next");

    for (flags, ssn, ppid) in [(BEGIN | END, 1, 53), (END, 2, 53), (END, 1, 52)] {
        let (_, mut b) = pair(now, true);
        inject(&mut b, now, BEGIN, 53, b"first");
        let bad = Data {
            tsn: b.rx.cumulative.next(),
            sid: b.channel.sid.unwrap(),
            ssn,
            ppid,
            flags,
            bytes: b"second",
        };
        assert_eq!(b.data(bad, now), Err(Reason::Channel));
        assert_eq!(b.read().unwrap(), "first");
        assert!(b.read().is_none());
    }
}

#[test]
fn only_an_ordered_reliable_open_is_accepted() {
    for mode in [1, 2, 0x80, 0x81, 0x82] {
        let mut channel = Channel::new(false, true);
        let mut open = channel::OPEN.to_vec();
        open[1] = mode;
        let frame = Data {
            sid: 1,
            tsn: Tsn(0),
            ssn: 0,
            flags: BEGIN | END,
            ppid: 50,
            bytes: &open,
        };
        assert!(matches!(channel.receive(frame), Ok(Action::Reset(1))));
        assert!(!channel.open);
        assert!(matches!(
            channel.receive(Data {
                sid: 3,
                tsn: Tsn(1),
                bytes: channel::OPEN,
                ..frame
            }),
            Ok(Action::Accept)
        ));
        assert_eq!(channel.sid, Some(3));
    }
}

#[test]
fn reliable_open_ignores_reliability_parameter() {
    let mut channel = Channel::new(false, true);
    let mut open = channel::OPEN.to_vec();
    put32(&mut open, 4, u32::MAX);
    let frame = Data {
        sid: 1,
        tsn: Tsn(0),
        ssn: 0,
        flags: BEGIN | END,
        ppid: 50,
        bytes: &open,
    };
    assert!(matches!(channel.receive(frame), Ok(Action::Accept)));
    assert!(matches!(
        channel.receive(Data {
            tsn: Tsn(1),
            ssn: 1,
            ppid: 53,
            bytes: b"payload",
            ..frame
        }),
        Ok(Action::Deliver)
    ));
}

#[test]
fn duplicate_open_resets_the_channel_without_ack() {
    let now = Instant::now();
    for split in [false, true] {
        let (mut a, mut b) = pair(now, true);
        if split {
            a.tx.channel(&channel::OPEN[..5]);
            let mut first = packet(&mut a, now);
            first[13] = BEGIN;
            b.receive(&mut first, now);
            assert_eq!(b.state(), State::Open);
            a.tx.channel(&channel::OPEN[5..]);
            let mut last = packet(&mut a, now);
            last[13] = END;
            put16(&mut last, 22, 1);
            b.receive(&mut last, now);
        } else {
            a.tx.channel(channel::OPEN);
            assert_eq!(transfer(&mut a, &mut b, now)[12], DATA);
        }
        let reset = packet(&mut b, now);
        assert_eq!(reset[12], RE_CONFIG);
        assert_eq!(u16_at(&reset, 16), 13);
        assert_eq!(u16_at(&reset, 32), a.tx.sid);
        assert_eq!(b.state(), State::Closing);
        assert!(b.write(Bytes::from_static(b"late")).is_some());
        while let Some(reply) = next_packet(&mut b, now) {
            assert_eq!(reply[12], SACK);
        }
    }
}

#[test]
fn channel_requires_open_and_exact_ack() {
    let frame = Data {
        sid: 1,
        tsn: Tsn(0),
        ssn: 0,
        flags: BEGIN | END,
        ppid: 50,
        bytes: channel::OPEN,
    };
    assert!(matches!(
        Channel::new(false, true).receive(Data { ppid: 53, ..frame }),
        Err(Reason::Channel)
    ));
    for bytes in [&[2, 0][..], &[3]] {
        assert!(matches!(
            Channel::new(true, false).receive(Data { bytes, ..frame }),
            Err(Reason::Channel)
        ));
    }
    for end in 1..channel::OPEN.len() {
        let bytes = &channel::OPEN[..end];
        assert!(matches!(
            Channel::new(false, true).receive(Data { bytes, ..frame }),
            Ok(Action::Reset(1))
        ));
    }
    let mut split = channel::OPEN.to_vec();
    split[9] = 1;
    split[11] = 3;
    split[12..].copy_from_slice(&[0xf0, 0x9f, 0x90, 0x9f]);
    assert!(matches!(
        Channel::new(false, true).receive(Data {
            bytes: &split,
            ..frame
        }),
        Err(Reason::Channel)
    ));
}

#[test]
fn fragmented_open() {
    let mut channel = Channel::new(false, true);
    let mut open = channel::OPEN.to_vec();
    open[12..].copy_from_slice(&[0xf0, 0x9f, 0x90, 0x9f]);
    let frame = Data {
        sid: 1,
        tsn: Tsn(0),
        ssn: 0,
        flags: BEGIN | END,
        ppid: 50,
        bytes: &open,
    };
    assert!(matches!(
        channel.receive(Data { sid: 2, ..frame }),
        Ok(Action::Reset(2))
    ));
    let mut unreliable = open.clone();
    unreliable[1] = 1;
    assert!(matches!(
        channel.receive(Data {
            bytes: &unreliable,
            ..frame
        }),
        Ok(Action::Reset(1))
    ));
    for (index, b) in open.iter().enumerate() {
        let flags = match index {
            0 => BEGIN,
            15 => END,
            _ => 0,
        };
        let action = channel
            .receive(Data {
                flags,
                bytes: std::slice::from_ref(b),
                ..frame
            })
            .unwrap();
        assert_eq!(matches!(action, Action::Accept), index == 15);
    }
    assert_eq!(channel.sid, Some(1));
    assert!(matches!(
        channel.receive(Data {
            ssn: 1,
            ppid: 57,
            bytes: &[0],
            ..frame
        }),
        Ok(Action::Wait)
    ));
    assert!(matches!(
        channel.receive(Data {
            ssn: 2,
            ppid: 53,
            flags: BEGIN | END | UNORDERED,
            ..frame
        }),
        Err(Reason::Channel)
    ));
}

#[test]
fn peer_message_limit() {
    let now = Instant::now();
    let (mut a, _) = pair(now, false);
    a.tx = Sender::new(Tsn(10), 4);
    a.tx.window = 64;
    assert!(a.write(Bytes::from_static(b"abcd1234!")).is_none());
    for (i, expected) in [b"abcd".as_slice(), b"1234", b"!"].into_iter().enumerate() {
        let p = packet(&mut a, now);
        assert_eq!(p[13], BEGIN | END);
        assert_eq!(u16_at(&p, 22), i as u16);
        assert_eq!(&p[28..12 + usize::from(u16_at(&p, 14))], expected);
    }
    let (mut a, _) = pair(now, true);
    a.write(Bytes::from(vec![1; 32 * 1024]));
    let mut message_len = 0;
    loop {
        let p = packet(&mut a, now);
        assert_eq!(u16_at(&p, 22), 1);
        message_len += usize::from(u16_at(&p, 14)) - 16;
        if p[13] & END != 0 {
            break;
        }
        let mut sack = [0; 28];
        put32(&mut sack, 16, a.tx.last.0);
        put32(&mut sack, 20, 32768);
        let header = Header {
            tag: a.tag,
            ..a.header
        };
        header.finish(&mut sack, SACK, 0, 12);
        a.receive(&mut sack, now);
    }
    assert_eq!(message_len, 16 * 1024);
}

#[test]
fn refused_channels() {
    let now = Instant::now();
    let (a, mut b) = pair(now, true);
    let sid = a.tx.sid + 2;
    let tsn = b.rx.cumulative.next();
    b.data(
        Data {
            sid,
            tsn,
            ssn: 0,
            flags: BEGIN | END,
            ppid: 50,
            bytes: channel::OPEN,
        },
        now,
    )
    .unwrap();
    let reset = packet(&mut b, now);
    assert_eq!(reset[12], RE_CONFIG);
    assert_eq!(u16_at(&reset, 32), sid);
    b.forward(tsn.next(), &[0, 2, 0, 0], now).unwrap();
    assert_eq!(
        b.forward(tsn.plus(2), &[0, 0, 0, 0], now),
        Err(Reason::Protocol)
    );
    assert_eq!(b.state(), State::Open);
}

#[test]
fn overlapping_channel_refusals_are_serialized() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    for sid in [2, 4, 2, 4] {
        b.data(
            Data {
                sid,
                tsn: b.rx.cumulative.next(),
                ssn: 0,
                flags: BEGIN | END,
                ppid: 50,
                bytes: channel::OPEN,
            },
            now,
        )
        .unwrap();
    }
    for sid in [2, 4] {
        let request = transfer(&mut b, &mut a, now);
        assert_eq!(request[12], RE_CONFIG);
        assert_eq!(u16_at(&request, 32), sid);
        let response = transfer(&mut a, &mut b, now);
        assert_eq!(response[12], RE_CONFIG);
        assert_eq!(u32_at(&response, 24), 1);
    }
    assert!(b.resetting.is_none() && b.refused.is_empty());
    assert_eq!(b.state(), State::Open);
}

#[test]
fn forward_preserves_received_data() {
    let now = Instant::now();
    let (a, mut b) = pair(now, true);
    let base = b.rx.cumulative;
    b.start_reset(a.tx.sid + 2, now).unwrap();
    assert_eq!(packet(&mut b, now)[12], RE_CONFIG);
    // A missing chunk on a refused stream, two received messages on the
    // reliable stream, another hole, then a third message across TSN wrap.
    for (ssn, offset, bytes) in [(1, 2, b"one"), (2, 3, b"two"), (3, 5, b"end")] {
        let mut p = [0; 32];
        put32(&mut p, 16, base.plus(offset).0);
        put16(&mut p, 20, a.tx.sid);
        put16(&mut p, 22, ssn);
        put32(&mut p, 24, 53);
        p[28..31].copy_from_slice(bytes);
        a.header.finish(&mut p, DATA, BEGIN | END, 15);
        b.receive(&mut p, now);
    }
    assert!(b.read().is_none());
    let mut forward = [0; 24];
    put32(&mut forward, 16, base.plus(4).0);
    put16(&mut forward, 20, a.tx.sid + 2);
    a.header.finish(&mut forward, FORWARD_TSN, 0, 8);
    b.receive(&mut forward, now);
    b.receive(&mut forward, now);
    assert_eq!(b.read().unwrap(), "onetwoend");
    assert!(b.read().is_none());
    // One for each of the five packets, the last covering all of them.
    let acks: Vec<_> = std::iter::from_fn(|| next_packet(&mut b, now)).collect();
    assert_eq!(acks.len(), 5);
    assert!(acks.iter().all(|ack| ack[12] == SACK));
    assert_eq!(u32_at(&acks[4], 16), base.plus(5).0);
}

#[test]
fn invalid_sack_ranges_do_not_release_sent_data() {
    let now = Instant::now();
    let (mut a, b) = pair(now, true);
    let base = a.tx.last;
    for _ in 0..4 {
        a.write(Bytes::from_static(b"x"));
        packet(&mut a, now);
    }
    let window = a.tx.window;
    let mut report = [0; 36];
    put32(&mut report, 16, base.0);
    put16(&mut report, 24, 2);
    put16(&mut report, 28, 2);
    put16(&mut report, 30, 3);
    for (start, end) in [(3, 4), (4, 5)] {
        put16(&mut report, 32, start);
        put16(&mut report, 34, end);
        b.header.finish(&mut report, SACK, 0, 20);
        a.receive(&mut report, now);
        assert_eq!(a.tx.window, window);
        assert!(!a.tx.empty());
    }
    // The chunk immediately after the cumulative TSN must be missing.
    // Marking it gap-acked would leave no first chunk for T3 to resend.
    put16(&mut report, 24, 1);
    put16(&mut report, 28, 1);
    let n = b.header.finish(&mut report, SACK, 0, 16);
    a.receive(&mut report[..n], now);
    assert_eq!(a.tx.window, window);
    put32(&mut report, 16, base.plus(5).0);
    put16(&mut report, 24, 0);
    let n = b.header.finish(&mut report, SACK, 0, 12);
    a.receive(&mut report[..n], now);
    assert_eq!(packet(&mut a, now)[12], ABORT);
}

// A caller may take every packet that has arrived before it sends.
#[test]
fn a_batch_of_packets_is_acknowledged_two_at_a_time() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let first = a.tx.last;
    let packets = 33;
    for _ in 0..packets {
        assert!(a.write(Bytes::from_static(b"x")).is_none());
        transfer(&mut a, &mut b, now);
    }
    let acked: Vec<_> = std::iter::from_fn(|| next_packet(&mut b, now))
        .map(|mut sack| {
            assert_eq!(sack[12], SACK);
            assert_eq!(sack.len(), 28);
            a.receive(&mut sack, now);
            Tsn(u32_at(&sack, 16)).offset(first)
        })
        .collect();
    assert_eq!(acked, (1..=16).map(|n| 2 * n).collect::<Vec<_>>());
    // The odd packet waits for its partner or the delay, as it would alone.
    let due = now + Duration::from_millis(20);
    assert_eq!(b.deadline(), Some(due));
    assert_eq!(transfer(&mut b, &mut a, due)[12], SACK);
    assert!(a.tx.empty());
}

#[test]
fn a_batch_acknowledges_each_gap_and_duplicate_at_once() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let first = a.tx.last;
    let mut sent = Vec::new();
    for _ in 0..6 {
        assert!(a.write(Bytes::from_static(b"x")).is_none());
        sent.push(packet(&mut a, now));
    }
    // The first packet is lost, the last arrives twice.
    let last = sent[5].clone();
    for p in sent[1..].iter_mut().chain([&mut last.clone()]) {
        b.receive(p, now);
    }
    let sacks: Vec<_> = std::iter::from_fn(|| next_packet(&mut b, now)).collect();
    // One for each packet, so three reports of the loss reach the sender
    // as three (RFC 9260 section 7.2.4).
    assert_eq!(sacks.len(), 6);
    for (n, sack) in sacks.iter().enumerate() {
        assert_eq!(sack[12], SACK);
        assert_eq!(u32_at(sack, 16), first.0);
        assert_eq!(u16_at(sack, 24), 1, "one gap block");
        assert_eq!(u16_at(sack, 28), 2);
        assert_eq!(usize::from(u16_at(sack, 30)), (n + 2).min(6));
        assert_eq!(u16_at(sack, 26), u16::from(n == 5), "duplicates");
    }
    assert_eq!(u32_at(&sacks[5], 32), first.plus(6).0);
}

#[test]
fn acknowledgements_held_for_a_silent_caller_are_bounded() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    let mut last = Vec::new();
    assert!(a.write(Bytes::from_static(b"x")).is_none());
    transfer(&mut a, &mut b, now);
    assert!(a.write(Bytes::from_static(b"x")).is_none());
    last.extend(transfer(&mut a, &mut b, now));
    // Every repeat is owed a SACK of its own.
    for _ in 0..1000 {
        b.receive(&mut last, now);
    }
    let sacks: Vec<_> = std::iter::from_fn(|| next_packet(&mut b, now)).collect();
    assert_eq!(sacks.len(), 65, "the held ones and the one due now");
    assert_eq!(u32_at(sacks.last().unwrap(), 16), a.tx.last.0);
    assert_eq!(b.deadline(), None);
}

#[test]
fn acknowledge_pairs_or_expire_the_delay() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    for n in 1..=3 {
        a.write(Bytes::from_static(b"x"));
        transfer(&mut a, &mut b, now);
        if n == 2 {
            let ack = transfer(&mut b, &mut a, now);
            assert_eq!(ack[12], SACK);
            assert_eq!(u32_at(&ack, 16), a.tx.last.0);
            assert_eq!(b.deadline(), None);
        } else {
            assert!(next_packet(&mut b, now).is_none());
            assert_eq!(b.deadline(), Some(now + Duration::from_millis(20)));
        }
    }
    let due = b.deadline().unwrap();
    let ack = transfer(&mut b, &mut a, due);
    assert_eq!(ack[12], SACK);
    assert_eq!(u32_at(&ack, 16), a.tx.last.0);
    assert!(a.tx.empty());
}

#[test]
fn retransmitted_sample_keeps_backed_off_rto() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    a.write(Bytes::from_static(b"x"));
    packet(&mut a, now);
    let probe = a.deadline().unwrap();
    a.timeout(probe);
    packet(&mut a, probe);
    let retry = a.deadline().unwrap();
    a.timeout(retry);
    transfer(&mut a, &mut b, retry);
    let backed_off = a.deadline().unwrap() - retry;
    assert_eq!(backed_off, (retry - probe) * 2);
    let at = b.deadline().unwrap();
    transfer(&mut b, &mut a, at);
    assert!(a.tx.empty());
    a.write(Bytes::from_static(b"y"));
    packet(&mut a, at);
    assert_eq!(a.deadline(), Some(at + backed_off));
}

#[test]
fn withdrawn_last_gap() {
    let mut now = Instant::now();
    let (mut a, b) = pair(now, true);
    let base = a.tx.last;
    for _ in 0..3 {
        assert!(a.write(Bytes::from_static(b"x")).is_none());
        packet(&mut a, now);
    }
    now += Duration::from_millis(20);
    let mut report = [0; 32];
    put32(&mut report, 16, base.0);
    put32(&mut report, 20, 3);
    put16(&mut report, 24, 1);
    put16(&mut report, 28, 2);
    put16(&mut report, 30, 3);
    b.header.finish(&mut report, SACK, 0, 16);
    a.receive(&mut report, now);
    // The final gap block disappears. All three bytes are outstanding again.
    put16(&mut report, 24, 0);
    let n = b.header.finish(&mut report, SACK, 0, 12);
    a.receive(&mut report[..n], now);
    assert!(a.write(Bytes::from_static(b"y")).is_none());
    // The last was reported once, so the two sent before it go again. The
    // peer's window has no room for the fourth byte.
    for n in 1..=2 {
        assert_eq!(u32_at(&packet(&mut a, now), 16), base.plus(n).0);
    }
    assert!(next_packet(&mut a, now).is_none());
    put32(&mut report, 16, base.next().0);
    b.header.finish(&mut report, SACK, 0, 12);
    a.receive(&mut report[..n], now);
    // The third left before a retransmission that has arrived.
    for n in 3..=4 {
        assert_eq!(u32_at(&packet(&mut a, now), 16), base.plus(n).0);
    }
}

#[test]
fn reset_then_shutdown() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    a.write(Bytes::from_static(b"bytes"));
    a.close(now);
    assert_eq!(transfer(&mut a, &mut b, now)[12], DATA);
    assert!(next_packet(&mut a, now).is_none());
    let ack = b.deadline().unwrap();
    assert_eq!(transfer(&mut b, &mut a, ack)[12], SACK);
    let reset = transfer(&mut a, &mut b, ack);
    assert_eq!(reset[12], RE_CONFIG);
    assert_eq!(u32_at(&reset, 28), a.tx.last.0);
    while a.state() == State::Closing || b.state() == State::Closing {
        let mut progress = false;
        for left in [false, true] {
            let (from, to) = if left {
                (&mut a, &mut b)
            } else {
                (&mut b, &mut a)
            };
            while let Some(mut p) = next_packet(from, ack) {
                to.receive(&mut p, ack);
                progress = true;
            }
        }
        assert!(progress);
    }
    assert_eq!(a.state(), State::Closed(Reason::Shutdown));
    assert_eq!(b.state(), State::Closed(Reason::Shutdown));
    // This entire exchange fits within a single control reply window.
    let replies = a.reply_limit.0.len().max(b.reply_limit.0.len());
    let resets = a.reset_limit.0.len().max(b.reset_limit.0.len());
    eprintln!("SCTP shutdown peak, {replies}/50 replies, {resets}/{MAX_RESETS} resets");
    assert!((1..50).contains(&replies));
    assert!((1..MAX_RESETS).contains(&resets));
    let (mut a, _) = pair(now, false);
    a.close(now);
    a.timeout(now + Duration::from_secs(2));
    assert_eq!(packet(&mut a, now + Duration::from_secs(2))[12], ABORT);
}

#[test]
fn data_crossing_shutdown_gets_an_updated_shutdown_immediately() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    a.resets = false;
    b.write(Bytes::from_static(b"last"));
    let mut data = packet(&mut b, now);
    a.close(now);
    assert_eq!(transfer(&mut a, &mut b, now)[12], SHUTDOWN);
    assert!(next_packet(&mut b, now).is_none());
    a.receive(&mut data, now);
    assert_eq!(a.read().unwrap(), "last");
    let updated = transfer(&mut a, &mut b, now);
    assert_eq!(updated[12], SHUTDOWN);
    assert_eq!(u32_at(&updated, 16), b.tx.last.0);
    assert_eq!(transfer(&mut b, &mut a, now)[12], SHUTDOWN_ACK);
    assert_eq!(transfer(&mut a, &mut b, now)[12], SHUTDOWN_COMPLETE);
    assert_eq!(a.state(), State::Closed(Reason::Shutdown));
    assert_eq!(b.state(), State::Closed(Reason::Shutdown));
}

#[test]
fn shutdown_retains_the_gap_report_and_retransmits_the_latest_tsn() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, false);
    a.resets = false;
    b.write(Bytes::from_static(b"first"));
    let mut first = packet(&mut b, now);
    b.write(Bytes::from_static(b"next"));
    let mut next = packet(&mut b, now);
    a.close(now);
    let old = packet(&mut a, now);
    a.receive(&mut next, now);
    assert_eq!(packet(&mut a, now), old);
    let gaps = packet(&mut a, now);
    assert_eq!(gaps[12], SACK);
    assert_eq!(u16_at(&gaps, 24), 1);
    a.receive(&mut first, now);
    let updated = packet(&mut a, now);
    assert_eq!(updated[12], SHUTDOWN);
    assert_eq!(u32_at(&updated, 16), b.tx.last.0);
    let retry = a.flight.as_ref().unwrap().deadline.unwrap();
    a.timeout(retry);
    assert_eq!(packet(&mut a, retry), updated);
}

#[test]
fn simultaneous_shutdown_tolerates_one_lost_ack() {
    let now = Instant::now();
    for lose_left in [true, false] {
        let (mut a, mut b) = pair(now, true);
        // The stream reset exchange is optional. Cross two actual SHUTDOWNs.
        for side in [&mut a, &mut b] {
            side.resets = false;
            side.close(now);
        }
        let mut left = packet(&mut a, now);
        let mut right = packet(&mut b, now);
        assert_eq!((left[12], right[12]), (SHUTDOWN, SHUTDOWN));
        a.receive(&mut right, now);
        b.receive(&mut left, now);
        let (lost, delivered) = if lose_left {
            (&mut a, &mut b)
        } else {
            (&mut b, &mut a)
        };
        assert_eq!(packet(lost, now)[12], SHUTDOWN_ACK);
        assert_eq!(transfer(delivered, lost, now)[12], SHUTDOWN_ACK);
        assert_eq!(transfer(lost, delivered, now)[12], SHUTDOWN_COMPLETE);
        assert_eq!(a.state(), State::Closed(Reason::Shutdown));
        assert_eq!(b.state(), State::Closed(Reason::Shutdown));
    }
}

#[test]
fn only_a_completed_reset_can_be_replayed() {
    let now = Instant::now();
    let (a, mut b) = pair(now, false);
    let seq = b.peer_sequence;
    for (id, result) in [
        (seq.prev(), 5),
        (seq.next(), 5),
        (seq, 1),
        (seq, 1),
        (seq.prev(), 5),
    ] {
        let mut reset = [0; 36];
        reset[16..20].copy_from_slice(&[0, 13, 0, 18]);
        put32(&mut reset, 20, id.0);
        put32(&mut reset, 28, a.tx.last.0);
        put16(&mut reset, 32, a.tx.sid + 2);
        a.header.finish(&mut reset, RE_CONFIG, 0, 18);
        b.receive(&mut reset, now);
        let reply = packet(&mut b, now);
        assert_eq!(reply[12], RE_CONFIG);
        assert_eq!(u32_at(&reply, 20), id.0);
        assert_eq!(u32_at(&reply, 24), result);
    }
    assert_eq!(b.peer_sequence, seq.next());
    assert_eq!(b.state(), State::Open);
}

#[test]
fn path_change_retains_data_without_sampling_the_old_path() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, true);
    a.write(Bytes::from_static(b"first"));
    transfer(&mut a, &mut b, now);
    a.path_changed();
    let at = b.deadline().unwrap();
    transfer(&mut b, &mut a, at);
    assert!(a.tx.empty());
    assert_eq!(b.read().unwrap(), "first");
    a.write(Bytes::from_static(b"next"));
    transfer(&mut a, &mut b, at);
    assert_eq!(a.deadline(), Some(at + Duration::from_secs(1)));
    assert_eq!(b.read().unwrap(), "next");
}

#[test]
fn deferred_peer_reset() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now, false);
    a.write(Bytes::from_static(b"late"));
    let mut data = packet(&mut a, now);
    let mut reset = [0; 36];
    reset[16..20].copy_from_slice(&[0, 13, 0, 18]);
    put32(&mut reset, 20, b.peer_sequence.0);
    put32(&mut reset, 28, a.tx.last.0);
    put16(&mut reset, 32, a.tx.sid);
    a.header.finish(&mut reset, RE_CONFIG, 0, 18);
    b.receive(&mut reset, now);
    assert_eq!(u32_at(&packet(&mut b, now), 24), 6);
    assert_eq!(b.state(), State::Open);
    b.receive(&mut data, now);
    assert_eq!(b.state(), State::Closing);
    assert_eq!(b.read().unwrap(), "late");
    packet(&mut b, now);
    assert_eq!(u32_at(&packet(&mut b, now), 24), 1);
}

#[derive(Default)]
struct Network {
    packets: usize,
    drops: usize,
}

impl Network {
    fn send(&mut self, a: &mut Association, b: &mut Association, now: Instant) -> bool {
        let mut held = None;
        let start = self.packets;
        while let Some(mut p) = next_packet(a, now) {
            self.packets += 1;
            if self.packets % 20 == 7 {
                self.drops += 1;
                continue;
            }
            if self.packets % 13 == 3 {
                held = Some(p);
                continue;
            }
            b.receive(&mut p, now);
            if self.packets % 17 == 4 {
                b.receive(&mut p, now);
            }
            if let Some(mut prev) = held.take() {
                b.receive(&mut prev, now);
            }
        }
        if let Some(mut prev) = held {
            b.receive(&mut prev, now);
        }
        start != self.packets
    }
}

fn echo(total: usize) {
    let mut now = Instant::now();
    let (mut a, mut b) = pair(now, false);
    let mut net = Network::default();
    let block = Bytes::from((0..MIN_GRANT).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let (mut written, mut read) = (0, 0);
    let mut pending = None;
    while read < total {
        for peer in [&mut a, &mut b] {
            peer.timeout(now);
            assert_eq!(
                peer.state(),
                State::Open,
                "final={:?} read={read} written={written} packets={} window={} last={:?} left={:?}",
                peer.final_packet,
                net.packets,
                peer.tx.window,
                peer.tx.last,
                peer.rx.cumulative
            );
        }
        if written < total {
            let offset = written % block.len();
            let data = block.slice(offset..);
            written += data.len() - a.write(data).map_or(0, |rest| rest.len());
        }
        while let Some(bytes) = pending.take().or_else(|| b.read()) {
            pending = b.write(bytes);
            if pending.is_some() {
                break;
            }
        }
        let left = net.send(&mut a, &mut b, now);
        let right = net.send(&mut b, &mut a, now);
        while let Some(bytes) = a.read() {
            let mut data = &bytes[..];
            while !data.is_empty() {
                let offset = read % block.len();
                let n = data.len().min(block.len() - offset);
                assert_eq!(&data[..n], &block[offset..offset + n]);
                data = &data[n..];
                read += n;
            }
        }
        if left || right {
            now += Duration::from_millis(10);
        } else {
            now = [a.deadline(), b.deadline()]
                .into_iter()
                .flatten()
                .min()
                .expect("no event can advance the echo");
        }
    }
    assert_eq!(read, total);
    assert_eq!(net.drops, (net.packets + 13) / 20);
}

#[test]
fn loss_and_reordering() {
    echo(256 * 1024);
}

#[test]
#[ignore = "explicit, streaming 1 GiB SCTP acceptance run"]
fn gigabyte_echo() {
    echo(1024 * 1024 * 1024);
}

/// One way bulk transfer. Packets and SACKs each cross whole flights at a
/// time, as they reach a caller that takes all input before it sends.
struct Bulk {
    a: Association,
    b: Association,
    now: Instant,
    sacks: VecDeque<Vec<u8>>,
}

fn data_tsn(packet: &[u8]) -> Tsn {
    assert_eq!(packet[12], DATA);
    Tsn(u32_at(packet, 16))
}

impl Bulk {
    fn new() -> Self {
        let now = Instant::now();
        let (mut a, mut b) = pair(now, true);
        a.grant(2 * MAX_WINDOW, MAX_WINDOW);
        b.grant(2 * MAX_WINDOW, MAX_WINDOW);
        // Whole flights leave at one instant here. `Line` has the pacer.
        a.tx.unpaced();
        // Each states its larger window.
        while let Some(mut update) = next_packet(&mut a, now) {
            b.receive(&mut update, now);
        }
        let sacks = std::iter::from_fn(|| next_packet(&mut b, now)).collect();
        let mut bulk = Self { a, b, now, sacks };
        bulk.acknowledged(usize::MAX);
        bulk
    }

    /// The sender takes up to `most` of the SACKs that have arrived.
    fn acknowledged(&mut self, most: usize) {
        for mut sack in self.sacks.drain(..most.min(self.sacks.len())) {
            assert_eq!(sack[12], SACK);
            self.a.receive(&mut sack, self.now);
        }
    }

    /// The sender, never short of data, sends at most `most` packets.
    fn send(&mut self, most: usize) -> Vec<Vec<u8>> {
        let mut sent = Vec::new();
        while sent.len() < most {
            // Whole chunks only, so that packets measure the window.
            while self.a.tx.write_room() >= 8 * (MTU - 28) {
                assert!(self.a.write(Bytes::from(vec![7; 8 * (MTU - 28)])).is_none());
            }
            let Some(p) = next_packet(&mut self.a, self.now) else {
                break;
            };
            assert_eq!(p[12], DATA);
            sent.push(p);
        }
        sent
    }

    /// They all arrive and are read, and the receiver's SACKs start back.
    fn deliver(&mut self, sent: Vec<Vec<u8>>, each: bool) {
        self.now += Duration::from_millis(10);
        for mut p in sent {
            self.b.receive(&mut p, self.now);
            if each {
                self.b.rx.acknowledge(self.now);
            }
        }
        while self.b.read().is_some() {}
        self.now += Duration::from_millis(10);
        self.b.timeout(self.now);
        while let Some(sack) = next_packet(&mut self.b, self.now) {
            self.sacks.push_back(sack);
        }
    }

    /// One round trip. Returns the packets of its flight.
    fn round(&mut self) -> usize {
        self.acknowledged(usize::MAX);
        let sent = self.send(usize::MAX);
        let n = sent.len();
        self.deliver(sent, false);
        n
    }
}

#[test]
fn slow_start_doubles_each_round_trip() {
    // All SACKs before the first send, or some between turns of sending.
    for (acks, turn) in [(usize::MAX, usize::MAX), (3, 4), (20, 16)] {
        let mut bulk = Bulk::new();
        let mut flights = Vec::new();
        for _ in 0..4 {
            let mut flight = Vec::new();
            loop {
                bulk.acknowledged(acks);
                let sent = bulk.send(turn);
                if sent.is_empty() && bulk.sacks.is_empty() {
                    break;
                }
                flight.extend(sent);
            }
            flights.push(flight.len());
            bulk.deliver(flight, true);
        }
        assert_eq!(flights, [10, 20, 40, 80], "{acks} SACKs, {turn} packets");
    }
}

#[test]
fn avoidance_adds_one_packet_each_round_trip() {
    let mut bulk = Bulk::new();
    for _ in 0..4 {
        bulk.round();
    }
    // A loss halves the window and ends slow start.
    bulk.acknowledged(usize::MAX);
    let mut sent = bulk.send(usize::MAX);
    let before = sent.len();
    sent.remove(0);
    bulk.deliver(sent, false);
    for _ in 0..3 {
        bulk.round();
    }
    let first = bulk.round();
    assert!(first < before * 2 / 3, "{first} after {before}");
    let mut last = first;
    // Each window comes back as many SACKs of two packets, all at once.
    for _ in 0..16 {
        let next = bulk.round();
        assert!((last..=last + 2).contains(&next), "{last} then {next}");
        last = next;
    }
    assert!((15..=17).contains(&(last - first)), "{first} to {last}");
}

#[test]
fn an_unfilled_window_does_not_grow() {
    let mut bulk = Bulk::new();
    for _ in 0..3 {
        bulk.round();
    }
    bulk.acknowledged(usize::MAX);
    let full = bulk.send(usize::MAX);
    let window = full.len();
    bulk.deliver(full, true);
    // Every few packets are acknowledged before the next few leave, so the
    // sender never reaches the end of its window again.
    for _ in 0..200 {
        bulk.acknowledged(usize::MAX);
        let sent = bulk.send(4);
        assert_eq!(sent.len(), 4);
        bulk.deliver(sent, true);
    }
    bulk.acknowledged(usize::MAX);
    let after = bulk.send(usize::MAX).len();
    assert!(after <= 3 * window, "{window} grew to {after}");
}

#[test]
fn a_gap_filled_later_in_the_same_batch_is_not_a_loss() {
    let mut bulk = Bulk::new();
    for _ in 0..4 {
        bulk.round();
    }
    bulk.acknowledged(usize::MAX);
    let mut sent = bulk.send(usize::MAX);
    let window = sent.len();
    let last = data_tsn(sent.last().unwrap());
    // Two packets arrive ten places late. Every packet is acknowledged, so
    // each of the two is reported missing far more than three times.
    let late: Vec<_> = sent.drain(..2).collect();
    sent.splice(10..10, late);
    bulk.deliver(sent, true);
    assert_eq!(bulk.sacks.len(), window);
    bulk.acknowledged(usize::MAX);
    let next = bulk.send(usize::MAX);
    assert!(
        next.iter().all(|p| data_tsn(p).after(last)),
        "retransmitted"
    );
    assert!(next.len() >= window, "{window} cut to {}", next.len());
    assert_eq!(bulk.a.retransmissions(), 0);
}

#[test]
fn a_gap_that_outlives_its_batch_is_one_loss() {
    let mut bulk = Bulk::new();
    for _ in 0..4 {
        bulk.round();
    }
    bulk.acknowledged(usize::MAX);
    let mut sent = bulk.send(usize::MAX);
    let window = sent.len();
    let lost = data_tsn(&sent.remove(0));
    bulk.deliver(sent, true);
    bulk.acknowledged(usize::MAX);
    let next = bulk.send(usize::MAX);
    assert_eq!(data_tsn(&next[0]), lost);
    assert!(next[1..].iter().all(|p| data_tsn(p).after(lost)));
    // One cut, to half of the window it was lost from.
    let half = window / 2;
    assert!(
        (half - 2..=half + 2).contains(&next.len()),
        "{window} to {}",
        next.len()
    );
    bulk.deliver(next, true);
    for _ in 0..3 {
        bulk.round();
    }
    assert_eq!(bulk.a.retransmissions(), 1);
}

impl Bulk {
    /// A path on which only 20 ms round trips have been measured, with all
    /// written data delivered.
    fn settled() -> Self {
        let mut bulk = Self::new();
        bulk.a.path_changed();
        for _ in 0..3 {
            bulk.round();
        }
        bulk.finish();
        bulk
    }

    fn finish(&mut self) {
        while !self.a.tx.empty() {
            self.acknowledged(usize::MAX);
            let sent = self.waiting();
            self.deliver(sent, true);
        }
        self.acknowledged(usize::MAX);
    }

    /// The packets that can leave now, with nothing more written.
    fn waiting(&mut self) -> Vec<Vec<u8>> {
        std::iter::from_fn(|| next_packet(&mut self.a, self.now)).collect()
    }

    /// Exactly `n` packets of new data.
    fn flight(&mut self, n: usize) -> Vec<Vec<u8>> {
        assert!(self.a.write(Bytes::from(vec![7; n * (MTU - 28)])).is_none());
        let sent = self.waiting();
        assert_eq!(sent.len(), n);
        sent
    }

    fn expire(&mut self) -> Duration {
        let from = std::mem::replace(&mut self.now, self.a.deadline().unwrap());
        self.a.timeout(self.now);
        self.now - from
    }
}

fn tsns(packets: &[Vec<u8>]) -> Vec<Tsn> {
    packets.iter().map(|p| data_tsn(p)).collect()
}

// RFC 8985 sections 7.2 to 7.4.1. The timeout would come after 200 ms.
#[test]
fn a_lost_end_of_a_flight_is_shown_by_one_probe() {
    let mut bulk = Bulk::settled();
    let mut sent = bulk.flight(10);
    let lost = tsns(&sent.split_off(7));
    bulk.deliver(sent, true);
    bulk.acknowledged(usize::MAX);
    assert!(bulk.waiting().is_empty());
    let wait = bulk.expire();
    assert_eq!(wait, Duration::from_millis(42), "two round trips");
    let probe = bulk.waiting();
    assert_eq!(tsns(&probe), lost[2..], "one packet, the last");
    bulk.deliver(probe, true);
    bulk.acknowledged(usize::MAX);
    // Two behind one that arrived: lost when a quarter round trip is over.
    let again = bulk.waiting();
    assert_eq!(tsns(&again), lost[..2]);
    bulk.deliver(again, true);
    bulk.acknowledged(usize::MAX);
    assert!(bulk.a.tx.empty());
}

// RFC 8985 section 7.4.2. The peer reports a duplicate when both arrive.
#[test]
fn a_probe_that_repairs_the_only_loss_reduces_the_window_once() {
    let mut windows = Vec::new();
    for late in [false, true] {
        let mut bulk = Bulk::settled();
        let mut sent = bulk.flight(10);
        let last = sent.split_off(9);
        bulk.deliver(sent, true);
        bulk.acknowledged(usize::MAX);
        bulk.expire();
        let mut probe = bulk.waiting();
        assert_eq!(tsns(&probe), tsns(&last));
        if late {
            probe.splice(..0, last);
        }
        bulk.deliver(probe, true);
        bulk.finish();
        // Too little to fill the window, so it does not grow.
        let more = bulk.flight(4);
        bulk.deliver(more, true);
        bulk.finish();
        windows.push(bulk.send(usize::MAX).len());
    }
    let [repaired, late] = windows[..] else {
        unreachable!()
    };
    assert!(
        (late * 4 / 10..=late * 6 / 10).contains(&repaired),
        "{repaired} against {late}"
    );
}

#[test]
fn a_probe_is_new_data_when_there_is_some() {
    let mut bulk = Bulk::settled();
    // More than a window, all of it lost.
    let lost = bulk.send(usize::MAX);
    assert!(bulk.waiting().is_empty());
    bulk.expire();
    let probe = bulk.waiting();
    assert_eq!(probe.len(), 1, "one packet past the window");
    assert_eq!(data_tsn(&probe[0]), data_tsn(lost.last().unwrap()).next());
    bulk.deliver(probe, true);
    bulk.acknowledged(usize::MAX);
    let again = bulk.waiting();
    assert_eq!(tsns(&again)[..lost.len()], tsns(&lost));
}

// RFC 8985 section 6.2: the retransmission is lost once a chunk sent after
// it has arrived. The timeout is not needed.
#[test]
fn a_lost_retransmission_goes_again_a_round_trip_later() {
    let mut bulk = Bulk::settled();
    let mut sent = bulk.send(usize::MAX);
    let lost = data_tsn(&sent.remove(0));
    bulk.deliver(sent, true);
    for n in 1..=3 {
        bulk.acknowledged(usize::MAX);
        let mut next = bulk.send(usize::MAX);
        assert_eq!(data_tsn(&next.remove(0)), lost);
        assert!(next.iter().all(|p| data_tsn(p).after(lost)));
        assert_eq!(bulk.a.retransmissions(), n);
        bulk.deliver(next, true);
    }
}

// RFC 5681 section 4.3: the loss of a retransmission is one more reduction.
#[test]
fn each_loss_of_a_retransmission_reduces_the_window_once_more() {
    let mut bulk = Bulk::settled();
    let mut sent = bulk.send(usize::MAX);
    sent.remove(0);
    bulk.deliver(sent, true);
    let mut flights = Vec::new();
    for _ in 0..3 {
        bulk.acknowledged(usize::MAX);
        let mut next = bulk.send(usize::MAX);
        next.remove(0);
        flights.push(next.len());
        bulk.deliver(next, true);
    }
    for pair in flights.windows(2) {
        assert!(
            (pair[0] * 4 / 10..=pair[0] * 6 / 10).contains(&pair[1]),
            "{flights:?}"
        );
    }
}

#[test]
fn a_path_that_reorders_is_given_a_quarter_round_trip() {
    let mut bulk = Bulk::settled();
    // One packet arrives late, after the SACKs of three behind it.
    let mut sent = bulk.flight(10);
    let late = vec![sent.remove(0)];
    bulk.deliver(sent, true);
    bulk.acknowledged(usize::MAX);
    bulk.deliver(late, true);
    bulk.finish();
    let before = bulk.a.retransmissions();

    // From then on three are not enough. This one comes within 5 ms.
    let mut sent = bulk.flight(10);
    let mut late = sent.remove(0);
    bulk.deliver(sent, true);
    bulk.acknowledged(usize::MAX);
    assert!(bulk.waiting().is_empty());
    assert_eq!(bulk.a.deadline(), Some(bulk.now + Duration::from_millis(5)));
    bulk.b.receive(&mut late, bulk.now);
    bulk.a.receive(&mut packet(&mut bulk.b, bulk.now), bulk.now);
    assert!(bulk.a.tx.empty());
    assert_eq!(bulk.a.retransmissions(), before);

    // This one does not come, and needs no further SACK to be sent again.
    let mut sent = bulk.flight(10);
    let lost = data_tsn(&sent.remove(0));
    bulk.deliver(sent, true);
    bulk.acknowledged(usize::MAX);
    assert!(bulk.waiting().is_empty());
    assert_eq!(bulk.expire(), Duration::from_millis(5));
    assert_eq!(tsns(&bulk.waiting()), [lost]);
}

// RFC 9260 section 7.2.4 waits for three reports of a gap. A single one that
// shows three chunks past it is taken as the same evidence.
#[test]
fn one_sack_with_three_chunks_past_a_gap_is_a_loss() {
    for past in [2, 3] {
        let mut bulk = Bulk::settled();
        let mut sent = bulk.flight(past + 1);
        let lost = data_tsn(&sent.remove(0));
        bulk.deliver(sent, true);
        let last = bulk.sacks.pop_back().unwrap();
        assert_eq!(
            (u16_at(&last, 28), u16_at(&last, 30) as usize),
            (2, past + 1)
        );
        bulk.sacks = VecDeque::from([last]);
        bulk.acknowledged(usize::MAX);
        let again = bulk.waiting();
        if past == 3 {
            assert_eq!(tsns(&again), [lost]);
        } else {
            assert!(again.is_empty());
            assert_eq!(bulk.expire(), Duration::from_millis(5));
            assert_eq!(tsns(&bulk.waiting()), [lost]);
        }
    }
}

// RFC 9260 section 8.1 counts consecutive retransmissions to a peer, and
// starts again whenever the peer acknowledges DATA.
#[test]
fn many_losses_of_one_chunk_do_not_end_an_association_whose_peer_answers() {
    let mut bulk = Bulk::settled();
    let mut sent = bulk.send(usize::MAX);
    let lost = data_tsn(&sent.remove(0));
    bulk.deliver(sent, true);
    for _ in 0..20 {
        bulk.acknowledged(usize::MAX);
        let mut next = bulk.send(usize::MAX);
        assert_eq!(data_tsn(&next.remove(0)), lost);
        assert!(!next.is_empty());
        bulk.deliver(next, true);
        assert_eq!(bulk.a.state(), State::Open);
    }
    // Four expiries in a row, and then no more than a gap block, again and
    // again.
    for _ in 0..4 {
        bulk.acknowledged(usize::MAX);
        let mut sent = bulk.send(usize::MAX);
        for _ in 0..4 {
            bulk.expire();
            sent.extend(bulk.send(usize::MAX));
        }
        sent.retain(|p| data_tsn(p) != lost);
        assert!(!sent.is_empty());
        bulk.deliver(sent, true);
        assert_eq!(bulk.a.state(), State::Open);
    }
}

/// A path with a one way delay between two associations whose timers step a
/// millisecond at a time, as the driver's does.
struct Line {
    a: Association,
    b: Association,
    start: Instant,
    now: Instant,
    delay: Duration,
    forth: VecDeque<(Instant, Vec<u8>)>,
    back: VecDeque<(Instant, Vec<u8>)>,
    /// When each DATA packet left.
    left: Vec<(Duration, Tsn)>,
}

impl Line {
    fn new(delay: Duration) -> Self {
        let bulk = Bulk::new();
        let (mut a, mut b, now) = (bulk.a, bulk.b, bulk.now);
        a.path_changed();
        b.path_changed();
        a.tx.paced();
        Self {
            a,
            b,
            start: now,
            now,
            delay,
            forth: VecDeque::new(),
            back: VecDeque::new(),
            left: Vec::new(),
        }
    }

    /// Everything that can leave now does. The writer is never short of data.
    fn send(&mut self) {
        loop {
            while self.a.tx.write_room() >= MTU - 28 {
                assert!(self.a.write(Bytes::from(vec![7; MTU - 28])).is_none());
            }
            let Some(p) = next_packet(&mut self.a, self.now) else {
                break;
            };
            self.left.push((self.now - self.start, data_tsn(&p)));
            self.forth.push_back((self.now + self.delay, p));
        }
    }

    fn receive(&mut self) {
        while self.forth.front().is_some_and(|(at, _)| *at <= self.now) {
            let (_, mut p) = self.forth.pop_front().unwrap();
            self.b.receive(&mut p, self.now);
            while self.b.read().is_some() {}
        }
        self.b.timeout(self.now);
        while let Some(p) = next_packet(&mut self.b, self.now) {
            self.back.push_back((self.now + self.delay, p));
        }
    }

    /// The first step of the timer at or after `at`.
    fn tick(&self, at: Instant) -> Instant {
        let step = pace::TICK.as_nanos();
        let steps = at
            .saturating_duration_since(self.start)
            .as_nanos()
            .div_ceil(step);
        (self.start + Duration::from_nanos((steps * step) as u64)).max(self.now)
    }

    /// To the next arrival or timer, no later than `end`.
    fn advance(&mut self, end: Instant) {
        let arrivals = [self.forth.front(), self.back.front()];
        let arrivals = arrivals.into_iter().flatten().map(|(at, _)| *at);
        let timers = [self.a.deadline(), self.b.deadline()];
        let timers = timers.into_iter().flatten().map(|at| self.tick(at));
        self.now = arrivals.chain(timers).fold(end, Instant::min);
    }

    fn run(&mut self, time: Duration) {
        let end = self.now + time;
        while self.now < end {
            self.receive();
            while self.back.front().is_some_and(|(at, _)| *at <= self.now) {
                let (_, mut sack) = self.back.pop_front().unwrap();
                self.a.receive(&mut sack, self.now);
            }
            self.a.timeout(self.now);
            self.send();
            self.advance(end);
        }
    }

    /// One SACK for all that is out, and what leaves in the `time` after it.
    fn one_sack(&mut self, time: Duration) -> Vec<Duration> {
        self.now = self.forth.back().unwrap().0;
        self.receive();
        let mut sack = self.back.pop_back().unwrap().1;
        self.back.clear();
        self.now += self.delay;
        self.left.clear();
        let from = self.now;
        self.a.receive(&mut sack, from);
        let end = from + time;
        while self.now < end {
            self.a.timeout(self.now);
            self.send();
            let at = self.a.deadline().map_or(end, |at| self.tick(at));
            self.now = at.min(end);
        }
        let from = from - self.start;
        self.left.iter().map(|(at, _)| *at - from).collect()
    }
}

/// The most packets that left at one instant.
fn burst(left: &[Duration]) -> usize {
    left.chunk_by(|a, b| a == b).map(<[_]>::len).max().unwrap()
}

// RFC 9002 section 7.7. Only the timer wakes the sender here.
#[test]
fn a_window_released_by_one_sack_leaves_over_the_round_trip() {
    let mut line = Line::new(Duration::from_millis(10));
    line.run(Duration::from_millis(160));
    let left = line.one_sack(Duration::from_millis(20));
    let whole = left.len();
    assert!(whole > 100, "{whole}");
    // Five quarters of the window in a round trip.
    let step = whole * 5 / 4 / 20;
    assert!(
        burst(&left) <= 10.max(step + 2),
        "{} of {whole}",
        burst(&left)
    );
    let last = *left.last().unwrap();
    assert!(
        (Duration::from_millis(13)..Duration::from_millis(20)).contains(&last),
        "{whole} packets over {last:?}"
    );
}

#[test]
fn a_round_trip_under_a_timer_step_is_never_held_back() {
    let sent = |paced: bool| {
        let mut line = Line::new(Duration::from_micros(200));
        if !paced {
            line.a.tx.unpaced();
        }
        line.run(Duration::from_millis(8));
        line.left
    };
    let paced = sent(true);
    assert!(paced.len() > 4000, "{}", paced.len());
    assert_eq!(paced, sent(false));
}

// RFC 9002 section 7.8: the pacer's delay is not a want of data.
#[test]
fn a_paced_window_grows_as_an_unpaced_one_does() {
    let sent = |paced: bool| {
        let mut line = Line::new(Duration::from_millis(10));
        if !paced {
            line.a.tx.unpaced();
        }
        line.run(Duration::from_millis(200));
        line.left.len()
    };
    let (paced, unpaced) = (sent(true), sent(false));
    assert!(paced * 10 >= unpaced * 8, "{paced} against {unpaced}");
}

// RFC 9260 section 7.2.4: the first retransmission is not delayed. The rest
// are in flight packets as any other, which RFC 9002 section 7.7 paces.
#[test]
fn only_the_first_retransmission_does_not_wait_for_the_pacer() {
    let mut line = Line::new(Duration::from_millis(10));
    line.run(Duration::from_millis(160));
    line.now = line.forth.back().unwrap().0;
    let mut sent: Vec<_> = line.forth.drain(..).map(|(_, p)| p).collect();
    // One SACK for the first half, and one that shows two chunks missing.
    let mut rest = sent.split_off(sent.len() / 2);
    let lost: Vec<_> = rest.drain(..2).map(|p| data_tsn(&p)).collect();
    let mut sack = |packets: Vec<Vec<u8>>| {
        for mut p in packets {
            line.b.receive(&mut p, line.now);
        }
        while line.b.read().is_some() {}
        line.b.rx.acknowledge(line.now);
        let sacks = std::iter::from_fn(|| next_packet(&mut line.b, line.now));
        sacks.last().unwrap()
    };
    let (mut half, mut gap) = (sack(sent), sack(rest));
    line.now += line.delay;
    let now = line.now;
    line.left.clear();
    line.a.receive(&mut half, now);
    line.send();
    // The bucket is empty.
    assert!(line.left.len() >= 10 && line.a.tx.wake().unwrap() > now);
    line.left.clear();
    line.a.receive(&mut gap, now);
    line.send();
    assert_eq!(line.left, [(now - line.start, lost[0])]);
    line.now = line.a.deadline().unwrap();
    assert!(line.now > now && line.now < now + pace::TICK);
    line.a.timeout(line.now);
    line.send();
    assert_eq!(line.left.len(), 2, "one packet each time");
    assert_eq!(line.left[1].1, lost[1]);
}
