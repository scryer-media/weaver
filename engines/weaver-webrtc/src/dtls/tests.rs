// SPDX-License-Identifier: GPL-3.0-or-later
//! DTLS subset conformance map
//!
//! RFC 6347 §§4.1,4.2 record limits, sequence numbers, replay, fragments,
//! cookie and flight recovery — record::tests, fragments, cookie, lost_flight,
//! encrypted_records. ICE has already validated the path, so no server cookie.
//! RFC 5246 §§7.3–7.4.9 and RFC 7627 §§4–5 mutual authentication, transcript,
//! EMS and Finished — encrypted_records, pinned_leaf, signing_proof, missing_ems.
//! RFC 5288 §3 nonce and AAD — record::tests and encrypted_records.
//! RFC 5764 §4 use_srtp and RFC 8422 §§5.1–5.8 P-256 — negotiation.
//! RFC 8827 §§6.5–6.6 authenticated data only, no renegotiation — closing,
//! pinned_leaf and encrypted_records. No RTP, exporters, tickets or resumption.

use super::{wire::*, *};
use aws_lc_rs::{digest, signature};
use x509_parser::parse_x509_certificate;

const CREATED: i64 = 1_800_000_000;

fn peers(now: Instant) -> (Dtls, Dtls) {
    let client = Identity::generate(CREATED).unwrap();
    let server = Identity::generate(CREATED).unwrap();
    (
        Dtls::new(Role::Client, &client, server.fingerprint(), now, [1; 32]).unwrap(),
        Dtls::new(Role::Server, &server, client.fingerprint(), now, [2; 32]).unwrap(),
    )
}

fn drain(sender: &mut Dtls) -> Vec<Vec<u8>> {
    let mut packets = Vec::new();
    let mut out = Vec::new();
    while sender.transmit(&mut out).unwrap() {
        packets.push(std::mem::take(&mut out));
    }
    packets
}

fn feed(receiver: &mut Dtls, packets: Vec<Vec<u8>>, now: Instant) -> Result<(), Error> {
    for mut packet in packets {
        receiver.receive(&mut packet, now, |_| panic!("unexpected application data"))?;
    }
    Ok(())
}

fn pair(now: Instant) -> (Dtls, Dtls) {
    let (mut c, mut s) = peers(now);
    for _ in 0..2 {
        feed(&mut s, drain(&mut c), now).unwrap();
        feed(&mut c, drain(&mut s), now).unwrap();
    }
    assert!(c.is_connected() && s.is_connected());
    assert_eq!(c.deadline(), None);
    assert_eq!(s.deadline(), None);
    (c, s)
}

fn seal(sender: &mut Dtls, bytes: &[u8]) -> Vec<u8> {
    let mut packet = vec![0; HEADROOM];
    packet.extend_from_slice(bytes);
    sender.seal(&mut packet).unwrap();
    packet
}

#[test]
fn certificate_validity_rotation_and_self_signature() {
    let identity = Identity::generate(CREATED).unwrap();
    let (remaining, cert) = parse_x509_certificate(identity.certificate()).unwrap();
    assert!(remaining.is_empty());
    assert_eq!(cert.raw_serial().len(), 16);
    assert_eq!(cert.validity().not_before.timestamp(), CREATED - 86400);
    assert_eq!(cert.validity().not_after.timestamp(), CREATED + 30 * 86400);
    assert!(!identity.needs_rotation(CREATED + 15 * 86400 - 1));
    assert!(identity.needs_rotation(CREATED + 15 * 86400));
    let signer = signature::UnparsedPublicKey::new(
        &signature::ECDSA_P256_SHA256_ASN1,
        cert.public_key().subject_public_key.data.as_ref(),
    );
    signer
        .verify(
            cert.tbs_certificate.as_ref(),
            cert.signature_value.data.as_ref(),
        )
        .unwrap();
    assert_eq!(
        identity.fingerprint(),
        digest::digest(&digest::SHA256, identity.certificate()).as_ref()
    );
    assert!(matches!(Identity::generate(i64::MAX), Err(Error::Date)));
}

#[test]
fn duplicate_and_unoffered_extensions() {
    // Independent encodings of signature_algorithms and extended_master_secret.
    let client_prefix = &hello::client(&[4; 32], &[])[..42];
    let mut client = client_prefix.to_vec();
    let mut extensions = vec![0, 13, 0, 4, 0, 2, 4, 3, 0, 23, 0, 0];
    put16(&mut client, &extensions);
    assert!(hello::parse(&client, true).is_ok());
    extensions.extend_from_slice(&[0, 23, 0, 0]);
    client.truncate(client_prefix.len());
    put16(&mut client, &extensions);
    assert!(matches!(
        hello::parse(&client, true),
        Err(Error::Negotiation)
    ));
    for code in [23, 0xface] {
        let [hi, lo] = u16::to_be_bytes(code);
        let server = hello::server(&[1; 32], &[0, 23, 0, 0, hi, lo, 0, 0]);
        assert!(matches!(
            hello::parse(&server, false),
            Err(Error::Negotiation)
        ));
    }
}

#[test]
fn negotiation() {
    let client = hello::client(&[4; 32], &[]);
    let parsed = hello::parse(&client, true).unwrap();
    assert!(
        parsed
            .response
            .windows(9)
            .any(|p| p == [0, 14, 0, 5, 0, 2, 0, 1, 0])
    );
    let server = hello::server(&[1; 32], &parsed.response);
    assert!(hello::parse(&server, false).is_ok());
    for (body, is_client, positions) in
        [(&client, true, [1, 39, 41]), (&server, false, [1, 36, 37])]
    {
        for index in positions {
            let mut wrong = body.clone();
            wrong[index] ^= 1;
            assert!(matches!(
                hello::parse(&wrong, is_client),
                Err(Error::Negotiation)
            ));
        }
    }
    let mut unoffered = server;
    let index = unoffered
        .windows(9)
        .position(|w| w == [0, 14, 0, 5, 0, 2, 0, 1, 0])
        .unwrap();
    unoffered[index + 7] = 255;
    assert!(matches!(
        hello::parse(&unoffered, false),
        Err(Error::Negotiation)
    ));
    let mut wrong_curve = client;
    let group = wrong_curve
        .windows(8)
        .position(|p| p == [0, 10, 0, 4, 0, 2, 0, 23])
        .unwrap();
    wrong_curve[group + 7] = 29;
    assert!(matches!(
        hello::parse(&wrong_curve, true),
        Err(Error::Negotiation)
    ));
}

#[test]
fn missing_ems() {
    let mut client = hello::client(&[0; 32], &[]);
    let index = client.windows(4).position(|p| p == [0, 23, 0, 0]).unwrap();
    client[index + 1] = 250;
    assert!(matches!(
        hello::parse(&client, true),
        Err(Error::MissingEms)
    ));
    let server = hello::server(&[0; 32], &[]);
    assert!(matches!(
        hello::parse(&server, false),
        Err(Error::MissingEms)
    ));
}

#[test]
fn application_plaintext_round_trips_at_every_datagram_size() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now);
    let data: Vec<_> = (0..MAX_DATAGRAM - OVERHEAD).map(|i| i as u8).collect();
    for len in 1..=data.len() {
        let (sender, receiver) = if len.is_multiple_of(2) {
            (&mut a, &mut b)
        } else {
            (&mut b, &mut a)
        };
        let mut packet = seal(sender, &data[..len]);
        assert_eq!(packet.len(), len + OVERHEAD);
        let mut delivered = 0;
        receiver
            .receive(&mut packet, now, |bytes| {
                assert_eq!(bytes, &data[..len]);
                delivered += 1;
            })
            .unwrap();
        assert_eq!(delivered, 1);
    }
}

#[test]
fn encrypted_records() {
    let now = Instant::now();
    let (mut client, mut server) = pair(now);
    {
        let (sender, receiver) = (&mut client, &mut server);
        let first = seal(sender, b"one");
        let second = seal(sender, b"two");
        assert_eq!(first.len(), OVERHEAD + 3);
        assert_ne!(first[13..21], second[13..21]);
        let mut packet = [second, first.clone(), first].concat();
        let mut received = Vec::new();
        crate::budget::work::take();
        receiver
            .receive(&mut packet, now, |data| received.extend_from_slice(data))
            .unwrap();
        assert_eq!(received, b"twoone");
        assert_eq!(crate::budget::work::take().open.calls, 2);
    }
    let mut reply = seal(&mut server, b"reply");
    let mut delivered = false;
    client
        .receive(&mut reply, now, |data| delivered = data == b"reply")
        .unwrap();
    assert!(delivered);
    let mut spoof = vec![0; 13];
    spoof[..3].copy_from_slice(&[APPLICATION, 0xfe, 0xfd]);
    client
        .receive(&mut spoof, now, |_| panic!("plaintext accepted"))
        .unwrap();
    assert!(client.is_connected());
}

#[test]
fn encrypted_truncations_and_epochs() {
    let now = Instant::now();
    let (mut client, mut server) = pair(now);
    let mut packet = seal(&mut client, b"ok");
    for end in 0..packet.len() {
        server
            .receive(&mut packet[..end], now, |_| panic!("truncated"))
            .unwrap();
    }
    for epoch in [0, 2, 255] {
        packet[4] = epoch;
        server
            .receive(&mut packet, now, |_| panic!("wrong epoch"))
            .unwrap();
    }
    packet[4] = 1;
    let mut received = false;
    server
        .receive(&mut packet, now, |b| received = b == b"ok")
        .unwrap();
    assert!(received);
}

#[test]
fn authenticated_fatal_alert_and_renegotiation_are_terminal() {
    let now = Instant::now();
    for (kind, body, expected) in [
        (ALERT, vec![2, 40], Error::PeerAlert),
        (HANDSHAKE, vec![0; 12], Error::Unexpected),
    ] {
        let (mut client, mut server) = pair(now);
        let State::Connected(keys) = &mut server.state else {
            unreachable!()
        };
        let mut packet = vec![0; HEADROOM];
        packet.extend(body);
        keys.seal(kind, &mut packet).unwrap();
        assert_eq!(feed(&mut client, vec![packet], now), Err(expected));
        assert!(client.is_closed());
    }
}

#[test]
fn closing() {
    let now = Instant::now();
    let (mut client, mut server) = pair(now);
    client.close();
    feed(&mut server, drain(&mut client), now).unwrap();
    assert!(client.is_closed());
    assert!(!server.is_connected());
    let response = drain(&mut server);
    assert_eq!(response.len(), 1);
    assert!(server.is_closed());
}

#[test]
fn neither_role_accepts_an_empty_certificate_chain() {
    let now = Instant::now();
    for server_side in [false, true] {
        let (mut c, mut s) = peers(now);
        feed(&mut s, drain(&mut c), now).unwrap();
        let (sender, receiver) = if server_side {
            feed(&mut c, drain(&mut s), now).unwrap();
            (&mut c, &mut s)
        } else {
            (&mut s, &mut c)
        };
        let mut flight = drain(sender);
        let certificate = flight.iter_mut().find(|p| p[13] == CERTIFICATE).unwrap();
        let seq = u16::from_be_bytes([certificate[17], certificate[18]]);
        certificate.truncate(13);
        certificate[11..13].copy_from_slice(&15u16.to_be_bytes());
        certificate.extend_from_slice(&message_header(CERTIFICATE, seq, 3));
        certificate.extend_from_slice(&[0; 3]);
        assert_eq!(feed(receiver, flight, now), Err(Error::Certificate));
        assert!(receiver.is_closed());
    }
}

#[test]
fn pinned_leaf() {
    let now = Instant::now();
    let identity = Identity::generate(CREATED).unwrap();
    let (mut client, mut server) = peers(now);
    let mut impostor = Dtls::new(Role::Client, &identity, [0; 32], now, [0; 32]).unwrap();
    feed(&mut server, drain(&mut impostor), now).unwrap();
    let response = drain(&mut server);
    assert_eq!(
        feed(&mut impostor, response.clone(), now),
        Err(Error::Fingerprint)
    );
    assert!(impostor.is_closed());
    assert!(client.seal(&mut vec![0; HEADROOM]).is_err());
    drop(drain(&mut client));
    // The right leaf without a matching signed transcript is also refused.
    assert_eq!(feed(&mut client, response, now), Err(Error::Signature));
}

#[test]
fn signing_proof() {
    let now = Instant::now();
    for server_side in [false, true] {
        let (mut c, mut s) = peers(now);
        feed(&mut s, drain(&mut c), now).unwrap();
        let (sender, receiver, kind) = if server_side {
            feed(&mut c, drain(&mut s), now).unwrap();
            (&mut c, &mut s, CERTIFICATE_VERIFY)
        } else {
            (&mut s, &mut c, SERVER_EXCHANGE)
        };
        let mut flight = drain(sender);
        let signature = flight.iter_mut().find(|p| p[13] == kind).unwrap();
        *signature.last_mut().unwrap() ^= 1;
        assert_eq!(feed(receiver, flight, now), Err(Error::Signature));
        assert!(receiver.is_closed());
    }
}

#[test]
fn cookie() {
    let now = Instant::now();
    let (mut client, _) = peers(now);
    let initial = drain(&mut client).remove(0);
    let mut msg = message_header(VERIFY_REQUEST, 0, 6).to_vec();
    msg.extend_from_slice(&[0xfe, 0xff, 3, 1, 2, 3]);
    let mut record = Vec::new();
    PlainCounter::default()
        .write(&mut record, HANDSHAKE, &msg)
        .unwrap();
    feed(&mut client, vec![record], now).unwrap();
    let second = drain(&mut client).remove(0);
    let mut expected = initial[25..].to_vec();
    expected.splice(35..36, [3, 1, 2, 3]);
    assert_eq!(&second[25..], expected);
    assert_eq!(&second[17..19], &[0, 1]);
}

fn fragment(message: &[u8], from: usize, to: usize) -> Vec<u8> {
    let mut out = message[..12].to_vec();
    out[6..9].copy_from_slice(&(from as u32).to_be_bytes()[1..]);
    out[9..12].copy_from_slice(&((to - from) as u32).to_be_bytes()[1..]);
    out.extend_from_slice(&message[12 + from..12 + to]);
    out
}

#[test]
fn generated_handshake_record_groupings_preserve_the_transcript() {
    let now = Instant::now();
    for group in 1..=5 {
        let (mut client, mut server) = peers(now);
        feed(&mut server, drain(&mut client), now).unwrap();
        let records = drain(&mut server);
        let mut datagrams = Vec::new();
        for chunk in records.chunks(group) {
            let datagram = chunk.concat();
            assert!(datagram.len() <= MAX_DATAGRAM);
            datagrams.push(datagram);
        }
        feed(&mut client, datagrams, now).unwrap();
        feed(&mut server, drain(&mut client), now).unwrap();
        feed(&mut client, drain(&mut server), now).unwrap();
        assert!(client.is_connected() && server.is_connected());
        let payload = [group as u8; 32];
        let mut record = seal(&mut server, &payload);
        let mut received = Vec::new();
        client
            .receive(&mut record, now, |bytes| received.extend_from_slice(bytes))
            .unwrap();
        assert_eq!(received, payload);
    }
}

#[test]
fn fragments() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    feed(&mut s, drain(&mut c), now).unwrap();
    let mut flight = drain(&mut s);
    let certificate = flight.remove(1);
    let message = &certificate[13..];
    let mut counter = PlainCounter::default();
    for bytes in [
        fragment(message, 100, message.len() - 12),
        fragment(message, 0, 110),
    ] {
        let mut record = Vec::new();
        counter.write(&mut record, HANDSHAKE, &bytes).unwrap();
        flight.push(record);
    }
    flight.reverse();
    feed(&mut c, flight, now).unwrap();
    feed(&mut s, drain(&mut c), now).unwrap();
    feed(&mut c, drain(&mut s), now).unwrap();
    assert!(c.is_connected() && s.is_connected());

    let mut fragments = Fragments::default();
    let mut big = message_header(CERTIFICATE, 0, 0xff_ffff).to_vec();
    big[9..].copy_from_slice(&[0, 0, 1]);
    big.push(1);
    assert_eq!(
        fragments.insert(&mut Reader(&big), false),
        Err(Error::Budget)
    );
}

#[test]
fn fragmented_flight_restarts_with_fresh_record_numbers_after_a_partial_send() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    let mut first = Vec::new();
    assert!(c.transmit_bounded(&mut first, 80).unwrap());
    assert_eq!(first.len(), 80);
    assert_eq!(&first[19..22], &[0; 3]);
    feed(&mut s, vec![first.clone()], now).unwrap();

    let retry = c.deadline().unwrap();
    c.timeout(retry).unwrap();
    let mut packet = Vec::new();
    assert!(c.transmit_bounded(&mut packet, 80).unwrap());
    assert_ne!(packet[3..11], first[3..11]);
    assert_eq!(packet[13..], first[13..]);
    let mut packets = vec![packet.clone()];
    while c.transmit_bounded(&mut packet, 80).unwrap() {
        assert!(packet.len() <= 80);
        packets.push(packet.clone());
    }
    assert_eq!(c.retransmissions, 1);
    packets.reverse();
    feed(&mut s, packets, retry).unwrap();
    feed(&mut c, drain(&mut s), retry).unwrap();
    feed(&mut s, drain(&mut c), retry).unwrap();
    feed(&mut c, drain(&mut s), retry).unwrap();
    assert!(c.is_connected() && s.is_connected());
}

#[test]
fn recover_each_handshake_flight_independently() {
    for lost in 0..4 {
        let mut now = Instant::now();
        let (mut client, mut server) = peers(now);
        crate::budget::work::take();
        for flight in 0..4 {
            let (sender, receiver) = if flight % 2 == 0 {
                (&mut client, &mut server)
            } else {
                (&mut server, &mut client)
            };
            let mut packets = drain(sender);
            assert!(!packets.is_empty());
            if flight == lost {
                let next = if flight == 3 {
                    let at = receiver.deadline().unwrap();
                    receiver.timeout(at).unwrap();
                    feed(sender, drain(receiver), at).unwrap();
                    at
                } else {
                    let at = sender.deadline().unwrap();
                    sender.timeout(at).unwrap();
                    at
                };
                now = next;
                let resent = drain(sender);
                assert_eq!(resent.len(), packets.len());
                assert_ne!(resent[0][3..11], packets[0][3..11]);
                packets = resent;
            }
            feed(receiver, packets, now).unwrap();
            // Replaying a cached flight never repeats asymmetric work.
            let work = crate::budget::work::take();
            assert_eq!(work.sign.calls, usize::from(flight <= 1));
            assert_eq!(work.verify.calls, usize::from(matches!(flight, 1 | 2)));
            assert_eq!(work.agree.calls, work.verify.calls);
        }
        let peak = client.packets.max(server.packets);
        eprintln!("lost flight {lost}, peak {peak} of {MAX_PACKETS} handshake packets");
        assert!(peak < MAX_PACKETS);
        assert!(
            client.is_connected() && server.is_connected(),
            "flight {lost}"
        );
    }
}

#[test]
fn certificate_request_and_exchange_framing() {
    for (kind, expected) in [
        (CERTIFICATE_REQUEST, Error::Negotiation),
        (SERVER_DONE, Error::Unexpected),
        (CLIENT_EXCHANGE, Error::Length),
    ] {
        let now = Instant::now();
        let (mut client, mut server) = peers(now);
        feed(&mut server, drain(&mut client), now).unwrap();
        let (sender, receiver) = if kind == CLIENT_EXCHANGE {
            feed(&mut client, drain(&mut server), now).unwrap();
            (&mut client, &mut server)
        } else {
            (&mut server, &mut client)
        };
        let mut flight = drain(sender);
        let packet = flight
            .iter_mut()
            .find(|p| p[0] == HANDSHAKE && p[13] == kind)
            .unwrap();
        if kind == CERTIFICATE_REQUEST {
            packet[26] = 1; // RSA only
        } else {
            packet.push(0);
            let size = packet.len() - 13;
            packet[11..13].copy_from_slice(&(size as u16).to_be_bytes());
            let len = ((size - 12) as u32).to_be_bytes();
            packet[14..17].copy_from_slice(&len[1..]);
            packet[22..25].copy_from_slice(&len[1..]);
        }
        assert_eq!(feed(receiver, flight, now), Err(expected), "message {kind}");
        assert!(!receiver.is_connected());
    }
}

#[test]
fn lost_flight() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    let first = drain(&mut c);
    let later = c.deadline().unwrap();
    c.timeout(later).unwrap();
    let retry = drain(&mut c);
    assert_eq!(first[0][13..], retry[0][13..]);
    assert_ne!(first[0][3..11], retry[0][3..11]);
    feed(&mut s, retry, later).unwrap();
    feed(&mut c, drain(&mut s), later).unwrap();
    feed(&mut s, drain(&mut c), later).unwrap();
    let lost = drain(&mut s);
    let next = c.deadline().unwrap();
    c.timeout(next).unwrap();
    feed(&mut s, drain(&mut c), next).unwrap();
    let resent = drain(&mut s);
    assert_ne!(lost[1][13..21], resent[1][13..21]);
    feed(&mut c, resent, next).unwrap();
    assert!(c.is_connected() && s.is_connected());
}

// The peer repeating the flight ours answers resends ours once, with fresh
// record numbers, and at most once per retransmission period. A repeat from
// the flight still arriving resends nothing.
#[test]
fn a_repeated_peer_flight_resends_ours_once_per_period() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    let hello = drain(&mut c);
    feed(&mut s, hello.clone(), now).unwrap();
    let first = drain(&mut s);
    assert!(first.len() > 2);

    feed(&mut s, hello.clone(), now).unwrap();
    let resent = drain(&mut s);
    assert_eq!(resent.len(), first.len());
    for (old, new) in first.iter().zip(&resent) {
        assert_eq!(old[..3], new[..3]);
        assert_ne!(old[3..11], new[3..11]);
        assert_eq!(old[13..], new[13..]);
    }
    let half = now + INITIAL_RTO / 2;
    feed(&mut s, hello.clone(), half).unwrap();
    assert!(drain(&mut s).is_empty());
    feed(&mut s, hello.clone(), now + INITIAL_RTO).unwrap();
    assert_eq!(drain(&mut s).len(), first.len());

    // Part of the server's flight, then a repeat of its first message: the
    // client is still receiving that flight and resends nothing.
    let (last, partial) = first.split_last().unwrap();
    feed(&mut c, partial.to_vec(), now).unwrap();
    feed(&mut c, vec![first[0].clone()], now).unwrap();
    assert!(drain(&mut c).is_empty());
    feed(&mut c, vec![last.clone()], now).unwrap();
    let answer = drain(&mut c);
    assert!(!answer.is_empty());
    feed(&mut c, vec![last.clone()], now).unwrap();
    assert_eq!(drain(&mut c).len(), answer.len());
    feed(&mut s, answer, now).unwrap();
    feed(&mut c, drain(&mut s), now).unwrap();
    assert!(c.is_connected() && s.is_connected());
}

#[test]
fn wrong_finished_cannot_open_channel() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    feed(&mut s, drain(&mut c), now).unwrap();
    feed(&mut c, drain(&mut s), now).unwrap();
    // Alter verify_data before the client seals it, so the GCM tag is valid.
    c.flight.records.last_mut().unwrap().1[12] ^= 1;
    assert_eq!(feed(&mut s, drain(&mut c), now), Err(Error::Finished));
    assert!(s.is_closed());
    // One plaintext handshake_failure: the server had not changed cipher.
    let alert = drain(&mut s);
    assert_eq!(alert.len(), 1);
    assert_eq!(alert[0][..5], [ALERT, 254, 253, 0, 0]);
    assert_eq!(alert[0][13..], [2, 40]);
    assert!(drain(&mut s).is_empty());
}

// A failure after this side's ChangeCipherSpec, or once connected, sends one
// fatal alert sealed under the current epoch. The peer opens it as fatal.
#[test]
fn failures_send_one_sealed_fatal_alert_after_the_cipher_change() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    feed(&mut s, drain(&mut c), now).unwrap();
    feed(&mut c, drain(&mut s), now).unwrap();
    feed(&mut s, drain(&mut c), now).unwrap();
    assert!(s.is_connected());
    s.flight.records.last_mut().unwrap().1[12] ^= 1;
    assert_eq!(feed(&mut c, drain(&mut s), now), Err(Error::Finished));
    let alert = drain(&mut c);
    assert_eq!(alert.len(), 1);
    assert_eq!(alert[0][..5], [ALERT, 254, 253, 0, 1]);
    assert_eq!(alert[0].len(), OVERHEAD + 2);
    assert!(drain(&mut c).is_empty());
    assert_eq!(feed(&mut s, alert, now), Err(Error::PeerAlert));
    // A peer's own alert is never answered with one.
    assert!(drain(&mut s).is_empty());

    let (mut client, mut server) = pair(now);
    let State::Connected(keys) = &mut server.state else {
        unreachable!()
    };
    let mut packet = vec![0; HEADROOM];
    packet.extend([0; 12]);
    keys.seal(HANDSHAKE, &mut packet).unwrap();
    assert_eq!(feed(&mut client, vec![packet], now), Err(Error::Unexpected));
    let alert = drain(&mut client);
    assert_eq!(alert.len(), 1);
    assert_eq!(alert[0][..5], [ALERT, 254, 253, 0, 1]);
    assert_eq!(feed(&mut server, alert, now), Err(Error::PeerAlert));
}

#[test]
fn finished_before_change_cipher_spec_waits_for_retry() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    feed(&mut s, drain(&mut c), now).unwrap();
    feed(&mut c, drain(&mut s), now).unwrap();
    let mut flight = drain(&mut c);
    flight.reverse();
    feed(&mut s, flight, now).unwrap();
    assert!(!s.is_connected());
    let next = c.deadline().unwrap();
    c.timeout(next).unwrap();
    feed(&mut s, drain(&mut c), next).unwrap();
    feed(&mut c, drain(&mut s), next).unwrap();
    assert!(c.is_connected() && s.is_connected());
}

#[test]
fn reject_conflicting_overlap_and_malformed_lengths() {
    let mut message = message_header(CERTIFICATE, 0, 12).to_vec();
    message.extend_from_slice(&[1; 12]);
    let mut fragments = Fragments::default();
    fragments
        .insert(&mut Reader(&fragment(&message, 0, 8)), false)
        .unwrap();
    assert!(fragments.pop().is_none());
    message[18] ^= 1;
    assert_eq!(
        fragments.insert(&mut Reader(&fragment(&message, 4, 12)), false),
        Err(Error::Conflict)
    );
    let hello = hello::client(&[2; 32], &[]);
    for len in 0..hello.len() {
        assert!(hello::parse(&hello[..len], true).is_err());
    }
    for len in 0..message.len() {
        assert!(
            Fragments::default()
                .insert(&mut Reader(&message[..len]), false)
                .is_err()
        );
    }
}

#[test]
fn early_application_cannot_cancel_the_server_finished() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    feed(&mut s, drain(&mut c), now).unwrap();
    feed(&mut c, drain(&mut s), now).unwrap();
    feed(&mut s, drain(&mut c), now).unwrap();
    let State::Connecting(hs) = &mut c.state else {
        panic!()
    };
    let mut early = vec![0; HEADROOM + 12];
    hs.pending_keys()
        .unwrap()
        .seal(APPLICATION, &mut early)
        .unwrap();
    feed(&mut s, vec![early], now).unwrap();
    let last = drain(&mut s);
    assert_eq!(last.len(), 2);
    feed(&mut c, last, now).unwrap();
    assert!(c.is_connected());
}

#[test]
fn oversize_datagrams_are_dropped_before_record_processing() {
    let now = Instant::now();
    let (mut c, mut s) = pair(now);
    let original = seal(&mut c, b"payload");
    let mut oversized = original.clone();
    oversized.resize(MAX_DATAGRAM + 1, 0);
    feed(&mut s, vec![oversized], now).unwrap();
    let mut received = false;
    s.receive(&mut original.clone(), now, |data| {
        received = data == b"payload"
    })
    .unwrap();
    assert!(received);
}

#[test]
fn application_record_must_fit_the_datagram() {
    let now = Instant::now();
    let (mut client, mut server) = pair(now);
    let first = seal(&mut client, b"first");
    let number = u64::from_be_bytes(first[3..11].try_into().unwrap());
    let payload = MAX_DATAGRAM - OVERHEAD;
    let mut packet = vec![0x42; HEADROOM + payload + 1];
    assert_eq!(client.seal(&mut packet), Err(Error::Length));
    assert!(packet.iter().all(|&b| b == 0x42));
    packet.pop();
    client.seal(&mut packet).unwrap();
    assert_eq!(packet.len(), MAX_DATAGRAM);
    assert_eq!(
        u64::from_be_bytes(packet[3..11].try_into().unwrap()),
        number + 1
    );
    let mut delivered = false;
    server
        .receive(&mut packet, now, |data| {
            assert_eq!(data.len(), payload);
            assert!(data.iter().all(|&b| b == 0x42));
            delivered = true;
        })
        .unwrap();
    assert!(delivered);
}

fn plain_record(kind: u8, bytes: &[u8]) -> Vec<u8> {
    let mut packet = Vec::new();
    PlainCounter::default()
        .write(&mut packet, kind, bytes)
        .unwrap();
    packet
}

fn continue_handshake_after(packet: Vec<u8>) {
    let now = Instant::now();
    let (mut client, mut server) = peers(now);
    for side in [&mut client, &mut server] {
        let before = side.packets;
        assert_eq!(feed(side, vec![packet.clone()], now), Ok(()));
        assert_eq!(side.packets, before + 1);
    }
    for _ in 0..2 {
        feed(&mut server, drain(&mut client), now).unwrap();
        feed(&mut client, drain(&mut server), now).unwrap();
    }
    assert!(client.is_connected() && server.is_connected());
}

#[test]
fn negotiation_drops_plaintext_alert() {
    continue_handshake_after(plain_record(ALERT, &[2, 40]));
}

#[test]
fn negotiation_drops_unknown_plaintext_record() {
    continue_handshake_after(plain_record(25, &[1]));
}

#[test]
fn negotiation_drops_malformed_plaintext_fragment() {
    continue_handshake_after(plain_record(HANDSHAKE, &[CLIENT_HELLO, 0, 0]));
}

#[test]
fn negotiation_drops_conflict_without_overwriting_a_partial_message() {
    let now = Instant::now();
    let (mut client, mut server) = peers(now);
    let hello = drain(&mut client).remove(0);
    let body = &hello[13..];
    let last = fragment(body, 20, body.len() - 12);
    let mut overlapping = fragment(body, 0, 24);
    overlapping[12] ^= 1;
    overlapping[32] ^= 1;
    for part in [last, overlapping, fragment(body, 0, 20)] {
        feed(&mut server, vec![plain_record(HANDSHAKE, &part)], now).unwrap();
    }
    feed(&mut client, drain(&mut server), now).unwrap();
    feed(&mut server, drain(&mut client), now).unwrap();
    feed(&mut client, drain(&mut server), now).unwrap();
    assert!(client.is_connected() && server.is_connected());
}

#[test]
fn negotiation_drops_charge_the_packet_limit() {
    let now = Instant::now();
    let (_, mut server) = peers(now);
    let mut packet = plain_record(ALERT, &[2, 40]);
    for _ in 0..MAX_PACKETS {
        server
            .receive(&mut packet, now, |_| unreachable!())
            .unwrap();
    }
    assert_eq!(
        server.receive(&mut packet, now, |_| unreachable!()),
        Err(Error::Budget)
    );
    assert!(server.is_closed());
}

#[test]
fn negotiation_authenticated_alert_remains_fatal() {
    let now = Instant::now();
    let (mut client, mut server) = peers(now);
    feed(&mut server, drain(&mut client), now).unwrap();
    feed(&mut client, drain(&mut server), now).unwrap();
    let mut penultimate = drain(&mut client);
    penultimate.pop(); // withhold Finished after sending ChangeCipherSpec
    feed(&mut server, penultimate, now).unwrap();
    let State::Connecting(hs) = &mut client.state else {
        panic!()
    };
    let mut record = vec![0; HEADROOM];
    record.extend([2, 40]);
    hs.pending_keys().unwrap().seal(ALERT, &mut record).unwrap();
    assert_eq!(feed(&mut server, vec![record], now), Err(Error::PeerAlert));
    assert!(server.is_closed());
}

#[test]
fn handshake_bounds() {
    let now = Instant::now();
    let (mut c, mut s) = peers(now);
    assert_eq!(c.timeout(now + HANDSHAKE_LIMIT), Err(Error::Timeout));
    for _ in 0..MAX_PACKETS {
        s.receive(&mut [], now, |_| {}).unwrap();
    }
    assert_eq!(s.receive(&mut [], now, |_| {}), Err(Error::Budget));
    assert!(c.is_closed() && s.is_closed());
}
