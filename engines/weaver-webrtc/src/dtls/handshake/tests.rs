// SPDX-License-Identifier: GPL-3.0-or-later
use super::*;
use aws_lc_rs::hmac;

fn deliver(
    peer: &mut Handshake,
    outgoing: &mut Flight,
    bytes: &[u8],
) -> Result<Option<Keys>, Error> {
    let seq = u16::from_be_bytes([bytes[4], bytes[5]]);
    peer.advance(outgoing, bytes[0], seq, &bytes[12..])
}

// Independently expand the live shared secret with P_SHA256. Hash complete
// wire messages here, without using Transcript or the TLS PRF implementation.
fn reference_ems(exchange: &ServerExchange, point: &[u8], transcript: &[u8]) -> Vec<u8> {
    let public = agreement::UnparsedPublicKey::new(&agreement::ECDH_P256, point);
    let key = agreement::agree(&exchange.key, public, Error::Crypto, |raw| {
        Ok(hmac::Key::new(hmac::HMAC_SHA256, raw))
    })
    .unwrap();
    let mut seed = b"extended master secret".to_vec();
    seed.extend_from_slice(digest::digest(&digest::SHA256, transcript).as_ref());
    let mut a = seed.clone();
    let mut result = Vec::new();
    for _ in 0..2 {
        a = hmac::sign(&key, &a).as_ref().to_vec();
        let mut input = a.clone();
        input.extend_from_slice(&seed);
        result.extend_from_slice(hmac::sign(&key, &input).as_ref());
    }
    result.truncate(48);
    result
}

// Loopback data-channel handshakes with libdatachannel 0.25.0 and
// Pion WebRTC v4.2.30 as clients. Replay the signed public flights through
// CertificateVerify. Neither endpoint's private key is needed for this.
#[test]
fn recorded_peer_handshakes_verify_both_signatures() {
    use crate::dtls::record::Record;
    for (capture, server_pin, client_pin) in [
        (
            include_bytes!("libdatachannel.dtls").as_slice(),
            "68a91da5a41b330de31c1d8a8cc8ac4a29c11bc39a5b22efd5774b64fe094ee5",
            "7f43134f8538f3164e7fdfa47da4bd51c0379ac0bc47c3bbe55c9a8ed5ed0788",
        ),
        (
            include_bytes!("pion.dtls").as_slice(),
            "7e122c382bba84f3552a79587931ab44f87833fcdd7f0738a1642b02ecee027b",
            "c9afe3380bfac45d15186559872bec96363526d9a6a91205d2a875cf692bb85c",
        ),
    ] {
        let pin = |text: &str| {
            std::array::from_fn(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
        };
        let mut bytes = capture.to_vec();
        let mut rest = bytes.as_mut_slice();
        let mut tx = Transcript {
            digest: digest::Context::new(&digest::SHA256),
            seq: 0,
        };
        let mut next = |expected, seq: u16| {
            let (record, tail) = Record::take(std::mem::take(&mut rest)).unwrap();
            rest = tail;
            assert_eq!(record.kind, HANDSHAKE);
            assert!(!record.protected());
            let body = &record.body[12..];
            assert_eq!(
                &record.body[..12],
                &message_header(expected, seq, body.len())
            );
            let prior = tx.hash();
            tx.receive(expected, seq, body);
            (body.to_vec(), prior)
        };
        let randoms = Randoms {
            client: hello::parse(&next(CLIENT_HELLO, 0).0, true).unwrap().random,
            server: hello::parse(&next(SERVER_HELLO, 0).0, false)
                .unwrap()
                .random,
        };
        let server = peer_key(&next(CERTIFICATE, 1).0, &pin(server_pin)).unwrap();
        let params = next(SERVER_EXCHANGE, 2).0;
        assert_eq!(params[..4], [3, 0, 23, 65]);
        point(&params[4..69]).unwrap();
        server
            .verify(
                &randoms.parameters(&params[..69]),
                signature(&params[69..]).unwrap(),
            )
            .unwrap();
        check_request(&next(CERTIFICATE_REQUEST, 3).0).unwrap();
        assert!(next(SERVER_DONE, 4).0.is_empty());
        let client = peer_key(&next(CERTIFICATE, 1).0, &pin(client_pin)).unwrap();
        let exchange = next(CLIENT_EXCHANGE, 2).0;
        let mut body = Reader(&exchange);
        point(body.vec8().unwrap()).unwrap();
        body.end().unwrap();
        let (proof, hash) = next(CERTIFICATE_VERIFY, 3);
        client.verify(&hash, signature(&proof).unwrap()).unwrap();
        // The recorded Finished records are protected. Their contents are
        // verified in live runs, not inferred from the ciphertext here.
        let (change, tail) = Record::take(rest).unwrap();
        assert_eq!((change.kind, &*change.body), (CCS, [1].as_slice()));
        let (first, tail) = Record::take(tail).unwrap();
        let (second, tail) = Record::take(tail).unwrap();
        assert!(first.protected() && second.protected() && tail.is_empty());
    }
}

#[test]
fn cookie_transcript_and_extended_master_secret() {
    check_cookie_transcript(1);
}

#[test]
fn repeated_cookie_challenges_use_only_the_final_client_hello() {
    check_cookie_transcript(2);
}

fn check_cookie_transcript(challenges: u8) {
    let left = Identity::generate(1_800_000_000).unwrap();
    let right = Identity::generate(1_800_000_000).unwrap();
    let (mut up, mut down) = (Flight::default(), Flight::default());
    let mut c = Handshake::new(
        Role::Client,
        left.clone(),
        right.fingerprint(),
        [1; 32],
        &mut up,
    );
    let mut s = Handshake::new(Role::Server, right, left.fingerprint(), [2; 32], &mut down);
    // Simulate a server that made a stateless cookie challenge. Only the
    // repeated ClientHello and subsequent handshakes enter the digest.
    for seq in 0..challenges {
        c.advance(
            &mut up,
            VERIFY_REQUEST,
            seq.into(),
            &[0xfe, 0xff, 3, 1, 2, seq],
        )
        .unwrap();
        assert_eq!(up.records.len(), 1);
        let message = &up.records[0].1;
        assert_eq!(&message[4..6], &[0, seq + 1]);
        assert_eq!(&message[12..], hello::client(&[1; 32], &[1, 2, seq]));
    }
    s.transcript.seq = challenges.into();
    let mut transcript = up.records[0].1.to_vec();
    deliver(&mut s, &mut down, &transcript).unwrap();
    for (_, msg) in &down.records {
        transcript.extend_from_slice(msg);
        deliver(&mut c, &mut up, msg).unwrap();
    }
    let mut complete = false;
    for (kind, msg) in &up.records {
        if *kind == CCS {
            s.changed = true;
            continue;
        }
        transcript.extend_from_slice(msg);
        if msg[0] == CLIENT_EXCHANGE {
            let Step::Server(Server::Exchange(exchange, _)) = &s.step else {
                panic!()
            };
            let Step::Finished(client) = &c.step else {
                panic!()
            };
            let expected = reference_ems(exchange, &msg[13..], &transcript);
            assert!(
                constant_time::verify_slices_are_equal(client.secret.as_ref(), &expected).is_ok()
            );
        }
        complete = deliver(&mut s, &mut down, msg).unwrap().is_some();
    }
    assert!(complete);
    assert_eq!(
        c.transcript.hash().as_ref(),
        digest::digest(&digest::SHA256, &transcript).as_ref()
    );
    assert_eq!(down.records[0].0, CCS);
    c.changed = true;
    assert!(
        deliver(&mut c, &mut up, &down.records[1].1)
            .unwrap()
            .is_some()
    );
}

#[test]
fn both_roles_reject_compressed_and_off_curve_points() {
    let left = Identity::generate(1_800_000_000).unwrap();
    let right = Identity::generate(1_800_000_000).unwrap();
    for compressed in [false, true] {
        let mut point = vec![0; if compressed { 33 } else { 65 }];
        point[0] = if compressed { 2 } else { 4 };
        let expected = if compressed {
            Error::Negotiation
        } else {
            Error::Crypto
        };
        let (mut up, mut down) = (Flight::default(), Flight::default());
        let mut c = Handshake::new(
            Role::Client,
            left.clone(),
            right.fingerprint(),
            [1; 32],
            &mut up,
        );
        let mut s = Handshake::new(
            Role::Server,
            right.clone(),
            left.fingerprint(),
            [2; 32],
            &mut down,
        );
        deliver(&mut s, &mut down, &up.records[0].1).unwrap();
        // Sign the altered server parameters so a signature error cannot
        // mask a missing point check.
        let mut params = vec![3, 0, 23, point.len() as u8];
        params.extend_from_slice(&point);
        let randoms = Randoms {
            client: [1; 32],
            server: [2; 32],
        };
        let sig = right.sign(&randoms.parameters(&params)).unwrap();
        put_signature(&mut params, sig.as_ref());
        let result = down.records.iter().try_for_each(|(_, msg)| {
            if msg[0] == SERVER_EXCHANGE {
                c.advance(&mut up, SERVER_EXCHANGE, 2, &params)?;
            } else {
                deliver(&mut c, &mut up, msg)?;
            }
            Ok::<_, Error>(())
        });
        assert_eq!(result, Err(expected));
        s.advance(&mut down, CERTIFICATE, 1, &certificate(&left))
            .unwrap();
        let mut client_point = vec![point.len() as u8];
        client_point.extend_from_slice(&point);
        assert_eq!(
            s.advance(&mut down, CLIENT_EXCHANGE, 2, &client_point)
                .err(),
            Some(expected)
        );
    }
}
