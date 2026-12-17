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

#[test]
fn cookie_transcript_and_extended_master_secret() {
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
    c.advance(&mut up, VERIFY_REQUEST, 0, &[0xfe, 0xff, 3, 1, 2, 3])
        .unwrap();
    s.transcript.seq = 1;
    assert_eq!(up.records.len(), 1);
    let mut transcript = up.records[0].1.to_vec();
    assert_eq!(&transcript[4..6], &[0, 1]);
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
