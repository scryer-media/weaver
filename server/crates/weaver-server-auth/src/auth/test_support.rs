// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What sign-in tests inject: a clock set by hand, random bytes that count up,
// the authenticator app behind one-time codes, and a passkey authenticator.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_lc_rs::digest::{SHA256, digest};
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use scryer_media_auth::otp::{OtpSecret, Profile};
use scryer_media_auth::{RandomSource, RandomUnavailable};
use weaver_json::{Value, json};

use super::clock::Clock;

// Seconds since the Unix epoch, moved only by the test.
#[derive(Clone)]
pub struct ManualClock(Arc<AtomicI64>);

impl ManualClock {
    pub fn at(now: i64) -> Self {
        Self(Arc::new(AtomicI64::new(now)))
    }

    pub fn advance(&self, seconds: i64) {
        self.0.fetch_add(seconds, Ordering::SeqCst);
    }

    pub fn seconds(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

impl Clock for ManualClock {
    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(u64::try_from(self.seconds()).unwrap_or(0))
    }
}

// Each draw is filled with one byte value, a new one every time.
#[derive(Default)]
pub struct CountingRandom(AtomicU8);

impl RandomSource for CountingRandom {
    fn fill(&self, buffer: &mut [u8]) -> Result<(), RandomUnavailable> {
        buffer.fill(self.0.fetch_add(1, Ordering::SeqCst));
        Ok(())
    }
}

// What an authenticator app that took the base32 `secret` shows at `now`.
pub fn authenticator_code(secret: &str, now: i64) -> String {
    let secret = OtpSecret::from_base32(secret).expect("a base32 secret");
    let profile = Profile::DEFAULT;
    let step = now / i64::from(profile.period_seconds());
    profile.code(&secret, u64::try_from(step).expect("a time step"))
}

const USER_PRESENT: u8 = 0x01;
const USER_VERIFIED: u8 = 0x04;
const BACKUP_ELIGIBLE: u8 = 0x08;
const BACKED_UP: u8 = 0x10;
const HAS_CREDENTIAL: u8 = 0x40;

// One passkey in software: it answers the way a browser hands an
// authenticator's answer over, as JSON. The public fields are what a test bends to get a wrong answer.
pub struct SoftwareAuthenticator {
    key: EcdsaKeyPair,
    pub credential_id: Vec<u8>,
    // The host it answers for; the one in the options when `None`.
    pub rp_id: Option<String>,
    // The page it says it was asked by.
    pub origin: String,
    pub user_handle: Vec<u8>,
    // Sent with each answer, and raised by one after it unless it is 0.
    pub counter: u32,
    pub user_verified: bool,
    pub backed_up: bool,
}

impl SoftwareAuthenticator {
    pub fn new(origin: &str, credential_id: &[u8]) -> Self {
        Self {
            key: EcdsaKeyPair::generate(&ECDSA_P256_SHA256_ASN1_SIGNING).expect("make a key"),
            credential_id: credential_id.to_vec(),
            rp_id: None,
            origin: origin.to_string(),
            user_handle: Vec::new(),
            counter: 0,
            user_verified: true,
            backed_up: false,
        }
    }

    // Makes the passkey `options`, a `CredentialCreationOptions`, asks for.
    pub fn register(&mut self, options: &Value) -> Value {
        let asked = &options["publicKey"];
        self.user_handle = URL_SAFE_NO_PAD
            .decode(asked["user"]["id"].as_str().expect("a user id"))
            .expect("a base64url user id");
        let rp_id = self.answered_host(&asked["rp"]["id"]);
        let mut data = self.authenticator_data(&rp_id, HAS_CREDENTIAL);
        data.extend_from_slice(&[0; 16]);
        data.extend_from_slice(
            &u16::try_from(self.credential_id.len())
                .expect("a short credential id")
                .to_be_bytes(),
        );
        data.extend_from_slice(&self.credential_id);
        data.extend_from_slice(&self.public_key());
        // {"fmt": "none", "attStmt": {}, "authData": data}
        let mut attestation = vec![0xa3];
        for (name, value) in [("fmt", &b"\x64none"[..]), ("attStmt", &b"\xa0"[..])] {
            cbor_text(&mut attestation, name);
            attestation.extend_from_slice(value);
        }
        cbor_text(&mut attestation, "authData");
        attestation.push(0x59);
        attestation.extend_from_slice(
            &u16::try_from(data.len())
                .expect("short authenticator data")
                .to_be_bytes(),
        );
        attestation.extend_from_slice(&data);
        let id = URL_SAFE_NO_PAD.encode(&self.credential_id);
        json!({
            "id": id,
            "rawId": id,
            "type": "public-key",
            "response": {
                "attestationObject": URL_SAFE_NO_PAD.encode(attestation),
                "clientDataJSON": URL_SAFE_NO_PAD.encode(
                    self.client_data("webauthn.create", &asked["challenge"]),
                ),
                "transports": ["internal"],
            },
            "clientExtensionResults": {},
        })
    }

    // Signs the sign-in `options`, a `CredentialRequestOptions`, asks for.
    pub fn sign_in(&mut self, options: &Value) -> Value {
        let asked = &options["publicKey"];
        let rp_id = self.answered_host(&asked["rpId"]);
        let data = self.authenticator_data(&rp_id, 0);
        let client_data = self.client_data("webauthn.get", &asked["challenge"]);
        let mut signed = data.clone();
        signed.extend_from_slice(digest(&SHA256, &client_data).as_ref());
        let signature = self
            .key
            .sign(&SystemRandom::new(), &signed)
            .expect("sign the answer");
        if self.counter > 0 {
            self.counter += 1;
        }
        let id = URL_SAFE_NO_PAD.encode(&self.credential_id);
        json!({
            "id": id,
            "rawId": id,
            "type": "public-key",
            "response": {
                "authenticatorData": URL_SAFE_NO_PAD.encode(data),
                "clientDataJSON": URL_SAFE_NO_PAD.encode(client_data),
                "signature": URL_SAFE_NO_PAD.encode(signature.as_ref()),
                "userHandle": URL_SAFE_NO_PAD.encode(&self.user_handle),
            },
            "clientExtensionResults": {},
        })
    }

    fn answered_host(&self, asked: &Value) -> String {
        self.rp_id
            .clone()
            .unwrap_or_else(|| asked.as_str().expect("a relying party id").to_string())
    }

    fn client_data(&self, kind: &str, challenge: &Value) -> Vec<u8> {
        json!({ "type": kind, "challenge": challenge, "origin": self.origin })
            .to_string()
            .into_bytes()
    }

    fn authenticator_data(&self, rp_id: &str, extra: u8) -> Vec<u8> {
        let mut flags = USER_PRESENT | BACKUP_ELIGIBLE | extra;
        if self.user_verified {
            flags |= USER_VERIFIED;
        }
        if self.backed_up {
            flags |= BACKED_UP;
        }
        let mut data = digest(&SHA256, rp_id.as_bytes()).as_ref().to_vec();
        data.push(flags);
        data.extend_from_slice(&self.counter.to_be_bytes());
        data
    }

    // The ES256 key as COSE: {1: 2, 3: -7, -1: 1, -2: x, -3: y}.
    fn public_key(&self) -> Vec<u8> {
        let point = self.key.public_key().as_ref();
        let mut key = vec![0xa5, 0x01, 0x02, 0x03, 0x26, 0x20, 0x01, 0x21, 0x58, 0x20];
        key.extend_from_slice(&point[1..33]);
        key.extend_from_slice(&[0x22, 0x58, 0x20]);
        key.extend_from_slice(&point[33..65]);
        key
    }
}

fn cbor_text(out: &mut Vec<u8>, text: &str) {
    out.push(0x60 + u8::try_from(text.len()).expect("a short name"));
    out.extend_from_slice(text.as_bytes());
}
