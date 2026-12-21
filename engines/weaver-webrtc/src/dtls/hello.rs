// SPDX-License-Identifier: GPL-3.0-or-later
//! DTLS 1.2 negotiation for one WebRTC data-only cipher suite.

use super::{
    Error,
    record::VERSION,
    wire::{Reader, put16},
};

const SUITE: [u8; 2] = [0xc0, 0x2b]; // TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
const GROUPS: u16 = 10;
const FORMATS: u16 = 11;
const SIGNATURES: u16 = 13;
const SRTP: u16 = 14;
const ALPN: u16 = 16;
const EMS: u16 = 23;
const VERSIONS: u16 = 43;
const RENEGOTIATION: u16 = 0xff01;
const SRTP_PROFILES: &[u8] = &[0, 1, 0, 7, 0, 8, 0, 2];
const WEBRTC: &[u8] = b"\x00\x07\x06webrtc";

fn extension(out: &mut Vec<u8>, code: u16, bytes: &[u8]) {
    out.extend_from_slice(&code.to_be_bytes());
    put16(out, bytes);
}

fn contains(pairs: &[u8], value: [u8; 2]) -> bool {
    let (pairs, tail) = pairs.as_chunks::<2>();
    tail.is_empty() && pairs.contains(&value)
}

pub(super) fn client(random: &[u8; 32], cookie: &[u8]) -> Vec<u8> {
    let mut hello = VERSION.to_vec();
    hello.extend_from_slice(random);
    hello.extend_from_slice(&[0, cookie.len() as u8]);
    hello.extend_from_slice(cookie);
    put16(&mut hello, &SUITE);
    hello.extend_from_slice(&[1, 0]);
    let mut ext = Vec::new();
    extension(&mut ext, RENEGOTIATION, &[0]);
    extension(&mut ext, GROUPS, &[0, 2, 0, 23]);
    extension(&mut ext, FORMATS, &[1, 0]);
    extension(&mut ext, SIGNATURES, &[0, 2, 4, 3]);
    extension(&mut ext, EMS, &[]);
    let mut profiles = Vec::new();
    put16(&mut profiles, SRTP_PROFILES);
    profiles.push(0);
    extension(&mut ext, SRTP, &profiles);
    extension(&mut ext, ALPN, WEBRTC);
    put16(&mut hello, &ext);
    hello
}

pub(super) fn server(random: &[u8; 32], extensions: &[u8]) -> Vec<u8> {
    let mut hello = VERSION.to_vec();
    hello.extend_from_slice(random);
    hello.push(0);
    hello.extend_from_slice(&SUITE);
    hello.push(0);
    put16(&mut hello, extensions);
    hello
}

pub(super) struct Hello {
    pub random: [u8; 32],
    pub response: Vec<u8>,
}

pub(super) fn parse(body: &[u8], client: bool) -> Result<Hello, Error> {
    let mut input = Reader(body);
    if input.take(2)? != VERSION {
        return Err(Error::Negotiation);
    }
    let random = input.take(32)?.try_into().map_err(|_| Error::Length)?;
    if input.vec8()?.len() > 32 {
        return Err(Error::Length);
    }
    let mut renegotiate = false;
    if client {
        input.vec8()?; // ICE has already proved return reachability.
        let ciphers = input.vec16()?;
        renegotiate = contains(ciphers, [0, 0xff]);
        if !contains(ciphers, SUITE) || !input.vec8()?.contains(&0) {
            return Err(Error::Negotiation);
        }
    } else if input.take(2)? != SUITE || input.byte()? != 0 {
        return Err(Error::Negotiation);
    }

    let mut extensions = Reader(input.vec16()?);
    input.end()?;
    let mut response = Vec::new();
    // One bit per extension code. A hostile hello may contain thousands
    // of empty unknown extensions. Do not allocate one node per code.
    let mut seen = [0u64; 1024];
    while !extensions.0.is_empty() {
        let code = extensions.short()?;
        let slot = &mut seen[usize::from(code / 64)];
        let bit = 1 << (code % 64);
        if *slot & bit != 0 {
            return Err(Error::Negotiation);
        }
        *slot |= bit;
        let bytes = extensions.vec16()?;
        let mut data = Reader(bytes);
        match code {
            GROUPS if client => {
                if !contains(data.vec16()?, [0, 23]) {
                    return Err(Error::Negotiation);
                }
            }
            SIGNATURES if client => {
                if !contains(data.vec16()?, [4, 3]) {
                    return Err(Error::Negotiation);
                }
            }
            VERSIONS if client => {
                if !contains(data.vec8()?, VERSION) {
                    return Err(Error::Negotiation);
                }
            }
            RENEGOTIATION => {
                if !data.vec8()?.is_empty() {
                    return Err(Error::Negotiation);
                }
                renegotiate = true;
            }
            EMS => extension(&mut response, EMS, &[]),
            FORMATS => {
                if !data.vec8()?.contains(&0) {
                    return Err(Error::Negotiation);
                }
                extension(&mut response, FORMATS, &[1, 0]);
            }
            SRTP => {
                let profiles = data.vec16()?;
                let mki = data.vec8()?;
                if !client && (profiles.len() != 2 || !mki.is_empty()) {
                    return Err(Error::Negotiation);
                }
                let profile = SRTP_PROFILES
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .find(|p| contains(profiles, **p))
                    .ok_or(Error::Negotiation)?;
                let mut chosen = vec![0, 2, profile[0], profile[1], mki.len() as u8];
                chosen.extend_from_slice(mki);
                extension(&mut response, SRTP, &chosen);
            }
            ALPN => {
                let mut names = Reader(data.vec16()?);
                let mut found = false;
                while !names.0.is_empty() {
                    let name = names.vec8()?;
                    if name.is_empty() {
                        return Err(Error::Negotiation);
                    }
                    found |= name == b"webrtc";
                }
                if !found || !client && bytes != WEBRTC {
                    return Err(Error::Negotiation);
                }
                extension(&mut response, ALPN, WEBRTC);
            }
            _ if client => continue,
            _ => return Err(Error::Negotiation),
        }
        data.end()?;
    }
    if seen[0] & (1 << EMS) == 0 {
        return Err(Error::MissingEms);
    }
    if client && seen[0] & (1 << SIGNATURES) == 0 {
        return Err(Error::Negotiation);
    }
    if renegotiate {
        extension(&mut response, RENEGOTIATION, &[0]);
    }
    Ok(Hello { random, response })
}
