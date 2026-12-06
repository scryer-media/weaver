// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// The SRP modulus Proton sends, checked against Proton's modulus signing
// key before it is used. proton-srp 0.8.4 (src/pgp_modulus.rs) hands this
// to an OpenPGP library; this module reads only the one shape Proton signs:
// a cleartext-signed message (RFC 9580 section 7) whose signature is a
// single version 4 EdDSA (legacy, algorithm 22) signature over SHA-256 or
// SHA-512, made by the key below. Anything else is refused.
//
// Translated from proton-srp 0.8.4 (src/pgp_modulus.rs and
// resources/server_public_key.asc), Copyright (c) 2025 Proton AG, MIT
// License; modified 2026-12-06: the OpenPGP library replaced by the parser
// below, the key pinned as its raw Ed25519 point. The MIT License:
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to permit
// persons to whom the Software is furnished to do so, subject to the
// following conditions:
//
// The above copyright notice and this permission notice shall be included
// in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN
// NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
// DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR
// OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE
// USE OR OTHER DEALINGS IN THE SOFTWARE.

use aws_lc_rs::digest;
use aws_lc_rs::signature::{ED25519, UnparsedPublicKey};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

// Proton's modulus signing key, `proton@srp.modulus`, primary key
// fingerprint 2480 9709 2B45 8509 C508  DAC0 3505 85C4 E951 8F26 (key id
// 350585C4E9518F26), as proton-srp 0.8.4 ships it in
// resources/server_public_key.asc:
//
//   -----BEGIN PGP PUBLIC KEY BLOCK-----
//
//   xjMEXAHLgxYJKwYBBAHaRw8BAQdAFurWXXwjTemqjD7CXjXVyKf0of7n9Ctm
//   L8v9enkzggHNEnByb3RvbkBzcnAubW9kdWx1c8J3BBAWCgApBQJcAcuDBgsJ
//   BwgDAgkQNQWFxOlRjyYEFQgKAgMWAgECGQECGwMCHgEAAPGRAP9sauJsW12U
//   MnTQUZpsbJb53d0Wv55mZIIiJL2XulpWPQD/V6NglBd96lZKBmInSXX/kXat
//   Sv+y0io+LR8i2+jV+AbOOARcAcuDEgorBgEEAZdVAQUBAQdAeJHUz1c9+KfE
//   kSIgcBRE3WuXC4oj5a2/U3oASExGDW4DAQgHwmEEGBYIABMFAlwBy4MJEDUF
//   hcTpUY8mAhsMAAD/XQD8DxNI6E78meodQI+wLsrKLeHn32iLvUqJbVDhfWSU
//   WO4BAMcm1u02t4VKw++ttECPt+HUgPUq5pqQWe5Q2cW4TMsE
//   =Y4Mw
//   -----END PGP PUBLIC KEY BLOCK-----
//
// The point below is the primary key's EdDSA public key with its 0x40
// prefix removed. The subkey is an encryption key and signs nothing.
pub const PROTON_MODULUS_KEY: [u8; 32] = [
    0x16, 0xea, 0xd6, 0x5d, 0x7c, 0x23, 0x4d, 0xe9, 0xaa, 0x8c, 0x3e, 0xc2, 0x5e, 0x35, 0xd5, 0xc8,
    0xa7, 0xf4, 0xa1, 0xfe, 0xe7, 0xf4, 0x2b, 0x66, 0x2f, 0xcb, 0xfd, 0x7a, 0x79, 0x33, 0x82, 0x01,
];
const PROTON_MODULUS_KEY_ID: [u8; 8] = [0x35, 0x05, 0x85, 0xc4, 0xe9, 0x51, 0x8f, 0x26];

// The most a signed modulus may be: the message is one 344-character line,
// the signature under 200 bytes of armor.
pub const MAX_SIGNED_MODULUS_LEN: usize = 8 * 1024;
const MAX_SIGNATURE_PACKET_LEN: usize = 1024;

const BEGIN_MESSAGE: &str = "-----BEGIN PGP SIGNED MESSAGE-----";
const BEGIN_SIGNATURE: &str = "-----BEGIN PGP SIGNATURE-----";
const END_SIGNATURE: &str = "-----END PGP SIGNATURE-----";

const SIGNATURE_TAG: u8 = 2;
const CANONICAL_TEXT: u8 = 0x01;
const EDDSA_LEGACY: u8 = 22;
const SHA256: u8 = 8;
const SHA512: u8 = 10;
const SUBPACKET_CREATION_TIME: u8 = 2;
const SUBPACKET_ISSUER: u8 = 16;
const SUBPACKET_ISSUER_FINGERPRINT: u8 = 33;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModulusRefusal {
    // Not a cleartext-signed message, or one this reader does not take.
    Malformed,
    // A signature of a kind Proton does not make.
    Unsupported,
    // The signature does not verify against Proton's key.
    BadSignature,
}

// The modulus text, once its signature by Proton's key checks out.
pub fn verify_signed_modulus(message: &str) -> Result<String, ModulusRefusal> {
    verify_with_key(message, &PROTON_MODULUS_KEY)
}

pub fn verify_with_key(message: &str, key: &[u8; 32]) -> Result<String, ModulusRefusal> {
    if message.len() > MAX_SIGNED_MODULUS_LEN {
        return Err(ModulusRefusal::Malformed);
    }
    let parts = split(message)?;
    let packet = dearmor(&parts.armor)?;
    let signature = parse_signature(&packet)?;
    if !parts.hashes.is_empty() && !parts.hashes.contains(&signature.hash) {
        return Err(ModulusRefusal::Malformed);
    }
    let algorithm = match signature.hash {
        SHA256 => &digest::SHA256,
        SHA512 => &digest::SHA512,
        _ => return Err(ModulusRefusal::Unsupported),
    };
    let mut context = digest::Context::new(algorithm);
    context.update(parts.canonical.as_bytes());
    context.update(signature.hashed);
    // The version 4 trailer: version, 0xFF, the hashed part's length.
    let hashed_len =
        u32::try_from(signature.hashed.len()).map_err(|_| ModulusRefusal::Malformed)?;
    context.update(&[4, 0xff]);
    context.update(&hashed_len.to_be_bytes());
    let digest = context.finish();
    if digest.as_ref()[..2] != signature.prefix {
        return Err(ModulusRefusal::BadSignature);
    }
    UnparsedPublicKey::new(&ED25519, key)
        .verify(digest.as_ref(), &signature.rs)
        .map_err(|_| ModulusRefusal::BadSignature)?;
    Ok(parts.text)
}

struct Parts {
    // The signed text as the message shows it, lines joined with "\n".
    text: String,
    // The same text as OpenPGP hashes it: lines joined with CRLF, trailing
    // spaces and tabs removed, no final line ending.
    canonical: String,
    hashes: Vec<u8>,
    armor: Vec<String>,
}

fn split(message: &str) -> Result<Parts, ModulusRefusal> {
    let mut lines = message
        .split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line));
    if lines.next().map(str::trim_end) != Some(BEGIN_MESSAGE) {
        return Err(ModulusRefusal::Malformed);
    }
    // Armor headers: only `Hash:` belongs here.
    let mut hashes = Vec::new();
    loop {
        let line = lines.next().ok_or(ModulusRefusal::Malformed)?;
        if line.trim().is_empty() {
            break;
        }
        let names = line
            .strip_prefix("Hash:")
            .ok_or(ModulusRefusal::Malformed)?;
        for name in names.split(',') {
            hashes.push(match name.trim() {
                "SHA256" => SHA256,
                "SHA512" => SHA512,
                _ => return Err(ModulusRefusal::Unsupported),
            });
        }
    }
    let mut text_lines = Vec::new();
    let mut found_signature = false;
    for line in lines.by_ref() {
        if line.trim_end() == BEGIN_SIGNATURE {
            found_signature = true;
            break;
        }
        if line.starts_with("-----") {
            return Err(ModulusRefusal::Malformed);
        }
        text_lines.push(line.strip_prefix("- ").unwrap_or(line));
    }
    if !found_signature {
        return Err(ModulusRefusal::Malformed);
    }
    let mut armor = Vec::new();
    let mut ended = false;
    for line in lines {
        if ended {
            if !line.trim().is_empty() {
                return Err(ModulusRefusal::Malformed);
            }
            continue;
        }
        if line.trim_end() == END_SIGNATURE {
            ended = true;
            continue;
        }
        armor.push(line.to_owned());
    }
    if !ended {
        return Err(ModulusRefusal::Malformed);
    }
    let text = text_lines.join("\n");
    let canonical = text_lines
        .iter()
        .map(|line| line.trim_end_matches([' ', '\t']))
        .collect::<Vec<_>>()
        .join("\r\n");
    Ok(Parts {
        text,
        canonical,
        hashes,
        armor,
    })
}

// The signature's packet bytes from its armor: headers, a blank line, the
// base64 body and an optional checksum, which must match when present.
fn dearmor(armor: &[String]) -> Result<Vec<u8>, ModulusRefusal> {
    let mut lines = armor.iter().map(|line| line.trim());
    for line in lines.by_ref() {
        if line.is_empty() {
            break;
        }
        if !line.contains(": ") {
            return Err(ModulusRefusal::Malformed);
        }
    }
    let mut body = String::new();
    let mut checksum = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if checksum.is_some() {
            return Err(ModulusRefusal::Malformed);
        }
        if let Some(sum) = line.strip_prefix('=') {
            let sum = STANDARD
                .decode(sum)
                .map_err(|_| ModulusRefusal::Malformed)?;
            let sum: [u8; 3] = sum.try_into().map_err(|_| ModulusRefusal::Malformed)?;
            checksum = Some(sum);
            continue;
        }
        body.push_str(line);
        if body.len() > MAX_SIGNATURE_PACKET_LEN * 2 {
            return Err(ModulusRefusal::Malformed);
        }
    }
    let bytes = STANDARD
        .decode(&body)
        .map_err(|_| ModulusRefusal::Malformed)?;
    if bytes.len() > MAX_SIGNATURE_PACKET_LEN {
        return Err(ModulusRefusal::Malformed);
    }
    if let Some(sum) = checksum
        && crc24(&bytes).to_be_bytes()[1..] != sum
    {
        return Err(ModulusRefusal::Malformed);
    }
    Ok(bytes)
}

// RFC 9580 section 6.1.
fn crc24(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0x00b7_04ce;
    for byte in bytes {
        crc ^= u32::from(*byte) << 16;
        for _ in 0..8 {
            crc <<= 1;
            if crc & 0x0100_0000 != 0 {
                crc ^= 0x0186_4cfb;
            }
        }
    }
    crc & 0x00ff_ffff
}

struct Signature<'a> {
    hash: u8,
    // Version through the hashed subpackets: what the signature covers
    // after the text.
    hashed: &'a [u8],
    prefix: [u8; 2],
    // R then S, each 32 bytes.
    rs: [u8; 64],
}

// A cursor that refuses to read past its end.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], ModulusRefusal> {
        let end = self.at.checked_add(len).ok_or(ModulusRefusal::Malformed)?;
        let out = self
            .bytes
            .get(self.at..end)
            .ok_or(ModulusRefusal::Malformed)?;
        self.at = end;
        Ok(out)
    }
    fn byte(&mut self) -> Result<u8, ModulusRefusal> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<usize, ModulusRefusal> {
        let two = self.take(2)?;
        Ok(usize::from(u16::from_be_bytes([two[0], two[1]])))
    }
    fn done(&self) -> bool {
        self.at == self.bytes.len()
    }
}

// Exactly one signature packet, nothing after it.
fn parse_signature(bytes: &[u8]) -> Result<Signature<'_>, ModulusRefusal> {
    let mut reader = Reader { bytes, at: 0 };
    let header = reader.byte()?;
    if header & 0x80 == 0 {
        return Err(ModulusRefusal::Malformed);
    }
    let (tag, len) = if header & 0x40 != 0 {
        // New format: one-, two- or five-octet lengths; no partial lengths.
        let first = usize::from(reader.byte()?);
        let len = match first {
            0..=191 => first,
            192..=223 => ((first - 192) << 8) + usize::from(reader.byte()?) + 192,
            255 => {
                let four = reader.take(4)?;
                usize::try_from(u32::from_be_bytes([four[0], four[1], four[2], four[3]]))
                    .map_err(|_| ModulusRefusal::Malformed)?
            }
            _ => return Err(ModulusRefusal::Malformed),
        };
        (header & 0x3f, len)
    } else {
        let len = match header & 0x03 {
            0 => usize::from(reader.byte()?),
            1 => reader.u16()?,
            2 => {
                let four = reader.take(4)?;
                usize::try_from(u32::from_be_bytes([four[0], four[1], four[2], four[3]]))
                    .map_err(|_| ModulusRefusal::Malformed)?
            }
            _ => return Err(ModulusRefusal::Malformed),
        };
        ((header >> 2) & 0x0f, len)
    };
    if tag != SIGNATURE_TAG {
        return Err(ModulusRefusal::Unsupported);
    }
    let body = reader.take(len)?;
    if !reader.done() {
        // A second packet.
        return Err(ModulusRefusal::Malformed);
    }

    let mut body_reader = Reader { bytes: body, at: 0 };
    let version = body_reader.byte()?;
    let kind = body_reader.byte()?;
    let algorithm = body_reader.byte()?;
    let hash = body_reader.byte()?;
    if version != 4 || kind != CANONICAL_TEXT || algorithm != EDDSA_LEGACY {
        return Err(ModulusRefusal::Unsupported);
    }
    if hash != SHA256 && hash != SHA512 {
        return Err(ModulusRefusal::Unsupported);
    }
    let hashed_len = body_reader.u16()?;
    let hashed_subpackets = body_reader.take(hashed_len)?;
    let hashed = &body[..body_reader.at];
    let unhashed_len = body_reader.u16()?;
    let unhashed_subpackets = body_reader.take(unhashed_len)?;
    check_subpackets(hashed_subpackets, true)?;
    check_subpackets(unhashed_subpackets, false)?;
    let prefix = body_reader.take(2)?;
    let r = mpi(&mut body_reader)?;
    let s = mpi(&mut body_reader)?;
    if !body_reader.done() {
        return Err(ModulusRefusal::Malformed);
    }
    let mut rs = [0u8; 64];
    rs[32 - r.len()..32].copy_from_slice(r);
    rs[64 - s.len()..].copy_from_slice(s);
    Ok(Signature {
        hash,
        hashed,
        prefix: [prefix[0], prefix[1]],
        rs,
    })
}

// A multiprecision integer of at most 256 bits, its leading zero bytes
// dropped as OpenPGP writes it.
fn mpi<'a>(reader: &mut Reader<'a>) -> Result<&'a [u8], ModulusRefusal> {
    let bits = reader.u16()?;
    if bits > 256 {
        return Err(ModulusRefusal::Malformed);
    }
    reader.take(bits.div_ceil(8))
}

// Every subpacket well formed; a critical one only of a kind understood
// here; an issuer, when named, Proton's key.
fn check_subpackets(area: &[u8], hashed: bool) -> Result<(), ModulusRefusal> {
    let mut reader = Reader { bytes: area, at: 0 };
    while !reader.done() {
        let first = usize::from(reader.byte()?);
        let len = match first {
            0..=191 => first,
            192..=254 => ((first - 192) << 8) + usize::from(reader.byte()?) + 192,
            _ => {
                let four = reader.take(4)?;
                usize::try_from(u32::from_be_bytes([four[0], four[1], four[2], four[3]]))
                    .map_err(|_| ModulusRefusal::Malformed)?
            }
        };
        if len == 0 {
            return Err(ModulusRefusal::Malformed);
        }
        let packet = reader.take(len)?;
        let critical = packet[0] & 0x80 != 0;
        let kind = packet[0] & 0x7f;
        let data = &packet[1..];
        match kind {
            SUBPACKET_ISSUER if data != PROTON_MODULUS_KEY_ID => {
                return Err(ModulusRefusal::BadSignature);
            }
            SUBPACKET_ISSUER_FINGERPRINT
                if data.len() != 21 || data[0] != 4 || data[13..] != PROTON_MODULUS_KEY_ID =>
            {
                return Err(ModulusRefusal::BadSignature);
            }
            SUBPACKET_CREATION_TIME | SUBPACKET_ISSUER | SUBPACKET_ISSUER_FINGERPRINT => {}
            _ if critical && hashed => return Err(ModulusRefusal::Unsupported),
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair as _};

    // The signed test modulus from proton-srp 0.8.4 (src/tests/pgp_modulus.rs,
    // Copyright (c) 2025 Proton AG, MIT License), signed by Proton's key.
    const SIGNED: &str = "-----BEGIN PGP SIGNED MESSAGE-----\nHash: SHA256\n\nW2z5HBi8RvsfYzZTS7qBaUxxPhsfHJFZpu3Kd6s1JafNrCCH9rfvPLrfuqocxWPgWDH2R8neK7PkNvjxto9TStuY5z7jAzWRvFWN9cQhAKkdWgy0JY6ywVn22+HFpF4cYesHrqFIKUPDMSSIlWjBVmEJZ/MusD44ZT29xcPrOqeZvwtCffKtGAIjLYPZIEbZKnDM1Dm3q2K/xS5h+xdhjnndhsrkwm9U9oyA2wxzSXFL+pdfj2fOdRwuR5nW0J2NFrq3kJjkRmpO/Genq1UW+TEknIWAb6VzJJJA244K/H8cnSx2+nSNZO3bbo6Ys228ruV9A8m6DhxmS+bihN3ttQ==\n-----BEGIN PGP SIGNATURE-----\nVersion: ProtonMail\nComment: https://protonmail.com\n\nwl4EARYIABAFAlwB1j0JEDUFhcTpUY8mAAD8CgEAnsFnF4cF0uSHKkXa1GIa\nGO86yMV4zDZEZcDSJo0fgr8A/AlupGN9EdHlsrZLmTA1vhIx+rOgxdEff28N\nkvNM7qIK\n=q6vu\n-----END PGP SIGNATURE-----";
    const TEXT: &str = "W2z5HBi8RvsfYzZTS7qBaUxxPhsfHJFZpu3Kd6s1JafNrCCH9rfvPLrfuqocxWPgWDH2R8neK7PkNvjxto9TStuY5z7jAzWRvFWN9cQhAKkdWgy0JY6ywVn22+HFpF4cYesHrqFIKUPDMSSIlWjBVmEJZ/MusD44ZT29xcPrOqeZvwtCffKtGAIjLYPZIEbZKnDM1Dm3q2K/xS5h+xdhjnndhsrkwm9U9oyA2wxzSXFL+pdfj2fOdRwuR5nW0J2NFrq3kJjkRmpO/Genq1UW+TEknIWAb6VzJJJA244K/H8cnSx2+nSNZO3bbo6Ys228ruV9A8m6DhxmS+bihN3ttQ==";

    // A test signing key, not Proton's.
    const SEED: [u8; 32] = [0x42; 32];

    struct Spec {
        version: u8,
        kind: u8,
        algorithm: u8,
        hash: u8,
        issuer: [u8; 8],
        extra_hashed: Vec<u8>,
        flip_prefix: bool,
    }

    impl Default for Spec {
        fn default() -> Self {
            Self {
                version: 4,
                kind: CANONICAL_TEXT,
                algorithm: EDDSA_LEGACY,
                hash: SHA256,
                issuer: PROTON_MODULUS_KEY_ID,
                extra_hashed: Vec::new(),
                flip_prefix: false,
            }
        }
    }

    fn mpi(out: &mut Vec<u8>, value: &[u8]) {
        let value = &value[value.iter().take_while(|byte| **byte == 0).count()..];
        let bits = value
            .first()
            .map_or(0, |top| value.len() * 8 - top.leading_zeros() as usize);
        out.extend_from_slice(&u16::try_from(bits).unwrap().to_be_bytes());
        out.extend_from_slice(value);
    }

    // A signature packet over `canonical`, made with the test key.
    fn packet(canonical: &str, spec: &Spec) -> Vec<u8> {
        let mut hashed_area = vec![5, SUBPACKET_CREATION_TIME, 0x5c, 0x01, 0xd6, 0x3d];
        hashed_area.extend_from_slice(&spec.extra_hashed);
        let mut body = vec![spec.version, spec.kind, spec.algorithm, spec.hash];
        body.extend_from_slice(&u16::try_from(hashed_area.len()).unwrap().to_be_bytes());
        body.extend_from_slice(&hashed_area);
        let hashed_len = u32::try_from(body.len()).unwrap();
        let algorithm = if spec.hash == SHA512 {
            &digest::SHA512
        } else {
            &digest::SHA256
        };
        let mut context = digest::Context::new(algorithm);
        context.update(canonical.as_bytes());
        context.update(&body);
        context.update(&[4, 0xff]);
        context.update(&hashed_len.to_be_bytes());
        let digest = context.finish();
        let mut unhashed = vec![9, SUBPACKET_ISSUER];
        unhashed.extend_from_slice(&spec.issuer);
        body.extend_from_slice(&u16::try_from(unhashed.len()).unwrap().to_be_bytes());
        body.extend_from_slice(&unhashed);
        body.extend_from_slice(&digest.as_ref()[..2]);
        if spec.flip_prefix {
            let at = body.len() - 2;
            body[at] ^= 0xff;
        }
        let key = Ed25519KeyPair::from_seed_unchecked(&SEED).unwrap();
        let signature = key.sign(digest.as_ref());
        mpi(&mut body, &signature.as_ref()[..32]);
        mpi(&mut body, &signature.as_ref()[32..]);
        let mut out = vec![0xc2, u8::try_from(body.len()).unwrap()];
        out.extend_from_slice(&body);
        out
    }

    fn message(header: &str, text: &str, packet: &[u8]) -> String {
        let body = STANDARD.encode(packet);
        let sum = STANDARD.encode(&crc24(packet).to_be_bytes()[1..]);
        format!(
            "{BEGIN_MESSAGE}\n{header}\n\n{text}\n{BEGIN_SIGNATURE}\nVersion: test\n\n{body}\n={sum}\n{END_SIGNATURE}\n"
        )
    }

    fn test_key() -> [u8; 32] {
        let key = Ed25519KeyPair::from_seed_unchecked(&SEED).unwrap();
        key.public_key().as_ref().try_into().unwrap()
    }

    #[test]
    fn protons_signed_modulus_is_accepted() {
        assert_eq!(verify_signed_modulus(SIGNED).as_deref(), Ok(TEXT));
        // CRLF line endings read the same.
        assert_eq!(
            verify_signed_modulus(&SIGNED.replace('\n', "\r\n")).as_deref(),
            Ok(TEXT)
        );
    }

    #[test]
    fn a_tampered_modulus_is_refused() {
        // As proton-srp's own test tampers it.
        let tampered = SIGNED.replacen("W2z5", "W23z5", 1);
        assert_eq!(
            verify_signed_modulus(&tampered),
            Err(ModulusRefusal::BadSignature)
        );
        let flipped = SIGNED.replacen("ttQ==", "ttA==", 1);
        assert_eq!(
            verify_signed_modulus(&flipped),
            Err(ModulusRefusal::BadSignature)
        );
    }

    #[test]
    fn a_malformed_message_is_refused() {
        // proton-srp's tests/srp.rs: a wrong first line, and data after the end.
        let header = SIGNED.replacen(BEGIN_MESSAGE, "-----BEGIN PGP SIGNED-----", 1);
        assert_eq!(
            verify_signed_modulus(&header),
            Err(ModulusRefusal::Malformed)
        );
        assert_eq!(
            verify_signed_modulus(&format!("{SIGNED}s")),
            Err(ModulusRefusal::Malformed)
        );
        let checksum = SIGNED.replacen("=q6vu", "=q6vv", 1);
        assert_eq!(
            verify_signed_modulus(&checksum),
            Err(ModulusRefusal::Malformed)
        );
        let unknown_header = SIGNED.replacen("Hash: SHA256", "Charset: UTF-8", 1);
        assert_eq!(
            verify_signed_modulus(&unknown_header),
            Err(ModulusRefusal::Malformed)
        );
        let other_hash = SIGNED.replacen("Hash: SHA256", "Hash: SHA512", 1);
        assert_eq!(
            verify_signed_modulus(&other_hash),
            Err(ModulusRefusal::Malformed)
        );
        let oversize = SIGNED.replacen(
            "\n\nW2z5",
            &format!("\n\n{}W2z5", "A".repeat(MAX_SIGNED_MODULUS_LEN)),
            1,
        );
        assert_eq!(
            verify_signed_modulus(&oversize),
            Err(ModulusRefusal::Malformed)
        );
        // Every truncation is refused, none panics.
        for end in 0..SIGNED.len() {
            assert!(verify_signed_modulus(&SIGNED[..end]).is_err(), "{end}");
        }
    }

    #[test]
    fn a_signature_by_another_key_is_refused() {
        let signed = message("Hash: SHA256", TEXT, &packet(TEXT, &Spec::default()));
        assert_eq!(
            verify_signed_modulus(&signed),
            Err(ModulusRefusal::BadSignature)
        );
        // The same message checks out against the key that made it.
        assert_eq!(verify_with_key(&signed, &test_key()).as_deref(), Ok(TEXT));
        // An issuer other than Proton's key is refused whatever the key.
        let other = Spec {
            issuer: [1; 8],
            ..Spec::default()
        };
        let signed = message("Hash: SHA256", TEXT, &packet(TEXT, &other));
        assert_eq!(
            verify_with_key(&signed, &test_key()),
            Err(ModulusRefusal::BadSignature)
        );
    }

    #[test]
    fn sha512_and_dash_escaped_text_are_read() {
        let spec = Spec {
            hash: SHA512,
            ..Spec::default()
        };
        // "-x" is dash-escaped in the message; trailing blanks are not signed.
        let signed = message(
            "Hash: SHA512",
            "- -x\nline \t",
            &packet("-x\r\nline", &spec),
        );
        assert_eq!(
            verify_with_key(&signed, &test_key()).as_deref(),
            Ok("-x\nline \t")
        );
    }

    #[test]
    fn other_kinds_of_signature_are_refused() {
        for spec in [
            Spec {
                version: 3,
                ..Spec::default()
            },
            Spec {
                version: 5,
                ..Spec::default()
            },
            Spec {
                kind: 0x00,
                ..Spec::default()
            },
            Spec {
                algorithm: 1,
                ..Spec::default()
            },
            Spec {
                algorithm: 27,
                ..Spec::default()
            },
            Spec {
                hash: 2,
                ..Spec::default()
            },
            // An unknown critical hashed subpacket.
            Spec {
                extra_hashed: vec![2, 0x80 | 100, 0],
                ..Spec::default()
            },
        ] {
            let signed = message("Hash: SHA256", TEXT, &packet(TEXT, &spec));
            assert_eq!(
                verify_with_key(&signed, &test_key()),
                Err(ModulusRefusal::Unsupported)
            );
        }
    }

    #[test]
    fn a_bad_packet_is_refused() {
        let good = packet(TEXT, &Spec::default());
        // A second packet after the signature.
        let mut two = good.clone();
        two.extend_from_slice(&good);
        assert_eq!(
            verify_with_key(&message("Hash: SHA256", TEXT, &two), &test_key()),
            Err(ModulusRefusal::Malformed)
        );
        // A wrong digest prefix.
        let prefix = Spec {
            flip_prefix: true,
            ..Spec::default()
        };
        assert_eq!(
            verify_with_key(
                &message("Hash: SHA256", TEXT, &packet(TEXT, &prefix)),
                &test_key()
            ),
            Err(ModulusRefusal::BadSignature)
        );
        // Not a signature packet.
        let mut tag = good.clone();
        tag[0] = 0xc0 | 11;
        assert_eq!(
            verify_with_key(&message("Hash: SHA256", TEXT, &tag), &test_key()),
            Err(ModulusRefusal::Unsupported)
        );
        // Every truncated packet is refused, none panics.
        for end in 0..good.len() {
            let signed = message("Hash: SHA256", TEXT, &good[..end]);
            assert!(verify_with_key(&signed, &test_key()).is_err(), "{end}");
        }
    }
}
