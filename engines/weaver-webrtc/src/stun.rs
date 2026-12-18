// SPDX-License-Identifier: GPL-3.0-or-later
//! ICE short-term credentials, RFC 8489 §§14.5 and 14.7.
use aws_lc_rs::hmac;
use std::net::{IpAddr, SocketAddr};

pub type Tx = [u8; 12];
pub(crate) const REFLEXIVE_PRIORITY: u32 = 0x6eff_ffff;
const COOKIE: [u8; 4] = 0x2112a442u32.to_be_bytes();
const XOR: u32 = 0x5354554e;
const INTEGRITY: u16 = 8;

/// The IEEE CRC-32 the FINGERPRINT attribute uses.
fn crc32(data: &[u8]) -> u32 {
    crc_turbo::checksum(crc_turbo::CrcAlgorithm::Crc32IsoHdlc, data) as u32
}
const FINGERPRINT: u16 = 0x8028;

pub fn transaction(data: &[u8]) -> Option<Tx> {
    if !(20..=1500).contains(&data.len())
        || !data.len().is_multiple_of(4)
        || data[0] > 1
        || data[4..8] != COOKIE
        || u16::from_be_bytes([data[2], data[3]]) as usize + 20 != data.len()
    {
        return None;
    }
    data[8..20].try_into().ok()
}
#[derive(Default)]
pub(crate) struct Message<'a> {
    pub kind: u16,
    pub username: Option<&'a str>,
    pub nominate: bool,
    pub controlling: Option<bool>,
    pub tie: u64,
    pub priority: Option<u32>,
    pub mapped: Option<SocketAddr>,
    pub error: Option<u16>,
    pub unknown: Vec<u8>,
}
fn address(bytes: &[u8], mask: &[u8]) -> Option<SocketAddr> {
    let mut decoded = [0; 16];
    let family = *bytes.get(1)?;
    if !matches!((family, bytes.len()), (1, 8) | (2, 20)) {
        return None;
    }
    let port = u16::from_be_bytes([bytes[2] ^ mask[0], bytes[3] ^ mask[1]]);
    for (i, b) in bytes[4..].iter().enumerate() {
        decoded[i] = *b ^ mask[i]
    }
    let ip = if family == 1 {
        IpAddr::from(<[u8; 4]>::try_from(&decoded[..4]).ok()?)
    } else {
        IpAddr::from(decoded)
    };
    Some(SocketAddr::new(ip, port))
}

fn attribute(data: &[u8], offset: usize) -> Option<(u16, &[u8])> {
    let h = data.get(offset..offset + 4)?;
    let kind = u16::from_be_bytes([h[0], h[1]]);
    let len = u16::from_be_bytes([h[2], h[3]]) as usize;
    Some((kind, data.get(offset + 4..offset + 4 + len)?))
}

/// Routing hint only. The matching offer or connection must authenticate
/// the complete packet before acting on it.
pub fn local_user(data: &[u8]) -> Option<&str> {
    transaction(data)?;
    if data[..2] != [0, 1] {
        return None;
    }
    let mut offset = 20;
    while offset < data.len() {
        let (kind, body) = attribute(data, offset)?;
        if kind == 6 {
            return Some(std::str::from_utf8(body).ok()?.split_once(':')?.0);
        }
        offset += 4 + body.len().next_multiple_of(4);
    }
    None
}

/// Ordinary STUN server discovery, separate from authenticated peer checks.
pub fn binding_request(tx: Tx) -> Vec<u8> {
    let mut packet = Vec::with_capacity(20);
    start(&mut packet, 1, tx);
    packet
}

/// Only for replies from the configured server on the requesting socket.
pub fn binding_response(data: &[u8], tx: Tx) -> Option<SocketAddr> {
    if transaction(data)? != tx || data[..2] != [1, 1] {
        return None;
    }
    let mut offset = 20;
    let mut mapped = None;
    let mut legacy = None;
    while offset < data.len() {
        let (kind, body) = attribute(data, offset)?;
        match kind {
            0x20 if mapped.is_none() => mapped = Some(address(body, &data[4..20])?),
            1 if legacy.is_none() => legacy = Some(address(body, &[0; 16])?),
            FINGERPRINT => {
                if offset + 8 != data.len() || (crc32(&data[..offset]) ^ XOR).to_be_bytes() != body
                {
                    return None;
                }
            }
            0x8000.. => {}
            _ => return None,
        }
        offset += 4 + body.len().next_multiple_of(4);
    }
    mapped.or(legacy)
}

#[cfg(test)]
pub(crate) fn authenticate<'a>(data: &'a [u8], password: &str) -> Option<Message<'a>> {
    let key = integrity_key(password);
    authenticate_if(data, || &key, |_| true)
}
pub(crate) fn authenticate_if<'a, 'k>(
    data: &'a [u8],
    key: impl FnOnce() -> &'k hmac::Key,
    permit: impl FnOnce(&Message<'_>) -> bool,
) -> Option<Message<'a>> {
    transaction(data)?;
    let mut m = Message {
        kind: u16::from_be_bytes([data[0], data[1]]),
        ..Default::default()
    };
    let mut offset = 20;
    let mut mac = None;
    let mut fingerprint = false;
    while offset < data.len() {
        let (kind, body) = attribute(data, offset)?;
        let len = body.len();
        if mac.is_some() && kind != FINGERPRINT {
            return None;
        }
        match kind {
            6 if m.username.is_none() => m.username = Some(std::str::from_utf8(body).ok()?),
            0x24 if m.priority.is_none() => {
                m.priority = Some(u32::from_be_bytes(body.try_into().ok()?))
            }
            0x25 if len == 0 && !m.nominate => m.nominate = true,
            0x8029 | 0x802a if len == 8 && m.controlling.is_none() => {
                m.controlling = Some(kind == 0x802a);
                m.tie = u64::from_be_bytes(body.try_into().ok()?);
            }
            0x20 if m.mapped.is_none() => m.mapped = Some(address(body, &data[4..20])?),
            9 if len >= 4 && m.error.is_none() => {
                let class = body[2] & 7;
                if !(3..=6).contains(&class) || body[3] > 99 {
                    return None;
                }
                m.error = Some(u16::from(class) * 100 + u16::from(body[3]));
            }
            INTEGRITY if len == 20 => mac = Some((offset, body)),
            FINGERPRINT if len == 4 && offset + 8 == data.len() => {
                if (crc32(&data[..offset]) ^ XOR).to_be_bytes() != body {
                    return None;
                }
                fingerprint = true;
            }
            10 if m.kind == 0x111 && len.is_multiple_of(2) => {}
            6 | INTEGRITY | 9 | 10 | 0x20 | 0x24 | 0x25 | 0x8029 | 0x802a | FINGERPRINT => {
                return None;
            }
            0x8000.. => {}
            // At most two bytes for each four-byte header in a bounded
            // datagram. Do not send a 420 until integrity has been checked.
            _ if m.kind == 1 => m.unknown.extend_from_slice(&kind.to_be_bytes()),
            _ => return None,
        }
        offset += 4 + len.next_multiple_of(4);
    }
    if !fingerprint {
        return None;
    }
    let (end, tag) = mac?;
    if !permit(&m) {
        return None;
    }
    let mut signed = [0; 1500];
    signed[..end].copy_from_slice(&data[..end]);
    signed[2..4].copy_from_slice(&((end + 4) as u16).to_be_bytes());
    #[cfg(test)]
    let _probe = if m.kind == 1 {
        crate::budget::work::measure(|w| &mut w.request)
    } else {
        crate::budget::work::measure(|w| &mut w.reply)
    };
    hmac::verify(key(), &signed[..end], tag).ok()?;
    Some(m)
}
fn start(buf: &mut Vec<u8>, kind: u16, tx: Tx) {
    buf.clear();
    buf.extend(kind.to_be_bytes());
    buf.extend([0, 0]);
    buf.extend(COOKIE);
    buf.extend(tx);
}
fn attr(buf: &mut Vec<u8>, kind: u16, data: &[u8]) {
    buf.extend(kind.to_be_bytes());
    buf.extend((data.len() as u16).to_be_bytes());
    buf.extend_from_slice(data);
    buf.resize(buf.len().next_multiple_of(4), 0);
}
fn length(buf: &mut [u8], extra: usize) {
    let n = buf.len() + extra - 20;
    buf[2..4].copy_from_slice(&(n as u16).to_be_bytes());
}
pub(crate) fn integrity_key(password: &str) -> hmac::Key {
    #[cfg(test)]
    let _probe = crate::budget::work::measure(|w| &mut w.integrity_key);
    hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, password.as_bytes())
}
fn sign(buf: &mut Vec<u8>, key: &hmac::Key) {
    length(buf, 24);
    let tag = hmac::sign(key, buf);
    attr(buf, INTEGRITY, tag.as_ref());
    length(buf, 8);
    let crc = crc32(buf) ^ XOR;
    attr(buf, FINGERPRINT, &crc.to_be_bytes());
}
pub(crate) fn request(
    buf: &mut Vec<u8>,
    tx: Tx,
    user: &str,
    key: &hmac::Key,
    role: Option<(bool, u64)>,
    nominate: bool,
) {
    start(buf, 1, tx);
    attr(buf, 6, user.as_bytes());
    if let Some((controlling, tie)) = role {
        attr(buf, 0x24, &REFLEXIVE_PRIORITY.to_be_bytes());
        attr(
            buf,
            if controlling { 0x802a } else { 0x8029 },
            &tie.to_be_bytes(),
        );
        if controlling && nominate {
            attr(buf, 0x25, &[])
        }
    }
    sign(buf, key)
}
pub(crate) fn unknown_attributes(buf: &mut Vec<u8>, tx: Tx, key: &hmac::Key, types: &[u8]) {
    start(buf, 0x111, tx);
    attr(buf, 9, b"\x00\x00\x04\x14Unknown Attribute");
    attr(buf, 10, types);
    sign(buf, key);
}

pub(crate) fn role_conflict(buf: &mut Vec<u8>, tx: Tx, key: &hmac::Key) {
    start(buf, 0x111, tx);
    attr(buf, 9, b"\x00\x00\x04\x57Role Conflict");
    sign(buf, key);
}

pub(crate) fn reply(buf: &mut Vec<u8>, tx: Tx, from: SocketAddr, key: &hmac::Key) {
    start(buf, 0x101, tx);
    let mut value = vec![0, if from.is_ipv4() { 1 } else { 2 }];
    value.extend((from.port() ^ 0x2112).to_be_bytes());
    match from.ip() {
        IpAddr::V4(v) => value.extend(v.octets()),
        IpAddr::V6(v) => value.extend(v.octets()),
    }
    for (x, b) in value[4..].iter_mut().zip(&buf[4..20]) {
        *x ^= *b
    }
    attr(buf, 0x20, &value);
    sign(buf, key)
}

#[cfg(test)]
pub(crate) fn signed_fixture(
    kind: u16,
    tx: Tx,
    attributes: &[(u16, &[u8])],
    password: &str,
) -> Vec<u8> {
    let mut bytes = vec![];
    start(&mut bytes, kind, tx);
    for &(code, value) in attributes {
        attr(&mut bytes, code, value);
    }
    sign(&mut bytes, &integrity_key(password));
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    const PASSWORD: &str = "VOkJxbRl1RmTxUk/WvJxBt";
    const TRANSACTION: Tx = [
        0xb7, 0xe7, 0xa7, 1, 0xbc, 0x34, 0xd6, 0x86, 0xfa, 0x87, 0xdf, 0xae,
    ];

    fn vector(raw: &str) -> Vec<u8> {
        (0..raw.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).unwrap())
            .collect()
    }

    // Keep the RFC's original attribute order and padding. Recreate both
    // MESSAGE-INTEGRITY and FINGERPRINT and compare the complete packet.
    fn short_term(bytes: &[u8]) -> Message<'_> {
        assert_eq!(transaction(bytes), Some(TRANSACTION));
        let mut rebuilt = bytes[..bytes.len() - 32].to_vec();
        sign(&mut rebuilt, &integrity_key(PASSWORD));
        assert_eq!(rebuilt, bytes);
        authenticate(bytes, PASSWORD).unwrap()
    }

    #[test]
    fn server_binding_has_no_ice_credentials_and_checks_transaction_and_fingerprint() {
        let mut packet = binding_request(TRANSACTION);
        assert_eq!(packet, vector("000100002112a442b7e7a701bc34d686fa87dfae"));
        assert_eq!(local_user(&packet), None);
        assert_eq!(binding_response(&packet, TRANSACTION), None);

        // RFC 5769's XOR-MAPPED-ADDRESS with no short-term credentials.
        packet = vector("0101000c2112a442b7e7a701bc34d686fa87dfae002000080001a147e112a643");
        let expected = Some("192.0.2.1:32853".parse().unwrap());
        assert_eq!(binding_response(&packet, TRANSACTION), expected);
        assert_eq!(binding_response(&packet, [0; 12]), None);
        for end in 0..packet.len() {
            assert_eq!(binding_response(&packet[..end], TRANSACTION), None);
        }
        length(&mut packet, 8);
        let crc = crc32(&packet) ^ XOR;
        attr(&mut packet, FINGERPRINT, &crc.to_be_bytes());
        assert_eq!(binding_response(&packet, TRANSACTION), expected);
        packet[25] ^= 1;
        assert_eq!(binding_response(&packet, TRANSACTION), None);
        packet = vector(
            "010100182112a442b7e7a701bc34d686fa87dfae002000140002a1470113a9faa5d3f179bc25f4b5bed2b9d9",
        );
        assert_eq!(
            binding_response(&packet, TRANSACTION),
            Some(
                "[2001:db8:1234:5678:11:2233:4455:6677]:32853"
                    .parse()
                    .unwrap()
            )
        );
        assert!(authenticate(&packet, PASSWORD).is_none());
    }

    #[test]
    fn rfc5769_request() {
        let raw = concat!(
            "000100582112a442b7e7a701bc34d686fa87dfae",
            "802200105354554e207465737420636c69656e74",
            "002400046e0001ff80290008932ff9b151263b36",
            "000600096576746a3a68367659202020",
            "000800149aeaa70cbfd8cb56781ef2b5b2d3f249c1b571a2",
            "80280004e57a3bcf"
        );
        let mut bytes = vector(raw);
        assert_eq!(local_user(&bytes), Some("evtj"));
        for end in 0..bytes.len() {
            assert_eq!(local_user(&bytes[..end]), None);
        }
        let msg = short_term(&bytes);
        assert_eq!(msg.kind, 1);
        assert_eq!(msg.priority, Some(0x6e00_01ff));
        assert_eq!(msg.tie, 0x932f_f9b1_5126_3b36);
        assert_eq!(msg.username, Some("evtj:h6vY"));
        assert_eq!(msg.controlling, Some(false));
        assert!(authenticate(&bytes, "wrong").is_none());
        for end in 0..bytes.len() {
            assert!(authenticate(&bytes[..end], PASSWORD).is_none())
        }
        bytes[22] ^= 1;
        assert!(authenticate(&bytes, PASSWORD).is_none());
    }
    #[test]
    fn rfc5769_ipv4_response() {
        let bytes = vector(concat!(
            "0101003c2112a442b7e7a701bc34d686fa87dfae",
            "8022000b7465737420766563746f7220",
            "002000080001a147e112a643",
            "000800142b91f599fd9e90c38c7489f92af9ba53f06be7d7",
            "80280004c07d4c96"
        ));
        let response = short_term(&bytes);
        assert_eq!(response.kind, 0x101);
        assert_eq!(response.mapped, Some("192.0.2.1:32853".parse().unwrap()));
    }

    #[test]
    fn rfc5769_ipv6_response() {
        let bytes = vector(concat!(
            "010100482112a442b7e7a701bc34d686fa87dfae",
            "8022000b7465737420766563746f7220",
            "002000140002a1470113a9faa5d3f179bc25f4b5bed2b9d9",
            "00080014a382954e4be67bf11784c97c8292c275bfe3ed41",
            "80280004c8fb0b4c"
        ));
        let response = short_term(&bytes);
        assert_eq!(response.kind, 0x101);
        assert_eq!(
            response.mapped,
            Some(
                "[2001:db8:1234:5678:11:2233:4455:6677]:32853"
                    .parse()
                    .unwrap()
            )
        );
    }

    #[test]
    fn rfc5769_long_term_request_is_not_an_ice_check() {
        let bytes = vector(concat!(
            "000100602112a44278ad3433c6ad72c029da412e",
            "00060012e3839ee38388e383aae38383e382afe382b90000",
            "0015001c662f2f3439396b39353464364f4c33346f4c39465354767936347341",
            "0014000b6578616d706c652e6f726700",
            "00080014f67024656dd64a3e02b8e0712e85c9a28ca89666"
        ));
        assert_eq!(
            transaction(&bytes),
            Some([
                0x78, 0xad, 0x34, 0x33, 0xc6, 0xad, 0x72, 0xc0, 0x29, 0xda, 0x41, 0x2e
            ])
        );
        // RFC 5769 §2.4 uses a long-term key. Check its published MAC
        // with the precomputed MD5 of username:realm:prepared-password.
        // ICE authenticates only the short-term profile in §§2.1–2.3.
        let key = hmac::Key::new(
            hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
            &vector("e8ca7ad59d5eb0518e312911d2dab2a9"),
        );
        hmac::verify(&key, &bytes[..92], &bytes[96..]).unwrap();
        assert!(authenticate(&bytes, "TheMatrIX").is_none());
    }

    #[test]
    fn binding_checks_preserve_credentials_across_all_attribute_alignments() {
        let mut packet = Vec::new();
        for length in 4..=256 {
            let user = format!("{}:local", "x".repeat(length));
            for (controlling, nominate) in [(false, false), (true, false), (true, true)] {
                let tie = u64::MAX - length as u64;
                let tx = [length as u8; 12];
                request(
                    &mut packet,
                    tx,
                    &user,
                    &integrity_key(PASSWORD),
                    Some((controlling, tie)),
                    nominate,
                );
                assert_eq!(transaction(&packet), Some(tx));
                assert!(packet.len().is_multiple_of(4));
                let decoded = authenticate(&packet, PASSWORD).unwrap();
                assert_eq!(decoded.username, Some(user.as_str()));
                assert_eq!(decoded.controlling, Some(controlling));
                assert_eq!(decoded.nominate, nominate);
                assert_eq!(decoded.tie, tie);
                assert_eq!(decoded.priority, Some(REFLEXIVE_PRIORITY));
            }
        }
    }

    #[test]
    fn generated_binding_replies_preserve_addresses_across_transaction_masks() {
        let mut packet = Vec::new();
        for n in 0..=u8::MAX {
            let tx = std::array::from_fn(|i| n.wrapping_add(i as u8));
            let port = u16::from_be_bytes([n, !n]);
            let v4 = ([192, 0, 2, n], port).into();
            let v6 = ([0x2001, 0xdb8, 1, 2, 3, 4, 5, u16::from(n)], port).into();
            for address in [v4, v6] {
                reply(&mut packet, tx, address, &integrity_key(PASSWORD));
                assert_eq!(transaction(&packet), Some(tx));
                let message = authenticate(&packet, PASSWORD).unwrap();
                assert_eq!(message.mapped, Some(address));
                assert_eq!(message.kind, 0x101);
            }
        }
    }

    #[test]
    fn mapped_ipv4_and_ipv6() {
        for value in ["8.8.8.8:9000", "[2606:4700:4700::1111]:5555"] {
            let addr = value.parse().unwrap();
            let mut b = Vec::new();
            reply(&mut b, [8; 12], addr, &integrity_key("secret"));
            assert_eq!(authenticate(&b, "secret").unwrap().mapped, Some(addr));
        }
    }
}
