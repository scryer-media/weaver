// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! RFC 9260 common header, chunk and parameter framing. The caller passes
//! exactly one authenticated DTLS record. No parser keeps a field by reference
//! after the record is returned.

use super::{MTU, Tsn};
use crc_turbo::{CrcAlgorithm, checksum};

pub(super) const DATA: u8 = 0;
pub(super) const INIT: u8 = 1;
pub(super) const INIT_ACK: u8 = 2;
pub(super) const SACK: u8 = 3;
pub(super) const HEARTBEAT: u8 = 4;
pub(super) const HEARTBEAT_ACK: u8 = 5;
pub(super) const PAD: u8 = 0x84;
pub(super) const ABORT: u8 = 6;
pub(super) const SHUTDOWN: u8 = 7;
pub(super) const SHUTDOWN_ACK: u8 = 8;
pub(super) const ERROR: u8 = 9;
pub(super) const COOKIE_ECHO: u8 = 10;
pub(super) const COOKIE_ACK: u8 = 11;
pub(super) const SHUTDOWN_COMPLETE: u8 = 14;
pub(super) const RE_CONFIG: u8 = 130;
pub(super) const FORWARD_TSN: u8 = 192;
pub(super) const BEGIN: u8 = 2;
pub(super) const END: u8 = 1;
pub(super) const UNORDERED: u8 = 4;
pub(super) const IMMEDIATE: u8 = 8;
pub(super) const STREAMS: u16 = 1024;
const COOKIE: u16 = 7;
const SUPPORTED_EXTENSIONS: u16 = 0x8008;
const ZERO_CHECKSUM: u16 = 0x8001;
const FORWARD_TSN_SUPPORTED: u16 = 0xc000;
const DTLS: u32 = 1;

pub(super) fn u16_at(b: &[u8], i: usize) -> u16 {
    u16::from_be_bytes([b[i], b[i + 1]])
}

pub(super) fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_be_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]])
}

pub(super) fn put16(b: &mut [u8], i: usize, v: u16) {
    b[i..i + 2].copy_from_slice(&v.to_be_bytes());
}

pub(super) fn put32(b: &mut [u8], i: usize, v: u32) {
    b[i..i + 4].copy_from_slice(&v.to_be_bytes());
}

#[derive(Clone, Copy)]
pub(super) struct Header {
    pub source: u16,
    pub destination: u16,
    pub tag: u32,
    pub zero: bool,
}

fn crc(packet: &[u8]) -> [u8; 4] {
    (checksum(CrcAlgorithm::Crc32Iscsi, packet) as u32).to_le_bytes()
}

impl Header {
    /// The body starts at byte 16. The writer has already checked its bound.
    pub fn finish(self, out: &mut [u8], kind: u8, flags: u8, body_len: usize) -> usize {
        let n = (16 + body_len).next_multiple_of(4);
        out[12] = kind;
        out[13] = flags;
        put16(out, 14, (body_len + 4) as u16);
        out[16 + body_len..n].fill(0);
        self.finish_packet(&mut out[..n]);
        n
    }

    /// Compute the common header once, over all the chunks in the packet.
    pub fn finish_packet(self, packet: &mut [u8]) {
        let kind = packet[12];
        put16(packet, 0, self.source);
        put16(packet, 2, self.destination);
        put32(packet, 4, if kind == INIT { 0 } else { self.tag });
        packet[8..12].fill(0);
        if !self.zero || matches!(kind, INIT | COOKIE_ECHO) {
            let bytes = crc(packet);
            packet[8..12].copy_from_slice(&bytes);
        }
    }

    pub fn accepts(self, packet: &mut [u8], local_tag: u32, allow_zero: bool) -> bool {
        if !(16..=1500).contains(&packet.len())
            || !packet.len().is_multiple_of(4)
            || u16_at(packet, 0) != self.destination
            || u16_at(packet, 2) != self.source
        {
            return false;
        }
        let first = packet[12];
        let expected = match first {
            INIT => 0,
            ABORT | SHUTDOWN_COMPLETE if packet[13] & 1 != 0 && self.tag != 0 => self.tag,
            _ => local_tag,
        };
        if u32_at(packet, 4) != expected {
            return false;
        }
        // RFC 9653. Our offer permits a zero checksum in this direction
        // independently of the peer's answer. Nonzero checksums always count.
        let saved = [packet[8], packet[9], packet[10], packet[11]];
        if !allow_zero || saved != [0; 4] || matches!(first, INIT | COOKIE_ECHO) {
            packet[8..12].fill(0);
            let expected = crc(packet);
            packet[8..12].copy_from_slice(&saved);
            if expected != saved {
                return false;
            }
        }
        let mut rest = &packet[12..];
        while !rest.is_empty() {
            let Some((raw, next)) = take(rest) else {
                return false;
            };
            let first_chunk = rest.len() == packet.len() - 12;
            match raw[0] {
                INIT | INIT_ACK | SHUTDOWN_COMPLETE if !first_chunk || !next.is_empty() => {
                    return false;
                }
                COOKIE_ECHO | COOKIE_ACK if !first_chunk => return false,
                _ => {}
            }
            rest = next;
        }
        true
    }
}

/// Last parameter padding can fall outside the enclosing chunk's length.
pub(super) fn take(input: &[u8]) -> Option<(&[u8], &[u8])> {
    if input.len() < 4 {
        return None;
    }
    let n = usize::from(u16_at(input, 2));
    if n < 4 {
        return None;
    }
    let field = input.get(..n)?;
    let next = if n == input.len() {
        n
    } else {
        n.next_multiple_of(4)
    };
    Some((field, input.get(next..)?))
}

#[derive(Clone, Copy)]
pub(super) struct Init<'a> {
    pub tag: u32,
    pub first: Tsn,
    pub window: usize,
    pub sends: u16,
    pub receives: u16,
    pub cookie: Option<&'a [u8]>,
    pub resets: bool,
    pub zero: bool,
    params: &'a [u8],
}

impl<'a> Init<'a> {
    fn parse(b: &'a [u8], ack: bool) -> Option<Self> {
        if b.len() < 16 {
            return None;
        }
        let mut init = Self {
            tag: u32_at(b, 0),
            first: Tsn(u32_at(b, 12)),
            window: u32_at(b, 4) as usize,
            sends: u16_at(b, 8),
            receives: u16_at(b, 10),
            cookie: None,
            resets: false,
            zero: false,
            params: &b[16..],
        };
        if init.tag == 0 || init.sends == 0 || init.receives == 0 || init.window < 1500 {
            return None;
        }
        let mut params = &b[16..];
        while !params.is_empty() {
            let (param, next) = take(params)?;
            match u16_at(param, 0) {
                COOKIE if ack && (5..=MTU - 12).contains(&param.len()) && init.cookie.is_none() => {
                    init.cookie = Some(&param[4..])
                }
                COOKIE => return None,
                SUPPORTED_EXTENSIONS => init.resets = param[4..].contains(&RE_CONFIG),
                ZERO_CHECKSUM if param.len() == 8 => init.zero = u32_at(param, 4) == DTLS,
                // Address parameters can never select a path over DTLS.
                FORWARD_TSN_SUPPORTED | 5 | 6 | 8 | 9 | 11 | 12 => {}
                unknown if unknown & 0x8000 == 0 => break,
                _ => {}
            }
            params = next;
        }
        (!ack || init.cookie.is_some()).then_some(init)
    }

    /// Every unrecognized parameter whose type asks for a report, in order,
    /// up to the first whose type stops processing (RFC 9260 section 3.2.1).
    pub fn unrecognized(&self) -> impl Iterator<Item = &'a [u8]> {
        let mut params = self.params;
        let mut stopped = false;
        std::iter::from_fn(move || {
            while !stopped && let Some((param, next)) = take(params) {
                params = next;
                let kind = u16_at(param, 0);
                let known = matches!(
                    kind,
                    COOKIE | SUPPORTED_EXTENSIONS | FORWARD_TSN_SUPPORTED | 5 | 6 | 8 | 9 | 11 | 12
                ) || (kind == ZERO_CHECKSUM && param.len() == 8);
                if known {
                    continue;
                }
                stopped = kind & 0x8000 == 0;
                if kind & 0x4000 != 0 {
                    return Some(param);
                }
            }
            None
        })
    }
}

/// Unrecognized parameters, as many as fit in `room` bytes. Each one after
/// the first starts on a four-byte boundary; the last carries no padding.
pub(super) fn unrecognized<'a>(
    params: impl Iterator<Item = &'a [u8]>,
    room: usize,
    wrap: bool,
) -> Vec<u8> {
    let mut out = Vec::new();
    for raw in params {
        let start = out.len().next_multiple_of(4);
        let end = start + if wrap { 4 } else { 0 } + raw.len();
        if end > room {
            continue;
        }
        out.resize(start, 0);
        if wrap {
            out.extend([0, 8]);
            out.extend(((raw.len() + 4) as u16).to_be_bytes());
        }
        out.extend(raw);
    }
    out
}

pub(super) fn init_body(
    tag: u32,
    first: Tsn,
    window: usize,
    sends: u16,
    cookie: Option<&[u8; 16]>,
    unknown: Option<Init<'_>>,
) -> Vec<u8> {
    let mut b = Vec::with_capacity(56);
    b.extend(tag.to_be_bytes());
    b.extend((window as u32).to_be_bytes());
    b.extend(sends.to_be_bytes());
    b.extend(STREAMS.to_be_bytes());
    b.extend(first.0.to_be_bytes());
    if let Some(cookie) = cookie {
        b.extend([0, 7, 0, 20]);
        b.extend(cookie);
    }
    b.extend([0x80, 8, 0, 6, RE_CONFIG, FORWARD_TSN, 0, 0]);
    b.extend([0xc0, 0, 0, 4]);
    b.extend([0x80, 1, 0, 8, 0, 0, 0, 1]);
    // Each reported parameter is returned in its own Unrecognized Parameter.
    if let Some(init) = unknown {
        let room = (MTU - 16).saturating_sub(b.len());
        b.extend(unrecognized(init.unrecognized(), room, true));
    }
    b
}

#[derive(Clone, Copy)]
pub(super) struct Data<'a> {
    pub tsn: Tsn,
    pub sid: u16,
    pub ssn: u16,
    pub ppid: u32,
    pub flags: u8,
    pub bytes: &'a [u8],
}

#[derive(Clone, Copy)]
pub(super) struct Sack<'a> {
    pub cumulative: Tsn,
    pub window: usize,
    pub gaps: &'a [u8],
    /// TSNs received more than once since the last SACK.
    pub duplicates: &'a [u8],
}

impl<'a> Sack<'a> {
    fn parse(b: &'a [u8]) -> Option<Self> {
        if b.len() < 12 {
            return None;
        }
        let gaps = usize::from(u16_at(b, 8));
        let duplicates = usize::from(u16_at(b, 10));
        if b.len() != 12 + 4 * (gaps + duplicates) {
            return None;
        }
        let ranges = &b[12..12 + 4 * gaps];
        // Offset one would advance the cumulative acknowledgement.
        let mut prev = 1;
        for gap in ranges.as_chunks::<4>().0 {
            let (start, end) = (u16_at(gap, 0), u16_at(gap, 2));
            if start <= prev || start > end {
                return None;
            }
            prev = end;
        }
        Some(Self {
            cumulative: Tsn(u32_at(b, 0)),
            window: u32_at(b, 4) as usize,
            gaps: ranges,
            duplicates: &b[12 + 4 * gaps..],
        })
    }
}

pub(super) enum Chunk<'a> {
    Init(Init<'a>),
    InitAck(Init<'a>),
    CookieEcho(&'a [u8]),
    CookieAck,
    StaleCookie,
    Data(Data<'a>),
    Sack(Sack<'a>),
    Heartbeat(&'a [u8]),
    Abort { user_initiated: bool },
    Shutdown(Tsn),
    ShutdownAck,
    ShutdownComplete,
    ReConfig(&'a [u8]),
    Forward(Tsn, &'a [u8]),
    Unknown(&'a [u8]),
    Ignore,
}

impl<'a> Chunk<'a> {
    pub fn parse(raw: &'a [u8]) -> Self {
        let b = &raw[4..];
        match raw[0] {
            INIT => Init::parse(b, false).map_or(Self::Ignore, Self::Init),
            INIT_ACK => Init::parse(b, true).map_or(Self::Ignore, Self::InitAck),
            COOKIE_ECHO if !b.is_empty() => Self::CookieEcho(b),
            COOKIE_ACK if b.is_empty() => Self::CookieAck,
            DATA if b.len() >= 12 => Self::Data(Data {
                tsn: Tsn(u32_at(b, 0)),
                sid: u16_at(b, 4),
                ssn: u16_at(b, 6),
                ppid: u32_at(b, 8),
                flags: raw[1],
                bytes: &b[12..],
            }),
            SACK => Sack::parse(b).map_or(Self::Ignore, Self::Sack),
            HEARTBEAT
                if b.len() <= MTU - 16
                    && take(b).is_some_and(|(p, r)| u16_at(p, 0) == 1 && r.is_empty()) =>
            {
                Self::Heartbeat(b)
            }
            ERROR => {
                let mut causes = b;
                let mut stale = false;
                while !causes.is_empty() {
                    let Some((cause, rest)) = take(causes) else {
                        return Self::Ignore;
                    };
                    stale |= u16_at(cause, 0) == 3 && cause.len() == 8;
                    causes = rest;
                }
                if stale {
                    Self::StaleCookie
                } else {
                    Self::Ignore
                }
            }
            ABORT => {
                // RFC 9260 §3.3.10.12. Retain only the cause class. The
                // optional upper-layer reason is arbitrary peer data.
                let mut causes = b;
                let mut user_initiated = false;
                while !causes.is_empty() {
                    let Some((cause, rest)) = take(causes) else {
                        return Self::Abort {
                            user_initiated: false,
                        };
                    };
                    user_initiated |= u16_at(cause, 0) == 12;
                    causes = rest;
                }
                Self::Abort { user_initiated }
            }
            SHUTDOWN if b.len() == 4 => Self::Shutdown(Tsn(u32_at(b, 0))),
            SHUTDOWN_ACK if b.is_empty() => Self::ShutdownAck,
            SHUTDOWN_COMPLETE if b.is_empty() => Self::ShutdownComplete,
            RE_CONFIG => Self::ReConfig(b),
            FORWARD_TSN if b.len() >= 4 && b.len().is_multiple_of(4) => {
                Self::Forward(Tsn(u32_at(b, 0)), &b[4..])
            }
            DATA..=SHUTDOWN_COMPLETE | FORWARD_TSN | PAD => Self::Ignore,
            _ => Self::Unknown(raw),
        }
    }
}
