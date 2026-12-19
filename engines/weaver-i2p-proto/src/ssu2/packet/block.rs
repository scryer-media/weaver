// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SSU2 TLVs. Bounds and ordering apply to the entire plaintext, including
//! unknown extensions, before any blocks are returned to a session.

use super::control::{address, address_len, put_address};
use super::{Error, MAX_BLOCKS, MAX_PAYLOAD, PeerTest, RelayRequest, RelayResponse};
use crate::{RouterHash, i2np};
use std::net::SocketAddr;
use std::ops::RangeInclusive;

/// `count` excludes the highest packet. Subsequent pairs are nack and ack
/// lengths. Only the explicitly acknowledged spans are returned, newest first.
/// Validate the entire input first so a malformed tail cannot partially advance
/// a sender's acknowledgement window. No expansion to individual packet IDs.
pub fn ack_ranges(
    through: u32,
    count: u8,
    ranges: &[u8],
) -> Result<impl Iterator<Item = RangeInclusive<u32>> + '_, Error> {
    if ranges.len() > MAX_PAYLOAD - 8 || !ranges.len().is_multiple_of(2) {
        return Err(Error::Ack);
    }
    let first = through.checked_sub(u32::from(count)).ok_or(Error::Ack)?;
    let mut remaining = first;
    for pair in ranges.as_chunks::<2>().0 {
        let span = u32::from(pair[0]) + u32::from(pair[1]);
        if span == 0 {
            return Err(Error::Ack);
        }
        remaining = remaining.checked_sub(span).ok_or(Error::Ack)?;
    }
    let mut next = first;
    let tail = ranges.as_chunks::<2>().0.iter().filter_map(move |pair| {
        next -= u32::from(pair[0]);
        let end = next;
        next -= u32::from(pair[1]);
        (next != end).then(|| next..=end - 1)
    });
    Ok(std::iter::once(first..=through).chain(tail))
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Block<'a> {
    DateTime(u32),
    Options(&'a [u8]),
    RouterInfo {
        flags: u8,
        fragment: u8,
        data: &'a [u8],
    },
    I2np(&'a [u8]),
    First(&'a [u8]),
    Follow {
        id: u32,
        number: u8,
        last: bool,
        data: &'a [u8],
    },
    Termination {
        received: u64,
        reason: crate::termination::Termination,
        data: &'a [u8],
    },
    RelayRequest(RelayRequest),
    RelayResponse(RelayResponse),
    RelayIntro {
        initiator: RouterHash,
        request: RelayRequest,
    },
    PeerTest(PeerTest),
    Ack {
        through: u32,
        count: u8,
        ranges: &'a [u8],
    },
    Address(SocketAddr),
    RelayTagRequest,
    RelayTag(u32),
    NewToken {
        expires: u32,
        token: u64,
    },
    PathChallenge(&'a [u8]),
    PathResponse(&'a [u8]),
    FirstPacket(u32),
    Congestion(&'a [u8]),
    Padding(&'a [u8]),
    Unknown {
        kind: u8,
        data: &'a [u8],
    },
}

impl Block<'_> {
    pub fn ack_eliciting(&self) -> bool {
        !matches!(
            self,
            Self::Ack { .. }
                | Self::Address(_)
                | Self::DateTime(_)
                | Self::Padding(_)
                | Self::Termination { .. }
        )
    }

    fn layout(&self) -> (u8, usize) {
        match self {
            Self::DateTime(_) => (0, 4),
            Self::Options(data) => (1, data.len()),
            Self::RouterInfo { data, .. } => (2, 2 + data.len()),
            Self::I2np(data) => (3, data.len()),
            Self::First(data) => (4, data.len()),
            Self::Follow { data, .. } => (5, 5 + data.len()),
            Self::Termination { data, .. } => (6, 9 + data.len()),
            Self::RelayRequest(request) => (7, 1 + request.len()),
            Self::RelayResponse(response) => (8, response.len()),
            Self::RelayIntro { request, .. } => (9, 33 + request.len()),
            Self::PeerTest(test) => (10, test.len()),
            Self::Ack { ranges, .. } => (12, 5 + ranges.len()),
            Self::Address(addr) => (13, address_len(*addr)),
            Self::RelayTagRequest => (15, 0),
            Self::RelayTag(_) => (16, 4),
            Self::NewToken { .. } => (17, 12),
            Self::PathChallenge(data) => (18, data.len()),
            Self::PathResponse(data) => (19, data.len()),
            Self::FirstPacket(_) => (20, 4),
            Self::Congestion(data) => (21, data.len()),
            Self::Padding(data) => (254, data.len()),
            Self::Unknown { kind, data } => (*kind, data.len()),
        }
    }

    pub fn wire_len(&self) -> usize {
        3 + self.layout().1
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<(), Error> {
        let (kind, len) = self.layout();
        out.push(kind);
        out.extend_from_slice(&(len as u16).to_be_bytes());
        match self {
            Self::DateTime(n) | Self::RelayTag(n) | Self::FirstPacket(n) => {
                out.extend_from_slice(&n.to_be_bytes())
            }
            Self::Options(data)
            | Self::I2np(data)
            | Self::First(data)
            | Self::Padding(data)
            | Self::PathChallenge(data)
            | Self::PathResponse(data)
            | Self::Congestion(data)
            | Self::Unknown { data, .. } => out.extend_from_slice(data),
            Self::RouterInfo {
                flags,
                fragment,
                data,
            } => {
                out.extend_from_slice(&[*flags, *fragment]);
                out.extend_from_slice(data);
            }
            Self::Follow {
                id,
                number,
                last,
                data,
            } => {
                if !(1..=127).contains(number) {
                    return Err(Error::Block);
                }
                out.push((number << 1) | u8::from(*last));
                out.extend_from_slice(&id.to_be_bytes());
                out.extend_from_slice(data);
            }
            Self::Termination {
                received,
                reason,
                data,
            } => {
                out.extend_from_slice(&received.to_be_bytes());
                out.push(reason.wire());
                out.extend_from_slice(data);
            }
            Self::RelayRequest(request) => {
                out.push(0);
                request.write(out);
            }
            Self::RelayResponse(response) => response.write(out),
            Self::RelayIntro { initiator, request } => {
                out.push(0);
                out.extend_from_slice(initiator.as_bytes());
                request.write(out);
            }
            Self::PeerTest(test) => test.write(out),
            Self::Ack {
                through,
                count,
                ranges,
            } => {
                out.extend_from_slice(&through.to_be_bytes());
                out.push(*count);
                out.extend_from_slice(ranges);
            }
            Self::Address(addr) => put_address(out, *addr),
            Self::RelayTagRequest => {}
            Self::NewToken { expires, token } => {
                out.extend_from_slice(&expires.to_be_bytes());
                out.extend_from_slice(&token.to_be_bytes());
            }
        }
        Ok(())
    }
}

fn integer(bytes: &[u8]) -> Result<u32, Error> {
    Ok(u32::from_be_bytes(
        bytes.try_into().map_err(|_| Error::Block)?,
    ))
}

fn parse(kind: u8, body: &[u8]) -> Result<Block<'_>, Error> {
    Ok(match kind {
        0 => Block::DateTime(integer(body)?),
        1 => Block::Options(body),
        2 if body.len() >= 3 && body[1] >> 4 < body[1] & 15 => Block::RouterInfo {
            flags: body[0],
            fragment: body[1],
            data: &body[2..],
        },
        3 => {
            i2np::Message::parse(i2np::Header::Short, body, MAX_PAYLOAD)
                .map_err(|_| Error::Block)?;
            Block::I2np(body)
        }
        4 if body.len() > 9 => {
            i2np::MessageType::try_from(body[0]).map_err(|_| Error::Block)?;
            Block::First(body)
        }
        5 if body.len() > 5 && body[0] >= 2 => Block::Follow {
            number: body[0] >> 1,
            last: body[0] & 1 != 0,
            id: integer(&body[1..5])?,
            data: &body[5..],
        },
        6 if body.len() >= 9 => Block::Termination {
            received: u64::from_be_bytes(*body.first_chunk().unwrap()),
            reason: crate::termination::Termination::from_wire(body[8]),
            data: &body[9..],
        },
        7 if body.first() == Some(&0) => Block::RelayRequest(RelayRequest::parse(&body[1..])?),
        8 => Block::RelayResponse(RelayResponse::parse(body)?),
        9 if body.len() >= 33 && body[0] == 0 => Block::RelayIntro {
            initiator: RouterHash::new(*body[1..].first_chunk().unwrap()),
            request: RelayRequest::parse(&body[33..])?,
        },
        10 => Block::PeerTest(PeerTest::parse(body)?),
        12 if body.len() >= 5 => {
            let through = integer(&body[..4])?;
            let count = body[4];
            let ranges = &body[5..];
            let _validated = ack_ranges(through, count, ranges)?;
            Block::Ack {
                through,
                count,
                ranges,
            }
        }
        13 => Block::Address(address(body)?),
        15 if body.is_empty() => Block::RelayTagRequest,
        16 => Block::RelayTag(integer(body)?),
        17 if body.len() == 12 => Block::NewToken {
            expires: integer(&body[..4])?,
            token: u64::from_be_bytes(*body.last_chunk().unwrap()),
        },
        18 => Block::PathChallenge(body),
        19 => Block::PathResponse(body),
        20 => Block::FirstPacket(integer(body)?),
        21 if !body.is_empty() => Block::Congestion(body),
        254 => Block::Padding(body),
        11 | 14 | 22..=253 | 255 => Block::Unknown { kind, data: body },
        _ => return Err(Error::Block),
    })
}

fn ordering(kind: u8, previous: Option<u8>) -> Result<(), Error> {
    if previous == Some(254) || (previous == Some(6) && kind != 254) {
        return Err(Error::Order);
    }
    Ok(())
}

/// Validate TLV boundaries and ordering before returning any borrowed field.
pub fn blocks(mut payload: &[u8]) -> Result<Vec<Block<'_>>, Error> {
    if payload.len() > MAX_PAYLOAD {
        return Err(Error::Size);
    }
    let mut result = Vec::new();
    let mut previous = None;
    while !payload.is_empty() {
        if result.len() == MAX_BLOCKS {
            return Err(Error::Size);
        }
        let header = payload.split_off(..3).ok_or(Error::Block)?;
        let kind = header[0];
        ordering(kind, previous)?;
        previous = Some(kind);
        let len = usize::from(u16::from_be_bytes([header[1], header[2]]));
        let body = payload.split_off(..len).ok_or(Error::Block)?;
        result.push(parse(kind, body)?);
    }
    Ok(result)
}

pub(super) fn size(blocks: &[Block<'_>], limit: usize) -> Result<usize, Error> {
    if blocks.len() > MAX_BLOCKS {
        return Err(Error::Size);
    }
    let mut total = 0;
    for block in blocks {
        if block.wire_len() > limit - total {
            return Err(Error::Size);
        }
        total += block.wire_len();
    }
    Ok(total)
}

pub(super) fn write(blocks: &[Block<'_>], out: &mut Vec<u8>) -> Result<(), Error> {
    let mut previous = None;
    for block in blocks {
        let kind = block.layout().0;
        ordering(kind, previous)?;
        previous = Some(kind);
        let start = out.len();
        block.write(out)?;
        // Reuse the same structural checks for both directions. This also
        // prevents encoding a known block through the unknown extension arm.
        if parse(kind, &out[start + 3..])? != *block {
            return Err(Error::Block);
        }
    }
    Ok(())
}

pub fn encode(blocks: &[Block<'_>]) -> Result<Vec<u8>, Error> {
    let mut out = Vec::with_capacity(size(blocks, MAX_PAYLOAD)?);
    write(blocks, &mut out)?;
    Ok(out)
}
