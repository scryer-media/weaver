// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Typed, length-delimited ratchet payloads. A destination can receive local
//! and explicitly addressed cloves. No router or tunnel forwarding is implied.

use super::{Error, MAX_WIRE, Result};
use crate::{
    DestHash,
    i2np::{Header, Message},
};
use zeroize::Zeroizing;

pub const MAX_BLOCKS: usize = 128;
const LIMIT: usize = MAX_WIRE - 24;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct NextKey {
    pub id: u16,
    pub reverse: bool,
    pub request: bool,
    pub public: Option<[u8; 32]>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Block<'a> {
    DateTime(u32),
    Clove(Message<'a>),
    /// Deliver only after comparing this hash with the session owner.
    Destination(DestHash, Message<'a>),
    Options(&'a [u8]),
    NextKey(NextKey),
    /// One or more big-endian (tagset ID, message number) u16 pairs.
    Ack(&'a [u8]),
    AckRequest,
    MessageNumber(u16),
    Termination(&'a [u8]),
    Padding(&'a [u8]),
    Unknown(u8, &'a [u8]),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Stage {
    New,
    Reply,
    Existing,
}

pub fn decode(payload: &[u8]) -> Result<Vec<Block<'_>>> {
    let mut blocks = Vec::new();
    scan(payload, Stage::Existing, |block| blocks.push(block))?;
    Ok(blocks)
}

pub(super) fn check(data: &[u8], stage: Stage) -> Result<Option<u32>> {
    scan(data, stage, |_| {})
}

/// One message for the receiver itself, after `date` and before `padding`,
/// with room for the tag that seals it.
pub(crate) fn local_clove(
    date: Option<u32>,
    message: Message<'_>,
    padding: Option<&[u8]>,
) -> Result<Zeroizing<Vec<u8>>> {
    let mut wire = Zeroizing::new(Vec::new());
    let clove = Block::Clove(message);
    let mut write = |blocks: &[Block<'_>]| {
        wire.reserve_exact(encoded_len(blocks)? + 16);
        append(blocks, &mut wire)
    };
    match (date, padding) {
        (Some(date), Some(padding)) => {
            write(&[Block::DateTime(date), clove, Block::Padding(padding)])
        }
        (Some(date), None) => write(&[Block::DateTime(date), clove]),
        (None, Some(padding)) => write(&[clove, Block::Padding(padding)]),
        (None, None) => write(&[clove]),
    }?;
    Ok(wire)
}

/// Build and directory replies permit one local clove only. Unknown
/// extensions count towards the block limit but carry no instructions.
pub(crate) fn single_local(data: &[u8]) -> Result<(Option<u32>, Message<'_>)> {
    let mut message = None;
    let mut invalid = false;
    let date = scan(data, Stage::Reply, |block| match block {
        Block::Clove(m) if message.is_none() => message = Some(m),
        Block::DateTime(_) | Block::Unknown(..) | Block::Padding(_) => {}
        _ => invalid = true,
    })?;
    if invalid {
        return Err(Error::Payload);
    }
    Ok((date, message.ok_or(Error::Payload)?))
}

pub(super) fn scan<'a>(
    mut data: &'a [u8],
    stage: Stage,
    mut visit: impl FnMut(Block<'a>),
) -> Result<Option<u32>> {
    if data.len() > LIMIT {
        return Err(Error::Length);
    }
    let mut date = None;
    let mut terminated = false;
    let mut keys = [false; 2];
    let mut count = 0;
    let mut known = false;
    while !data.is_empty() {
        if count == MAX_BLOCKS {
            return Err(Error::Length);
        }
        let ([kind, hi, lo], rest) = data.split_first_chunk().ok_or(Error::Payload)?;
        let size = usize::from(u16::from_be_bytes([*hi, *lo]));
        let (body, tail) = rest.split_at_checked(size).ok_or(Error::Payload)?;
        if (*kind == 254 && !tail.is_empty()) || (terminated && *kind != 254) {
            return Err(Error::Payload);
        }
        if stage != Stage::Existing && matches!(*kind, 4 | 6..=9) {
            return Err(Error::Payload);
        }
        let block = match *kind {
            0 => {
                // i2pd also prepends DateTime to NSR messages.
                if date.is_some() || (stage != Stage::Existing && known) {
                    return Err(Error::Payload);
                }
                let value = u32::from_be_bytes(body.try_into().map_err(|_| Error::Payload)?);
                date = Some(value);
                Block::DateTime(value)
            }
            4 if size > 0 => {
                terminated = true;
                Block::Termination(body)
            }
            5 => Block::Options(body),
            6 => Block::MessageNumber(u16::from_be_bytes(
                body.try_into().map_err(|_| Error::Payload)?,
            )),
            7 => {
                let key = parse_key(body)?;
                let seen = &mut keys[usize::from(key.reverse)];
                if *seen {
                    return Err(Error::Payload);
                }
                *seen = true;
                Block::NextKey(key)
            }
            8 if size > 0 && size.is_multiple_of(4) => Block::Ack(body),
            9 if body == [0] => Block::AckRequest,
            11 => clove(body)?,
            254 => Block::Padding(body),
            4 | 8 | 9 => return Err(Error::Payload),
            other => Block::Unknown(other, body),
        };
        known |= !matches!(block, Block::Unknown(..));
        visit(block);
        data = tail;
        count += 1;
    }
    if stage == Stage::New && date.is_none() {
        return Err(Error::Time);
    }
    Ok(date)
}

fn parse_key(body: &[u8]) -> Result<NextKey> {
    let ([flags, hi, lo], bytes) = body.split_first_chunk().ok_or(Error::Payload)?;
    let id = u16::from_be_bytes([*hi, *lo]);
    let reverse = flags & 2 != 0;
    let request = flags & 4 != 0;
    if flags & !7 != 0 || (reverse && request) || id > 32767 {
        return Err(Error::Payload);
    }
    let public = match (flags & 1, bytes.len()) {
        (1, 32) if bytes[31] & 128 == 0 && bytes != [0; 32] => {
            Some(bytes.try_into().map_err(|_| Error::Payload)?)
        }
        (0, 0) => None,
        _ => return Err(Error::Payload),
    };
    Ok(NextKey {
        id,
        reverse,
        request,
        public,
    })
}

fn clove(body: &[u8]) -> Result<Block<'_>> {
    let message = |raw| Message::parse(Header::Short, raw, LIMIT).map_err(|_| Error::Payload);
    match body {
        [0, rest @ ..] => Ok(Block::Clove(message(rest)?)),
        [0x20, rest @ ..] => {
            let (hash, raw) = rest.split_first_chunk().ok_or(Error::Payload)?;
            Ok(Block::Destination(DestHash::new(*hash), message(raw)?))
        }
        _ => Err(Error::Payload),
    }
}

pub fn encode(blocks: &[Block<'_>]) -> Result<Vec<u8>> {
    let mut wire = Vec::with_capacity(encoded_len(blocks)?);
    append(blocks, &mut wire)?;
    Ok(wire)
}

pub(super) fn encoded_len(blocks: &[Block<'_>]) -> Result<usize> {
    if blocks.len() > MAX_BLOCKS {
        return Err(Error::Length);
    }
    blocks.iter().try_fold(0usize, |size, block| {
        let body = match block {
            Block::DateTime(_) => 4,
            Block::Clove(m) => 1 + Header::Short.size() + m.payload.len(),
            Block::Destination(_, m) => 33 + Header::Short.size() + m.payload.len(),
            Block::NextKey(key) => 3 + 32 * usize::from(key.public.is_some()),
            Block::MessageNumber(_) => 2,
            Block::AckRequest => 1,
            Block::Termination(body)
            | Block::Options(body)
            | Block::Ack(body)
            | Block::Padding(body)
            | Block::Unknown(_, body) => body.len(),
        };
        let size = size + body + 3;
        (size <= LIMIT).then_some(size).ok_or(Error::Length)
    })
}

pub(super) fn append(blocks: &[Block<'_>], wire: &mut Vec<u8>) -> Result<()> {
    let start = wire.len();
    for &block in blocks {
        let offset = wire.len();
        wire.extend_from_slice(&[0; 3]);
        let kind = match block {
            Block::DateTime(value) => {
                wire.extend_from_slice(&value.to_be_bytes());
                0
            }
            Block::Clove(m) | Block::Destination(_, m) => {
                if let Block::Destination(hash, _) = block {
                    wire.push(0x20);
                    wire.extend_from_slice(hash.as_bytes());
                } else {
                    wire.push(0);
                }
                let limit = LIMIT.checked_sub(wire.len() - start).ok_or(Error::Length)?;
                m.append(Header::Short, limit, wire)
                    .map_err(|_| Error::Payload)?;
                11
            }
            Block::NextKey(key) => {
                wire.push(
                    u8::from(key.public.is_some())
                        | (u8::from(key.reverse) << 1)
                        | (u8::from(key.request) << 2),
                );
                wire.extend_from_slice(&key.id.to_be_bytes());
                if let Some(bytes) = key.public {
                    wire.extend_from_slice(&bytes);
                }
                7
            }
            Block::MessageNumber(n) => {
                wire.extend_from_slice(&n.to_be_bytes());
                6
            }
            Block::AckRequest => {
                wire.push(0);
                9
            }
            Block::Termination(body)
            | Block::Options(body)
            | Block::Ack(body)
            | Block::Padding(body)
            | Block::Unknown(_, body) => {
                if body.len() > LIMIT.saturating_sub(wire.len() - start) {
                    return Err(Error::Length);
                }
                wire.extend_from_slice(body);
                match block {
                    Block::Termination(_) => 4,
                    Block::Options(_) => 5,
                    Block::Ack(_) => 8,
                    Block::Padding(_) => 254,
                    Block::Unknown(n, _) if !matches!(n, 0 | 4..=9 | 11 | 254) => n,
                    _ => return Err(Error::Payload),
                }
            }
        };
        if wire.len() - start > LIMIT {
            return Err(Error::Length);
        }
        let len = (wire.len() - offset - 3) as u16;
        wire[offset] = kind;
        wire[offset + 1..offset + 3].copy_from_slice(&len.to_be_bytes());
    }
    check(&wire[start..], Stage::Existing)?;
    Ok(())
}
