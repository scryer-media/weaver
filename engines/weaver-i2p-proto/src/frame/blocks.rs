// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Error, MAX_PLAIN, TAG};
use crate::ROUTER_INFO_MAX;

const HEADER: usize = 3;
const CONFIRMED_MAX: usize = MAX_PLAIN - 48; // part 1 (encrypted static key)

/// Views into authenticated bytes. The link still verifies the router record
/// against its peer and parses I2NP messages with the short header.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Block<'a> {
    DateTime(u32),
    Options(&'a [u8]),
    RouterInfo {
        flood: bool,
        record: &'a [u8],
    },
    I2np(&'a [u8]),
    Termination {
        received: u64,
        reason: crate::termination::Termination,
        data: &'a [u8],
    },
    Padding(&'a [u8]),
}

impl Block<'_> {
    fn header(&self) -> (u8, usize) {
        match self {
            Self::DateTime(_) => (0, 4),
            Self::Options(bytes) => (1, bytes.len()),
            Self::RouterInfo { record, .. } => (2, 1 + record.len()),
            Self::I2np(bytes) => (3, bytes.len()),
            Self::Termination { data, .. } => (4, 9 + data.len()),
            Self::Padding(bytes) => (254, bytes.len()),
        }
    }

    pub(super) fn terminates(&self) -> bool {
        matches!(self, Self::Termination { .. })
    }

    // Called only after the entire frame passes the size and ordering checks.
    pub(super) fn write(&self, out: &mut Vec<u8>) {
        let (kind, size) = self.header();
        out.push(kind);
        out.extend_from_slice(&(size as u16).to_be_bytes());
        match self {
            Self::DateTime(time) => out.extend_from_slice(&time.to_be_bytes()),
            Self::Options(bytes) | Self::I2np(bytes) | Self::Padding(bytes) => {
                out.extend_from_slice(bytes);
            }
            Self::RouterInfo { flood, record } => {
                out.push(u8::from(*flood));
                out.extend_from_slice(record);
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
        }
    }
}

fn check_size(kind: u8, size: usize) -> Result<(), Error> {
    let valid = match kind {
        0 => size == 4,
        1 => size >= 12,
        2 => (2..=ROUTER_INFO_MAX + 1).contains(&size),
        3 => size >= crate::i2np::Header::Short.size(),
        4 => size >= 9,
        _ => true,
    };
    valid.then_some(()).ok_or(Error::InvalidBlock)
}

#[derive(Default)]
struct Order {
    terminated: bool,
    padded: bool,
}

impl Order {
    fn accept(&mut self, kind: u8) -> Result<(), Error> {
        if self.padded || (self.terminated && kind != 254) {
            return Err(Error::InvalidOrder);
        }
        self.terminated |= kind == 4;
        self.padded = kind == 254;
        Ok(())
    }
}

/// Exact ciphertext size, including tag, excluding the two-byte prefix.
/// Does no allocation and rejects overlong or misordered input.
pub fn wire_len(blocks: &[Block<'_>]) -> Result<usize, Error> {
    let mut order = Order::default();
    let mut total = TAG;
    for block in blocks {
        let (kind, size) = block.header();
        check_size(kind, size)?;
        order.accept(kind)?;
        total += HEADER + size;
        if total > usize::from(u16::MAX) {
            return Err(Error::InvalidLength);
        }
    }
    Ok(total)
}

// The length must be inside the current frame. Never read a value across
// a block boundary, even if the next block is present in the same slice.
fn take<'a>(input: &mut &'a [u8]) -> Result<(u8, &'a [u8]), Error> {
    let (head, body) = input
        .split_first_chunk::<HEADER>()
        .ok_or(Error::InvalidLength)?;
    let size = usize::from(u16::from_be_bytes([head[1], head[2]]));
    let (bytes, tail) = body.split_at_checked(size).ok_or(Error::InvalidLength)?;
    *input = tail;
    Ok((head[0], bytes))
}

/// A validated data frame, traversed without a per-block allocation.
pub struct Blocks<'a>(&'a [u8]);

/// Retains the authenticated receive buffer while its owner yields between blocks.
pub struct Opened {
    pub(super) body: Vec<u8>,
    pub(super) terminated: bool,
}

impl Opened {
    pub fn blocks(&self) -> Blocks<'_> {
        Blocks(&self.body)
    }

    pub fn terminated(&self) -> bool {
        self.terminated
    }

    /// The reason of the frame's Termination block, if it has one.
    pub fn termination(&self) -> Option<crate::termination::Termination> {
        if !self.terminated {
            return None;
        }
        self.blocks().find_map(|block| {
            if let Block::Termination { reason, .. } = block {
                Some(reason)
            } else {
                None
            }
        })
    }
}

impl<'a> Iterator for Blocks<'a> {
    type Item = Block<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.0.is_empty() {
            let (kind, bytes) = take(&mut self.0).ok()?;
            return Some(match kind {
                0 => Block::DateTime(u32::from_be_bytes(bytes.try_into().ok()?)),
                1 => Block::Options(bytes),
                2 => Block::RouterInfo {
                    flood: bytes[0] & 1 != 0,
                    record: &bytes[1..],
                },
                3 => Block::I2np(bytes),
                4 => Block::Termination {
                    received: u64::from_be_bytes(bytes[..8].try_into().ok()?),
                    reason: crate::termination::Termination::from_wire(bytes[8]),
                    data: &bytes[9..],
                },
                254 => Block::Padding(bytes),
                _ => continue, // extensions are allowed in the data phase
            });
        }
        None
    }
}

pub(super) fn data(bytes: &[u8]) -> Result<(Blocks<'_>, bool), Error> {
    let mut input = bytes;
    let mut order = Order::default();
    while !input.is_empty() {
        let (kind, body) = take(&mut input)?;
        order.accept(kind)?;
        check_size(kind, body.len())?;
    }
    Ok((Blocks(bytes), order.terminated))
}

/// Write SessionConfirmed part 2 plaintext, omitting padding when empty.
pub fn encode_confirmed(
    ri: &[u8],
    options: Option<&[u8]>,
    padding: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), Error> {
    let record = Block::RouterInfo {
        flood: false,
        record: ri,
    };
    let blocks = [
        Some(record),
        options.map(Block::Options),
        (!padding.is_empty()).then_some(Block::Padding(padding)),
    ];
    let mut len = 0;
    for block in blocks.iter().flatten() {
        let (kind, size) = block.header();
        check_size(kind, size)?;
        if HEADER + size > CONFIRMED_MAX - len {
            return Err(Error::InvalidLength);
        }
        len += HEADER + size;
    }
    out.clear();
    out.try_reserve_exact(len + TAG)
        .map_err(|_| Error::Allocation)?;
    for block in blocks.iter().flatten() {
        block.write(out);
    }
    Ok(())
}

/// Validate the complete decrypted SessionConfirmed part 2 and return its
/// sole router record. Unknown blocks are forbidden during the handshake.
pub fn decode_confirmed(mut input: &[u8]) -> Result<&[u8], Error> {
    if input.len() > CONFIRMED_MAX {
        return Err(Error::InvalidLength);
    }
    let (kind, ri) = take(&mut input)?;
    if kind != 2 {
        return Err(Error::InvalidOrder);
    }
    check_size(kind, ri.len())?;
    for optional in [1, 254] {
        if input.first() == Some(&optional) {
            let (_, bytes) = take(&mut input)?;
            check_size(optional, bytes.len())?;
        }
    }
    if !input.is_empty() {
        return Err(Error::InvalidOrder);
    }
    Ok(&ri[1..])
}
