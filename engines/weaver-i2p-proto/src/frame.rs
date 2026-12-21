// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! NTCP2 data frames. Each direction owns a separate nonce and length mask.
//! The caller reserves the link's memory budget before supplying buffers.

mod blocks;
#[cfg(test)]
mod tests;

use crate::{cipher::siphash, noise::ChaChaPoly};
use zeroize::Zeroizing;

pub use blocks::{Block, Blocks, Opened, decode_confirmed, encode_confirmed, wire_len};

const TAG: usize = 16;
const MAX_PLAIN: usize = u16::MAX as usize - TAG;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidLength,
    InvalidBlock,
    InvalidOrder,
    InvalidState,
    Exhausted,
    Crypto,
    Allocation,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NTCP2 frame failed ({self:?})")
    }
}

impl std::error::Error for Error {}

struct Direction {
    cipher: ChaChaPoly,
    mask_key: Zeroizing<[u8; 16]>,
    iv: Zeroizing<[u8; 8]>,
    sequence: u64,
}

impl Direction {
    fn new(key: &[u8; 32], sip: &[u8; 24]) -> Result<Self, Error> {
        let (mask_key, iv) = sip.split_first_chunk::<16>().ok_or(Error::InvalidLength)?;
        Ok(Self {
            cipher: ChaChaPoly::new(key).map_err(|_| Error::Crypto)?,
            mask_key: Zeroizing::new(*mask_key),
            iv: Zeroizing::new(iv.try_into().map_err(|_| Error::InvalidLength)?),
            sequence: 0,
        })
    }

    fn nonce(&self) -> Result<[u8; 12], Error> {
        if self.sequence == u64::MAX {
            return Err(Error::Exhausted);
        }
        let mut nonce = [0; 12];
        nonce[4..].copy_from_slice(&self.sequence.to_le_bytes());
        Ok(nonce)
    }

    fn mask(&mut self) -> u16 {
        *self.iv = siphash(&self.mask_key, &self.iv);
        // Java NTCPConnection and i2pd NTCP2Session both XOR the low
        // 16 bits as an integer, then serialize the result big-endian.
        u16::from_le_bytes([self.iv[0], self.iv[1]])
    }
}

pub struct Sender {
    direction: Direction,
    closed: bool,
}

impl Sender {
    pub fn new(key: &[u8; 32], sip: &[u8; 24]) -> Result<Self, Error> {
        Ok(Self {
            direction: Direction::new(key, sip)?,
            closed: false,
        })
    }

    /// Replace out with ciphertext and tag. Send the returned prefix and
    /// out together. Never reuse this sender after a partial write.
    pub fn seal(&mut self, blocks: &[Block<'_>], out: &mut Vec<u8>) -> Result<[u8; 2], Error> {
        self.seal_at(blocks, out, 0)
    }

    /// Write the masked length, ciphertext and tag in one contiguous buffer.
    /// Charge wire_len(blocks) + 2 bytes before calling. Flush together and
    /// discard this sender on a partial write.
    pub fn seal_prefixed(&mut self, blocks: &[Block<'_>], out: &mut Vec<u8>) -> Result<(), Error> {
        let prefix = self.seal_at(blocks, out, 2)?;
        out[..2].copy_from_slice(&prefix);
        Ok(())
    }

    fn seal_at(
        &mut self,
        blocks: &[Block<'_>],
        out: &mut Vec<u8>,
        offset: usize,
    ) -> Result<[u8; 2], Error> {
        if self.closed {
            return Err(Error::InvalidState);
        }
        let len = wire_len(blocks)?;
        out.clear();
        out.try_reserve_exact(offset + len)
            .map_err(|_| Error::Allocation)?;
        out.resize(offset, 0);
        for block in blocks {
            block.write(out);
        }
        self.closed = true;
        let nonce = self.direction.nonce()?;
        let tag = self
            .direction
            .cipher
            .seal_detached(nonce, &[], &mut out[offset..])
            .map_err(|_| Error::Crypto)?;
        out.extend_from_slice(tag.as_ref());
        self.direction.sequence += 1;
        self.closed = blocks.iter().any(Block::terminates);
        Ok(((len as u16) ^ self.direction.mask()).to_be_bytes())
    }
}

enum Expect {
    Prefix,
    Body(usize),
    Closed,
}

pub struct Receiver {
    direction: Direction,
    expect: Expect,
}

impl Receiver {
    pub fn new(key: &[u8; 32], sip: &[u8; 24]) -> Result<Self, Error> {
        Ok(Self {
            direction: Direction::new(key, sip)?,
            expect: Expect::Prefix,
        })
    }

    /// Advance the length mask exactly once. Charge this many bytes to the
    /// receive budget, then supply exactly that many bytes to open.
    pub fn length(&mut self, prefix: [u8; 2]) -> Result<usize, Error> {
        if !matches!(self.expect, Expect::Prefix) {
            return Err(Error::InvalidState);
        }
        let len = usize::from(u16::from_be_bytes(prefix) ^ self.direction.mask());
        if len < TAG {
            self.expect = Expect::Closed;
            return Err(Error::InvalidLength);
        }
        self.expect = Expect::Body(len);
        Ok(len)
    }

    /// Authenticate and check all block boundaries before yielding any block.
    /// A bad frame closes this direction. A termination closes it after delivery.
    pub fn open<'a>(&mut self, body: &'a mut Vec<u8>) -> Result<Blocks<'a>, Error> {
        let Expect::Body(expected) = std::mem::replace(&mut self.expect, Expect::Closed) else {
            return Err(Error::InvalidState);
        };
        if body.len() != expected {
            return Err(Error::InvalidLength);
        }
        let nonce = self.direction.nonce()?;
        self.direction
            .cipher
            .open(nonce, &[], body)
            .map_err(|_| Error::Crypto)?;
        self.direction.sequence += 1;
        let (blocks, terminated) = blocks::data(body)?;
        if !terminated {
            self.expect = Expect::Prefix;
        }
        Ok(blocks)
    }

    /// Move the original receive buffer to the driver after authentication.
    pub fn open_owned(&mut self, mut body: Vec<u8>) -> Result<Opened, Error> {
        self.open(&mut body)?;
        Ok(Opened {
            body,
            terminated: matches!(self.expect, Expect::Closed),
        })
    }

    /// For the count in an outgoing termination block.
    pub fn received(&self) -> u64 {
        self.direction.sequence
    }
}
