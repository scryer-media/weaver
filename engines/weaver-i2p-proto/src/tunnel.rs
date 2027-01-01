// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The 1024-byte body of a TunnelData message, after its tunnel ID.
//! The gateway packs fragments and the endpoint validates the entire body
//! before any fragment may create reassembly state.

use crate::{RouterHash, cipher::Aes256};
#[cfg(test)]
use aws_lc_rs::digest::SHA256;

#[cfg(test)]
mod tests;

const IV: usize = 16;
const CHECKSUM: usize = 4;
const PREFIX: usize = IV + CHECKSUM;
pub const MAX_FRAGMENTS_BYTES: usize = 1024 - PREFIX - 1;
pub const FOLLOW_HEADER: usize = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Crypto,
    Checksum,
    MissingDelimiter,
    InvalidDelivery,
    InvalidNumber,
    InvalidSize,
    TooLarge,
    Truncated,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid tunnel data ({self:?})")
    }
}

impl std::error::Error for Error {}

/// One hop. The IV key transforms the first block twice. The intermediate
/// IV chains the remaining 63 blocks under the layer key.
pub struct Layer {
    layer: Aes256,
    iv: Aes256,
}

impl Layer {
    pub fn new(layer_key: &[u8; 32], iv_key: &[u8; 32]) -> Result<Self, Error> {
        Ok(Self {
            layer: Aes256::cbc(layer_key).map_err(|_| Error::Crypto)?,
            iv: Aes256::ecb(iv_key).map_err(|_| Error::Crypto)?,
        })
    }

    /// A participant's forward operation. Discard the body on error.
    pub fn encrypt(&self, body: &mut [u8; 1024]) -> Result<(), Error> {
        let (iv, data) = body.split_first_chunk_mut::<IV>().unwrap();
        self.iv.encrypt(None, iv).map_err(|_| Error::Crypto)?;
        self.layer
            .encrypt(Some(*iv), data)
            .map_err(|_| Error::Crypto)?;
        self.iv.encrypt(None, iv).map_err(|_| Error::Crypto)
    }

    /// The creator applies this in reverse hop order. Discard on error.
    pub fn decrypt(&self, body: &mut [u8; 1024]) -> Result<(), Error> {
        let (iv, data) = body.split_first_chunk_mut::<IV>().unwrap();
        self.iv.decrypt(None, iv).map_err(|_| Error::Crypto)?;
        self.layer
            .decrypt(Some(*iv), data)
            .map_err(|_| Error::Crypto)?;
        self.iv.decrypt(None, iv).map_err(|_| Error::Crypto)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Local,
    Router(RouterHash),
    Tunnel { gateway: RouterHash, id: u32 },
}

impl Delivery {
    /// Includes the flags and two-byte fragment size.
    pub fn header_len(self, fragmented: bool) -> usize {
        let base = match self {
            Self::Local => 3,
            Self::Router(_) => 35,
            Self::Tunnel { .. } => 39,
        };
        base + if fragmented { 4 } else { 0 }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fragment<'a> {
    /// No message ID means that data contains a complete standard I2NP message.
    First {
        delivery: Delivery,
        id: Option<u32>,
        data: &'a [u8],
    },
    Follow {
        id: u32,
        number: u8,
        last: bool,
        data: &'a [u8],
    },
}

impl Fragment<'_> {
    pub fn wire_len(&self) -> Result<usize, Error> {
        let (header, data) = match *self {
            Self::First { delivery, id, data } => {
                if matches!(delivery, Delivery::Tunnel { id: 0, .. }) {
                    return Err(Error::InvalidDelivery);
                }
                (delivery.header_len(id.is_some()), data)
            }
            Self::Follow {
                number, last, data, ..
            } => {
                if !(1..=63).contains(&number) || (number == 63 && !last) {
                    return Err(Error::InvalidNumber);
                }
                (FOLLOW_HEADER, data)
            }
        };
        if data.is_empty() {
            return Err(Error::InvalidSize);
        }
        if data.len() > MAX_FRAGMENTS_BYTES - header {
            return Err(Error::TooLarge);
        }
        Ok(header + data.len())
    }

    // The complete size was validated before packing.
    fn write(&self, out: &mut [u8]) -> usize {
        let (start, data) = match *self {
            Self::First { delivery, id, data } => {
                out[0] = if id.is_some() { 0x08 } else { 0 };
                match delivery {
                    Delivery::Local => {}
                    Delivery::Router(hash) => {
                        out[0] |= 0x40;
                        out[1..33].copy_from_slice(hash.as_bytes());
                    }
                    Delivery::Tunnel { gateway, id } => {
                        out[0] |= 0x20;
                        out[1..5].copy_from_slice(&id.to_be_bytes());
                        out[5..37].copy_from_slice(gateway.as_bytes());
                    }
                }
                let start = delivery.header_len(id.is_some());
                if let Some(id) = id {
                    out[start - 6..start - 2].copy_from_slice(&id.to_be_bytes());
                }
                (start, data)
            }
            Self::Follow {
                id,
                number,
                last,
                data,
            } => {
                out[0] = 0x80 | (number << 1) | u8::from(last);
                out[1..5].copy_from_slice(&id.to_be_bytes());
                (FOLLOW_HEADER, data)
            }
        };
        out[start - 2..start].copy_from_slice(&(data.len() as u16).to_be_bytes());
        out[start..start + data.len()].copy_from_slice(data);
        start + data.len()
    }
}

fn checksum(fragments: &[u8], iv: &[u8]) -> [u8; CHECKSUM] {
    crate::cipher::checksum_word::<IV>(fragments, iv.try_into().unwrap())
}

/// Pack in order. Supply a cryptographic random fill for the IV and padding.
/// On validation failure the output and randomness source are untouched.
pub fn pack(
    fragments: &[Fragment<'_>],
    body: &mut [u8; 1024],
    fill: impl FnMut(&mut [u8]),
) -> Result<(), Error> {
    pack_inner(fragments, body, fill, &mut [])
}

/// Also draw a candidate I2NP message ID. The caller handles zero.
pub fn pack_with_id(
    fragments: &[Fragment<'_>],
    body: &mut [u8; 1024],
    fill: impl FnMut(&mut [u8]),
) -> Result<u32, Error> {
    let mut id = [0; 4];
    pack_inner(fragments, body, fill, &mut id)?;
    Ok(u32::from_be_bytes(id))
}

fn pack_inner(
    fragments: &[Fragment<'_>],
    body: &mut [u8; 1024],
    mut fill: impl FnMut(&mut [u8]),
    id: &mut [u8],
) -> Result<(), Error> {
    let mut space = MAX_FRAGMENTS_BYTES;
    for fragment in fragments {
        space = space
            .checked_sub(fragment.wire_len()?)
            .ok_or(Error::TooLarge)?;
    }
    // One fresh draw per frame, with disjoint bytes for all three fields.
    let mut entropy = [0; IV + 2 * MAX_FRAGMENTS_BYTES + 4];
    let end = IV + 2 * space;
    fill(&mut entropy[..end + id.len()]);
    body[..IV].copy_from_slice(&entropy[..IV]);
    id.copy_from_slice(&entropy[end..end + id.len()]);
    // Map 16 random bits to 1..=255 with a single excess preimage for 1.
    // Work stays bounded even if the randomness source returns all zeroes.
    let pairs = entropy[IV..end].as_chunks::<2>().0;
    for (byte, pair) in body[PREFIX..PREFIX + space].iter_mut().zip(pairs) {
        *byte = padding_byte(*pair);
    }
    body[PREFIX + space] = 0;
    let start = PREFIX + space + 1;
    let mut offset = start;
    for fragment in fragments {
        offset += fragment.write(&mut body[offset..]);
    }
    let sum = checksum(&body[start..], &body[..IV]);
    body[IV..PREFIX].copy_from_slice(&sum);
    Ok(())
}

// Equivalent to (u16::from_le_bytes(pair) % 255) + 1 in byte-wide SIMD lanes.
// Since 256 ≡ 1 (mod 255), add the two bytes and the offset. A wrapped sum
// is at most lo, so add the carry back. Only 0xffff wraps a second time.
fn padding_byte([lo, hi]: [u8; 2]) -> u8 {
    let sum = lo.wrapping_add(hi).wrapping_add(1);
    sum.wrapping_add(u8::from(sum <= lo)).max(1)
}

pub struct Fragments<'a>(&'a [u8]);

impl<'a> Iterator for Fragments<'a> {
    type Item = Fragment<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        read(&mut self.0).ok()
    }
}

fn delimiter(body: &[u8; 1024]) -> Option<usize> {
    if body[PREFIX] == 0 {
        return Some(PREFIX);
    }
    // Skip two SIMD vectors per minimum reduction. Full frames skip the scan.
    let mut rest = &body[PREFIX..];
    while let Some((block, tail)) = rest.split_first_chunk::<32>() {
        if block.iter().copied().min() == Some(0) {
            break;
        }
        rest = tail;
    }
    // Subtracting one per byte sets the high bit of the first zero byte.
    // Borrow can affect later bytes only, so take the lowest matching bit.
    let (words, tail) = rest.as_chunks::<8>();
    for (i, word) in words.iter().enumerate() {
        let x = u64::from_le_bytes(*word);
        let zeros = x.wrapping_sub(0x0101_0101_0101_0101) & !x & 0x8080_8080_8080_8080;
        if zeros != 0 {
            return Some(body.len() - rest.len() + i * 8 + zeros.trailing_zeros() as usize / 8);
        }
    }
    tail.iter()
        .position(|&b| b == 0)
        .map(|i| body.len() - tail.len() + i)
}

/// Check the delimiter, checksum and all instruction boundaries. The checksum
/// is unkeyed. The enclosed I2NP message still requires its own validation.
pub fn parse(body: &[u8; 1024]) -> Result<Fragments<'_>, Error> {
    let marker = delimiter(body).ok_or(Error::MissingDelimiter)?;
    let bytes = &body[marker + 1..];
    if checksum(bytes, &body[..IV]) != body[IV..PREFIX] {
        return Err(Error::Checksum);
    }
    validate_fragments(bytes)?;
    Ok(Fragments(bytes))
}

/// Check just the instruction stream after the delimiter. Use parse for
/// complete TunnelData bodies so a bad checksum cannot reach reassembly.
pub fn validate_fragments(mut bytes: &[u8]) -> Result<(), Error> {
    if bytes.len() > MAX_FRAGMENTS_BYTES {
        return Err(Error::TooLarge);
    }
    while !bytes.is_empty() {
        read(&mut bytes)?;
    }
    Ok(())
}

fn fixed<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], Error> {
    let (value, rest) = input.split_first_chunk().ok_or(Error::Truncated)?;
    *input = rest;
    Ok(*value)
}

fn payload<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let size = usize::from(u16::from_be_bytes(fixed(input)?));
    input.split_off(..size).ok_or(Error::Truncated)
}

fn read<'a>(input: &mut &'a [u8]) -> Result<Fragment<'a>, Error> {
    let [flags] = fixed(input)?;
    let fragment = if flags & 0x80 != 0 {
        Fragment::Follow {
            id: u32::from_be_bytes(fixed(input)?),
            number: (flags >> 1) & 63,
            last: flags & 1 != 0,
            data: payload(input)?,
        }
    } else {
        // Delay and extended options have no interoperable encoding.
        if flags & 0x17 != 0 {
            return Err(Error::InvalidDelivery);
        }
        let delivery = match flags >> 5 {
            0 => Delivery::Local,
            1 => Delivery::Tunnel {
                id: u32::from_be_bytes(fixed(input)?),
                gateway: RouterHash::new(fixed(input)?),
            },
            2 => Delivery::Router(RouterHash::new(fixed(input)?)),
            _ => return Err(Error::InvalidDelivery),
        };
        let id = if flags & 0x08 != 0 {
            Some(u32::from_be_bytes(fixed(input)?))
        } else {
            None
        };
        Fragment::First {
            delivery,
            id,
            data: payload(input)?,
        }
    };
    fragment.wire_len()?;
    Ok(fragment)
}
