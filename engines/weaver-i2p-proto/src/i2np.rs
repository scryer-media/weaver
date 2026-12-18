// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One bounded I2NP message. The caller supplies an exact frame, selects
//! the header from its enclosing protocol and decides when a message expires.
//! Parsing checks payload framing without following nested messages, inflating
//! router records or allocating from a peer's counts.

use aws_lc_rs::digest::{SHA256, digest};

/// Latest local acceptance time for a peer's I2NP expiration. Keep the
/// original wire date when forwarding so another hop cannot extend it.
pub fn deadline_ms(expiration_ms: u64) -> u64 {
    expiration_ms.saturating_add(60_000)
}

pub fn expired(expiration_ms: u64, now_ms: u64) -> bool {
    deadline_ms(expiration_ms) < now_ms
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Header {
    /// Nested I2NP, with a two-byte payload length and a one-byte checksum.
    Standard,
    /// NTCP2, SSU2 and ECIES cloves. Length and integrity come from the container.
    Short,
}

impl Header {
    pub const fn size(self) -> usize {
        match self {
            Self::Standard => 16,
            Self::Short => 9,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    TooLong,
    Truncated,
    UnknownType,
    InvalidLength,
    InvalidPayload,
    InvalidChecksum,
    ExpirationOutOfRange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum MessageType {
    DatabaseStore = 1,
    DatabaseLookup = 2,
    DatabaseSearchReply = 3,
    DeliveryStatus = 10,
    Garlic = 11,
    TunnelData = 18,
    TunnelGateway = 19,
    Data = 20,
    TunnelBuild = 21,
    TunnelBuildReply = 22,
    VariableTunnelBuild = 23,
    VariableTunnelBuildReply = 24,
    ShortTunnelBuild = 25,
    OutboundTunnelBuildReply = 26,
}

impl TryFrom<u8> for MessageType {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self, Error> {
        Ok(match value {
            1 => Self::DatabaseStore,
            2 => Self::DatabaseLookup,
            3 => Self::DatabaseSearchReply,
            10 => Self::DeliveryStatus,
            11 => Self::Garlic,
            18 => Self::TunnelData,
            19 => Self::TunnelGateway,
            20 => Self::Data,
            21 => Self::TunnelBuild,
            22 => Self::TunnelBuildReply,
            23 => Self::VariableTunnelBuild,
            24 => Self::VariableTunnelBuildReply,
            25 => Self::ShortTunnelBuild,
            26 => Self::OutboundTunnelBuildReply,
            _ => return Err(Error::UnknownType),
        })
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Message<'a> {
    pub kind: MessageType,
    pub id: u32,
    pub expiration_ms: u64,
    pub payload: &'a [u8],
}

impl<'a> Message<'a> {
    /// The limit includes the header. Even short messages must fit the
    /// standard payload size field when forwarded into a tunnel.
    pub fn parse(header: Header, wire: &'a [u8], limit: usize) -> Result<Self, Error> {
        if wire.len() > limit || wire.len() > header.size() + usize::from(u16::MAX) {
            return Err(Error::TooLong);
        }
        let (head, payload) = wire
            .split_at_checked(header.size())
            .ok_or(Error::Truncated)?;
        let kind = MessageType::try_from(head[0])?;
        let id = u32::from_be_bytes(read(&head[1..])?);
        let expiration_ms = match header {
            Header::Standard => {
                if usize::from(u16::from_be_bytes(read(&head[13..])?)) != payload.len() {
                    return Err(Error::InvalidLength);
                }
                u64::from_be_bytes(read(&head[5..])?)
            }
            Header::Short => u64::from(u32::from_be_bytes(read(&head[5..])?)) * 1000,
        };
        kind.check(payload)?;
        if header == Header::Standard && head[15] != checksum(payload) {
            return Err(Error::InvalidChecksum);
        }
        Ok(Self {
            kind,
            id,
            expiration_ms,
            payload,
        })
    }

    /// Short expirations use the containing whole second, as in i2pd.
    /// A date past the last representable second must never wrap.
    pub fn encode(&self, header: Header, limit: usize) -> Result<Vec<u8>, Error> {
        let mut wire = Vec::new();
        self.append(header, limit, &mut wire)?;
        Ok(wire)
    }

    /// Append one message, leaving the destination unchanged on failure.
    pub(crate) fn append(
        &self,
        header: Header,
        limit: usize,
        wire: &mut Vec<u8>,
    ) -> Result<(), Error> {
        let mut head = [0; Header::Standard.size()];
        self.write_header(header, &mut head, limit)?;
        wire.reserve(header.size() + self.payload.len());
        wire.extend_from_slice(&head[..header.size()]);
        wire.extend_from_slice(self.payload);
        Ok(())
    }

    /// Finalize a message built directly in its output allocation. The
    /// caller reserves the header followed by the entire payload.
    pub fn finish(
        header: Header,
        kind: MessageType,
        id: u32,
        expiration_ms: u64,
        wire: &mut [u8],
        limit: usize,
    ) -> Result<(), Error> {
        let (head, payload) = wire
            .split_at_mut_checked(header.size())
            .ok_or(Error::Truncated)?;
        Message {
            kind,
            id,
            expiration_ms,
            payload,
        }
        .write_header(header, head, limit)
    }

    fn write_header(&self, header: Header, head: &mut [u8], limit: usize) -> Result<(), Error> {
        let size = u16::try_from(self.payload.len()).map_err(|_| Error::TooLong)?;
        let total = header.size() + usize::from(size);
        if total > limit {
            return Err(Error::TooLong);
        }
        self.kind.check(self.payload)?;
        match header {
            Header::Standard => {
                head[5..13].copy_from_slice(&self.expiration_ms.to_be_bytes());
                head[13..15].copy_from_slice(&size.to_be_bytes());
                head[15] = checksum(self.payload);
            }
            Header::Short => {
                let seconds = u32::try_from(self.expiration_ms / 1000)
                    .map_err(|_| Error::ExpirationOutOfRange)?;
                head[5..9].copy_from_slice(&seconds.to_be_bytes());
            }
        }
        head[0] = self.kind as u8;
        head[1..5].copy_from_slice(&self.id.to_be_bytes());
        Ok(())
    }
}

fn checksum(payload: &[u8]) -> u8 {
    digest(&SHA256, payload).as_ref()[0]
}

fn read<const N: usize>(input: &[u8]) -> Result<[u8; N], Error> {
    input.first_chunk().copied().ok_or(Error::Truncated)
}

impl MessageType {
    fn check(self, body: &[u8]) -> Result<(), Error> {
        let valid = match self {
            Self::DatabaseStore => store_size(body)?,
            Self::DatabaseLookup => lookup_size(body)?,
            Self::DatabaseSearchReply => {
                let count = *body.get(32).ok_or(Error::Truncated)?;
                body.len() == 65 + usize::from(count) * 32
            }
            Self::DeliveryStatus => body.len() == 12,
            Self::Garlic | Self::Data => {
                let len = u32::from_be_bytes(read(body)?);
                len != 0 && len as usize == body.len() - 4
            }
            Self::TunnelData => body.len() == 1028 && body[..4] != [0; 4],
            Self::TunnelGateway => {
                let head = read::<6>(body)?;
                let len = usize::from(u16::from_be_bytes([head[4], head[5]]));
                head[..4] != [0; 4] && len >= Header::Standard.size() && len == body.len() - 6
            }
            Self::TunnelBuild | Self::TunnelBuildReply => body.len() == 8 * 528,
            Self::VariableTunnelBuild | Self::VariableTunnelBuildReply => records(body, 528),
            Self::ShortTunnelBuild | Self::OutboundTunnelBuildReply => records(body, 218),
        };
        if valid {
            Ok(())
        } else {
            Err(Error::InvalidPayload)
        }
    }
}

fn records(body: &[u8], width: usize) -> bool {
    matches!(body, [count @ 1..=8, rest @ ..] if rest.len() == usize::from(*count) * width)
}

fn store_size(body: &[u8]) -> Result<bool, Error> {
    let head = read::<37>(body)?;
    // A nonzero reply token adds a tunnel id and gateway hash.
    let start = if head[33..] == [0; 4] { 37 } else { 73 };
    let entry = body.get(start..).ok_or(Error::Truncated)?;
    match head[32] & 0x0f {
        0 => {
            let compressed = u16::from_be_bytes(read(entry)?);
            Ok(compressed != 0 && usize::from(compressed) == entry.len() - 2)
        }
        1 | 3 | 5 | 7 => Ok(!entry.is_empty()),
        _ => Ok(false),
    }
}

fn lookup_size(body: &[u8]) -> Result<bool, Error> {
    let flags = *body.get(64).ok_or(Error::Truncated)?;
    let offset = if flags & 1 == 0 { 65 } else { 69 };
    let peers = body.get(offset..).ok_or(Error::Truncated)?;
    let count = usize::from(u16::from_be_bytes(read(peers)?));
    if count > 512 {
        return Ok(false);
    }
    let reply = peers.get(2 + count * 32..).ok_or(Error::Truncated)?;
    // Encryption and ECIES flags select the reply key and session tag sizes.
    match flags & 0x12 {
        0 => Ok(reply.is_empty()),
        0x12 => Ok(reply.len() == 32),
        mode => {
            let tags = usize::from(*reply.get(32).ok_or(Error::Truncated)?);
            let width = if mode == 0x02 { 32 } else { 8 };
            Ok((1..=32).contains(&tags) && reply.len() == 33 + tags * width)
        }
    }
}

#[cfg(test)]
mod tests;
