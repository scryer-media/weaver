// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Peer tests 5–7 and relay hole punches. An introduction key is public.
//! Valid framing and a correct MAC do not authenticate the sender.

use super::{
    Block, Data, Error, Header, MAX_PACKET, Opened, PeerTestMessage, TAG, block, long_header, mask,
};

const TEST: u8 = 7;
const PUNCH: u8 = 11;

fn route(blocks: &[Block<'_>], version: u8) -> Result<(u8, u64), Error> {
    let body = match blocks {
        [Block::DateTime(_), body @ ..] => body,
        _ => return Err(Error::Order),
    };
    let body = match body {
        [inner @ .., Block::Padding(_)] => inner,
        _ => body,
    };
    let (kind, nonce, reverse) = match body {
        [Block::PeerTest(test)] if test.message == PeerTestMessage::Probe && version == 2 => {
            (TEST, test.nonce, false)
        }
        [Block::Address(_), Block::PeerTest(test)]
            if test.message.out_of_session() && version == 2 =>
        {
            (
                TEST,
                test.nonce,
                test.message == PeerTestMessage::ProbeReply,
            )
        }
        [Block::Address(_), Block::RelayResponse(response)]
            if response.code == super::RelayCode::Accept && (2..=4).contains(&version) =>
        {
            (PUNCH, response.nonce, false)
        }
        _ => return Err(Error::Block),
    };
    let repeated = (u64::from(nonce) << 32) | u64::from(nonce);
    Ok((kind, if reverse { !repeated } else { repeated }))
}

/// Use a fresh random packet number. The long header token is independent
/// of the one inside a successful RelayResponse.
pub fn seal_probe(
    intro: &[u8; 32],
    network: u8,
    version: u8,
    number: u32,
    token: u64,
    blocks: &[Block<'_>],
) -> Result<Vec<u8>, Error> {
    let len = block::size(blocks, MAX_PACKET - 32 - TAG)?;
    let (kind, dest) = route(blocks, version)?;
    let mut header = long_header(dest, number, kind, network, !dest, token);
    header[13] = version;
    let mut packet = Vec::with_capacity(32 + len + TAG);
    packet.extend_from_slice(&header);
    block::write(blocks, &mut packet)?;
    Data::new(intro, intro, intro)?.protect(number, packet, Header::Long)
}

/// Check the connection IDs against the nonce in the protected block.
/// Match an outstanding operation and validate its timestamp and signature
/// before using any address in this message.
pub fn open_probe<'a>(
    intro: &[u8; 32],
    network: u8,
    packet: &'a mut [u8],
) -> Result<Opened<'a>, Error> {
    mask(packet, Header::Long, intro, intro)?;
    let (header, body) = packet.split_at_mut(32);
    if !matches!(header[12], TEST | PUNCH) || header[14] != network || header[15] != 0 {
        return Err(Error::Header);
    }
    let opened = Data::new(intro, intro, intro)?.open_body(header, body)?;
    let (kind, dest) = route(&opened.blocks, header[13])?;
    if kind != header[12] || opened.dest != dest || header[16..24] != (!dest).to_be_bytes() {
        return Err(Error::Header);
    }
    Ok(opened)
}
