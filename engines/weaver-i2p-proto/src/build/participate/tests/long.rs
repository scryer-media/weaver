// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::cipher::Aes256;
use crate::ratchet::payload::{Block, encode};
use records::LONG;

fn explicit_keys(flags: u8) -> [u8; 464] {
    let mut clear = [0; 464];
    let short = body();
    clear[..40].copy_from_slice(&short[..40]);
    clear[40..72].fill(10);
    clear[72..104].fill(11);
    clear[104..136].fill(12);
    clear[136..152].fill(13);
    clear[152..168].copy_from_slice(&short[40..56]);
    clear[152] = flags;
    clear
}

fn packet(count: Option<u8>, body: &[u8; 464]) -> (Vec<u8>, SymmetricState) {
    let mut wire: Vec<_> = count.into_iter().collect();
    let slot = wire.len() + 2 * LONG;
    wire.resize(wire.len() + usize::from(count.unwrap_or(8)) * LONG, 164);
    let mut data = body.to_vec();
    let (ephemeral, state) = build::encrypt(&hop(1).public_key, &[85; 32], &mut data).unwrap();
    let record = &mut wire[slot..slot + LONG];
    record[..16].copy_from_slice(&hop(1).hash.as_bytes()[..16]);
    record[16..48].copy_from_slice(&ephemeral);
    record[48..].copy_from_slice(&data);
    (wire, state)
}

fn parse(kind: MessageType, payload: &[u8]) -> Result<Request, Error> {
    Request::open(&message(kind, 98, payload), hop(1).hash, &key(1), NOW)
}

#[test]
fn full_and_counted_ecies_reply_uses_zero_nonce_and_independent_cbc_masks() {
    for count in [None, Some(4), Some(5), Some(8)] {
        let (kind, response) = if count.is_none() {
            (MessageType::TunnelBuild, MessageType::TunnelBuildReply)
        } else {
            (
                MessageType::VariableTunnelBuild,
                MessageType::VariableTunnelBuildReply,
            )
        };
        for code in [crate::build::Code::Agree, crate::build::Code::Bandwidth] {
            let (wire, state) = packet(count, &explicit_keys(0x40));
            let request = parse(kind, &wire).unwrap();
            assert_eq!(request.role(), Role::Endpoint);
            assert_eq!(request.receive_id(), 1);
            assert_eq!(request.next(), CREATOR);
            let result = request.respond(code, &[14; 199], NOW).unwrap();
            assert_eq!(result.kind, response);
            assert_eq!(result.id, REPLY);
            assert_eq!(result.tunnel, Some(2));
            assert_eq!(result.payload.len(), wire.len());
            if code == crate::build::Code::Agree {
                let layer = result.layer.unwrap();
                assert!(*layer.layer_key == [10; 32]);
                assert!(*layer.iv_key == [11; 32]);
                if count == Some(4) {
                    // Independent OpenSSL X25519, HKDF, ChaChaPoly and
                    // AES-CBC calculation over this entire response.
                    assert_eq!(
                        hex::encode(digest(&SHA256, &result.payload)),
                        "c735b42acd34d23a08792dccc3aa2fc9028cf618733abd4b757db626082f5e32"
                    );
                }
            } else {
                assert!(result.layer.is_none());
            }
            if let Some(n) = count {
                assert_eq!(result.payload[0], n);
            }
            let start = usize::from(count.is_some());
            let aes = Aes256::cbc(&[12; 32]).unwrap();
            for (i, slot) in result.payload[start..]
                .as_chunks::<LONG>()
                .0
                .iter()
                .enumerate()
            {
                let mut clear = slot.to_vec();
                if i == 2 {
                    ChaChaPoly::new(state.ratchet_root())
                        .unwrap()
                        .open([0; 12], state.handshake_hash(), &mut clear)
                        .unwrap();
                    assert_eq!(clear.len(), 512);
                    assert_eq!(clear[..2], [0; 2]);
                    assert_eq!(clear[511], code.wire());
                } else {
                    aes.decrypt(Some([13; 16]), &mut clear).unwrap();
                    assert_eq!(clear, [164; LONG]);
                }
            }
        }
    }
}

#[test]
fn gateway_accepts_a_large_local_clove_and_forwards_original_framing() {
    let (wire, _) = packet(Some(8), &explicit_keys(0x80));
    let kind = MessageType::VariableTunnelBuild;
    let inner = message(kind, 42, &wire);
    let mut body = encode(&[Block::DateTime(SECS as u32), Block::Clove(inner)]).unwrap();
    let (public, _) = build::encrypt(&hop(1).public_key, &[76; 32], &mut body).unwrap();
    let mut wrapped = ((32 + body.len()) as u32).to_be_bytes().to_vec();
    wrapped.extend_from_slice(&public);
    wrapped.extend_from_slice(&body);
    let request = parse(MessageType::Garlic, &wrapped).unwrap();
    assert_eq!(request.role(), Role::Gateway);
    assert!(request.duplicate_key() == parse(kind, &wire).unwrap().duplicate_key());
    let forwarded = request
        .respond(crate::build::Code::Agree, &[26; 199], NOW)
        .unwrap();
    assert_eq!(forwarded.kind, kind);
    assert_eq!(forwarded.tunnel, None);
    assert_eq!(forwarded.payload[0], 8);
    assert_eq!(forwarded.payload.len(), wire.len());
}

#[test]
fn invalid_long_layouts_and_unauthenticated_fields_are_rejected() {
    let kind = MessageType::VariableTunnelBuild;
    let (mut wire, _) = packet(Some(4), &explicit_keys(0));
    assert_eq!(parse(kind, &wire).unwrap().role(), Role::Participant);
    assert!(parse(MessageType::TunnelBuild, &wire).is_err());
    assert!(parse(MessageType::ShortTunnelBuild, &wire).is_err());
    assert!(parse(kind, &wire[..wire.len() - 1]).is_err());
    wire[0] = 9;
    assert!(parse(kind, &wire).is_err());
    wire[0] = 4;
    wire[3 * LONG] ^= 1;
    assert!(matches!(parse(kind, &wire), Err(Error::Crypto)));
    for field in [104..136, 155..156, 168..170] {
        let mut data = explicit_keys(0);
        let byte = if field.start == 104 { 0 } else { 255 };
        data[field].fill(byte);
        let (wire, _) = packet(Some(5), &data);
        assert!(matches!(parse(kind, &wire), Err(Error::InvalidPath)));
    }
}
