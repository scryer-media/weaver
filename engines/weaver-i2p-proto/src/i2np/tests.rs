// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// I2NP specification, Data containing three bytes. SHA-256(00000003616263)
// starts with d0. Short form drops the last 123 milliseconds as in i2pd.
const STANDARD: &str = "1489abcdef0000011f71fb04cb0007d000000003616263";
const SHORT: &str = "1489abcdef499602d200000003616263";

#[test]
fn accept_skew_once_without_modifying_the_wire_expiration() {
    let wire = hex::decode(SHORT).unwrap();
    let msg = Message::parse(Header::Short, &wire, wire.len()).unwrap();
    assert!(!expired(msg.expiration_ms, msg.expiration_ms + 60_000));
    assert!(expired(msg.expiration_ms, msg.expiration_ms + 60_001));
    assert_eq!(msg.encode(Header::Short, wire.len()).unwrap(), wire);
    assert_eq!(deadline_ms(u64::MAX - 1), u64::MAX);
}

#[test]
fn exact_frames_borrow_payload_and_round_trip() {
    for (header, fixture, expiration_ms) in [
        (Header::Standard, STANDARD, 1_234_567_890_123),
        (Header::Short, SHORT, 1_234_567_890_000),
    ] {
        let wire = hex::decode(fixture).unwrap();
        let msg = Message::parse(header, &wire, wire.len()).unwrap();
        assert_eq!(msg.kind, MessageType::Data);
        assert_eq!(msg.id, 0x89abcdef);
        assert_eq!(msg.expiration_ms, expiration_ms);
        assert_eq!(msg.payload, b"\0\0\0\x03abc");
        assert!(std::ptr::eq(msg.payload, &wire[header.size()..]));
        assert_eq!(msg.encode(header, wire.len()).unwrap(), wire);
        let mut in_place = wire.clone();
        in_place[..header.size()].fill(0);
        Message::finish(
            header,
            msg.kind,
            msg.id,
            msg.expiration_ms,
            &mut in_place,
            wire.len(),
        )
        .unwrap();
        assert_eq!(in_place, wire);
        assert_eq!(
            Message::finish(
                header,
                msg.kind,
                msg.id,
                msg.expiration_ms,
                &mut in_place,
                wire.len() - 1
            ),
            Err(Error::TooLong)
        );
        assert_eq!(
            Message::finish(
                header,
                msg.kind,
                msg.id,
                msg.expiration_ms,
                &mut [],
                wire.len()
            ),
            Err(Error::Truncated)
        );
        assert_eq!(
            msg.encode(Header::Short, wire.len()).unwrap(),
            hex::decode(SHORT).unwrap()
        );

        for cut in 0..wire.len() {
            assert!(Message::parse(header, &wire[..cut], wire.len()).is_err());
        }
        assert_eq!(
            Message::parse(header, &wire, wire.len() - 1).err(),
            Some(Error::TooLong)
        );
        assert_eq!(msg.encode(header, wire.len() - 1), Err(Error::TooLong));
    }
}

#[test]
fn rejects_trailing_bytes_wrong_lengths_checksum_and_unknown_types() {
    let wire = hex::decode(STANDARD).unwrap();
    for (index, error) in [
        (0, Error::UnknownType),
        (14, Error::InvalidLength),
        (15, Error::InvalidChecksum),
        (19, Error::InvalidPayload),
        (20, Error::InvalidChecksum),
    ] {
        let mut changed = wire.clone();
        changed[index] ^= 0x80;
        assert_eq!(
            Message::parse(Header::Standard, &changed, changed.len()).err(),
            Some(error)
        );
    }
    let mut extra = wire;
    extra.push(0);
    assert_eq!(
        Message::parse(Header::Standard, &extra, extra.len()).err(),
        Some(Error::InvalidLength)
    );
}

#[test]
fn checks_wire_widths_even_with_an_unlimited_caller() {
    let mut payload = vec![0; usize::from(u16::MAX) + 1];
    payload[..4].copy_from_slice(&65_531u32.to_be_bytes());
    let mut message = Message {
        kind: MessageType::Data,
        id: u32::MAX,
        expiration_ms: u64::from(u32::MAX) * 1000 + 999,
        payload: &payload[..usize::from(u16::MAX)],
    };
    for header in [Header::Standard, Header::Short] {
        let mut wire = message.encode(header, usize::MAX).unwrap();
        let parsed = Message::parse(header, &wire, usize::MAX).unwrap();
        assert_eq!(parsed.payload, message.payload);
        assert_eq!(parsed.expiration_ms / 1000, u64::from(u32::MAX));
        wire.push(0);
        assert_eq!(
            Message::parse(header, &wire, usize::MAX).err(),
            Some(Error::TooLong)
        );
    }
    message.expiration_ms += 1;
    assert_eq!(
        message.encode(Header::Short, usize::MAX),
        Err(Error::ExpirationOutOfRange)
    );
    message.payload = &payload;
    assert_eq!(
        message.encode(Header::Standard, usize::MAX),
        Err(Error::TooLong)
    );
}

fn check_framing(kind: MessageType, body: &[u8]) {
    assert_eq!(MessageType::try_from(kind as u8), Ok(kind));
    assert_eq!(kind.check(body), Ok(()), "{kind:?}");
    assert!(kind.check(&body[..body.len() - 1]).is_err(), "{kind:?}");
    let mut extra = body.to_vec();
    extra.push(0);
    assert!(kind.check(&extra).is_err(), "{kind:?}");
}

#[test]
fn body_lengths_are_checked_without_decoding_nested_records() {
    use MessageType::*;
    check_framing(DeliveryStatus, &[0; 12]);
    check_framing(Garlic, &[0, 0, 0, 1, 42]);
    check_framing(TunnelData, &[1; 1028]);
    assert!(TunnelData.check(&[0; 1028]).is_err());
    let mut gateway = vec![0, 0, 0, 1, 0, 23];
    gateway.extend_from_slice(&hex::decode(STANDARD).unwrap());
    check_framing(TunnelGateway, &gateway);
    for kind in [TunnelBuild, TunnelBuildReply] {
        check_framing(kind, &[0; 4224]);
    }
    for (kind, width) in [
        (VariableTunnelBuild, 528),
        (VariableTunnelBuildReply, 528),
        (ShortTunnelBuild, 218),
        (OutboundTunnelBuildReply, 218),
    ] {
        check_framing(kind, &vec![1; 1 + width]);
        check_framing(kind, &vec![8; 1 + width * 8]);
        assert!(kind.check(&[0]).is_err());
        assert!(kind.check(&vec![9; 1 + width * 9]).is_err());
    }
}

#[test]
fn database_counts_and_optional_fields_must_fit() {
    use MessageType::*;
    let mut store = vec![0; 73];
    store[36] = 1;
    store.extend_from_slice(&[0, 1, 42]);
    check_framing(DatabaseStore, &store);
    let mut reply = vec![0; 65 + 32 * 3];
    reply[32] = 3;
    check_framing(DatabaseSearchReply, &reply);
    check_framing(DatabaseLookup, &[0; 67]);

    for (flags, width) in [(0x02, 32), (0x10, 8), (0x12, 0)] {
        let mut request = vec![0; 71 + 512 * 32 + 32];
        request[64] = flags | 1;
        request[68] = 1;
        request[69..71].copy_from_slice(&512u16.to_be_bytes());
        if width != 0 {
            request.push(2);
            request.extend_from_slice(&vec![0; 2 * width]);
        }
        check_framing(DatabaseLookup, &request);
        request[70] = 1;
        assert!(DatabaseLookup.check(&request).is_err());
    }
}
