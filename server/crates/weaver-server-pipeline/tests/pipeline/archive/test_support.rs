// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use par2_rs::checksum;

pub(super) const RAR5_SIGNATURE: [u8; 8] = [0x52, 0x61, 0x72, 0x21, 0x1A, 0x07, 0x01, 0x00];

pub(super) fn encode_vint(mut value: u64) -> Vec<u8> {
    let mut result = Vec::new();
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        result.push(byte);
        if value == 0 {
            return result;
        }
    }
}

pub(super) fn header(
    header_type: u64,
    common_flags: u64,
    type_body: &[u8],
    extra: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&encode_vint(header_type));

    let flags = common_flags | u64::from(!extra.is_empty());
    body.extend_from_slice(&encode_vint(flags));
    if !extra.is_empty() {
        body.extend_from_slice(&encode_vint(extra.len() as u64));
    }
    body.extend_from_slice(type_body);
    body.extend_from_slice(extra);

    let header_size = encode_vint(body.len() as u64);
    let crc = checksum::crc32(&[header_size.as_slice(), body.as_slice()].concat());

    let mut result = Vec::new();
    result.extend_from_slice(&crc.to_le_bytes());
    result.extend_from_slice(&header_size);
    result.extend_from_slice(&body);
    result
}

pub(super) fn main_header(archive_flags: u64, volume_number: Option<u64>) -> Vec<u8> {
    let mut type_body = encode_vint(archive_flags);
    if let Some(volume_number) = volume_number {
        type_body.extend_from_slice(&encode_vint(volume_number));
    }
    header(1, 0, &type_body, &[])
}

pub(super) fn end_header(more_volumes: bool) -> Vec<u8> {
    header(5, 0, &encode_vint(u64::from(more_volumes)), &[])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rar5_signature_and_vints_match_canonical_bytes() {
        assert_eq!(RAR5_SIGNATURE, *b"Rar!\x1a\x07\x01\x00");
        assert_eq!(encode_vint(0), [0x00]);
        assert_eq!(encode_vint(127), [0x7f]);
        assert_eq!(encode_vint(128), [0x80, 0x01]);
        assert_eq!(encode_vint(0x3fff), [0xff, 0x7f]);
    }

    #[test]
    fn main_and_end_headers_match_canonical_crc_bytes() {
        assert_eq!(main_header(1, None), hex("532a344503010001"));
        assert_eq!(end_header(false), hex("19b23a3503050000"));
    }

    fn hex(value: &str) -> Vec<u8> {
        let (pairs, _) = value.as_bytes().as_chunks::<2>();
        pairs
            .iter()
            .map(|pair| {
                let high = (pair[0] as char).to_digit(16).unwrap();
                let low = (pair[1] as char).to_digit(16).unwrap();
                ((high << 4) | low) as u8
            })
            .collect()
    }
}
