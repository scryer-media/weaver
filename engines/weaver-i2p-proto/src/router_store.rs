// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Direct RouterInfo lookups and gzip-compressed I2NP DatabaseStore records.

use std::io::Read;

use crate::i2np::{self, Header, Message, MessageType};
use crate::record::RouterInfo;
use crate::{ROUTER_INFO_MAX, RouterHash};
use flate2::bufread::GzDecoder;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    WrongType,
    InvalidLength,
    InvalidGzip,
    TooLong,
    InvalidRecord,
    KeyMismatch,
    Expiration,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RouterInfo exchange failed ({self:?})")
    }
}

impl std::error::Error for Error {}

/// The most floodfills an exploratory lookup lists as already asked.
/// i2pd reads up to 512.
pub const MAX_EXCLUDED: usize = 16;

/// Request only a RouterInfo, with direct delivery over the authenticated
/// link and no excluded peers. Returns I2NP in the NTCP2 short format.
pub fn lookup(
    target: RouterHash,
    from: RouterHash,
    id: u32,
    expiration_ms: u64,
) -> Result<Vec<u8>, Error> {
    request(target, from, id, expiration_ms, 0x08, &[])
}

/// An exploratory lookup with direct delivery: the floodfill answers with
/// routers near `target` that are neither floodfills nor in `excluded`.
pub fn explore(
    target: RouterHash,
    from: RouterHash,
    id: u32,
    expiration_ms: u64,
    excluded: &[RouterHash],
) -> Result<Vec<u8>, Error> {
    if excluded.len() > MAX_EXCLUDED {
        return Err(Error::TooLong);
    }
    request(target, from, id, expiration_ms, 0x0c, excluded)
}

fn request(
    target: RouterHash,
    from: RouterHash,
    id: u32,
    expiration_ms: u64,
    flag: u8,
    excluded: &[RouterHash],
) -> Result<Vec<u8>, Error> {
    let mut payload = [0; 67 + MAX_EXCLUDED * 32];
    payload[..32].copy_from_slice(target.as_bytes());
    payload[32..64].copy_from_slice(from.as_bytes());
    payload[64] = flag; // no reply tunnel or reply key
    payload[65..67].copy_from_slice(&(excluded.len() as u16).to_be_bytes());
    for (slot, hash) in payload[67..]
        .as_chunks_mut::<32>()
        .0
        .iter_mut()
        .zip(excluded)
    {
        slot.copy_from_slice(hash.as_bytes());
    }
    let payload = &payload[..67 + excluded.len() * 32];
    Message {
        kind: MessageType::DatabaseLookup,
        id,
        expiration_ms,
        payload,
    }
    .encode(Header::Short, Header::Short.size() + payload.len())
    .map_err(|error| match error {
        i2np::Error::ExpirationOutOfRange => Error::Expiration,
        i2np::Error::TooLong => Error::TooLong,
        i2np::Error::Truncated
        | i2np::Error::UnknownType
        | i2np::Error::InvalidLength
        | i2np::Error::InvalidPayload
        | i2np::Error::InvalidChecksum => Error::InvalidLength,
    })
}

/// Run on the verification worker. This binds the DatabaseStore key to the
/// supplied identity. The caller must verify the returned record, check its
/// freshness and compare the verified identity with the expected peer.
pub fn decode<'a>(
    msg: &Message<'_>,
    out: &'a mut [u8; ROUTER_INFO_MAX],
) -> Result<RouterInfo<'a>, Error> {
    if msg.kind != MessageType::DatabaseStore {
        return Err(Error::WrongType);
    }
    if msg.payload.len() > usize::from(u16::MAX) {
        return Err(Error::TooLong);
    }
    let (head, mut rest) = msg
        .payload
        .split_first_chunk::<37>()
        .ok_or(Error::InvalidLength)?;
    if head[32] & 0x0f != 0 {
        return Err(Error::WrongType);
    }
    if head[33..] != [0; 4] {
        // A nonzero reply token adds a tunnel ID and gateway hash.
        rest = rest.get(36..).ok_or(Error::InvalidLength)?;
    }
    let (len, gzip) = rest.split_first_chunk::<2>().ok_or(Error::InvalidLength)?;
    if gzip.is_empty() || usize::from(u16::from_be_bytes(*len)) != gzip.len() {
        return Err(Error::InvalidLength);
    }

    let size = inflate(gzip, out)?;
    let record =
        RouterInfo::parse(&out[..size], ROUTER_INFO_MAX).map_err(|_| Error::InvalidRecord)?;
    if head[..32] != *record.hash().as_bytes() {
        return Err(Error::KeyMismatch);
    }
    Ok(record)
}

/// Expand exactly one RouterInfo member, shared by DatabaseStore and SSU2.
pub fn inflate(gzip: &[u8], out: &mut [u8; ROUTER_INFO_MAX]) -> Result<usize, Error> {
    let mut reader = GzDecoder::new(gzip);
    let mut used = 0;
    while used < out.len() {
        let n = reader
            .read(&mut out[used..])
            .map_err(|_| Error::InvalidGzip)?;
        if n == 0 {
            break;
        }
        used += n;
    }
    // At the exact limit, force trailer verification and distinguish EOF
    // from a larger record. Never decompress a second gzip member.
    if used == out.len() && reader.read(&mut [0]).map_err(|_| Error::InvalidGzip)? != 0 {
        return Err(Error::TooLong);
    }
    if !reader.into_inner().is_empty() {
        return Err(Error::InvalidGzip);
    }
    Ok(used)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::LocalRouterInfo;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    fn gzip(record: &[u8]) -> Vec<u8> {
        let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
        writer.write_all(record).unwrap();
        writer.finish().unwrap()
    }

    fn store(payload: &[u8]) -> Message<'_> {
        Message {
            kind: MessageType::DatabaseStore,
            id: 1,
            expiration_ms: 12_000,
            payload,
        }
    }

    #[test]
    fn direct_lookup_ri_flags_and_no_exclusions() {
        let target = RouterHash::new([3; 32]);
        let from = RouterHash::new([5; 32]);
        let wire = lookup(target, from, 1, 10_000).unwrap();
        assert_eq!(&wire[..9], &[2, 0, 0, 0, 1, 0, 0, 0, 10]);
        assert_eq!(&wire[9..41], target.as_bytes());
        assert_eq!(&wire[41..73], from.as_bytes());
        assert_eq!(&wire[73..], &[8, 0, 0]);
        assert_eq!(lookup(target, from, 1, u64::MAX), Err(Error::Expiration));
    }

    #[test]
    fn exploratory_lookup_lists_its_excluded_routers() {
        let target = RouterHash::new([3; 32]);
        let from = RouterHash::new([5; 32]);
        let excluded: Vec<_> = (0..MAX_EXCLUDED as u8)
            .map(|i| RouterHash::new([i; 32]))
            .collect();
        let wire = explore(target, from, 1, 10_000, &excluded).unwrap();
        assert_eq!(&wire[9..41], target.as_bytes());
        assert_eq!(&wire[41..73], from.as_bytes());
        assert_eq!(&wire[73..76], &[0x0c, 0, 16]);
        assert_eq!(wire.len(), 76 + 16 * 32);
        for (i, hash) in wire[76..].as_chunks::<32>().0.iter().zip(&excluded) {
            assert_eq!(i, hash.as_bytes());
        }
        assert_eq!(
            &explore(target, from, 1, 10_000, &[]).unwrap()[73..],
            &[0x0c, 0, 0]
        );
        let more: Vec<_> = (0..=MAX_EXCLUDED as u8)
            .map(|i| RouterHash::new([i; 32]))
            .collect();
        assert_eq!(explore(target, from, 1, 10_000, &more), Err(Error::TooLong));
    }

    #[test]
    fn store_key_is_the_uncompressed_identity_with_or_without_reply_fields() {
        let mut signed = [0; ROUTER_INFO_MAX];
        let bytes = LocalRouterInfo {
            encryption_key: &[3; 32],
            padding: &[5; 32],
            published_ms: 10_000,
            addresses: &[],
            options: &[],
        }
        .sign(&[7; 32], &mut signed)
        .unwrap();
        let hash = RouterInfo::parse(bytes, ROUTER_INFO_MAX)
            .unwrap()
            .verify()
            .unwrap()
            .hash();
        let compressed = gzip(bytes);
        let mut out = [0; ROUTER_INFO_MAX];
        for token in [0, 1] {
            let mut payload = vec![0; if token == 0 { 37 } else { 73 }];
            payload[..32].copy_from_slice(hash.as_bytes());
            payload[36] = token;
            payload.extend_from_slice(&(compressed.len() as u16).to_be_bytes());
            payload.extend_from_slice(&compressed);
            let verified = decode(&store(&payload), &mut out)
                .unwrap()
                .verify()
                .unwrap();
            assert_eq!(verified.hash(), hash);
            for n in 0..payload.len() {
                assert!(decode(&store(&payload[..n]), &mut out).is_err());
            }
            payload[0] ^= 1;
            assert!(matches!(
                decode(&store(&payload), &mut out),
                Err(Error::KeyMismatch)
            ));
            payload[32] = 1;
            assert!(matches!(
                decode(&store(&payload), &mut out),
                Err(Error::WrongType)
            ));
        }
    }

    #[test]
    fn one_complete_gzip_member_with_a_hard_output_limit() {
        let mut out = [0; ROUTER_INFO_MAX];
        let full = gzip(&[0; ROUTER_INFO_MAX]);
        assert_eq!(inflate(&full, &mut out), Ok(ROUTER_INFO_MAX));
        let larger = gzip(&[0; ROUTER_INFO_MAX + 1]);
        assert_eq!(inflate(&larger, &mut out), Err(Error::TooLong));
        let mut pair = full.clone();
        pair.extend_from_slice(&full);
        assert_eq!(inflate(&pair, &mut out), Err(Error::InvalidGzip));
        for n in 0..full.len() {
            assert_eq!(inflate(&full[..n], &mut out), Err(Error::InvalidGzip));
        }
        let mut corrupted = full;
        let crc = corrupted.len() - 8;
        corrupted[crc] ^= 1;
        assert_eq!(inflate(&corrupted, &mut out), Err(Error::InvalidGzip));
    }
}
