// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Signed, in-memory reseed archives. A member name identifies a router.
//! No member name is ever used as a filesystem path.

use super::{Failure, MAX_RESEED_BYTES, PER_FILE, Signer, Skip, Skipped, Verified, su3};
use crate::{ROUTER_INFO_MAX, RouterHash, tcp::record::I2P};
use base64::Engine;
use bytes::Bytes;
use std::io::{Cursor, Read};
use zip::ZipArchive;
use zip::read::{ArchiveOffset, Config};

// The 75-entry reference SU3 has 72,409 expanded and 14,572 metadata
// bytes. Even 400 records with those headers need only 77,622 metadata bytes.
const MAX_EXPANDED: usize = PER_FILE * ROUTER_INFO_MAX;
const MAX_METADATA: usize = 128 * 1024;

/// Authenticate an operator upload on a blocking worker. The router
/// repeats this check at import, including the current freshness check.
pub fn envelope<'a>(
    file: &'a [u8],
    signers: &[Signer],
    now_secs: u64,
) -> Result<&'a [u8], Failure> {
    for signer in signers {
        match su3::verify_reseed(file, &signer.name, &signer.modulus, now_secs) {
            Err(su3::Error::WrongSigner) => continue,
            Err(error) => return Err(Failure::Envelope(error)),
            Ok(payload) => return Ok(payload),
        }
    }
    Err(Failure::Envelope(su3::Error::WrongSigner))
}

pub(super) const VERIFY_BATCH: usize = 8;

// Keep the authenticated wires and their directory reservation together
// across FIFO turns. Only verified records can leave this module.
pub(super) struct Import {
    pending: std::vec::IntoIter<(RouterHash, Bytes)>,
    verified: Vec<Verified>,
    skipped: Skipped,
    now_ms: u64,
}

pub(super) fn verify(file: &[u8], signers: &[Signer], now_ms: u64) -> Result<Import, Failure> {
    let payload = envelope(file, signers, now_ms / 1000)?;
    let mut pending = Vec::with_capacity(PER_FILE);
    visit(payload, |expected, wire| {
        pending.push((expected, Bytes::copy_from_slice(wire)));
    })?;
    let mut import = Import {
        verified: Vec::with_capacity(pending.len()),
        pending: pending.into_iter(),
        skipped: Skipped::default(),
        now_ms,
    };
    import.advance();
    Ok(import)
}

impl Import {
    /// Members as if read from an authenticated archive.
    #[cfg(test)]
    pub(super) fn members(pending: Vec<(RouterHash, Bytes)>, now_ms: u64) -> Self {
        Self {
            verified: Vec::with_capacity(pending.len()),
            pending: pending.into_iter(),
            skipped: Skipped::default(),
            now_ms,
        }
    }

    // Share even a single verification thread with renewals, handshakes
    // and streaming control without yielding after every signature. This
    // is the one place a reseed record's age is judged; the directory
    // applies no second age rule to it.
    pub(super) fn advance(&mut self) {
        for (expected, wire) in self.pending.by_ref().take(VERIFY_BATCH) {
            match Verified::parse(wire, self.now_ms) {
                Ok(record) if record.hash() == expected => self.verified.push(record),
                Ok(_) => self.skipped.add(Skip::Name),
                Err(error) => self.skipped.add(Skip::of(&error)),
            }
        }
    }

    pub(super) fn pending(&self) -> bool {
        self.pending.len() != 0
    }

    /// A source whose every record was out of date is stale; one with no
    /// usable record for any other mix of reasons is empty.
    pub(super) fn finish(self) -> (Result<Vec<Verified>, Failure>, Skipped) {
        let skipped = self.skipped;
        let rows = if self.pending() {
            Err(Failure::Empty)
        } else if !self.verified.is_empty() {
            Ok(self.verified)
        } else if skipped.total() != 0 && skipped.age == skipped.total() {
            Err(Failure::Stale)
        } else {
            Err(Failure::Empty)
        };
        (rows, skipped)
    }
}

/// Check ZIP framing and member integrity in isolation. This returns only
/// the count. The import path must authenticate the SU3 envelope first.
/// Run this on a worker, since it decompresses all entries.
pub fn check_zip(input: &[u8]) -> Result<usize, Failure> {
    visit(input, |_, _| {})
}

fn visit(input: &[u8], mut accept: impl FnMut(RouterHash, &[u8])) -> Result<usize, Failure> {
    let count = preflight(input)?;
    let config = Config {
        archive_offset: ArchiveOffset::Known(0),
    };
    let mut archive =
        ZipArchive::with_config(config, Cursor::new(input)).map_err(|_| Failure::Archive)?;
    if archive.len() != count {
        return Err(Failure::Archive);
    }
    archive
        .validate_header_consistency()
        .map_err(|_| Failure::Archive)?;
    let mut buf = [0; ROUTER_INFO_MAX];
    for i in 0..count {
        let entry = archive.by_index_data(i).map_err(|_| Failure::Archive)?;
        if !entry.is_file() || entry.encrypted() || entry.size() > ROUTER_INFO_MAX as u64 {
            return Err(Failure::Archive);
        }
        let name = entry
            .name_raw()
            .strip_prefix(b"routerInfo-")
            .and_then(|name| name.strip_suffix(b".dat"))
            .ok_or(Failure::Archive)?;
        let mut hash = [0; 32];
        if name.len() != 44 || I2P.decode_slice(name, &mut hash).ok() != Some(32) {
            return Err(Failure::Archive);
        }
        let data = &mut buf[..entry.size() as usize];
        let mut file = archive.by_index(i).map_err(|_| Failure::Archive)?;
        file.read_exact(data).map_err(|_| Failure::Archive)?;
        // Require EOF and CRC validation even at the exact record limit.
        if file.read(&mut [0]).map_err(|_| Failure::Archive)? != 0 {
            return Err(Failure::Limit);
        }
        accept(RouterHash::new(hash), data);
    }
    Ok(count)
}

// The ZIP reader builds a central index, so bound the count, metadata,
// methods and total output before handing it even a signed archive.
// Only single-disk ZIP32 with stored or DEFLATE records is needed.
fn preflight(input: &[u8]) -> Result<usize, Failure> {
    if input.len() > MAX_RESEED_BYTES {
        return Err(Failure::Limit);
    }
    // The end record is the last one whose comment reaches the end of the
    // file. Record data and comments may hold the same four bytes.
    let last = input.len().checked_sub(22).ok_or(Failure::Archive)?;
    let end = (last.saturating_sub(usize::from(u16::MAX))..=last)
        .rev()
        .find(|&at| {
            &input[at..at + 4] == b"PK\x05\x06" && at + 22 + short(&input[at..], 20) == input.len()
        })
        .ok_or(Failure::Archive)?;
    let tail = input[end..].first_chunk::<22>().ok_or(Failure::Archive)?;
    if (end >= 20 && &input[end - 20..end - 16] == b"PK\x06\x07")
        || tail[4..8] != [0; 4]
        || tail[8..10] != tail[10..12]
    {
        return Err(Failure::Archive);
    }
    let count = short(tail, 10);
    if count == 0 || count > PER_FILE {
        return Err(Failure::Limit);
    }
    let start = long(tail, 16);
    let mut cd = input.get(start..end).ok_or(Failure::Archive)?;
    if cd.len() != long(tail, 12) {
        return Err(Failure::Archive);
    }
    let mut metadata = input.len() - start;
    // Extra fields also allocate per entry. Bound their count separately
    // so a run of empty fields cannot inflate the index.
    let mut fields_left = 4096;
    let mut expanded = 0;
    let mut compressed = 0;
    for _ in 0..count {
        let (h, rest) = cd.split_first_chunk::<46>().ok_or(Failure::Archive)?;
        if &h[..4] != b"PK\x01\x02"
            || short(h, 34) != 0
            || short(h, 8) & 0x2041 != 0
            || !matches!(short(h, 10), 0 | 8)
            || short(h, 28) != 59
        {
            return Err(Failure::Archive);
        }
        let size = long(h, 24);
        if size > ROUTER_INFO_MAX || long(h, 20) > input.len() {
            return Err(Failure::Limit);
        }
        expanded += size;
        compressed += long(h, 20);
        let local = input[..start]
            .get(long(h, 42)..)
            .and_then(|bytes| bytes.first_chunk::<30>())
            .ok_or(Failure::Archive)?;
        if &local[..4] != b"PK\x03\x04"
            || short(local, 26) != 59
            || short(local, 6) & 0x2041 != 0
            || long(local, 18) == u32::MAX as usize
            || long(local, 22) == u32::MAX as usize
        {
            return Err(Failure::Archive);
        }
        metadata += 30 + 59 + short(local, 28);
        if metadata > MAX_METADATA || expanded > MAX_EXPANDED || compressed > start {
            return Err(Failure::Limit);
        }
        let local_extra = long(h, 42) + 30 + 59;
        check_extra(
            &input[..start],
            local_extra,
            short(local, 28),
            &mut fields_left,
        )?;
        check_extra(rest, 59, short(h, 30), &mut fields_left)?;
        cd = rest
            .get(59 + short(h, 30) + short(h, 32)..)
            .ok_or(Failure::Archive)?;
    }
    if !cd.is_empty() {
        return Err(Failure::Archive);
    }
    Ok(count)
}

fn check_extra(bytes: &[u8], at: usize, len: usize, left: &mut usize) -> Result<(), Failure> {
    let mut extra = bytes.get(at..at + len).ok_or(Failure::Archive)?;
    while !extra.is_empty() {
        *left = left.checked_sub(1).ok_or(Failure::Limit)?;
        let (field, rest) = extra.split_first_chunk::<4>().ok_or(Failure::Archive)?;
        if short(field, 0) == 1 {
            return Err(Failure::Archive); // ZIP64
        }
        extra = rest.get(short(field, 2)..).ok_or(Failure::Archive)?;
    }
    Ok(())
}

fn short(buf: &[u8], at: usize) -> usize {
    usize::from(u16::from_le_bytes([buf[at], buf[at + 1]]))
}

fn long(buf: &[u8], at: usize) -> usize {
    u32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], buf[at + 3]]) as usize
}
