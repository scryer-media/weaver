// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Daily I2P netDb routing. Only the lookup target changes at UTC midnight.
//! Peer identifiers in the caller's directory remain unchanged.

use crate::RouterHash;
use aws_lc_rs::digest::{SHA256, digest};
use std::cmp::Ordering;

pub const MAX_PEERS: usize = 5_000;
pub const MAX_RESULTS: usize = 16;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Error {
    DateOutOfRange,
    TooManyPeers,
    TooManyResults,
}

/// Number of days through the end of the preceding Gregorian year.
fn before_year(year: u64) -> u64 {
    let y = year - 1;
    365 * y + y / 4 - y / 100 + y / 400
}

fn utc_date(seconds: u64) -> Result<[u8; 8], Error> {
    let day = before_year(1970) + seconds / 86_400;
    if day >= before_year(10_000) {
        return Err(Error::DateOutOfRange);
    }
    // At most 13 comparisons to locate a four-digit year. Use the same
    // leap-year calculation for the year boundary and February.
    let (mut year, mut end) = (1970, 10_000);
    while end - year > 1 {
        let mid = (year + end) / 2;
        if before_year(mid) <= day {
            year = mid;
        } else {
            end = mid;
        }
    }
    let leap_day = before_year(year + 1) - before_year(year) - 365;
    let february = 28 + leap_day;
    let mut ordinal = day - before_year(year);
    let mut month = 1;
    for days in [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] {
        if ordinal < days {
            break;
        }
        ordinal -= days;
        month += 1;
    }
    let mut date = year * 10_000 + month * 100 + ordinal + 1;
    let mut ascii = [0; 8];
    for digit in ascii.iter_mut().rev() {
        *digit = b'0' + (date % 10) as u8;
        date /= 10;
    }
    Ok(ascii)
}

/// SHA-256 of the original lookup hash followed by ASCII yyyyMMdd in UTC.
pub fn routing_key(target: &[u8; 32], unix_seconds: u64) -> Result<[u8; 32], Error> {
    let mut input = [0; 40];
    input[..32].copy_from_slice(target);
    input[32..].copy_from_slice(&utc_date(unix_seconds)?);
    Ok(digest(&SHA256, &input)
        .as_ref()
        .try_into()
        .expect("SHA-256 length"))
}

fn prefix(hash: &[u8; 32]) -> u64 {
    u64::from_be_bytes(*hash.first_chunk().expect("32-byte hash"))
}

/// Scan eligible floodfills once and keep at most 16 distinct identifiers,
/// nearest first by unsigned big-endian XOR distance. All temporary storage
/// fits in the output vector. Neither the peer list nor the clock is retained.
pub fn closest(
    target: &[u8; 32],
    unix_seconds: u64,
    peers: &[RouterHash],
    count: usize,
) -> Result<Vec<RouterHash>, Error> {
    if peers.len() > MAX_PEERS {
        return Err(Error::TooManyPeers);
    }
    if count > MAX_RESULTS {
        return Err(Error::TooManyResults);
    }
    let key = routing_key(target, unix_seconds)?;
    let high = prefix(&key);
    let mut best: Vec<RouterHash> = Vec::with_capacity(count.min(peers.len()));
    if count == 0 {
        return Ok(best);
    }
    for peer in peers {
        let candidate = peer.as_bytes();
        let distance = prefix(candidate) ^ high;
        let compare = |other: &RouterHash| {
            let bytes = other.as_bytes();
            (prefix(bytes) ^ high).cmp(&distance).then_with(|| {
                // The high eight bytes tied. Only the remaining bytes can
                // decide the order, including the final bit.
                for i in 8..32 {
                    let order = (bytes[i] ^ key[i]).cmp(&(candidate[i] ^ key[i]));
                    if order != Ordering::Equal {
                        return order;
                    }
                }
                Ordering::Equal
            })
        };
        if best.len() == count && compare(&best[count - 1]) != Ordering::Greater {
            continue;
        }
        if let Err(index) = best.binary_search_by(compare) {
            if best.len() == count {
                best.pop();
            }
            best.insert(index, *peer);
        }
    }
    Ok(best)
}

#[cfg(test)]
mod tests;
