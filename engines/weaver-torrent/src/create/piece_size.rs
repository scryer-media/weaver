// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The piece size of a new torrent: chosen from its size, or the one asked
//! for when the format allows it (libtorrent `create_torrent` constructor).

use super::{CreateError, TorrentFormat};
use crate::core::merkle::BLOCK_SIZE;

/// The smallest piece: one merkle block, as a `u32`.
const BLOCK: u32 = 16 * 1024;
const _: () = assert!(BLOCK as u64 == BLOCK_SIZE);

/// The largest piece a torrent is made with: some clients take no larger.
pub const MAX_PIECE_LENGTH: u32 = 128 * 1024 * 1024;

/// The payload sizes past which the automatic piece size doubles, from
/// 16 KiB up: a piece list near twice the square root of the payload.
const AUTO_STEPS: [u64; 10] = [
    2_684_355,
    10_737_418,
    42_949_673,
    171_798_692,
    687_194_767,
    2_748_779_069,
    10_995_116_278,
    43_980_465_111,
    175_921_860_444,
    703_687_441_777,
];

/// The piece size chosen for `total` bytes of payload, before padding:
/// 16 KiB doubled once for each step `total` passes, 16 MiB at most.
pub fn auto_piece_length(total: u64) -> u32 {
    let steps = AUTO_STEPS.iter().take_while(|&&step| step < total).count();
    BLOCK << steps
}

/// The piece size a torrent of `format` is made with when `asked` is
/// asked for: v2 and hybrid raise it to 16 KiB and need a power of two,
/// v1 needs a multiple of 16 KiB or a power of two, and none passes
/// [`MAX_PIECE_LENGTH`].
pub fn piece_length_for(format: TorrentFormat, asked: u32) -> Result<u32, CreateError> {
    let block = BLOCK;
    let length = match format {
        TorrentFormat::V1 => asked,
        TorrentFormat::V2 | TorrentFormat::Hybrid => asked.max(block),
    };
    let valid = match format {
        TorrentFormat::V1 => {
            length > 0 && (length.is_multiple_of(block) || length.is_power_of_two())
        }
        TorrentFormat::V2 | TorrentFormat::Hybrid => length.is_power_of_two(),
    };
    if !valid || length > MAX_PIECE_LENGTH {
        return Err(CreateError::InvalidPieceLength(asked));
    }
    Ok(length)
}

/// The piece size a torrent of `format` over `total` bytes is made with:
/// `asked`, checked, or the automatic one.
pub fn choose(format: TorrentFormat, total: u64, asked: Option<u32>) -> Result<u32, CreateError> {
    piece_length_for(format, asked.unwrap_or_else(|| auto_piece_length(total)))
}
