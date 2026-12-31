// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Puts the piece hashes of a v2 torrent into its torrent file. qBittorrent
//! keeps them in the resume data alone, and a torrent is added from its
//! torrent file.

use std::collections::BTreeMap;

use crate::error::{Blob, TorrentImportError as Error};
use crate::torrent::FileHashes;
use crate::{MAX_TORRENT_BYTES, metainfo};

const PIECE_LAYERS: &[u8] = b"piece layers";
/// More than the ends, the lengths and the root one entry adds, and than the
/// name and the ends the dictionary adds.
const ENTRY_OVERHEAD: usize = 64;

/// `torrent` with a `piece layers` of the files whose pieces are all in
/// `file_hashes`, beside its info dictionary, which stays as it was. One that
/// has a `piece layers`, or gets none, is as it was throughout.
pub(crate) fn with_hashes(torrent: &[u8], file_hashes: &[FileHashes]) -> Result<Vec<u8>, Error> {
    let root = metainfo::root(torrent, Blob::Torrent, MAX_TORRENT_BYTES)?;
    // One entry for a root, however many files have it, sorted by it.
    let layers: BTreeMap<&[u8; 32], &[[u8; 32]]> = file_hashes
        .iter()
        .filter_map(|file| match file {
            FileHashes::Pieces { root, pieces } => Some((root, pieces.as_slice())),
            FileHashes::Empty | FileHashes::OnePiece { .. } | FileHashes::Missing { .. } => None,
        })
        .collect();
    if layers.is_empty() || root.get(PIECE_LAYERS).is_some() {
        return Ok(torrent.to_vec());
    }
    let length = layers
        .values()
        .map(|pieces| pieces.len() * 32 + ENTRY_OVERHEAD)
        .fold(root.raw().len() + ENTRY_OVERHEAD, usize::saturating_add);
    if length > MAX_TORRENT_BYTES {
        return Err(Error::TooLarge {
            blob: Blob::Torrent,
            limit: MAX_TORRENT_BYTES,
        });
    }
    let (before, after) = root.raw().split_at(root.place_of(PIECE_LAYERS));
    let mut out = Vec::with_capacity(length);
    out.extend_from_slice(before);
    out.extend_from_slice(b"12:piece layersd");
    for (root, pieces) in layers {
        out.extend_from_slice(b"32:");
        out.extend_from_slice(root);
        out.extend_from_slice(format!("{}:", pieces.len() * 32).as_bytes());
        out.extend_from_slice(pieces.as_flattened());
    }
    out.push(b'e');
    out.extend_from_slice(after);
    // Held to the bounds of any torrent file, that of its tokens too.
    metainfo::root(&out, Blob::Torrent, MAX_TORRENT_BYTES)?;
    Ok(out)
}
