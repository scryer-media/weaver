// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The piece hashes of a v2 torrent's files. A saved `.torrent` leaves them
//! out; the hash trees of the resume data hold them.

use sha2::{Digest, Sha256};

use crate::bencode::{Dict, Value};
use crate::bits::{BitFormat, Bits};
use crate::torrent::FileHashes;

type Hash = [u8; 32];

/// What a leaf of a hash tree covers.
pub(crate) const BLOCK_BYTES: u64 = 16 * 1024;

/// A file of a v2 torrent that is not empty.
pub(crate) struct V2Content {
    pub(crate) length: u64,
    pub(crate) root: Hash,
}

/// The hashes of `files`, None being an empty one, from `trees`. A tree
/// stands at the index of its file, and the padding after a file that ends
/// inside a piece has an index of its own.
pub(crate) fn read<'a>(
    files: &[Option<V2Content>],
    piece_length: u64,
    mut trees: impl Iterator<Item = Value<'a>>,
    format: BitFormat,
) -> Vec<FileHashes> {
    let mut hashes = Vec::with_capacity(files.len());
    for file in files {
        let tree = trees.next();
        let Some(file) = file else {
            hashes.push(FileHashes::Empty);
            continue;
        };
        if !file.length.is_multiple_of(piece_length) {
            trees.next();
        }
        let root = file.root;
        if file.length <= piece_length {
            hashes.push(FileHashes::OnePiece { root });
            continue;
        }
        let pieces = tree
            .and_then(Value::dict)
            .and_then(|tree| piece_layer(tree, file, piece_length, format));
        hashes.push(match pieces {
            Some(pieces) => FileHashes::Pieces { root, pieces },
            None => FileHashes::Missing { root },
        });
    }
    hashes
}

/// The hash of each piece of `file`, held as such or made from the hashes of
/// its blocks. None unless they add up to the file's root.
fn piece_layer(
    tree: Dict<'_>,
    file: &V2Content,
    piece_length: u64,
    format: BitFormat,
) -> Option<Vec<Hash>> {
    let (hashes, rest) = tree.get(b"hashes")?.bytes()?.as_chunks::<32>();
    if !rest.is_empty() {
        return None;
    }
    let mask = tree
        .get(b"mask")
        .and_then(Value::bytes)
        .filter(|bytes| !bytes.is_empty())
        .map(|bytes| Bits { bytes, format });
    let pieces = file.length.div_ceil(piece_length);
    let blocks_per_piece = piece_length / BLOCK_BYTES;
    // What stands for a piece after the last.
    let padding = merkle_root(&[], blocks_per_piece, [0; 32]);
    let checked = |layer: Vec<Hash>| {
        (merkle_root(&layer, pieces.next_power_of_two(), padding) == file.root).then_some(layer)
    };

    layer(hashes, mask, pieces)
        .and_then(|pieces| checked(pieces.to_vec()))
        .or_else(|| {
            let blocks = layer(hashes, mask, file.length.div_ceil(BLOCK_BYTES))?;
            checked(
                blocks
                    .chunks(usize::try_from(blocks_per_piece).ok()?)
                    .map(|blocks| merkle_root(blocks, blocks_per_piece, [0; 32]))
                    .collect(),
            )
        })
}

/// The layer of the tree with `count` hashes, when it is held whole. A tree
/// is written from its root down, less the nodes its mask leaves out.
fn layer<'a>(hashes: &'a [Hash], mask: Option<Bits<'_>>, count: u64) -> Option<&'a [Hash]> {
    let start = count.next_power_of_two() - 1;
    let end = usize::try_from(start + count).ok()?;
    let start = usize::try_from(start).ok()?;
    match mask {
        None => hashes.get(start..end),
        Some(mask) if mask.all(start..end) => {
            let first = mask.set_before(start);
            hashes.get(first..first + (end - start))
        }
        Some(_) => None,
    }
}

/// The root over a layer of `width` hashes, a power of two, of which those
/// after `hashes` are `padding`.
fn merkle_root(hashes: &[Hash], mut width: u64, mut padding: Hash) -> Hash {
    let mut layer = hashes.to_vec();
    while width > 1 {
        if !layer.len().is_multiple_of(2) {
            layer.push(padding);
        }
        for parent in 0..layer.len() / 2 {
            layer[parent] = pair(&layer[2 * parent], &layer[2 * parent + 1]);
        }
        layer.truncate(layer.len() / 2);
        padding = pair(&padding, &padding);
        width /= 2;
    }
    layer.first().copied().unwrap_or(padding)
}

fn pair(left: &Hash, right: &Hash) -> Hash {
    Sha256::new()
        .chain_update(left)
        .chain_update(right)
        .finalize()
        .into()
}
