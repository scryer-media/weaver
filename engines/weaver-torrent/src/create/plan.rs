// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The layout of a new torrent: its files in order, the padding between
//! them and its piece size (libtorrent `create_torrent` constructor and
//! `canonicalize`).

use super::listing::{FileAttrs, Listing};
use super::piece_size::{self, MAX_PIECE_LENGTH};
use super::{CreateError, TorrentFormat};
use crate::core::torrent_metainfo::{MAX_PIECE_COUNT, MAX_TORRENT_FILE_BYTES};

/// One file of a torrent's layout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Its path below the torrent's name; `[".pad", "<length>"]` for
    /// padding, empty for the file of a single-file torrent.
    pub path: Vec<String>,
    pub length: u64,
    /// Padding: zeros that align the next file to a piece, never on disk.
    pub pad: bool,
    /// The listing's file it is read from; `None` for padding.
    pub source: Option<usize>,
    /// The file's own attributes; none for padding.
    pub attrs: FileAttrs,
}

/// A torrent's layout, before any byte of it is read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    pub name: String,
    pub single_file: bool,
    pub format: TorrentFormat,
    pub piece_length: u32,
    pub entries: Vec<Entry>,
    /// Payload bytes, padding included.
    pub total: u64,
    pub pieces: u32,
}

impl Plan {
    /// The files of the layout, padding left out.
    pub fn files(&self) -> impl Iterator<Item = &Entry> {
        self.entries.iter().filter(|e| !e.pad)
    }
}

/// The layout of a `format` torrent over `listing`, with the piece size
/// `asked` or the automatic one. The files go in path order, compared a
/// path component at a time, the order of a v2 file tree. A v2 or hybrid
/// torrent of more than one file pads each file that does not end on a
/// piece; a v1 torrent is not padded.
pub fn plan(
    listing: &Listing,
    format: TorrentFormat,
    asked: Option<u32>,
) -> Result<Plan, CreateError> {
    if listing.files.is_empty() {
        return Err(CreateError::NoFiles);
    }
    let unpadded = listing.total();
    if unpadded == 0 {
        return Err(CreateError::ZeroSize);
    }
    let mut order: Vec<usize> = (0..listing.files.len()).collect();
    order.sort_by(|&a, &b| listing.files[a].path.cmp(&listing.files[b].path));
    for pair in order.windows(2) {
        let (a, b) = (&listing.files[pair[0]].path, &listing.files[pair[1]].path);
        if b.starts_with(a) {
            return Err(CreateError::NameClash(a.join("/")));
        }
    }
    let piece_length = piece_size::choose(format, unpadded, asked)?;
    let plan = layout(listing, &order, format, piece_length);
    if let Some(refusal) = refusal(&plan) {
        let fits = smallest_fitting(listing, &order, format, piece_length);
        return Err(refusal(fits));
    }
    Ok(plan)
}

fn layout(listing: &Listing, order: &[usize], format: TorrentFormat, piece_length: u32) -> Plan {
    let piece = u64::from(piece_length);
    let pads = format.has_v2() && listing.files.len() > 1;
    let mut entries = Vec::with_capacity(order.len() * if pads { 2 } else { 1 });
    let mut offset = 0u64;
    for &i in order {
        let file = &listing.files[i];
        entries.push(Entry {
            path: file.path.clone(),
            length: file.length,
            pad: false,
            source: Some(i),
            attrs: file.attrs,
        });
        offset += file.length;
        if pads && file.length > 0 && !offset.is_multiple_of(piece) {
            let pad = piece - offset % piece;
            entries.push(Entry {
                path: vec![".pad".to_owned(), pad.to_string()],
                length: pad,
                pad: true,
                source: None,
                attrs: FileAttrs::default(),
            });
            offset += pad;
        }
    }
    Plan {
        name: listing.name.clone(),
        single_file: listing.single_file,
        format,
        piece_length,
        entries,
        total: offset,
        pieces: u32::try_from(offset.div_ceil(piece)).unwrap_or(u32::MAX),
    }
}

type Refusal = fn(Option<u32>) -> CreateError;

/// Why a torrent of this layout cannot be loaded, if it cannot: too many
/// pieces, or a torrent file larger than a client reads.
fn refusal(plan: &Plan) -> Option<Refusal> {
    if plan.pieces > MAX_PIECE_COUNT {
        return Some(|fits| CreateError::TooManyPieces { fits });
    }
    if file_bytes_bound(plan) > MAX_TORRENT_FILE_BYTES as u64 {
        return Some(|fits| CreateError::TooLarge { fits });
    }
    None
}

/// Most bytes the torrent file of `plan` takes: its hashes, and each
/// file's path and length written once per listing that holds it.
fn file_bytes_bound(plan: &Plan) -> u64 {
    let pieces = u64::from(plan.pieces);
    let mut bound = 4096 + plan.name.len() as u64;
    let listings = u64::from(plan.format.has_v1()) + u64::from(plan.format.has_v2());
    for entry in &plan.entries {
        let path: u64 = entry.path.iter().map(|c| c.len() as u64 + 12).sum();
        bound += (path + 96) * listings;
    }
    if plan.format.has_v1() {
        bound += 20 * pieces;
    }
    if plan.format.has_v2() {
        bound += 32 * pieces;
    }
    bound
}

/// The smallest piece size above `from` the format allows whose layout a
/// client loads, if any does.
fn smallest_fitting(
    listing: &Listing,
    order: &[usize],
    format: TorrentFormat,
    from: u32,
) -> Option<u32> {
    let mut length = from.checked_next_power_of_two()?;
    if length == from {
        length = length.checked_mul(2)?;
    }
    while length <= MAX_PIECE_LENGTH {
        let plan = layout(listing, order, format, length);
        if refusal(&plan).is_none() {
            return Some(length);
        }
        length = length.checked_mul(2)?;
    }
    None
}
