// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The pad bytes at the end of each piece. No peer is asked for them: a
//! block that holds nothing but padding is never requested, and in a v2
//! torrent the block a file ends in is asked for up to the file's end only
//! (libtorrent `aux::apply_pad_files`, `piece_picker::set_pad_bytes`,
//! `piece_picker::add_download_piece`'s payload blocks, and
//! `torrent::to_req` over `torrent_info::piece_size_for_req`).

use std::collections::HashMap;
use std::ops::Range;

use crate::core::constants::CHUNK_SIZE;
use crate::core::lengths::{ChunkInfo, Lengths, ValidPieceIndex};
use crate::file_info::FileInfo;

/// How many bytes at the end of each piece are padding, for the pieces
/// that end in a pad file. Built once from the file list; it holds one
/// entry per piece a pad file covers, so its size is bounded by the pads,
/// and a lookup is one hash map probe.
#[derive(Debug, Default)]
pub(crate) struct PadTails {
    tails: HashMap<u32, u32>,
    // A torrent without v1 hashes asks for the block a file ends in up to
    // the file's end; one with them asks for the whole block (libtorrent
    // `torrent_info::piece_size_for_req`: `piece_size2` unless `v1()`).
    trim_to_file_end: bool,
}

impl PadTails {
    /// The pad bytes of each piece of `files` laid out by `lengths`. Only a
    /// pad file that ends on a piece boundary, or is the torrent's last
    /// file, is padding to the pieces it covers; another is taken as data
    /// (libtorrent `aux::apply_pad_files`). `trim_to_file_end` when the
    /// torrent has no v1 hashes.
    pub(crate) fn new(files: &[FileInfo], lengths: &Lengths, trim_to_file_end: bool) -> Self {
        let piece_length = u64::from(lengths.default_piece_length());
        let last_file = files.len().saturating_sub(1);
        let mut tails = HashMap::new();
        for (index, file) in files.iter().enumerate() {
            if !file.attrs.padding || file.len == 0 {
                continue;
            }
            let end = file.offset_in_torrent + file.len;
            if !end.is_multiple_of(piece_length) && index != last_file {
                continue;
            }
            // From the pad's last piece back: each piece it covers holds
            // the rest of it, up to the whole piece.
            let mut left = file.len;
            let mut piece = (end - 1) / piece_length;
            while left > 0 {
                let Some(valid) = u32::try_from(piece)
                    .ok()
                    .and_then(|p| lengths.validate_piece_index(p))
                else {
                    break;
                };
                let size = lengths.piece_length(valid);
                let bytes = u32::try_from(left.min(u64::from(size))).unwrap_or(size);
                let tail = tails.entry(valid.get()).or_insert(0u32);
                *tail = (*tail + bytes).min(size);
                left -= u64::from(bytes);
                if piece == 0 {
                    break;
                }
                piece -= 1;
            }
        }
        Self {
            tails,
            trim_to_file_end,
        }
    }

    /// The pad bytes at the end of `piece`.
    pub(crate) fn tail(&self, piece: ValidPieceIndex) -> u32 {
        if self.tails.is_empty() {
            return 0;
        }
        self.tails.get(&piece.get()).copied().unwrap_or(0)
    }

    /// The bytes of `piece` before its pad bytes.
    pub(crate) fn payload_len(&self, lengths: &Lengths, piece: ValidPieceIndex) -> u32 {
        lengths.piece_length(piece) - self.tail(piece)
    }

    /// How many blocks of `piece` hold a byte that is not padding: those a
    /// peer is asked for, from the first. libtorrent
    /// `piece_picker::payload_blocks_in_piece` takes the piece's blocks
    /// less its whole blocks of padding (pad bytes divided by the block
    /// size, rounded down), and gives the same count for every piece but
    /// one layout: the torrent's last piece, its size not a whole number of
    /// blocks, ending in a pad file whose bytes past a whole number of
    /// blocks are at least the bytes the piece has past one. There
    /// libtorrent counts one block more, a block that holds padding alone;
    /// this count leaves it out, and stays as it is by the operator's
    /// ruling.
    pub(crate) fn payload_chunks(&self, lengths: &Lengths, piece: ValidPieceIndex) -> u32 {
        self.payload_len(lengths, piece).div_ceil(CHUNK_SIZE)
    }

    /// The torrent-wide indexes of the blocks of `piece` a peer is asked
    /// for.
    pub(crate) fn payload_chunk_range(
        &self,
        lengths: &Lengths,
        piece: ValidPieceIndex,
    ) -> Range<usize> {
        let start = lengths.chunk_range(piece).start;
        start..start + self.payload_chunks(lengths, piece) as usize
    }

    /// The blocks of `piece` a peer is asked for, as they are asked: no
    /// block of padding alone, and in a torrent without v1 hashes the block
    /// a file ends in cut at the file's end (libtorrent `torrent::to_req`).
    pub(crate) fn request_chunks(
        &self,
        lengths: &Lengths,
        piece: ValidPieceIndex,
    ) -> impl Iterator<Item = ChunkInfo> + use<> {
        let end = if self.trim_to_file_end {
            self.payload_len(lengths, piece)
        } else {
            lengths.piece_length(piece)
        };
        let first = lengths.default_chunks_per_piece() * piece.get();
        (0..self.payload_chunks(lengths, piece)).map(move |chunk_index| {
            let offset = chunk_index * CHUNK_SIZE;
            ChunkInfo {
                piece_index: piece,
                chunk_index,
                absolute_index: first + chunk_index,
                size: CHUNK_SIZE.min(end - offset),
                offset,
            }
        })
    }

    /// The block a peer's piece message of `len` bytes at `begin` of piece
    /// `index` carries, when it is one a peer may send: in a torrent
    /// without v1 hashes, exactly a block as it is asked for, and none past
    /// the pieces' payload; otherwise a whole block of the piece, padding
    /// alone included (libtorrent `peer_connection::verify_piece` compares
    /// the message with `torrent::to_req` of its block).
    pub(crate) fn received_chunk(
        &self,
        lengths: &Lengths,
        index: u32,
        begin: u32,
        len: u32,
    ) -> Option<ChunkInfo> {
        let piece = lengths.validate_piece_index(index)?;
        if !self.trim_to_file_end {
            return lengths.chunk_info_from_received_data(piece, begin, len);
        }
        let payload = self.payload_len(lengths, piece);
        if !begin.is_multiple_of(CHUNK_SIZE) || begin >= payload {
            return None;
        }
        if len != CHUNK_SIZE.min(payload - begin) {
            return None;
        }
        let chunk_index = begin / CHUNK_SIZE;
        Some(ChunkInfo {
            piece_index: piece,
            chunk_index,
            absolute_index: lengths.default_chunks_per_piece() * piece.get() + chunk_index,
            size: len,
            offset: begin,
        })
    }

    /// The pieces with no block a peer is asked for: nothing but padding.
    /// No peer sends them, so they are had from the start (libtorrent
    /// `piece_picker::set_pad_bytes`: a piece that is all pad file is
    /// `piece_flushed`). One probe per pad piece, not per piece.
    pub(crate) fn pad_only_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {
        self.tails.keys().filter_map(move |&piece| {
            let piece = lengths.validate_piece_index(piece)?;
            (self.payload_chunks(lengths, piece) == 0).then_some(piece)
        })
    }

    /// Whether `chunk` holds nothing but padding: no peer is asked for it.
    pub(crate) fn is_pad_only(&self, lengths: &Lengths, chunk: &ChunkInfo) -> bool {
        chunk.offset >= self.payload_len(lengths, chunk.piece_index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::torrent_metainfo::FileDetailsAttrs;

    const PIECE: u32 = 65536;

    // Files of `sizes` laid end to end, a pad after each but the last up
    // to a piece boundary, as a v2 or hybrid torrent lays them.
    fn padded(sizes: &[u64]) -> (Vec<FileInfo>, Lengths) {
        let piece = u64::from(PIECE);
        let mut files = Vec::new();
        let mut at = 0u64;
        let mut push = |files: &mut Vec<FileInfo>, len: u64, padding: bool| {
            files.push(FileInfo {
                relative_filename: "f".into(),
                offset_in_torrent: at,
                piece_range: 0..0,
                attrs: FileDetailsAttrs {
                    padding,
                    ..Default::default()
                },
                len,
            });
            at += len;
        };
        for (i, &len) in sizes.iter().enumerate() {
            push(&mut files, len, false);
            let pad = (piece - len % piece) % piece;
            if i + 1 < sizes.len() && pad > 0 {
                push(&mut files, pad, true);
            }
        }
        (files, Lengths::new(at, PIECE).unwrap())
    }

    fn piece(lengths: &Lengths, index: u32) -> ValidPieceIndex {
        lengths.validate_piece_index(index).unwrap()
    }

    // 3158073 bytes end 12345 bytes into piece 48: 4039 pad bytes in its
    // first block, then three blocks of padding alone.
    const FIRST: u64 = 3_158_073;

    #[test]
    fn a_v2_piece_is_asked_for_up_to_its_file_end() {
        let (files, lengths) = padded(&[FIRST, 5 << 20]);
        let pads = PadTails::new(&files, &lengths, true);
        let p = piece(&lengths, 48);
        assert_eq!(pads.tail(p), 53_191);
        let asked: Vec<_> = pads
            .request_chunks(&lengths, p)
            .map(|c| (c.chunk_index, c.offset, c.size))
            .collect();
        assert_eq!(asked, vec![(0, 0, 12345)]);
        assert_eq!(pads.payload_chunk_range(&lengths, p).len(), 1);
        // A piece with no pad is asked for whole.
        assert_eq!(
            pads.request_chunks(&lengths, piece(&lengths, 47)).count(),
            4
        );
        assert_eq!(pads.tail(piece(&lengths, 47)), 0);
    }

    #[test]
    fn a_hybrid_piece_is_asked_for_by_whole_blocks_without_padding_alone() {
        let (files, lengths) = padded(&[FIRST, 5 << 20]);
        let pads = PadTails::new(&files, &lengths, false);
        let p = piece(&lengths, 48);
        let asked: Vec<_> = pads
            .request_chunks(&lengths, p)
            .map(|c| (c.chunk_index, c.size))
            .collect();
        assert_eq!(asked, vec![(0, 16384)]);
    }

    #[test]
    fn a_pad_spanning_pieces_is_padding_in_each() {
        // A 100 byte file, then a pad over the rest of piece 0; a second
        // file starting at piece 1.
        let (files, lengths) = padded(&[100, 70_000]);
        let pads = PadTails::new(&files, &lengths, true);
        assert_eq!(pads.tail(piece(&lengths, 0)), PIECE - 100);
        assert_eq!(pads.payload_chunks(&lengths, piece(&lengths, 0)), 1);
        // A pad not ending on a piece boundary is data (libtorrent
        // `apply_pad_files`).
        let mut odd = files.clone();
        odd[1].len -= 1;
        let odd_lengths = Lengths::new(lengths.total_length() - 1, PIECE).unwrap();
        let pads = PadTails::new(&odd, &odd_lengths, true);
        assert_eq!(pads.tail(piece(&odd_lengths, 0)), 0);
    }

    #[test]
    fn a_v2_block_is_received_only_as_it_is_asked_for() {
        let (files, lengths) = padded(&[FIRST, 5 << 20]);
        let pads = PadTails::new(&files, &lengths, true);
        let got = pads.received_chunk(&lengths, 48, 0, 12345).unwrap();
        assert_eq!(
            (got.chunk_index, got.size, got.absolute_index),
            (0, 12345, 48 * 4)
        );
        // The whole block, padding included, is not one asked for.
        assert!(pads.received_chunk(&lengths, 48, 0, 16384).is_none());
        // Nor is a block of padding alone.
        assert!(pads.received_chunk(&lengths, 48, 16384, 16384).is_none());
        assert!(pads.received_chunk(&lengths, 48, 49152, 16384).is_none());
        // A block of a piece with no pad is the whole block.
        assert!(pads.received_chunk(&lengths, 47, 49152, 16384).is_some());
        assert!(pads.received_chunk(&lengths, 47, 49152, 100).is_none());
    }

    #[test]
    fn a_hybrid_block_is_received_whole_padding_alone_included() {
        let (files, lengths) = padded(&[FIRST, 5 << 20]);
        let pads = PadTails::new(&files, &lengths, false);
        assert!(pads.received_chunk(&lengths, 48, 0, 12345).is_none());
        let pad = pads.received_chunk(&lengths, 48, 49152, 16384).unwrap();
        assert!(pads.is_pad_only(&lengths, &pad));
        let mixed = pads.received_chunk(&lengths, 48, 0, 16384).unwrap();
        assert!(!pads.is_pad_only(&lengths, &mixed));
    }

    #[test]
    fn a_torrent_without_pads_is_asked_for_as_its_lengths_say() {
        let lengths = Lengths::new(3 * u64::from(PIECE) + 5, PIECE).unwrap();
        let pads = PadTails::default();
        for index in 0..4 {
            let p = piece(&lengths, index);
            let ours: Vec<_> = pads.request_chunks(&lengths, p).collect();
            let theirs: Vec<_> = lengths.iter_chunk_infos(p).collect();
            assert_eq!(ours, theirs);
        }
    }
}
