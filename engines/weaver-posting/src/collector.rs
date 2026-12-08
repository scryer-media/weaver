// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A file's CRC32 and BLAKE3, folded from per-part work done in any order.
//
// Each part's CRC32 comes from building its article, and each part's BLAKE3
// piece from `hash_part`. Both may arrive in any order: values that arrive
// ahead of the next part wait in a map keyed by their position and are
// folded as soon as the gap closes, so each arrival costs O(1) amortised
// and only out-of-order values are held.

use std::collections::HashMap;

use blake3_scryer_media::{Assembler, Piece};
use thiserror::Error;
use weaver_yenc::{Crc32Combine, crc32_combine};

use crate::geometry::FileParts;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileHashes {
    pub crc32: u32,
    pub blake3: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CollectorError {
    #[error("part {part_index} is not one of the file's {count} parts")]
    PartOutOfRange { part_index: u32, count: u32 },
    #[error("part {part_index} already has a CRC32")]
    DuplicateCrc { part_index: u32 },
    #[error("a piece starting at byte {start} does not start a part")]
    PieceNotOnBoundary { start: u64 },
    #[error("the piece for part {part_index} ends at byte {end}, not at the part's end {expected}")]
    PieceLength {
        part_index: u32,
        end: u64,
        expected: u64,
    },
    #[error("part {part_index} already has a piece")]
    DuplicatePiece { part_index: u32 },
    #[error("the pieces for part {part_index} do not follow each other from the part's start")]
    PiecesNotContiguous { part_index: u32 },
    #[error("{crcs_missing} part CRC32s and {pieces_missing} pieces have not arrived")]
    Incomplete {
        crcs_missing: u32,
        pieces_missing: u32,
    },
}

// The BLAKE3 piece of 0-based part `part_index` of the file, from its raw
// bytes. The last part's piece is made to end the file.
//
// # Panics
//
// If `part_index` is not a part of the file, or `raw` is not that part's
// length.
pub fn hash_part(parts: &FileParts, part_index: u32, raw: &[u8]) -> Piece {
    let range = parts.range(part_index);
    assert_eq!(
        raw.len() as u64,
        range.end - range.start,
        "part {part_index} is {} bytes",
        range.end - range.start
    );
    Piece::new(range.start, raw, part_index + 1 == parts.count())
}

pub struct FileHashCollector {
    parts: FileParts,
    // CRC32 of parts `0..crc_next`, folded.
    crc: u32,
    crc_next: u32,
    crc_waiting: HashMap<u32, u32>,
    full_part: Crc32Combine,
    assembler: Assembler,
    // The pieces of parts that arrived before the part the assembler needs
    // next, by the part's start offset.
    pieces_waiting: HashMap<u64, Vec<Piece>>,
}

impl FileHashCollector {
    pub fn new(parts: FileParts) -> Self {
        Self {
            parts,
            crc: 0,
            crc_next: 0,
            crc_waiting: HashMap::new(),
            full_part: Crc32Combine::new(parts.article_bytes()),
            assembler: Assembler::new(),
            pieces_waiting: HashMap::new(),
        }
    }

    // The CRC32 of 0-based part `part_index`'s raw bytes. Each part once.
    pub fn record_crc(&mut self, part_index: u32, pcrc32: u32) -> Result<(), CollectorError> {
        self.check_part(part_index)?;
        if part_index < self.crc_next || self.crc_waiting.contains_key(&part_index) {
            return Err(CollectorError::DuplicateCrc { part_index });
        }
        self.crc_waiting.insert(part_index, pcrc32);
        while let Some(next) = self.crc_waiting.remove(&self.crc_next) {
            self.crc = if self.crc_next == 0 {
                next
            } else {
                let range = self.parts.range(self.crc_next);
                let len = range.end - range.start;
                if len == self.parts.article_bytes() {
                    self.full_part.combine(self.crc, next)
                } else {
                    crc32_combine(self.crc, next, len)
                }
            };
            self.crc_next += 1;
        }
        Ok(())
    }

    // How many of the file's first parts are folded into the CRC32 so far,
    // and that CRC32: the parts before the last, once all of them are in,
    // give the CRC the last part's own folds onto.
    pub fn folded_crc32(&self) -> (u32, u32) {
        (self.crc_next, self.crc)
    }

    // The whole file's CRC32, once every part's has been recorded.
    pub fn file_crc32(&self) -> Option<u32> {
        (self.crc_next == self.parts.count()).then_some(self.crc)
    }

    // A part's BLAKE3 piece, made by `hash_part`. Pieces may come in any
    // order but must each cover one whole part.
    pub fn record_piece(&mut self, piece: Piece) -> Result<(), CollectorError> {
        let start = piece.start();
        let article_bytes = self.parts.article_bytes();
        if !start.is_multiple_of(article_bytes) {
            return Err(CollectorError::PieceNotOnBoundary { start });
        }
        let index = start / article_bytes;
        let part_index = u32::try_from(index).unwrap_or(u32::MAX);
        self.check_part(part_index)?;
        let expected = self.parts.range(part_index).end;
        if piece.end() != expected {
            return Err(CollectorError::PieceLength {
                part_index,
                end: piece.end(),
                expected,
            });
        }
        if start < self.assembler.offset() || self.pieces_waiting.contains_key(&start) {
            return Err(CollectorError::DuplicatePiece { part_index });
        }
        self.place(start, &mut vec![piece]);
        Ok(())
    }

    // A part's BLAKE3 pieces, made in order over spans of the part that
    // follow each other from its start to its end, as a part read in chunks
    // makes them. The part's last piece ends the file when the part does.
    // `pieces` is drained, its room kept for the caller's next part; only a
    // part that arrives ahead of the one the hash is at is copied out to
    // wait.
    pub fn record_part_pieces(
        &mut self,
        part_index: u32,
        pieces: &mut Vec<Piece>,
    ) -> Result<(), CollectorError> {
        self.check_part(part_index)?;
        let range = self.parts.range(part_index);
        let mut at = range.start;
        for piece in pieces.iter() {
            if piece.start() != at {
                return Err(CollectorError::PiecesNotContiguous { part_index });
            }
            at = piece.end();
        }
        if at != range.end {
            return Err(CollectorError::PieceLength {
                part_index,
                end: at,
                expected: range.end,
            });
        }
        if range.start < self.assembler.offset() || self.pieces_waiting.contains_key(&range.start) {
            return Err(CollectorError::DuplicatePiece { part_index });
        }
        self.place(range.start, pieces);
        Ok(())
    }

    // Push a part's pieces if the assembler is at its start, else keep them
    // until it is; then every kept part that now follows. `pieces` is left
    // empty.
    fn place(&mut self, start: u64, pieces: &mut Vec<Piece>) {
        if start == self.assembler.offset() {
            for piece in pieces.drain(..) {
                self.assembler.push(&piece);
            }
        } else {
            // Moved into storage of their own, so the caller keeps its
            // buffer for the next part.
            let mut waiting = Vec::with_capacity(pieces.len());
            waiting.append(pieces);
            self.pieces_waiting.insert(start, waiting);
        }
        while let Some(next) = self.pieces_waiting.remove(&self.assembler.offset()) {
            for piece in &next {
                self.assembler.push(piece);
            }
        }
    }

    // Both hashes, once every part's CRC32 and piece has arrived.
    //
    // # Panics
    //
    // If the last part's piece was not made to end the file, as `hash_part`
    // makes it.
    pub fn finish(self) -> Result<FileHashes, CollectorError> {
        let count = self.parts.count();
        let hashed = self.assembler.offset();
        if self.crc_next != count || hashed != self.parts.file_size() {
            // The assembler stops on a part boundary until the file's end.
            let pieces_done = if hashed == self.parts.file_size() {
                count
            } else {
                (hashed / self.parts.article_bytes()) as u32 + self.pieces_waiting.len() as u32
            };
            return Err(CollectorError::Incomplete {
                crcs_missing: count - self.crc_next - self.crc_waiting.len() as u32,
                pieces_missing: count - pieces_done,
            });
        }
        Ok(FileHashes {
            crc32: self.crc,
            blake3: *self.assembler.finalize().as_bytes(),
        })
    }

    fn check_part(&self, part_index: u32) -> Result<(), CollectorError> {
        let count = self.parts.count();
        if part_index < count {
            Ok(())
        } else {
            Err(CollectorError::PartOutOfRange { part_index, count })
        }
    }
}

#[cfg(test)]
mod tests;
