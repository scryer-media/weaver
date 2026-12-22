// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proof that a pairing's files hold the bytes the candidate's pieces are
// made of. Each pair is proven by the cheapest of three:
//
// - The same v2 root and length: the root is the hash of the whole file.
// - The same v1 piece hashes over the file, where both torrents cut it at
//   the same places. Neither this nor the first reads a byte.
// - Pieces of the candidate hashed from the searchee's files on disk.
//
// The first two say what the searchee's files hold only because the searchee
// has checked them, so a searchee that has not is no proof of anything.
//
// A pairing that chose between files of one length on nothing but a name is
// read whole; any other is sampled, `SAMPLED` pieces of it, so a byte that
// differs in a piece not sampled goes unseen. The recheck of the torrent
// once it is added is what sees that.

use std::io;

use weaver_torrent::core::Id32;
use weaver_torrent::core::merkle;
use weaver_torrent::sha1w::{ISha1, Sha1};

use crate::matcher::{Pair, Pairing};
use crate::torrent::Torrent;

// The pieces read of a pairing no length tie was settled in.
pub const SAMPLED: usize = 8;

// How far a searchee may be trusted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearcheeState {
    // It has every piece, each checked.
    Complete,
    // It seeds on the word of whoever added it: some pieces are unchecked.
    SeedModeUnchecked,
    Incomplete,
}

// A searchee's files on disk, by their index in its metainfo.
pub trait SearcheeFiles {
    // The file's bytes from `offset` into `out`, whole or not at all.
    fn read(&self, file: u32, offset: u64, out: &mut [u8]) -> Result<(), ReadCause>;

    // The most to ask of one read.
    fn read_bytes(&self) -> usize {
        1 << 20
    }
}

// Why a searchee's file did not read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ReadCause {
    #[error("it is not there")]
    Missing,
    #[error("it is shorter than its torrent says")]
    Truncated,
    #[error("its path leads outside the torrent's folder")]
    Outside,
    #[error("the torrent's files are closed")]
    Shut,
    #[error("the check was stopped")]
    Stopped,
    #[error("the system refused it: {0}")]
    Io(io::ErrorKind),
}

// What proved a pairing: the most any one of its files needed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Proof {
    ByRoot,
    ByPieceHashes,
    // Pieces read and hashed.
    ByReading { pieces: u32 },
}

// Files and pieces by their index: a piece is the candidate's, a file read
// the searchee's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("the torrent matched has pieces it has not checked")]
    SeedModeUnchecked,
    #[error("the torrent matched is not complete")]
    Incomplete,
    #[error("the content differs at piece {piece}")]
    Mismatch { piece: u32 },
    #[error("the v2 roots of file {file} differ")]
    RootsDiffer { file: u32 },
    #[error("nothing proves the files are the same")]
    Unproven,
    #[error("file {file} of the torrent matched is missing")]
    FileMissing { file: u32 },
    #[error("file {file} of the torrent matched could not be read: {cause}")]
    Read { file: u32, cause: ReadCause },
}

// Whether the files `pairing` pairs are the same. May read and hash as much
// as the candidate is long: never called on the async runtime.
pub fn prove(
    candidate: &Torrent,
    searchee: &Torrent,
    pairing: &Pairing,
    state: SearcheeState,
    files: &impl SearcheeFiles,
) -> Result<Proof, Refusal> {
    match state {
        SearcheeState::Complete => {}
        SearcheeState::SeedModeUnchecked => return Err(Refusal::SeedModeUnchecked),
        SearcheeState::Incomplete => return Err(Refusal::Incomplete),
    }
    let mut proof = Proof::ByRoot;
    let mut proven = 0usize;
    let mut unproven = Vec::new();
    for pair in &pairing.pairs {
        // An empty file has nothing to prove, and proves nothing.
        if candidate.file(pair.candidate).length == 0 {
            continue;
        }
        match by_root(candidate, searchee, pair)? {
            Shown::Same => proven += 1,
            Shown::Nothing => match by_piece_hashes(candidate, searchee, pair)? {
                Shown::Same => {
                    proven += 1;
                    proof = Proof::ByPieceHashes;
                }
                Shown::Nothing => unproven.push(*pair),
            },
        }
    }
    if unproven.is_empty() {
        return if proven > 0 {
            Ok(proof)
        } else {
            Err(Refusal::Unproven)
        };
    }
    let mut pieces = whole_pieces(candidate, pairing, &unproven)?;
    if pieces.is_empty() {
        return Err(Refusal::Unproven);
    }
    if unproven.iter().all(|pair| pair.tie.is_none()) {
        pieces = sampled(&pieces);
    }
    let mut hasher = PieceHasher {
        candidate,
        partners: partners(candidate, pairing),
        files,
        buffer: vec![0; files.read_bytes().max(merkle::BLOCK_SIZE as usize)],
    };
    for piece in &pieces {
        if !hasher.matches(*piece)? {
            return Err(Refusal::Mismatch { piece: piece.index });
        }
    }
    Ok(Proof::ByReading {
        pieces: pieces.len() as u32,
    })
}

// What hashes alone say of a pair.
enum Shown {
    Same,
    Nothing,
}

// A root is a file's own, whatever its torrent's piece length: two that
// differ are two contents.
fn by_root(candidate: &Torrent, searchee: &Torrent, pair: &Pair) -> Result<Shown, Refusal> {
    let roots = (
        candidate.file(pair.candidate).root,
        searchee.file(pair.searchee).root,
    );
    match roots {
        (Some(ours), Some(theirs)) if ours == theirs => Ok(Shown::Same),
        (Some(_), Some(_)) => Err(Refusal::RootsDiffer {
            file: pair.candidate,
        }),
        (Some(_), None) | (None, Some(_)) | (None, None) => Ok(Shown::Nothing),
    }
}

// Two torrents that cut a file at the same places hash the same runs of it.
// The run at its end may share its piece with the file after it: such a
// piece proves the end when the hashes agree, and says nothing when not.
fn by_piece_hashes(candidate: &Torrent, searchee: &Torrent, pair: &Pair) -> Result<Shown, Refusal> {
    let (Some(ours), Some(theirs)) = (&candidate.v1, &searchee.v1) else {
        return Ok(Shown::Nothing);
    };
    let piece = candidate.piece_length;
    let (file, there) = (candidate.file(pair.candidate), searchee.file(pair.searchee));
    if searchee.piece_length != piece
        || !file.offset.is_multiple_of(piece)
        || !there.offset.is_multiple_of(piece)
    {
        return Ok(Shown::Nothing);
    }
    let first = (file.offset / piece) as usize;
    let first_there = (there.offset / piece) as usize;
    let whole = (file.length / piece) as usize;
    for at in 0..whole {
        if ours[first + at] != theirs[first_there + at] {
            return Err(Refusal::Mismatch {
                piece: (first + at) as u32,
            });
        }
    }
    let ends_alike =
        file.length.is_multiple_of(piece) || ours[first + whole] == theirs[first_there + whole];
    Ok(if ends_alike {
        Shown::Same
    } else {
        Shown::Nothing
    })
}

// A piece of the candidate to hash, and the hash it must have.
#[derive(Clone, Copy)]
struct Piece {
    index: u32,
    expected: Expected,
}

#[derive(Clone, Copy)]
enum Expected {
    V1([u8; 20]),
    // The hash of the piece's own tree in its file.
    V2(Id32),
}

// The pieces of full length that hold bytes of the `unproven` files, in
// order, each once. One a missing file has bytes in is left out, so every
// byte of the rest is on disk or is padding. A file of a settled tie that
// none of them reaches is left with only a name to go by: that is no proof.
fn whole_pieces(
    candidate: &Torrent,
    pairing: &Pairing,
    unproven: &[Pair],
) -> Result<Vec<Piece>, Refusal> {
    let length = candidate.piece_length;
    let missing = pairing.missing_pieces(candidate);
    let is_missing = |piece: u64| {
        missing
            .get(missing.partition_point(|pieces| pieces.end <= piece))
            .is_some_and(|pieces| pieces.start <= piece)
    };
    let mut pieces: Vec<Piece> = Vec::new();
    for pair in unproven {
        let file = candidate.file(pair.candidate);
        let first = file.offset / length;
        let mut reached = false;
        match &candidate.v1 {
            Some(hashes) => {
                let full = candidate.total / length;
                for index in first..file.end().div_ceil(length).min(full) {
                    if is_missing(index) {
                        continue;
                    }
                    reached = true;
                    let index = index as u32;
                    if pieces.last().is_none_or(|last| last.index < index) {
                        pieces.push(Piece {
                            index,
                            expected: Expected::V1(hashes[index as usize]),
                        });
                    }
                }
            }
            // A v2 piece is of one file, which starts on it.
            None => {
                let layer = candidate
                    .layers
                    .get(pair.candidate as usize)
                    .and_then(Option::as_deref);
                for at in 0..file.length / length {
                    let hash = if file.length == length {
                        file.root
                    } else {
                        layer.map(|layer| layer[at as usize])
                    };
                    // The metainfo may leave a layer out.
                    let Some(hash) = hash else { break };
                    reached = true;
                    pieces.push(Piece {
                        index: (first + at) as u32,
                        expected: Expected::V2(hash),
                    });
                }
            }
        }
        if !reached && pair.tie.is_some() {
            return Err(Refusal::Unproven);
        }
    }
    Ok(pieces)
}

// `SAMPLED` of `pieces`, evenly spread, the first and the last among them;
// all of them when there are no more.
fn sampled(pieces: &[Piece]) -> Vec<Piece> {
    if pieces.len() <= SAMPLED {
        return pieces.to_vec();
    }
    (0..SAMPLED)
        .map(|n| pieces[n * (pieces.len() - 1) / (SAMPLED - 1)])
        .collect()
}

// Each candidate file's partner, by the candidate's index; none for padding
// and for a missing file, whose pieces are never read.
fn partners(candidate: &Torrent, pairing: &Pairing) -> Vec<Option<u32>> {
    let mut partners = vec![None; candidate.files.len()];
    for pair in &pairing.pairs {
        partners[pair.candidate as usize] = Some(pair.searchee);
    }
    partners
}

struct PieceHasher<'a, F> {
    candidate: &'a Torrent,
    partners: Vec<Option<u32>>,
    files: &'a F,
    buffer: Vec<u8>,
}

impl<F: SearcheeFiles> PieceHasher<'_, F> {
    fn matches(&mut self, piece: Piece) -> Result<bool, Refusal> {
        let length = self.candidate.piece_length;
        match piece.expected {
            Expected::V1(expected) => {
                let mut hash = Sha1::new();
                self.read(piece.index, |bytes| hash.update(bytes))?;
                Ok(hash.finish() == expected)
            }
            Expected::V2(expected) => {
                // Full pieces of one file only, so every read but the last
                // of a piece is a whole number of blocks.
                let mut blocks = Vec::with_capacity((length / merkle::BLOCK_SIZE) as usize);
                self.read(piece.index, |bytes| {
                    blocks.extend(
                        bytes
                            .chunks(merkle::BLOCK_SIZE as usize)
                            .map(merkle::hash_block),
                    );
                })?;
                Ok(merkle::piece_root(&blocks, length, length) == expected)
            }
        }
    }

    // The bytes of full piece `index`, in order, from the partners of the
    // files it crosses.
    fn read(&mut self, index: u32, mut each: impl FnMut(&[u8])) -> Result<(), Refusal> {
        let length = self.candidate.piece_length;
        let mut at = u64::from(index) * length;
        let end = at + length;
        let files = &self.candidate.files;
        let mut file = files.partition_point(|file| file.end() <= at);
        // Whole blocks, for a v2 piece's tree.
        let most = self.buffer.len() - self.buffer.len() % merkle::BLOCK_SIZE as usize;
        while at < end {
            let here = &files[file];
            if here.end() <= at {
                file += 1;
                continue;
            }
            let take = (here.end().min(end) - at).min(most as u64) as usize;
            let out = &mut self.buffer[..take];
            match self.partners[file] {
                Some(partner) => {
                    self.files.read(partner, at - here.offset, out).map_err(
                        |cause| match cause {
                            ReadCause::Missing => Refusal::FileMissing { file: partner },
                            ReadCause::Truncated
                            | ReadCause::Outside
                            | ReadCause::Shut
                            | ReadCause::Stopped
                            | ReadCause::Io(_) => Refusal::Read {
                                file: partner,
                                cause,
                            },
                        },
                    )?;
                }
                None => out.fill(0),
            }
            each(out);
            at += take as u64;
        }
        Ok(())
    }
}
