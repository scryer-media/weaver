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
// has checked them by those very hashes, so one that has not, or that went
// by its hashes of the other kind (`Checked`), is no proof of anything.
//
// Of each file that is read, the pieces its first and its last byte lie in
// are, and `SPREAD` pieces more over all of them, so a byte that differs in
// a piece not read goes unseen. A pairing that chose between files of one
// length on nothing but a name is read whole. Where that shows the choice
// wrong, another file of the length is tried in its place, `MOST_TRIES`
// times in all.
//
// Each file of the candidate is proven by the hashes the engine will check it
// by, once it is added: by its v1 hashes only where the engine goes by those.

use std::collections::{HashMap, HashSet};
use std::io;
use std::ops::Range;

use weaver_torrent::core::Id32;
use weaver_torrent::core::merkle;
use weaver_torrent::sha1w::{ISha1, Sha1};

use crate::matcher::{Pair, Pairing};
use crate::torrent::Torrent;

// The pieces read of a pairing no length tie was settled in, besides those
// at the ends of its files.
pub const SPREAD: usize = 8;

// The most other partners tried, over all the files of a candidate.
pub const MOST_TRIES: usize = 8;

// The hashes a torrent has of its files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HashKind {
    V1,
    V2,
}

// Which of its hashes each of a torrent's files is checked by, by index: the
// others are what its metainfo says and nothing more.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checked(Vec<HashKind>);

impl Checked {
    // As the engine checks one: a piece goes by its v2 hash where that is
    // known, its file being one piece or its layer being there, and by its
    // v1 hash alone elsewhere (`FileOps::digest`, `disable_v1_hashes`).
    pub fn by_engine(torrent: &Torrent) -> Self {
        let of = |(index, file): (usize, &crate::torrent::TorrentFile)| {
            let known = file.root.is_some()
                && (file.length <= torrent.piece_length
                    || torrent.layers.get(index).is_some_and(Option::is_some));
            if known || torrent.v1.is_none() {
                HashKind::V2
            } else {
                HashKind::V1
            }
        };
        Self(torrent.files.iter().enumerate().map(of).collect())
    }

    fn by(&self, file: u32, kind: HashKind) -> bool {
        self.0.get(file as usize) == Some(&kind)
    }
}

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

impl ReadCause {
    // Whether it stays so while the torrents are what they are.
    pub const fn is_final(self) -> bool {
        match self {
            Self::Outside => true,
            // A disk comes back, files are put back, and one that was stopped
            // is started again.
            Self::Missing | Self::Truncated | Self::Shut | Self::Stopped | Self::Io(_) => false,
        }
    }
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

impl Refusal {
    // Whether it is about what the two torrents are, and stays so. Any other
    // is how the searchee stands now.
    pub const fn is_final(self) -> bool {
        match self {
            Self::Mismatch { .. } | Self::RootsDiffer { .. } | Self::Unproven => true,
            Self::SeedModeUnchecked | Self::Incomplete | Self::FileMissing { .. } => false,
            Self::Read { cause, .. } => cause.is_final(),
        }
    }
}

// Whether the files `pairing` pairs are the same, and the pairing they are
// the same in: that one, or one where a file of a tie took another of its
// length. May read and hash as much as the candidate is long: never called
// on the async runtime.
pub fn prove(
    candidate: &Torrent,
    searchee: &Torrent,
    pairing: &Pairing,
    state: SearcheeState,
    checked: &Checked,
    files: &impl SearcheeFiles,
) -> Result<(Proof, Pairing), Refusal> {
    match state {
        SearcheeState::Complete => {}
        SearcheeState::SeedModeUnchecked => return Err(Refusal::SeedModeUnchecked),
        SearcheeState::Incomplete => return Err(Refusal::Incomplete),
    }
    let mut choice = Choice::of(candidate, searchee, pairing);
    let goes_by = Checked::by_engine(candidate);
    let shown = |pair: Pair| match by_root(candidate, searchee, checked, pair)? {
        Shown::Same => Ok(Some(Proof::ByRoot)),
        // What the candidate says by v1 of a file the engine checks by v2 is
        // of no more worth than what a searchee did not check.
        Shown::Nothing if !goes_by.by(pair.candidate, HashKind::V1) => Ok(None),
        Shown::Nothing => Ok(match by_piece_hashes(candidate, searchee, checked, pair)? {
            Shown::Same => Some(Proof::ByPieceHashes),
            Shown::Nothing => None,
        }),
    };
    let mut proof = None;
    let mut unproven = Vec::new();
    for at in 0..choice.pairs.len() {
        let pair = choice.pair(at)?;
        let file = candidate.file(pair.candidate).ok_or(Refusal::Unproven)?;
        // An empty file has nothing to prove, and proves nothing.
        if file.length == 0 {
            continue;
        }
        let by = match shown(pair) {
            Err(differs @ Refusal::Mismatch { .. }) => {
                let own = pair.searchee;
                loop {
                    if !choice.tries_another(at, own) {
                        return Err(differs);
                    }
                    if let Ok(by) = shown(choice.pair(at)?) {
                        break by;
                    }
                }
            }
            by => by?,
        };
        match by {
            Some(by) => {
                choice.settled.insert(at);
                if proof != Some(Proof::ByPieceHashes) {
                    proof = Some(by);
                }
            }
            None => unproven.push(choice.pair(at)?),
        }
    }
    if unproven.is_empty() {
        let proof = proof.ok_or(Refusal::Unproven)?;
        return Ok((proof, choice.pairing()));
    }
    let tied = unproven.iter().any(|pair| pair.tie.is_some());
    let pieces = pieces_to_read(candidate, &goes_by, pairing, &unproven, tied)?;
    let mut hasher = PieceHasher {
        candidate,
        files,
        buffer: vec![0; files.read_bytes().max(merkle::BLOCK_SIZE as usize)],
    };
    let mut same = vec![false; pieces.len()];
    let mut next = 0;
    while let (Some(piece), Some(known)) = (pieces.get(next), same.get_mut(next)) {
        if *known || hasher.matches(*piece, &choice.partners)? {
            *known = true;
            next += 1;
            continue;
        }
        // Another partner is right when this piece is, and so are all those
        // its file has bytes in.
        let changed = choice
            .right_for(candidate, *piece, |partners| {
                hasher.matches(*piece, partners)
            })?
            .ok_or(Refusal::Mismatch { piece: piece.index })?;
        for (piece, same) in pieces.iter().zip(&mut same) {
            *same &= !changed
                .iter()
                .any(|&file| candidate.pieces_of(file).contains(&u64::from(piece.index)));
        }
        next = 0;
    }
    let read = Proof::ByReading {
        pieces: pieces.len() as u32,
    };
    Ok((read, choice.pairing()))
}

// A pairing as its ties are tried: which searchee file each candidate file
// is taken to be now.
struct Choice<'a> {
    searchee: &'a Torrent,
    pairs: Vec<Pair>,
    missing: Vec<u32>,
    // Those of `pairs` proven, by their place, whose partner no other takes.
    settled: HashSet<usize>,
    // Each candidate file's partner, by the candidate's index; none for
    // padding and for a missing file, whose pieces are never read.
    partners: Vec<Option<u32>>,
    tried: HashSet<(u32, u32)>,
    left: usize,
}

impl<'a> Choice<'a> {
    fn of(candidate: &Torrent, searchee: &'a Torrent, pairing: &Pairing) -> Self {
        let mut partners = vec![None; candidate.files.len()];
        for pair in &pairing.pairs {
            if let Some(partner) = partners.get_mut(pair.candidate as usize) {
                *partner = Some(pair.searchee);
            }
        }
        Self {
            searchee,
            pairs: pairing.pairs.clone(),
            missing: pairing.missing.clone(),
            settled: HashSet::new(),
            partners,
            tried: HashSet::new(),
            left: MOST_TRIES,
        }
    }

    fn pairing(self) -> Pairing {
        Pairing {
            pairs: self.pairs,
            missing: self.missing,
        }
    }

    fn pair(&self, at: usize) -> Result<Pair, Refusal> {
        self.pairs.get(at).copied().ok_or(Refusal::Unproven)
    }

    // Whether the pair at `at` may have another partner.
    fn is_open(&self, at: usize) -> bool {
        !self.settled.contains(&at) && self.pairs.get(at).is_some_and(|pair| pair.tie.is_some())
    }

    // Gives the pair at `at`, whose own partner is `own`, the next file of
    // its length it has not had, whose own pair, one of a tie and not
    // proven, takes `own`. False when there is none, or no try is left: it
    // has `own` again then.
    fn tries_another(&mut self, at: usize, own: u32) -> bool {
        self.give_back(at, own);
        let Some(pair) = self.pairs.get(at).copied() else {
            return false;
        };
        let Some(own_file) = self.searchee.file(pair.searchee) else {
            return false;
        };
        if pair.tie.is_none() || self.left == 0 {
            return false;
        }
        self.tried.insert((pair.candidate, pair.searchee));
        let holders: HashMap<u32, usize> = self
            .pairs
            .iter()
            .enumerate()
            .map(|(held, pair)| (pair.searchee, held))
            .collect();
        let length = own_file.length;
        let other = self.searchee.content().find_map(|(there, file)| {
            let holder = holders.get(&there).copied();
            let free = holder.is_none_or(|holder| holder != at && self.is_open(holder));
            (file.length == length && free && !self.tried.contains(&(pair.candidate, there)))
                .then_some((there, holder))
        });
        let Some((there, holder)) = other else {
            return false;
        };
        self.left -= 1;
        self.tried.insert((pair.candidate, there));
        self.set(at, there);
        if let Some(holder) = holder {
            self.set(holder, pair.searchee);
        }
        true
    }

    fn set(&mut self, at: usize, searchee: u32) {
        let Some(pair) = self.pairs.get_mut(at) else {
            return;
        };
        pair.searchee = searchee;
        if let Some(partner) = self.partners.get_mut(pair.candidate as usize) {
            *partner = Some(searchee);
        }
    }

    // Tries other partners for the files of ties with bytes in `piece`,
    // until it `matches`: the candidate files whose partner changed. None
    // when none makes it match.
    fn right_for(
        &mut self,
        candidate: &Torrent,
        piece: Piece,
        mut matches: impl FnMut(&[Option<u32>]) -> Result<bool, Refusal>,
    ) -> Result<Option<Vec<u32>>, Refusal> {
        let before = self.partners.clone();
        for at in 0..self.pairs.len() {
            let pair = self.pair(at)?;
            if self.settled.contains(&at)
                || !candidate
                    .pieces_of(pair.candidate)
                    .contains(&u64::from(piece.index))
            {
                continue;
            }
            let own = pair.searchee;
            while self.tries_another(at, own) {
                if matches(&self.partners)? {
                    let changed = (0u32..)
                        .zip(before.iter().zip(&self.partners))
                        .filter(|(_, (before, now))| before != now)
                        .map(|(file, _)| file)
                        .collect();
                    return Ok(Some(changed));
                }
            }
            // The fault may be another file's in the piece.
        }
        Ok(None)
    }

    // Undoes a try: the pair at `at` has `own` again, and the one that took
    // it what it had.
    fn give_back(&mut self, at: usize, own: u32) {
        let had = match self.pairs.get(at) {
            Some(pair) if pair.searchee != own => pair.searchee,
            Some(_) | None => return,
        };
        let holder = self.pairs.iter().position(|pair| pair.searchee == own);
        self.set(at, own);
        if let Some(holder) = holder {
            self.set(holder, had);
        }
    }
}

// What hashes alone say of a pair.
enum Shown {
    Same,
    Nothing,
}

// A root is a file's own, whatever its torrent's piece length: two that
// differ are two contents.
fn by_root(
    candidate: &Torrent,
    searchee: &Torrent,
    checked: &Checked,
    pair: Pair,
) -> Result<Shown, Refusal> {
    if !checked.by(pair.searchee, HashKind::V2) {
        return Ok(Shown::Nothing);
    }
    let roots = (
        candidate.file(pair.candidate).and_then(|file| file.root),
        searchee.file(pair.searchee).and_then(|file| file.root),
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
fn by_piece_hashes(
    candidate: &Torrent,
    searchee: &Torrent,
    checked: &Checked,
    pair: Pair,
) -> Result<Shown, Refusal> {
    if !checked.by(pair.searchee, HashKind::V1) {
        return Ok(Shown::Nothing);
    }
    let (Some(ours), Some(theirs)) = (&candidate.v1, &searchee.v1) else {
        return Ok(Shown::Nothing);
    };
    let piece = candidate.piece_length;
    let (Some(file), Some(there)) = (candidate.file(pair.candidate), searchee.file(pair.searchee))
    else {
        return Err(Refusal::Unproven);
    };
    if searchee.piece_length != piece
        || !file.offset.is_multiple_of(piece)
        || !there.offset.is_multiple_of(piece)
    {
        return Ok(Shown::Nothing);
    }
    let first = (file.offset / piece) as usize;
    let first_there = (there.offset / piece) as usize;
    let whole = (file.length / piece) as usize;
    let (ours, our_end) = run_of(ours, first, whole).ok_or(Refusal::Unproven)?;
    let (theirs, their_end) = run_of(theirs, first_there, whole).ok_or(Refusal::Unproven)?;
    if let Some(at) = ours
        .iter()
        .zip(theirs)
        .position(|(our, their)| our != their)
    {
        return Err(Refusal::Mismatch {
            piece: (first + at) as u32,
        });
    }
    if file.length.is_multiple_of(piece) {
        return Ok(Shown::Same);
    }
    match (our_end, their_end) {
        (Some(our), Some(their)) if our == their => Ok(Shown::Same),
        (Some(_), Some(_)) => Ok(Shown::Nothing),
        (None, _) | (_, None) => Err(Refusal::Unproven),
    }
}

type Hash = [u8; 20];

// The hashes of the `whole` pieces from `first`, and of the one after them
// when there is one. None when there are not as many.
fn run_of(hashes: &[Hash], first: usize, whole: usize) -> Option<(&[Hash], Option<&Hash>)> {
    let (run, rest) = hashes.get(first..)?.split_at_checked(whole)?;
    Some((run, rest.first()))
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
    // The hash of the piece's own tree in its file, of that length.
    V2 { hash: Id32, file: u64 },
}

// The pieces to read of the `unproven` files, in order, each once: all of
// them, or the first and the last of each file and `SPREAD` of the rest,
// evenly. One a missing file has bytes in is left out, so every byte of the
// others is on disk or is padding. A file that no other piece reaches has
// nothing to be proven by.
fn pieces_to_read(
    candidate: &Torrent,
    goes_by: &Checked,
    pairing: &Pairing,
    unproven: &[Pair],
    all: bool,
) -> Result<Vec<Piece>, Refusal> {
    let length = candidate.piece_length;
    let missing = pairing.missing_pieces(candidate);
    let is_missing = |piece: u64| {
        missing
            .get(missing.partition_point(|pieces| pieces.end <= piece))
            .is_some_and(|pieces| pieces.start <= piece)
    };
    let mut pieces: Vec<Piece> = Vec::new();
    // Those at an end of a file.
    let mut ends: Vec<u32> = Vec::new();
    for pair in unproven {
        let file = candidate.file(pair.candidate).ok_or(Refusal::Unproven)?;
        let reach = candidate.pieces_of(pair.candidate);
        let v1 = candidate
            .v1
            .as_ref()
            .filter(|_| goes_by.by(pair.candidate, HashKind::V1));
        let mut at_ends = None;
        for index in reach.clone() {
            let expected = match v1 {
                Some(_) if is_missing(index) => continue,
                Some(hashes) => {
                    let hash = hashes.get(index as usize).ok_or(Refusal::Unproven)?;
                    Expected::V1(*hash)
                }
                // A v2 piece is of one file, which starts on it. The
                // metainfo may leave a layer out.
                None => {
                    let hash = if file.length <= length {
                        file.root
                    } else {
                        let layer = candidate
                            .layers
                            .get(pair.candidate as usize)
                            .and_then(Option::as_ref);
                        let Some(layer) = layer else { break };
                        let hash = layer.get((index - reach.start) as usize);
                        Some(*hash.ok_or(Refusal::Unproven)?)
                    };
                    let Some(hash) = hash else { break };
                    Expected::V2 {
                        hash,
                        file: file.length,
                    }
                }
            };
            let index = index as u32;
            at_ends = Some(at_ends.map_or((index, index), |(first, _)| (first, index)));
            if pieces.last().is_none_or(|last| last.index < index) {
                pieces.push(Piece { index, expected });
            }
        }
        let (first, last) = at_ends.ok_or(Refusal::Unproven)?;
        ends.extend([first, last]);
    }
    if all {
        return Ok(pieces);
    }
    let ends: HashSet<u32> = ends.into_iter().collect();
    let rest: Vec<u32> = pieces
        .iter()
        .map(|piece| piece.index)
        .filter(|index| !ends.contains(index))
        .collect();
    let spread: HashSet<u32> = if rest.len() <= SPREAD {
        rest.into_iter().collect()
    } else {
        (0..SPREAD)
            .filter_map(|n| rest.get(n * (rest.len() - 1) / (SPREAD - 1)).copied())
            .collect()
    };
    pieces.retain(|piece| ends.contains(&piece.index) || spread.contains(&piece.index));
    Ok(pieces)
}

struct PieceHasher<'a, F> {
    candidate: &'a Torrent,
    files: &'a F,
    buffer: Vec<u8>,
}

impl<F: SearcheeFiles> PieceHasher<'_, F> {
    // Whether `piece` has its hash, each file read from its partner.
    fn matches(&mut self, piece: Piece, partners: &[Option<u32>]) -> Result<bool, Refusal> {
        let length = self.candidate.piece_length;
        let from = u64::from(piece.index) * length;
        match piece.expected {
            Expected::V1(expected) => {
                let mut hash = Sha1::new();
                let to = (from + length).min(self.candidate.total);
                self.read(from..to, partners, |bytes| hash.update(bytes))?;
                Ok(hash.finish() == expected)
            }
            Expected::V2 { hash, file } => {
                // Of one file, up to its end, so every read but the last is
                // a whole number of blocks.
                let files = &self.candidate.files;
                let end = files
                    .get(files.partition_point(|file| file.end() <= from))
                    .ok_or(Refusal::Unproven)?
                    .end();
                let mut blocks = Vec::with_capacity((length / merkle::BLOCK_SIZE) as usize);
                self.read(from..(from + length).min(end), partners, |bytes| {
                    blocks.extend(
                        bytes
                            .chunks(merkle::BLOCK_SIZE as usize)
                            .map(merkle::hash_block),
                    );
                })?;
                Ok(merkle::piece_root(&blocks, file, length) == hash)
            }
        }
    }

    // The bytes of the candidate in `run`, in order, from the partners of
    // the files it crosses.
    fn read(
        &mut self,
        run: Range<u64>,
        partners: &[Option<u32>],
        mut each: impl FnMut(&[u8]),
    ) -> Result<(), Refusal> {
        let (mut at, end) = (run.start, run.end);
        let files = &self.candidate.files;
        let mut file = files.partition_point(|file| file.end() <= at);
        // Whole blocks, for a v2 piece's tree.
        let most = self.buffer.len() - self.buffer.len() % merkle::BLOCK_SIZE as usize;
        while at < end {
            let here = files.get(file).ok_or(Refusal::Unproven)?;
            if here.end() <= at {
                file += 1;
                continue;
            }
            let take = (here.end().min(end) - at).min(most as u64) as usize;
            let out = self.buffer.get_mut(..take).ok_or(Refusal::Unproven)?;
            match *partners.get(file).ok_or(Refusal::Unproven)? {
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
