// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which of a searchee's files each of a candidate's files may be, by path
// and length alone. Lengths match exactly or not at all. A pairing says only
// that the files may be the same: `prover` says whether they are.
//
// A partial match leaves files of the candidate without a partner: those are
// missing, and are what the torrent would still have to download.

use std::collections::HashMap;
use std::ops::Range;

use weaver_torrent::core::Id32;

use crate::title::folded;
use crate::torrent::{Torrent, TorrentFile};

// The most of a candidate's content that may be missing from a searchee, in
// hundredths.
pub const MOST_MISSING_PERCENT: u64 = 2;

// The most a partial cross-seed may have left to download and still start by
// itself.
pub const MOST_LEFT_TO_START: u64 = 50 << 20;

// What makes two files a pair.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    // The same path inside the torrent, and the same length.
    Strict,
    // The same length.
    #[default]
    Flexible,
    // The same length, for all but a small part of the content.
    Partial,
}

// How a pair was chosen among several searchee files of its length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tie {
    // Only one of them had the candidate's name.
    ByName,
    // Nothing told them apart.
    Arbitrary,
}

// A candidate's file and the searchee's it is taken to be, by index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pair {
    pub candidate: u32,
    pub searchee: u32,
    // None when nothing was chosen: the searchee had one file of the length,
    // or the path or the v2 root named it.
    pub tie: Option<Tie>,
}

// Every file of a candidate, padding aside, with its partner or among the
// missing: both in the candidate's order, no searchee file twice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pairing {
    pub(crate) pairs: Vec<Pair>,
    pub(crate) missing: Vec<u32>,
}

impl Pairing {
    pub fn pairs(&self) -> &[Pair] {
        &self.pairs
    }

    // The candidate's files with no partner, by index: none but in a
    // partial match.
    pub fn missing(&self) -> &[u32] {
        &self.missing
    }

    // The candidate's bytes that no partner holds whole pieces for: what
    // there is to download once the paired files are in place.
    pub fn left(&self, candidate: &Torrent) -> u64 {
        if candidate.v1.is_none() {
            // A v2 piece is of one file.
            return self
                .missing
                .iter()
                .filter_map(|&file| candidate.file(file))
                .map(|file| file.length)
                .sum();
        }
        let length = candidate.piece_length;
        let mut left = 0;
        let mut counted = 0;
        for pieces in self.missing_pieces(candidate) {
            let from = pieces.start.max(counted) * length;
            let to = (pieces.end * length).min(candidate.total);
            left += to.saturating_sub(from);
            counted = pieces.end;
        }
        left
    }

    // The pieces of the candidate each missing file has bytes in, in order:
    // two files next to one another may share one.
    pub(crate) fn missing_pieces(&self, candidate: &Torrent) -> Vec<Range<u64>> {
        let length = candidate.piece_length;
        self.missing
            .iter()
            .filter_map(|&file| candidate.file(file))
            .filter(|file| file.length > 0)
            .map(|file| file.offset / length..file.end().div_ceil(length))
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    // Every candidate file has a partner of its path and length.
    MatchedExactly(Pairing),
    // Every one has a partner of its length, some under another path.
    MatchedByLength(Pairing),
    // Most have a partner of their length, and the rest are missing.
    MatchedPartly(Pairing),
    Refused(Refusal),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    // By its index, the first such file.
    #[error("the torrent's file {file} has no partner")]
    NoPartner { file: u32 },
    #[error("it is the same torrent")]
    SameInfoHash,
    #[error("one of the torrents has no files to match")]
    NoFiles,
    #[error("none of the torrent's files has a partner")]
    NothingPaired,
    // Both in bytes of content.
    #[error("{missing} of the torrent's {total} bytes have no partner")]
    TooMuchMissing { missing: u64, total: u64 },
}

pub fn decide(candidate: &Torrent, searchee: &Torrent, mode: Mode) -> Decision {
    if candidate.hashes.overlaps(&searchee.hashes) {
        return Decision::Refused(Refusal::SameInfoHash);
    }
    if candidate.content().next().is_none() || searchee.content().next().is_none() {
        return Decision::Refused(Refusal::NoFiles);
    }
    let paired = match mode {
        Mode::Strict => strict(candidate, searchee),
        Mode::Flexible => all_paired(flexible(candidate, searchee)),
        Mode::Partial => mostly_paired(candidate, flexible(candidate, searchee)),
    };
    match paired {
        Ok(pairing) => {
            let exact = pairing.pairs.iter().all(|pair| {
                let ours = candidate.file(pair.candidate).map(|file| &file.path);
                ours == searchee.file(pair.searchee).map(|file| &file.path)
            });
            if !pairing.missing.is_empty() {
                Decision::MatchedPartly(pairing)
            } else if exact {
                Decision::MatchedExactly(pairing)
            } else {
                Decision::MatchedByLength(pairing)
            }
        }
        Err(refusal) => Decision::Refused(refusal),
    }
}

// The pairing, when nothing is missing from it.
fn all_paired(pairing: Pairing) -> Result<Pairing, Refusal> {
    match pairing.missing.first() {
        Some(&file) => Err(Refusal::NoPartner { file }),
        None => Ok(pairing),
    }
}

// The pairing, when little enough is missing from it.
fn mostly_paired(candidate: &Torrent, pairing: Pairing) -> Result<Pairing, Refusal> {
    if pairing.pairs.is_empty() {
        return Err(Refusal::NothingPaired);
    }
    let missing = pairing
        .missing
        .iter()
        .filter_map(|&file| candidate.file(file))
        .map(|file| file.length)
        .sum();
    let total = candidate.content().map(|(_, file)| file.length).sum();
    if u128::from(missing) * 100 > u128::from(total) * u128::from(MOST_MISSING_PERCENT) {
        return Err(Refusal::TooMuchMissing { missing, total });
    }
    Ok(pairing)
}

// A metainfo's paths are its own: no two of its files share one.
fn by_path(searchee: &Torrent) -> HashMap<&str, (u32, &TorrentFile)> {
    searchee
        .content()
        .map(|(index, file)| (file.path.as_str(), (index, file)))
        .collect()
}

fn strict(candidate: &Torrent, searchee: &Torrent) -> Result<Pairing, Refusal> {
    let paths = by_path(searchee);
    let pairs = candidate
        .content()
        .map(|(index, file)| {
            paths
                .get(file.path.as_str())
                .filter(|(_, there)| there.length == file.length)
                .map(|(there, _)| Pair {
                    candidate: index,
                    searchee: *there,
                    tie: None,
                })
                .ok_or(Refusal::NoPartner { file: index })
        })
        .collect::<Result<_, _>>()?;
    Ok(Pairing {
        pairs,
        missing: Vec::new(),
    })
}

// Searchee files something tells alike, in order, handed out from the
// front: one already taken is passed over once, so a list is walked once
// however many ask of it.
#[derive(Default)]
struct Alike {
    files: Vec<u32>,
    next: usize,
}

impl Alike {
    fn take(&mut self, taken: &mut [bool]) -> Option<u32> {
        while let Some(&file) = self.files.get(self.next) {
            self.next += 1;
            if takes(taken, file) {
                return Some(file);
            }
        }
        None
    }
}

// Takes the searchee's file at `index`, unless it is taken.
fn takes(taken: &mut [bool], index: u32) -> bool {
    taken
        .get_mut(index as usize)
        .is_some_and(|taken| !std::mem::replace(taken, true))
}

// Files of one v2 root are paired first, over the whole candidate, then
// those of one path, then of one name, then of one name but for its case and
// accents, then what is left: so no file is given away while one that names
// it still waits.
fn flexible(candidate: &Torrent, searchee: &Torrent) -> Pairing {
    let paths = by_path(searchee);
    let mut lengths: HashMap<u64, Alike> = HashMap::new();
    let mut names: HashMap<(u64, &str), Alike> = HashMap::new();
    let mut roots: HashMap<(u64, Id32), Alike> = HashMap::new();
    for (index, file) in searchee.content() {
        lengths.entry(file.length).or_default().files.push(index);
        names
            .entry((file.length, file.name()))
            .or_default()
            .files
            .push(index);
        if let Some(root) = file.root {
            roots
                .entry((file.length, root))
                .or_default()
                .files
                .push(index);
        }
    }
    let mut taken = vec![false; searchee.files.len()];
    let mut partners: HashMap<u32, (u32, Option<Tie>)> = HashMap::new();
    for (index, file) in candidate.content() {
        if let Some(root) = file.root
            && let Some(alike) = roots.get_mut(&(file.length, root))
            && let Some(there) = alike.take(&mut taken)
        {
            partners.insert(index, (there, None));
        }
    }
    for (index, file) in candidate.content() {
        if !partners.contains_key(&index)
            && let Some((there, _)) = paths
                .get(file.path.as_str())
                .filter(|(_, there)| there.length == file.length)
            && takes(&mut taken, *there)
        {
            partners.insert(index, (*there, None));
        }
    }
    for (index, file) in candidate.content() {
        if !partners.contains_key(&index)
            && let Some(alike) = names.get_mut(&(file.length, file.name()))
            && let Some(there) = alike.take(&mut taken)
        {
            // A name several of them have settles nothing between those.
            let tie = if alike.files.len() == 1 {
                Tie::ByName
            } else {
                Tie::Arbitrary
            };
            partners.insert(index, (there, Some(tie)));
        }
    }
    // Of the files no step before took, so one a name chose is no tie here.
    let mut near: HashMap<(u64, String), Alike> = HashMap::new();
    for (index, file) in searchee.content() {
        if taken.get(index as usize) == Some(&false) {
            near.entry((file.length, folded(file.name())))
                .or_default()
                .files
                .push(index);
        }
    }
    for (index, file) in candidate.content() {
        if !partners.contains_key(&index)
            && let Some(alike) = near.get_mut(&(file.length, folded(file.name())))
            && let Some(there) = alike.take(&mut taken)
        {
            let tie = if alike.files.len() == 1 {
                Tie::ByName
            } else {
                Tie::Arbitrary
            };
            partners.insert(index, (there, Some(tie)));
        }
    }
    let mut pairing = Pairing {
        pairs: Vec::new(),
        missing: Vec::new(),
    };
    for (index, file) in candidate.content() {
        let paired = lengths.get_mut(&file.length).and_then(|alike| {
            let (searchee, tie) = match partners.get(&index) {
                Some(partner) => *partner,
                None => (alike.take(&mut taken)?, Some(Tie::Arbitrary)),
            };
            Some(Pair {
                candidate: index,
                searchee,
                // Empty files are all the same one.
                tie: tie.filter(|_| alike.files.len() > 1 && file.length > 0),
            })
        });
        match paired {
            Some(pair) => pairing.pairs.push(pair),
            None => pairing.missing.push(index),
        }
    }
    pairing
}
