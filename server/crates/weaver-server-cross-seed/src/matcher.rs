// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which of a searchee's files each of a candidate's files may be, by path
// and length alone. Lengths match exactly or not at all. A pairing says only
// that the files may be the same: `prover` says whether they are.

use std::collections::HashMap;

use weaver_torrent::core::Id32;

use crate::torrent::{Torrent, TorrentFile};

// What makes two files a pair.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    // The same path inside the torrent, and the same length.
    Strict,
    // The same length.
    #[default]
    Flexible,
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

// Every file of a candidate, padding aside, with its partner: in the
// candidate's order, no searchee file twice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pairing {
    pub(crate) pairs: Vec<Pair>,
}

impl Pairing {
    pub fn pairs(&self) -> &[Pair] {
        &self.pairs
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    // Every candidate file has a partner of its path and length.
    MatchedExactly(Pairing),
    // Every one has a partner of its length, some under another path.
    MatchedByLength(Pairing),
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
        Mode::Flexible => flexible(candidate, searchee),
    };
    match paired {
        Ok(pairs) => {
            let exact = pairs.iter().all(|pair| {
                candidate.file(pair.candidate).path == searchee.file(pair.searchee).path
            });
            let pairing = Pairing { pairs };
            if exact {
                Decision::MatchedExactly(pairing)
            } else {
                Decision::MatchedByLength(pairing)
            }
        }
        Err(refusal) => Decision::Refused(refusal),
    }
}

// A metainfo's paths are its own: no two of its files share one.
fn by_path(searchee: &Torrent) -> HashMap<&str, (u32, &TorrentFile)> {
    searchee
        .content()
        .map(|(index, file)| (file.path.as_str(), (index, file)))
        .collect()
}

fn strict(candidate: &Torrent, searchee: &Torrent) -> Result<Vec<Pair>, Refusal> {
    let paths = by_path(searchee);
    candidate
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
        .collect()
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
            if !std::mem::replace(&mut taken[file as usize], true) {
                return Some(file);
            }
        }
        None
    }
}

// Files of one v2 root are paired first, over the whole candidate, then
// those of one path, then of one name, then what is left: so no file is given
// away while one that names it still waits.
fn flexible(candidate: &Torrent, searchee: &Torrent) -> Result<Vec<Pair>, Refusal> {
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
    let mut partners: Vec<Option<(u32, Option<Tie>)>> = vec![None; candidate.files.len()];
    for (index, file) in candidate.content() {
        if let Some(root) = file.root
            && let Some(alike) = roots.get_mut(&(file.length, root))
            && let Some(there) = alike.take(&mut taken)
        {
            partners[index as usize] = Some((there, None));
        }
    }
    for (index, file) in candidate.content() {
        if partners[index as usize].is_none()
            && let Some((there, _)) = paths
                .get(file.path.as_str())
                .filter(|(_, there)| there.length == file.length)
            && !std::mem::replace(&mut taken[*there as usize], true)
        {
            partners[index as usize] = Some((*there, None));
        }
    }
    for (index, file) in candidate.content() {
        if partners[index as usize].is_none()
            && let Some(alike) = names.get_mut(&(file.length, file.name()))
            && let Some(there) = alike.take(&mut taken)
        {
            // A name several of them have settles nothing between those.
            let tie = if alike.files.len() == 1 {
                Tie::ByName
            } else {
                Tie::Arbitrary
            };
            partners[index as usize] = Some((there, Some(tie)));
        }
    }
    candidate
        .content()
        .map(|(index, file)| {
            let alike = lengths
                .get_mut(&file.length)
                .ok_or(Refusal::NoPartner { file: index })?;
            let (there, tie) = match partners[index as usize] {
                Some(partner) => partner,
                None => (
                    alike
                        .take(&mut taken)
                        .ok_or(Refusal::NoPartner { file: index })?,
                    Some(Tie::Arbitrary),
                ),
            };
            Ok(Pair {
                candidate: index,
                searchee: there,
                // Empty files are all the same one.
                tie: tie.filter(|_| alike.files.len() > 1 && file.length > 0),
            })
        })
        .collect()
}
