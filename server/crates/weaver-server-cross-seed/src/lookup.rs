// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stored torrents a candidate may match: those with a file of the
// candidate's largest file's length, found through an index and never by a
// walk of what is stored. Each is matched against its own metainfo, one at a
// time and let go before the next. What is stored of them is read in groups
// bounded by their bytes, so a page of small torrents is one read and no
// more than a group is ever held. Only so many are matched per candidate.

use std::collections::HashSet;
use std::hash::Hash;

use weaver_torrent::core::Id32;

use crate::matcher::{Decision, Mode, decide};
use crate::torrent::Torrent;

// The torrents examined for one candidate when its caller names no limit,
// and the most whatever the caller names.
pub const DEFAULT_EXAMINED: usize = 32;
pub const MAX_EXAMINED: usize = 256;

// The files asked of the index at once.
const PAGE: usize = 50;

// A file of a stored torrent: where a page of the index ends, and the next
// begins.
pub type Cursor<Id> = (Id, u32);

// A page of the index, or why it could not be read.
pub type Page<S> = Result<Vec<Cursor<<S as Metainfos>::Id>>, <S as Metainfos>::Error>;

// The most bytes of stored metainfo read, and so held, at once. A torrent
// of more is read alone.
pub const GROUP_BYTES: u64 = 8 << 20;

// `ids` in consecutive groups, each of no more than `GROUP_BYTES` by `size`
// or of one torrent alone.
pub fn groups<Id: Copy>(ids: &[Id], size: impl Fn(Id) -> u64) -> impl Iterator<Item = &[Id]> {
    let mut held = ids.first().map_or(0, |&id| size(id));
    ids.chunk_by(move |_, &next| {
        let next = size(next);
        let together = held.saturating_add(next);
        let fits = together <= GROUP_BYTES;
        held = if fits { together } else { next };
        fits
    })
}

// The metainfo of the torrents held. Every call may wait on a disk.
pub trait Metainfos {
    type Id: Copy + Eq + Hash;
    type Error;

    // Hands `each` what the stored metainfo of each of `ids` says, in their
    // order; none for one that has none that reads, or is gone. No more than
    // one is held decoded, and no more than a group of `groups` as stored.
    fn torrents(
        &self,
        ids: &[Self::Id],
        each: &mut dyn FnMut(Self::Id, Option<Torrent>),
    ) -> Result<(), Self::Error>;
}

// The same with an index of their files.
pub trait Searchees: Metainfos + Sized {
    // The files of `length` bytes past `after`, in order of torrent and
    // file: at most `limit`, and none only when none is left.
    fn of_length(&self, length: u64, after: Option<Cursor<Self::Id>>, limit: usize) -> Page<Self>;

    // The same, of v2 root `root` and `length` bytes.
    fn of_root(
        &self,
        root: Id32,
        length: u64,
        after: Option<Cursor<Self::Id>>,
        limit: usize,
    ) -> Page<Self>;
}

// What the files asked of the index have in common.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKey {
    Root { root: Id32, length: u64 },
    Length(u64),
}

// A page to read of the index: at most `limit` files of `key` past `after`,
// in order of torrent and file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ask<Id> {
    pub key: FileKey,
    pub after: Option<Cursor<Id>>,
    pub limit: usize,
}

// The torrents a walk of the index found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Walked<Id> {
    // In the order they were found, those of one page of the index together.
    pages: Vec<Vec<Id>>,
    // Whether the limit left torrents out.
    more: bool,
}

// A walk of the index for the torrents a candidate may match, one page at a
// time: whoever drives it reads the page `ask` names and hands it to
// `took`, until none is asked for. It holds no more ids than its limit.
#[derive(Clone, Debug)]
pub struct Walk<Id> {
    // What is still to be asked for, the first last.
    keys: Vec<FileKey>,
    after: Option<Cursor<Id>>,
    limit: usize,
    seen: HashSet<Id>,
    walked: Walked<Id>,
}

impl<Id: Copy + Eq + Hash> Walk<Id> {
    // For `limit` torrents at most, or `DEFAULT_EXAMINED`: those with a file
    // of the root of `candidate`'s largest file first, then those with one
    // of its length.
    pub fn of(candidate: &Torrent, limit: Option<usize>) -> Self {
        let largest = candidate
            .content()
            .map(|(_, file)| file)
            .filter(|file| file.length > 0)
            .max_by_key(|file| file.length);
        let mut keys = Vec::new();
        if let Some(largest) = largest {
            let length = largest.length;
            keys.push(FileKey::Length(length));
            keys.extend(largest.root.map(|root| FileKey::Root { root, length }));
        }
        Self {
            keys,
            after: None,
            limit: limit.unwrap_or(DEFAULT_EXAMINED).min(MAX_EXAMINED),
            seen: HashSet::new(),
            walked: Walked {
                pages: Vec::new(),
                more: false,
            },
        }
    }

    // The page to read next; none once the walk is over.
    pub fn ask(&self) -> Option<Ask<Id>> {
        self.keys.last().map(|&key| Ask {
            key,
            after: self.after,
            limit: PAGE,
        })
    }

    // The files of the page last asked for.
    pub fn took(&mut self, files: &[Cursor<Id>]) {
        let Some(&(last, _)) = files.last() else {
            self.keys.pop();
            self.after = None;
            return;
        };
        // Those of the page not yet seen, as many as the limit leaves.
        let mut ids = Vec::new();
        for &(id, _) in files {
            if self.seen.contains(&id) {
                continue;
            }
            if self.seen.len() == self.limit {
                // Nothing asked for after this would add any.
                self.walked.more = true;
                self.keys.clear();
                break;
            }
            self.seen.insert(id);
            ids.push(id);
        }
        if !ids.is_empty() {
            self.walked.pages.push(ids);
        }
        // On to the next torrent: one with many files of the length takes no
        // page after the one it was found on.
        self.after = Some((last, u32::MAX));
    }

    pub fn over(self) -> Walked<Id> {
        self.walked
    }
}

// A torrent examined, and what matching it came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Examined<Id> {
    pub id: Id,
    pub decision: Decision,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found<Id> {
    // Those of the candidate's largest file's root first.
    pub examined: Vec<Examined<Id>>,
    // Torrents found whose metainfo could not be had.
    pub unread: usize,
    // Whether the limit left torrents unexamined.
    pub more: bool,
}

// Each of `walked` matched to `candidate` by its stored metainfo, in the
// order they were found.
pub fn examine<S: Metainfos>(
    stored: &S,
    candidate: &Torrent,
    mode: Mode,
    walked: Walked<S::Id>,
) -> Result<Found<S::Id>, S::Error> {
    let mut found = Found {
        examined: Vec::new(),
        unread: 0,
        more: walked.more,
    };
    for ids in &walked.pages {
        stored.torrents(ids, &mut |id, searchee| match searchee {
            Some(searchee) => found.examined.push(Examined {
                id,
                decision: decide(candidate, &searchee, mode),
            }),
            None => found.unread += 1,
        })?;
    }
    Ok(found)
}

// The stored torrents that may hold `candidate`'s files, each with its
// decision: `limit` of them at most, or `DEFAULT_EXAMINED`. Each page of the
// index is a read of its own.
pub fn find<S: Searchees>(
    searchees: &S,
    candidate: &Torrent,
    mode: Mode,
    limit: Option<usize>,
) -> Result<Found<S::Id>, S::Error> {
    let mut walk = Walk::of(candidate, limit);
    while let Some(Ask { key, after, limit }) = walk.ask() {
        let files = match key {
            FileKey::Root { root, length } => searchees.of_root(root, length, after, limit),
            FileKey::Length(length) => searchees.of_length(length, after, limit),
        }?;
        walk.took(&files);
    }
    examine(searchees, candidate, mode, walk.over())
}
