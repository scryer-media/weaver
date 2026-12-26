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
pub type Page<S> = Result<Vec<Cursor<<S as Searchees>::Id>>, <S as Searchees>::Error>;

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

// The torrents held, as an index of their files and their metainfo. Every
// call may wait on a disk.
pub trait Searchees: Sized {
    type Id: Copy + Eq + Hash;
    type Error;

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

    // Hands `each` what the stored metainfo of each of `ids` says, in their
    // order; none for one that has none that reads, or is gone. No more than
    // one is held decoded, and no more than a group of `groups` as stored.
    fn torrents(
        &self,
        ids: &[Self::Id],
        each: &mut dyn FnMut(Self::Id, Option<Torrent>),
    ) -> Result<(), Self::Error>;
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

// The stored torrents that may hold `candidate`'s files, each with its
// decision: `limit` of them at most, or `DEFAULT_EXAMINED`.
pub fn find<S: Searchees>(
    searchees: &S,
    candidate: &Torrent,
    mode: Mode,
    limit: Option<usize>,
) -> Result<Found<S::Id>, S::Error> {
    let limit = limit.unwrap_or(DEFAULT_EXAMINED).min(MAX_EXAMINED);
    let mut found = Found {
        examined: Vec::new(),
        unread: 0,
        more: false,
    };
    let Some(largest) = candidate
        .content()
        .map(|(_, file)| file)
        .filter(|file| file.length > 0)
        .max_by_key(|file| file.length)
    else {
        return Ok(found);
    };
    let mut seen = HashSet::new();
    let mut look = |page: &dyn Fn(Option<Cursor<S::Id>>) -> Page<S>| {
        let mut after = None;
        loop {
            let files = page(after)?;
            let Some(&(last, _)) = files.last() else {
                return Ok(());
            };
            // Those of the page not yet seen, as many as the limit leaves.
            let mut ids = Vec::new();
            for (id, _) in files {
                if seen.contains(&id) {
                    continue;
                }
                if seen.len() == limit {
                    found.more = true;
                    break;
                }
                seen.insert(id);
                ids.push(id);
            }
            if !ids.is_empty() {
                searchees.torrents(&ids, &mut |id, searchee| match searchee {
                    Some(searchee) => found.examined.push(Examined {
                        id,
                        decision: decide(candidate, &searchee, mode),
                    }),
                    None => found.unread += 1,
                })?;
            }
            if found.more {
                return Ok(());
            }
            // On to the next torrent: one with many files of the length
            // takes no page after the one it was found on.
            after = Some((last, u32::MAX));
        }
    };
    if let Some(root) = largest.root {
        look(&|after| searchees.of_root(root, largest.length, after, PAGE))?;
    }
    look(&|after| searchees.of_length(largest.length, after, PAGE))?;
    Ok(found)
}
