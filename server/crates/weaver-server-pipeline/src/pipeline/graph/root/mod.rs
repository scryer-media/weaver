// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The article root: the one object that fetches from outside. Its volumes are
// the post's files, in name-table order, so root volume N is root member N.
// It is the article object, so this is the one place in the graph layer that
// knows a post is made of articles.
//
//   source   the seek-up side: a seek becomes a new class for the articles
//            that carry the range, answered Moved, Lost or Unseekable
//   window   the unlock window the weighted bids are drawn into
//   intake   the deliver-down side: a decoded article becomes a delivery
//   sample   the first article of every member, and the bootstrap of sets
//   phase    where the job stands, read off the tree
//   seams    the pipeline's hooks into all of the above

pub mod facts;
pub mod intake;
pub mod phase;
pub mod sample;
pub mod seams;
#[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
pub(crate) use seams::{DISK_WAIT_LOOKS, DISK_WAITS_SAID};
pub mod source;
pub mod window;

use std::collections::BTreeSet;

use weaver_graph::{ByteRange, NodeId, Pull, Purpose, Seek, Segment, VolumeIndex, Weight, When};

use self::intake::{Checksums, Decoded};
use self::source::{ArticleMap, Class, Inconsistent};
use self::window::{Bid, Window};
use crate::pipeline::graph::job::RootFile;
use crate::pipeline::graph::namespace::{Arrival, Segments};

// A seek that reached the root, with the object that asked it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ask {
    pub seek: Seek,
    pub bidder: NodeId,
    pub in_order: bool,
}

#[derive(Debug)]
pub struct ArticleRoot {
    pub map: ArticleMap,
    pub window: Window,
    // The waiting volumes of every set, which the bootstrap bids from.
    pub(crate) leading: sample::Leading,
    pub checksums: Checksums,
    // Each file's name as the post lists it. A root member is the post's
    // file of its number whatever a recovery set renames it to, so this,
    // not the member's name, is what says a restore has the right post.
    posted: Vec<String>,
    // The members the post declares as indexes, by their posted names: the
    // root asks for them first, whole.
    pub(crate) indexes: Vec<VolumeIndex>,
    // The members the post names as recovery volumes: the root holds the
    // body of each until its first article is answered.
    pub(crate) recovery: Vec<VolumeIndex>,
}

impl ArticleRoot {
    pub fn new(files: &[RootFile]) -> Self {
        let volumes: Vec<_> = files.iter().map(|file| file.articles.clone()).collect();
        Self {
            map: ArticleMap::new(&volumes),
            window: Window::default(),
            leading: sample::Leading::default(),
            checksums: Checksums::default(),
            posted: files.iter().map(|file| file.name.clone()).collect(),
            indexes: files
                .iter()
                .zip(0u32..)
                .filter(|(file, _)| sample::declared_index(&file.name))
                .map(|(_, index)| VolumeIndex(index))
                .collect(),
            recovery: files
                .iter()
                .zip(0u32..)
                .filter(|(file, _)| sample::declared_recovery(&file.name))
                .map(|(_, index)| VolumeIndex(index))
                .collect(),
        }
    }

    // A decoded article: record where it landed and what it was, and hand
    // back the delivery for the namespace. The first intact copy of an
    // article stands: a further copy, however it decoded, brings nothing
    // until a seek sends the article back for another.
    pub fn receive(&mut self, decoded: Decoded) -> Option<Arrival> {
        if self.map.holds_intact(decoded.volume, decoded.ordinal) {
            return None;
        }
        let length = self.accepted_length(&decoded);
        let decoded = decoded.declared();
        let range = decoded.range();
        self.map.arrived(
            decoded.volume,
            decoded.ordinal,
            range,
            decoded.declared_end,
            decoded.intact,
        );
        if let Some(length) = length {
            self.map.set_length(decoded.volume, length);
        }
        if decoded.positioned {
            self.checksums.record(decoded.volume, &decoded.segments);
        } else {
            // A position inferred from order is no position: its checksums
            // could be credited to the wrong bytes.
            self.map.set_ordered_only(decoded.volume);
        }
        Some(decoded.into_arrival())
    }

    // The file length the article declares, when it can be the file's:
    // one the post's articles can reach with parts the size of this one's,
    // and no less than where this one ends. Otherwise it sizes nothing and
    // bounds no part.
    pub fn accepted_length(&self, decoded: &Decoded) -> Option<u64> {
        let own_end = decoded
            .declared_end
            .unwrap_or(decoded.offset + decoded.bytes.len() as u64);
        let part = own_end.saturating_sub(decoded.offset);
        decoded.length.filter(|length| {
            own_end <= *length && self.map.reachable(decoded.volume, part, *length)
        })
    }

    // Answer one round of seeks. A deferred seek parks; a recovery seek is
    // promoted; an unweighted data seek is critical; a weighted one is a
    // bid, and only bids the window draws move anything. Bids already in
    // the window (the bootstrap's) take part in the same draw.
    pub fn answer(&mut self, asks: &[Ask], queued: impl FnMut(VolumeIndex) -> bool) -> Vec<Pull> {
        for ask in asks {
            if is_bid(ask.seek) {
                self.window.bid(Bid {
                    volume: ask.seek.volume,
                    range: ask.seek.range,
                    weight: ask.seek.weight,
                    bidder: ask.bidder,
                    in_order: ask.in_order,
                });
            }
        }
        let leading = &self.leading;
        let drawn = self.window.draw(
            queued,
            |volume| leading.rank_of(volume),
            |bid| leading.ready(bid),
        );
        let mut applied = BTreeSet::new();
        let answers = asks
            .iter()
            .map(|ask| {
                let class = match (ask.seek.when, ask.seek.purpose, is_bid(ask.seek)) {
                    (When::Deferred, _, _) => Some(Class::Parked),
                    (When::Now, Purpose::Recovery, _) => Some(Class::Recovery),
                    (When::Now, Purpose::Data, false) => Some(Class::Critical),
                    (When::Now, Purpose::Data, true) => {
                        self.window.rank(ask.seek.volume).map(Class::Window)
                    }
                };
                if let Some(Class::Window(rank)) = class {
                    applied.insert((
                        ask.seek.volume,
                        ask.seek.range.start,
                        ask.seek.range.end,
                        rank,
                    ));
                }
                self.map.seek(ask.seek.volume, ask.seek.range, class)
            })
            .collect();
        // Bids no seek of this round carried still move their articles.
        for (bid, rank) in drawn {
            if applied.contains(&(bid.volume, bid.range.start, bid.range.end, rank)) {
                continue;
            }
            self.map
                .seek(bid.volume, bid.range, Some(Class::Window(rank)));
        }
        answers
    }

    // The member of the volume is proven whole: its checksums are dropped.
    pub(crate) fn seal(&mut self, volume: VolumeIndex) {
        self.checksums.seal(volume);
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(crate) fn checksums_held(&self, volume: VolumeIndex) -> bool {
        self.checksums.holds(volume)
    }

    // The ranges of lost articles that can now be marked damaged.
    pub fn damage(&mut self) -> Result<Vec<(VolumeIndex, ByteRange)>, Inconsistent> {
        let mut out = Vec::new();
        self.map.take_damage(&mut out)?;
        Ok(out)
    }
}

// The block-aligned checksums of the bytes the root delivered, for the
// namespace write path, which calls this with every delivery it feeds to a
// recovery object. Root coordinates: member M is volume M.
impl Segments for ArticleRoot {
    fn segments_for(
        &self,
        node: NodeId,
        volume: VolumeIndex,
        range: ByteRange,
        out: &mut Vec<Segment>,
    ) {
        self.checksums.segments_for(node, volume, range, out);
    }
}

fn is_bid(seek: Seek) -> bool {
    seek.when == When::Now && seek.purpose == Purpose::Data && seek.weight > Weight::FIRST
}

// How often the root mapped seeks, for its tests compiled apart in
// tests/pipeline_graph.rs.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
#[doc(hidden)]
pub mod hooks {
    thread_local! {
        pub static SEEK_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static SEEK_MAPPED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        // The articles the mappings looked at.
        pub static SEEK_EXAMINED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        // The seeks a lost article's witness answered without a walk.
        pub static LOST_WITNESSED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        // The walks for a lost article that found none, and the lost
        // articles they looked at.
        pub static LOST_NOT_FOUND: std::cell::Cell<(usize, usize)> =
            const { std::cell::Cell::new((0, 0)) };
        // The articles the kept fronts looked at.
        pub static FRONT_EXAMINED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
