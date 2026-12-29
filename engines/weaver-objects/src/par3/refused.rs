// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The blocks refusals lose, counted from the refused ranges: each range is
// mapped to the whole blocks it touches by arithmetic, and a lost block's fingerprint is
// looked for among the bound files' blocks nothing refused touches.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use par3_rs::{ChunkDescription, Fingerprint, Par3Set};
use weaver_graph::{ByteRange, MemberId};

use super::{Par3, cohorts};

// Whole blocks a chunk maps one after another: from `start` of its file, and
// from input block `first`. As small for a chunk of a terabyte as for one of
// a block.
struct Run {
    file: usize,
    start: u64,
    first: u64,
    count: u64,
}

impl Run {
    // One past the last input block it maps.
    fn end(&self) -> u64 {
        self.first + self.count
    }

    // Where in the file it maps, of blocks of `size`.
    fn range(&self, size: u64) -> ByteRange {
        ByteRange::at(self.start, self.count * size)
    }
}

// One set's whole blocks, read once per sets, held as its packets state
// them: a run for each chunk and an entry for each checksum, and nothing for
// a block that is only described. Which blocks a range touches, and where a
// block lies, come by arithmetic.
pub(super) struct SetBlocks {
    size: u64,
    cohorts: u64,
    // Every file's runs, files in the set's order and each one's in the
    // file's order, and which of them are each file's.
    runs: Vec<Run>,
    files: Vec<Range<usize>>,
    // The runs by the first block they map, each with the furthest block
    // any up to it maps, one past.
    by_block: Vec<(usize, u64)>,
    // Each checked block with its fingerprint, by block and by fingerprint.
    sums: Vec<(u64, Fingerprint)>,
    prints: Vec<(Fingerprint, u64)>,
}

// The blocks of one set that are lost, and the most of them one of its
// cohorts holds.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Lost {
    pub(super) blocks: u64,
    pub(super) rows: u64,
}

impl SetBlocks {
    // `None` for a set of no block size, or of a file whose blocks run past
    // every offset or index: such a description is refused when the set is
    // read, so none that was read is.
    pub(super) fn of(set: &Par3Set) -> Option<Self> {
        let size = set.block_size();
        if size == 0 {
            return None;
        }
        let mut runs: Vec<Run> = Vec::new();
        let mut files = Vec::with_capacity(set.files().len());
        for (file, described) in set.files().iter().enumerate() {
            let from = runs.len();
            let mut start = 0u64;
            for chunk in described.chunks() {
                let end = start.checked_add(chunk.length())?;
                if let ChunkDescription::Protected {
                    length,
                    first_block_index: Some(first),
                    ..
                } = chunk
                    && *length >= size
                {
                    let count = length / size;
                    first.checked_add(count)?;
                    runs.push(Run {
                        file,
                        start,
                        first: *first,
                        count,
                    });
                }
                start = end;
            }
            files.push(from..runs.len());
        }
        let mut order: Vec<usize> = (0..runs.len()).collect();
        order.sort_by_key(|&at| runs[at].first);
        let mut reach = 0;
        let by_block = order
            .into_iter()
            .map(|at| {
                reach = runs[at].end().max(reach);
                (at, reach)
            })
            .collect();
        let sums: Vec<(u64, Fingerprint)> = set
            .block_checksums()
            .iter()
            .map(|(index, sum)| (index, sum.fingerprint))
            .collect();
        let mut prints: Vec<(Fingerprint, u64)> =
            sums.iter().map(|&(index, sum)| (sum, index)).collect();
        prints.sort_unstable();
        Some(Self {
            size,
            cohorts: cohorts(set),
            runs,
            files,
            by_block,
            sums,
            prints,
        })
    }

    // The whole blocks of a file a range of it touches, as spans of block
    // indices.
    fn touched(&self, file: usize, range: ByteRange) -> impl Iterator<Item = Range<u64>> {
        let runs = self
            .files
            .get(file)
            .and_then(|at| self.runs.get(at.clone()))
            .unwrap_or(&[]);
        let first = runs.partition_point(|run| run.range(self.size).end <= range.start);
        runs[first..].iter().map_while(move |run| {
            let part = run.range(self.size).intersect(range)?;
            let from = (part.start - run.start) / self.size;
            let last = (part.end - 1 - run.start) / self.size;
            Some(run.first + from..run.first + last + 1)
        })
    }

    // Everywhere a block is mapped whole: the file and the range there.
    fn places(&self, block: u64) -> impl Iterator<Item = (usize, ByteRange)> {
        let from = self
            .by_block
            .partition_point(|&(at, _)| self.runs[at].first <= block);
        self.by_block[..from]
            .iter()
            .rev()
            .take_while(move |(_, reach)| *reach > block)
            .map(|&(at, _)| &self.runs[at])
            .filter(move |run| run.end() > block)
            .map(move |run| {
                let at = run.start + (block - run.first) * self.size;
                (run.file, ByteRange::at(at, self.size))
            })
    }

    // What the ranges touched of its files lose: each whole block they
    // touch, once, but one whose fingerprint a whole block `held` says is
    // there carries.
    pub(super) fn lost(
        &self,
        touched: impl Iterator<Item = (usize, ByteRange)>,
        held: impl Fn(usize, ByteRange) -> bool,
    ) -> Lost {
        let mut spans: Vec<Range<u64>> = touched
            .flat_map(|(file, range)| self.touched(file, range))
            .collect();
        let spans = {
            spans.sort_unstable_by_key(|span| span.start);
            let mut joined: Vec<Range<u64>> = Vec::new();
            for span in spans {
                match joined.last_mut() {
                    Some(last) if span.start <= last.end => last.end = last.end.max(span.end),
                    _ => joined.push(span),
                }
            }
            joined
        };
        let mut kept: BTreeMap<Fingerprint, bool> = BTreeMap::new();
        let mut lost: Vec<Range<u64>> = Vec::new();
        for span in spans {
            let mut from = span.start;
            let first = self.sums.partition_point(|(block, _)| *block < span.start);
            for (block, sum) in self.sums[first..]
                .iter()
                .take_while(|(block, _)| *block < span.end)
            {
                let found = *kept.entry(*sum).or_insert_with(|| {
                    let first = self.prints.partition_point(|(print, _)| print < sum);
                    self.prints[first..]
                        .iter()
                        .take_while(|(print, _)| print == sum)
                        .any(|(_, block)| self.places(*block).any(|(at, range)| held(at, range)))
                });
                if found {
                    lost.push(from..*block);
                    from = block + 1;
                }
            }
            lost.push(from..span.end);
        }
        lost.retain(|span| !span.is_empty());
        Lost {
            blocks: lost.iter().map(|span| span.end - span.start).sum(),
            rows: most_in_a_cohort(&lost, self.cohorts),
        }
    }

    // The bytes allocated for it.
    #[cfg(test)]
    pub(super) fn allocated(&self) -> usize {
        self.runs.capacity() * size_of::<Run>()
            + self.files.capacity() * size_of::<Range<usize>>()
            + self.by_block.capacity() * size_of::<(usize, u64)>()
            + self.sums.capacity() * size_of::<(u64, Fingerprint)>()
            + self.prints.capacity() * size_of::<(Fingerprint, u64)>()
    }
}

// How many blocks of these spans, none sharing one, the fullest of
// `cohorts` cohorts holds, a block of index `i` being in cohort `i` round
// them. A span brings one to every cohort for each time it goes round, and
// one more to each it still passes.
fn most_in_a_cohort(spans: &[Range<u64>], cohorts: u64) -> u64 {
    let cohorts = cohorts.max(1);
    let mut round = 0u64;
    // Where the cohorts passed once more start, and stop.
    let mut turns: Vec<(u64, i8)> = Vec::new();
    for span in spans {
        let blocks = span.end - span.start;
        round += blocks / cohorts;
        let more = blocks % cohorts;
        if more == 0 {
            continue;
        }
        let from = span.start % cohorts;
        turns.push((from, 1));
        match more.checked_sub(cohorts - from) {
            // Through the last cohort.
            Some(0) => {}
            // Past the last cohort and on from the first.
            Some(over) => turns.extend([(0, 1), (over, -1)]),
            None => turns.push((from + more, -1)),
        }
    }
    // At one cohort those that stop come before those that start.
    turns.sort_unstable();
    let mut passing = 0u64;
    let mut most = 0;
    for (_, turn) in turns {
        passing = passing.saturating_add_signed(i64::from(turn));
        most = passing.max(most);
    }
    round + most
}

// The blocks of every set, for the sets they were read from.
#[derive(Default)]
pub(super) struct Refusing {
    sets: Option<Arc<Vec<Par3Set>>>,
    pub(super) blocks: Vec<Option<SetBlocks>>,
}

// Each refused member's refused ranges, sorted and joined, the empty left
// out.
fn joined(refusals: &BTreeMap<MemberId, Vec<ByteRange>>) -> BTreeMap<MemberId, Vec<ByteRange>> {
    refusals
        .iter()
        .map(|(member, ranges)| {
            let mut ranges: Vec<ByteRange> = ranges
                .iter()
                .copied()
                .filter(|range| range.start < range.end)
                .collect();
            ranges.sort_by_key(|range| range.start);
            let mut out: Vec<ByteRange> = Vec::with_capacity(ranges.len());
            for range in ranges {
                match out.last_mut() {
                    Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
                    _ => out.push(range),
                }
            }
            (*member, out)
        })
        .collect()
}

// Whether any of `ranges`, sorted and joined, shares a byte with `block`.
fn touches(ranges: &[ByteRange], block: ByteRange) -> bool {
    let at = ranges.partition_point(|range| range.end <= block.start);
    ranges.get(at).is_some_and(|range| range.start < block.end)
}

// The files a set describes at a path, which it lists in path order.
fn files_at(set: &Par3Set, path: &str) -> Range<usize> {
    let files = set.files();
    let first = files.partition_point(|file| file.path() < path);
    let end = files.partition_point(|file| file.path() <= path);
    first..end
}

impl Par3 {
    // The input blocks whose whole-block extents in the bound files a
    // refused range touches, each once. A file's last, partial block may be
    // packed with another file's, so it is left out: the count never runs
    // ahead of the blocks really lost. Nor is a block whose fingerprint a
    // whole block of a bound file nothing refused carries: equal
    // fingerprints are equal bytes, and the rebuild copies them.
    // Counted by cohort as well: a block of index `i` is in cohort `i` round
    // the set's cohorts, and only recovery of its own cohort rebuilds it.
    // Only the refused ranges are walked, each to the blocks it touches.
    pub(super) fn count_refused(&mut self, sets: &Arc<Vec<Par3Set>>) {
        self.cohorts = sets.iter().map(cohorts).max().unwrap_or(1);
        self.binding.recount = false;
        if self.shown.refusals.is_empty() {
            self.refused_blocks = 0;
            self.refused_rows = 0;
            return;
        }
        let refusing = &mut self.refusing;
        if !refusing
            .sets
            .as_ref()
            .is_some_and(|read| Arc::ptr_eq(read, sets))
        {
            refusing.blocks = sets.iter().map(SetBlocks::of).collect();
            refusing.sets = Some(Arc::clone(sets));
        }
        let refused = joined(&self.shown.refusals);
        let mut blocks = 0u64;
        let mut rows = 0u64;
        for (set, whole) in sets.iter().zip(&refusing.blocks) {
            let Some(whole) = whole else {
                continue;
            };
            // Whether a whole block at `range` of the file at `at` is held:
            // its file is bound, and nothing refused touches it there.
            let held = |at: usize, range: ByteRange| {
                set.files()
                    .get(at)
                    .and_then(|file| self.bound.get(file.path()))
                    .is_some_and(|member| {
                        refused
                            .get(member)
                            .is_none_or(|ranges| !touches(ranges, range))
                    })
            };
            let touched = refused.iter().flat_map(|(member, ranges)| {
                self.bound_by
                    .get(member)
                    .into_iter()
                    .flatten()
                    .flat_map(|path| files_at(set, path))
                    .flat_map(|at| ranges.iter().map(move |range| (at, *range)))
            });
            let lost = whole.lost(touched, held);
            blocks += lost.blocks;
            rows += lost.rows;
        }
        self.refused_blocks = blocks;
        self.refused_rows = rows;
    }
}
