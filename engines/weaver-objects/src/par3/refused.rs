// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The blocks refusals lose, counted from the refused ranges: each range is
// mapped to the whole blocks it touches, and a lost block's fingerprint is
// looked for among the bound files' blocks nothing refused touches.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use par3_rs::{Fingerprint, Par3Set};
use weaver_graph::{ByteRange, MemberId};

use super::{Par3, cohorts, most_in_a_cohort, whole_blocks};

// The whole blocks of one set's files, read once per sets: where each file
// at a path maps whole blocks, and where each fingerprint is mapped.
struct SetBlocks {
    cohorts: u64,
    // Each file's whole blocks, in file order, each with its input block
    // index.
    files: Vec<(String, Vec<(ByteRange, u64)>)>,
    // The files at each path.
    by_path: BTreeMap<String, Vec<usize>>,
    // Each fingerprint, with every whole block that carries it: its file
    // and its range there.
    prints: BTreeMap<Fingerprint, Vec<(usize, ByteRange)>>,
    // The fingerprint of each block index the set checks.
    print_of: BTreeMap<u64, Fingerprint>,
}

impl SetBlocks {
    fn of(set: &Par3Set) -> Option<Self> {
        let size = set.block_size();
        if size == 0 {
            return None;
        }
        let mut blocks = Self {
            cohorts: cohorts(set),
            files: Vec::new(),
            by_path: BTreeMap::new(),
            prints: BTreeMap::new(),
            print_of: BTreeMap::new(),
        };
        for file in set.files() {
            let at = blocks.files.len();
            let whole: Vec<(ByteRange, u64)> = whole_blocks(file, size).collect();
            for &(range, index) in &whole {
                if let Some(sum) = set.block_checksum(index) {
                    blocks.print_of.insert(index, sum.fingerprint);
                    blocks
                        .prints
                        .entry(sum.fingerprint)
                        .or_default()
                        .push((at, range));
                }
            }
            blocks
                .by_path
                .entry(file.path().to_owned())
                .or_default()
                .push(at);
            blocks.files.push((file.path().to_owned(), whole));
        }
        Some(blocks)
    }
}

// The blocks of every set, for the sets they were read from.
#[derive(Default)]
pub(super) struct Refusing {
    sets: Option<Arc<Vec<Par3Set>>>,
    blocks: Vec<SetBlocks>,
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
            refusing.blocks = sets.iter().filter_map(SetBlocks::of).collect();
            refusing.sets = Some(Arc::clone(sets));
        }
        let refused = joined(&self.shown.refusals);
        let mut blocks = 0u64;
        let mut rows = 0u64;
        for set in &refusing.blocks {
            // Whether a whole block at `range` of the file at `at` is held:
            // its file is bound, and nothing refused touches it there.
            let held = |at: usize, range: ByteRange| {
                let path = &set.files[at].0;
                self.bound.get(path).is_some_and(|member| {
                    refused
                        .get(member)
                        .is_none_or(|ranges| !touches(ranges, range))
                })
            };
            let mut lost: BTreeSet<u64> = BTreeSet::new();
            let mut kept: BTreeMap<Fingerprint, bool> = BTreeMap::new();
            for (member, ranges) in &refused {
                for path in self.bound_by.get(member).into_iter().flatten() {
                    for &at in set.by_path.get(path).into_iter().flatten() {
                        let whole = &set.files[at].1;
                        for range in ranges {
                            let first =
                                whole.partition_point(|(block, _)| block.end <= range.start);
                            for &(_, index) in whole[first..]
                                .iter()
                                .take_while(|(block, _)| block.start < range.end)
                            {
                                let Some(sum) = set.print_of.get(&index) else {
                                    lost.insert(index);
                                    continue;
                                };
                                let found = *kept.entry(*sum).or_insert_with(|| {
                                    set.prints.get(sum).is_some_and(|places| {
                                        places.iter().any(|&(at, range)| held(at, range))
                                    })
                                });
                                if !found {
                                    lost.insert(index);
                                }
                            }
                        }
                    }
                }
            }
            blocks += lost.len() as u64;
            rows += most_in_a_cohort(lost.iter().copied(), set.cohorts);
        }
        self.refused_blocks = blocks;
        self.refused_rows = rows;
    }
}
