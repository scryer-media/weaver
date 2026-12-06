// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a checkpoint says of the kept envelopes, and the shelves a restore
// puts back from it. The bytes stay in their files; only which ranges of
// them are there is written down, so a restore reopens the files as they
// are instead of starting them over.

use weaver_graph::{Coverage, NodeId, Run};
use weaver_server_disk::operations::disk::volume::LoopSite;

use super::{Envelopes, Kept, envelope_name};
use crate::pipeline::graph::leaf::{Leaf, LeafError};

// One kept envelope: its node, its number, the runs of it that are on disk,
// its length once its member closed, and whether nothing more will come.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptRecord {
    pub node: NodeId,
    pub envelope: u32,
    pub runs: Vec<Run>,
    pub closed: Option<u64>,
    pub settled: bool,
    // The file it sits in, when not the one its node and number name.
    pub file: Option<String>,
}

impl Envelopes {
    // The node's kept envelopes, in envelope order.
    pub fn records(&self, node: NodeId) -> Vec<KeptRecord> {
        let Some(shelf) = self.shelves.get(&node) else {
            return Vec::new();
        };
        let state = shelf.lock();
        state
            .kept
            .iter()
            .map(|(envelope, kept)| KeptRecord {
                node,
                envelope: *envelope,
                runs: kept.coverage.runs().copied().collect(),
                closed: kept.closed,
                settled: kept.settled,
                file: Some(kept.leaf.name())
                    .filter(|name| *name != envelope_name(node, *envelope))
                    .map(str::to_owned),
            })
            .collect()
    }

    // The generation of the kept envelopes: a change to what a checkpoint
    // says of a node's marks it under a later one.
    pub(crate) fn generation(&self) -> u64 {
        self.marks.at()
    }

    // The nodes whose kept envelopes changed since generation `at`.
    pub(crate) fn changed_since(&self, at: u64) -> impl Iterator<Item = NodeId> + '_ {
        self.marks.since(at)
    }

    // An envelope as a checkpoint described it, over the file it left.
    pub fn restore(&mut self, record: &KeptRecord) -> Result<(), LeafError> {
        let shelf = self.shelf(record.node);
        self.marks.mark(record.node);
        let name = record
            .file
            .clone()
            .unwrap_or_else(|| envelope_name(record.node, record.envelope));
        let leaf = Leaf::found(&shelf.dir, &name)?.through(shelf.to.as_ref());
        // The checkpoint owns this path, but its file may have been lost
        // or shortened since. Missing bytes must wait for refetch before
        // a run starts: stale coverage would let it fail on an absent
        // file, then never restart when fresh bytes replace that coverage.
        let length = match leaf.len(LoopSite::Durable) {
            Ok(length) => length,
            Err(LeafError::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        let mut coverage = Coverage::new();
        for run in &record.runs {
            if let Some(range) = run.range.intersect(weaver_graph::ByteRange::new(0, length)) {
                coverage.write(range, run.provenance);
            }
        }
        shelf.update(|state| {
            state.kept.insert(
                record.envelope,
                Kept {
                    leaf,
                    coverage,
                    closed: record.closed,
                    // The declared length is fed again before a run starts.
                    sized: None,
                    // No run has read past a restored volume yet, and the
                    // first to read one starts from its recorded length.
                    closed_at: record.closed,
                    settled: record.settled,
                    // Whether its place is open is fed again too, from the
                    // object, which keeps the tails it awaits.
                    open: false,
                    reached: 0,
                    lost_at: None,
                    length_read: None,
                },
            );
        });
        Ok(())
    }
}
