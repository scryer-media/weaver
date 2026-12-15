// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A post whose first articles landed and whose other articles the servers
// refuse: what the feed's probe and health say as the refusals come in.

use super::*;

// Where the feed stands on one job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedStand {
    // Health in tenths of a percent, over the bytes booked lost.
    pub health: u32,
    // Rounds the probe has armed.
    pub rounds: u32,
    // The post was given up.
    pub dead: bool,
}

impl DispatchFixture {
    // Every file's first article landed: it leaves the queue, the root holds
    // it as arrived, and its bytes count as downloaded.
    pub fn land_first_articles(&mut self, id: JobId) {
        let state = self.0.jobs.get_mut(&id).unwrap();
        let firsts: Vec<(u32, u32, u64)> = state
            .spec
            .files
            .iter()
            .enumerate()
            .filter_map(|(index, file)| {
                file.segments
                    .iter()
                    .min_by_key(|segment| segment.ordinal)
                    .map(|segment| (index as u32, segment.ordinal, u64::from(segment.bytes)))
            })
            .collect();
        let active = state.articles.active_mut().unwrap();
        let taken = active.download_queue.extract_matching(|work| {
            firsts.iter().any(|(file, ordinal, _)| {
                work.segment_id.file_id.file_index == *file
                    && work.segment_id.segment_number == *ordinal
            })
        });
        assert_eq!(taken.len(), firsts.len(), "every first article was queued");
        state.downloaded_bytes += firsts.iter().map(|(_, _, bytes)| bytes).sum::<u64>();
        let graph = self.0.graph_jobs.get_mut(&id).expect("a graph job");
        graph.arrived_before(|volume, ordinal| {
            !firsts
                .iter()
                .any(|(file, first, _)| volume.0 == *file && ordinal == *first)
        });
    }

    pub fn feed_stand(&self, id: JobId) -> FeedStand {
        let total = self
            .0
            .jobs
            .get(&id)
            .map_or(0, |state| state.spec.total_bytes);
        let lost_bytes = self.0.missing_bytes(id);
        let probe = self
            .0
            .post_probes
            .states
            .get(&id)
            .copied()
            .unwrap_or_default();
        FeedStand {
            health: crate::pipeline::health_milli(total, lost_bytes),
            rounds: probe.rounds,
            dead: self.0.post_probes.dead.contains_key(&id),
        }
    }
}
