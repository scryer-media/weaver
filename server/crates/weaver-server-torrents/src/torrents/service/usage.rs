// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What each torrent moved, as the data-used-per-day ledger reads it: the
//! torrents as last published, and those that left since the last reading.

use super::live::Live;
use super::{TorrentService, locked};
use crate::jobs::JobId;
use crate::torrents::metrics::{LedgerTotals, Published, TorrentUsage};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use weaver_server_settings::settings::model::tracker_host;

// How many torrents that left are kept for the next reading. Past it, what
// one more moved since the last publish is not counted.
const DEPARTURES_MAX: usize = 16_384;

// Which reading the published torrents came from, where each sits in them,
// and the torrents that left the live ones. Grows with the torrents and the
// departures no reading has taken, and gives the latter's room back.
#[derive(Default)]
pub(super) struct Shelf {
    places: HashMap<JobId, usize>,
    // The stamp of the reading published last.
    stamp: u64,
    departures: HashMap<JobId, Departure>,
}

struct Departure {
    // Taken under the live lock as the torrent left: a reading with a newer
    // stamp does not hold it.
    stamp: u64,
    step: Step,
}

enum Step {
    // On its way out of its session, with its ledger as it left the live
    // torrents.
    Leaving(TorrentUsage),
    // Out of its session: its ledger moves no more.
    Left(TorrentUsage),
    // Its last ledger was read. Kept until the published torrents are of a
    // reading without it.
    Counted,
}

impl Shelf {
    // `torrents` of the reading `stamp` are published now. False, with
    // nothing changed, when a newer reading was published before it.
    pub(super) fn put(&mut self, stamp: u64, torrents: impl Iterator<Item = JobId>) -> bool {
        if stamp < self.stamp {
            return false;
        }
        self.stamp = stamp;
        self.places = torrents
            .enumerate()
            .map(|(place, job_id)| (job_id, place))
            .collect();
        self.departures.retain(|_, departure| {
            !(matches!(departure.step, Step::Counted) && departure.stamp < stamp)
        });
        self.give_back();
        true
    }

    // Where `job_id` sits in the published torrents, for figures read at
    // `stamp`: nowhere when it is not among them, or they are of a newer
    // reading.
    pub(super) fn place(&self, job_id: JobId, stamp: u64) -> Option<usize> {
        (stamp >= self.stamp)
            .then(|| self.places.get(&job_id).copied())
            .flatten()
    }

    // The torrent of `usage` left the live torrents at `stamp`.
    pub(super) fn leaving(&mut self, stamp: u64, usage: TorrentUsage) {
        if self.departures.len() < DEPARTURES_MAX {
            let job_id = usage.job_id;
            let step = Step::Leaving(usage);
            self.departures.insert(job_id, Departure { stamp, step });
        }
    }

    // `job_id`'s ledger ended at `totals`, or, where its way out was cut
    // short, as it was when it left the live torrents.
    pub(super) fn left(&mut self, job_id: JobId, totals: Option<LedgerTotals>) {
        let Some(departure) = self.departures.get_mut(&job_id) else {
            return;
        };
        if let Step::Leaving(usage) = &mut departure.step {
            usage.now = totals.unwrap_or(usage.now);
            if let Step::Leaving(usage) = std::mem::replace(&mut departure.step, Step::Counted) {
                departure.step = Step::Left(usage);
            }
        }
    }

    // The departures as a reading takes them: each that ended for the last
    // time, and with them every one the published torrents may still hold.
    fn take(&mut self) -> (Vec<TorrentUsage>, HashSet<JobId>) {
        let gone = self.departures.keys().copied().collect();
        let mut read = Vec::with_capacity(self.departures.len());
        let published = self.stamp;
        self.departures
            .retain(|_, departure| match &departure.step {
                Step::Leaving(usage) => {
                    read.push(usage.clone());
                    true
                }
                Step::Left(_) => {
                    if let Step::Left(usage) = std::mem::replace(&mut departure.step, Step::Counted)
                    {
                        read.push(usage);
                    }
                    departure.stamp >= published
                }
                Step::Counted => departure.stamp >= published,
            });
        self.give_back();
        (read, gone)
    }

    fn give_back(&mut self) {
        if self.departures.is_empty() {
            self.departures = HashMap::new();
        }
    }
}

impl TorrentService {
    /// Each torrent's ledger as last published, and that of each that left
    /// since the last call, given once more after its session let it go. One
    /// caller counts by this: what it takes, no other sees.
    pub fn take_usage(&self) -> Vec<TorrentUsage> {
        let (published, (mut read, gone)): (Arc<Published>, _) = {
            let mut shelf = locked(&self.inner.published_at);
            (Arc::clone(&self.inner.published.borrow()), shelf.take())
        };
        read.extend(
            published
                .torrents
                .iter()
                .filter(|torrent| !gone.contains(&torrent.job_id))
                .map(TorrentUsage::of),
        );
        read
    }

    // `torrent`'s ledger as it stands, and where it counts.
    pub(super) fn usage_of(&self, torrent: &Live) -> TorrentUsage {
        let mut hosts: Vec<String> = Vec::new();
        let mut kept: HashSet<String> = HashSet::new();
        for host in torrent
            .trackers
            .iter()
            .filter_map(|tracker| tracker_host(&tracker.url))
        {
            if kept.insert(host.clone()) {
                hosts.push(host);
            }
        }
        TorrentUsage {
            job_id: torrent.record.job_id,
            tracker_rule: torrent.rule(&self.rules()).map(|rule| rule.name.clone()),
            hosts,
            start: torrent.start,
            now: LedgerTotals::of(&torrent.counters),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOVED: LedgerTotals = LedgerTotals {
        downloaded_bytes: 300_000_000,
        uploaded_bytes: 6_000,
        seeding_seconds: 120,
    };

    fn leaves(job_id: u64) -> TorrentUsage {
        TorrentUsage {
            job_id: JobId(job_id),
            tracker_rule: None,
            hosts: Vec::new(),
            start: LedgerTotals::default(),
            now: LedgerTotals::default(),
        }
    }

    // The torrents that left wait for a reading up to a bound. One still on its
    // way out is read as it stands until it is out; one whose way out was cut
    // short ends as it left.
    #[test]
    fn departures_wait_for_a_reading_up_to_a_bound() {
        let mut shelf = Shelf::default();
        shelf.leaving(1, leaves(1));
        shelf.leaving(2, leaves(2));
        assert_eq!(shelf.take().0.len(), 2);
        shelf.left(JobId(1), Some(MOVED));
        shelf.left(JobId(2), None);
        // Its guard goes after its session let it go: its ledger stands.
        shelf.left(JobId(1), None);
        let (mut read, _) = shelf.take();
        read.sort_by_key(|usage| usage.job_id.0);
        assert_eq!(
            read.iter().map(|usage| usage.now).collect::<Vec<_>>(),
            [MOVED, LedgerTotals::default()]
        );
        let (read, gone) = shelf.take();
        assert!(read.is_empty());
        // Hidden until a reading without them is published.
        assert_eq!(gone.len(), 2);
        assert!(shelf.put(3, std::iter::empty()));
        assert!(shelf.take().1.is_empty());

        for job_id in 0..=DEPARTURES_MAX as u64 {
            shelf.leaving(4 + job_id, leaves(job_id));
            shelf.left(JobId(job_id), None);
        }
        assert_eq!(shelf.take().0.len(), DEPARTURES_MAX);
    }
}
