// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The torrents the rules service judges, read from the rows a list shows. Of
// its trackers a row gives their hosts alone, so no address leaves here.

use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::watch;
use weaver_server_jobs::jobs::JobId;
use weaver_server_rules::{Changed, FactMask, JobFacts, JobSource};
use weaver_server_rules_store::JobId as RuleJobId;
use weaver_server_torrents::torrents::service::TorrentService;
use weaver_server_torrents::torrents::service::snapshot::Snapshot;

use crate::facts::{Picked, TORRENT};
use crate::{queue_ids, rule_id};

/// Every torrent, for one reader.
pub struct TorrentSource {
    torrents: TorrentService,
    reader: Mutex<Reader>,
}

// What the reader has still to be given.
#[derive(Default)]
struct Reader {
    // The revision the rows were last read at.
    seen: u64,
    // Moved since each was last given.
    pending: BTreeSet<JobId>,
    // Given, and not told gone since: one id for each torrent the reader
    // knows of.
    given: BTreeSet<JobId>,
    // The last one given, so that ids given often keep no other waiting.
    after: Option<JobId>,
}

impl TorrentSource {
    pub fn new(torrents: TorrentService) -> Self {
        Self {
            torrents,
            reader: Mutex::new(Reader::default()),
        }
    }

    fn reader(&self) -> MutexGuard<'_, Reader> {
        self.reader.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn read(&self, ids: &[JobId], wanted: FactMask) -> Vec<JobFacts> {
        let picked: Picked<_> = TORRENT.pick(wanted);
        let now_ms = self.torrents.now_ms();
        self.torrents
            .snapshot()
            .rows_of(ids)
            .iter()
            .map(|row| picked.facts(row.view.job_id, row.as_ref(), now_ms))
            .collect()
    }
}

// Those of `ids` with no row.
fn without_row(snapshot: &Snapshot, ids: impl Iterator<Item = JobId>) -> Vec<JobId> {
    let mut left: BTreeSet<JobId> = ids.collect();
    if left.is_empty() {
        return Vec::new();
    }
    for row in snapshot.rows_of(&left) {
        left.remove(&row.view.job_id);
    }
    left.into_iter().collect()
}

impl Reader {
    // Takes in what moved since the rows were last read, and gives the
    // torrents gone.
    fn fold(&mut self, snapshot: &Snapshot) -> Vec<JobId> {
        let since = snapshot.since(self.seen);
        self.seen = since.revision;
        self.pending
            .extend(since.moved.iter().map(|row| row.view.job_id));
        let gone = match since.removed {
            // One that came back since is not gone.
            Some(removed) => without_row(snapshot, removed.into_iter().map(|(id, _)| id)),
            // Too long ago to be told: what is held and what was given are
            // looked up.
            None => without_row(snapshot, self.pending.union(&self.given).copied()),
        };
        for id in &gone {
            self.pending.remove(id);
            self.given.remove(id);
        }
        gone
    }

    // Takes out at most `limit`, going on after the last one given.
    fn next(&mut self, limit: usize) -> Vec<JobId> {
        let after = self.after.unwrap_or(JobId(0));
        let ids: Vec<JobId> = self
            .pending
            .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
            .chain(self.pending.range(..=after))
            .take(limit)
            .copied()
            .collect();
        for id in &ids {
            self.pending.remove(id);
        }
        if let Some(last) = ids.last() {
            self.after = Some(*last);
        }
        ids
    }
}

impl JobSource for TorrentSource {
    fn subscribe(&self) -> watch::Receiver<u64> {
        self.torrents.snapshot().subscribe()
    }

    fn ready(&self) -> bool {
        self.torrents.snapshot().ready()
    }

    fn len(&self) -> usize {
        self.torrents.snapshot().len()
    }

    fn changed_since(&self, revision: u64, wanted: FactMask, limit: usize) -> Changed {
        let mut reader = self.reader();
        // Asked from the start, or from a point it was not left at.
        if revision == 0 || revision != reader.seen {
            *reader = Reader::default();
        }
        let mut gone = reader.fold(self.torrents.snapshot());
        let mut left: BTreeSet<JobId> = reader.next(limit).into_iter().collect();
        let ids: Vec<JobId> = left.iter().copied().collect();
        let jobs = self.read(&ids, wanted);
        for facts in &jobs {
            left.remove(&JobId(facts.id.0));
        }
        // Gone between the two looks at the rows.
        gone.extend(left);
        reader
            .given
            .extend(jobs.iter().map(|facts| JobId(facts.id.0)));
        for id in &gone {
            reader.given.remove(id);
        }
        Changed {
            revision: reader.seen,
            jobs,
            removed: gone.into_iter().map(rule_id).collect(),
            more: !reader.pending.is_empty(),
        }
    }

    fn facts_of(&self, ids: &[RuleJobId], wanted: FactMask) -> Vec<JobFacts> {
        self.read(&queue_ids(ids), wanted)
    }
}
