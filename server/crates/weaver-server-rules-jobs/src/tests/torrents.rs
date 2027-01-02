// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use weaver_rules::job::JobFact;
use weaver_rules::{Observation, Scalar};
use weaver_server_jobs::jobs::JobId;
use weaver_server_rules::{Changed, FactMask, JobSource};
use weaver_server_torrents::torrents::service::TorrentView;
use weaver_server_torrents::torrents::service::snapshot::Snapshot;

use super::{Rig, assert_fact, gone, ids, only, rig};
use crate::{TorrentSource, rule_id};

// A torrent's view, as the service itself makes it.
async fn view(rig: &Rig) -> TorrentView {
    let id = rig.add("a torrent").await;
    rig.torrents.snapshot().row(id).unwrap().view.clone()
}

fn put(snapshot: &Snapshot, like: &TorrentView, id: u64, uploaded: u64) {
    let view = TorrentView {
        job_id: JobId(id),
        uploaded_bytes: uploaded,
        ..like.clone()
    };
    snapshot.put_one(JobId(id), Some(&view), snapshot.stamp());
}

fn take(snapshot: &Snapshot, id: u64) {
    snapshot.put_one(JobId(id), None, snapshot.stamp());
}

// Every job the source has to give, `limit` at a time, with what it says
// is gone.
fn drain(source: &TorrentSource, mut revision: u64, limit: usize) -> (u64, Vec<u64>, Vec<u64>) {
    let (mut jobs, mut removed) = (Vec::new(), Vec::new());
    loop {
        let changed = source.changed_since(revision, FactMask::ALL, limit);
        assert!(changed.jobs.len() <= limit);
        jobs.extend(ids(&changed.jobs));
        removed.extend(gone(&changed));
        revision = changed.revision;
        if !changed.more {
            return (revision, jobs, removed);
        }
    }
}

#[tokio::test]
async fn torrents_are_given_a_few_at_a_time_and_then_only_when_they_move() {
    let rig = rig().await;
    let like = view(&rig).await;
    let snapshot = rig.torrents.snapshot();
    let source = TorrentSource::new(rig.torrents.clone());
    assert!(source.ready());
    let first = like.job_id.0;
    let all: BTreeSet<u64> = (first..first + 5).collect();
    for id in &all {
        put(snapshot, &like, *id, 0);
    }
    assert_eq!(source.len(), 5);

    let changed: Changed = source.changed_since(0, FactMask::ALL, 2);
    assert_eq!((changed.jobs.len(), changed.more), (2, true));
    let (revision, rest, removed) = drain(&source, changed.revision, 2);
    let mut given = ids(&changed.jobs);
    given.extend(rest);
    assert_eq!(given.len(), 5);
    assert_eq!(given.iter().copied().collect::<BTreeSet<_>>(), all);
    assert!(removed.is_empty());
    assert_eq!(drain(&source, revision, 2), (revision, vec![], vec![]));

    // Moved twice before it is asked for, it is given once, as it stands.
    put(snapshot, &like, first, 1);
    put(snapshot, &like, first, 2);
    let changed = source.changed_since(revision, only(JobFact::UploadedBytes), 2);
    assert_eq!(ids(&changed.jobs), [first]);
    let latest = Observation::Known(Scalar::Uint(2));
    assert_fact(&changed.jobs[0], JobFact::UploadedBytes, latest);

    // From the start, every torrent is given again.
    let (_, given, _) = drain(&source, 0, 2);
    assert_eq!(given.into_iter().collect::<BTreeSet<_>>(), all);
}

#[tokio::test]
async fn one_that_moves_all_the_time_keeps_no_other_waiting() {
    let rig = rig().await;
    let like = view(&rig).await;
    let snapshot = rig.torrents.snapshot();
    let first = like.job_id.0;
    let source = TorrentSource::new(rig.torrents.clone());
    let mut revision = 0;
    let mut given = BTreeSet::new();
    for id in first..first + 4 {
        put(snapshot, &like, id, 0);
    }
    for round in 1..=4 {
        put(snapshot, &like, first, round);
        let changed = source.changed_since(revision, FactMask::EMPTY, 1);
        revision = changed.revision;
        given.extend(ids(&changed.jobs));
    }
    assert_eq!(given.len(), 4);
}

#[tokio::test]
async fn a_torrent_removed_is_said_once() {
    let rig = rig().await;
    let like = view(&rig).await;
    let snapshot = rig.torrents.snapshot();
    let first = like.job_id.0;
    put(snapshot, &like, first + 1, 0);
    put(snapshot, &like, first + 2, 0);
    let source = TorrentSource::new(rig.torrents.clone());
    let (revision, ..) = drain(&source, 0, 10);

    // One that moved and left before it was asked for, one that was idle,
    // and one that left and came back.
    put(snapshot, &like, first, 9);
    take(snapshot, first);
    take(snapshot, first + 1);
    take(snapshot, first + 2);
    put(snapshot, &like, first + 2, 9);
    let (revision, given, mut removed) = drain(&source, revision, 10);
    removed.sort_unstable();
    assert_eq!(given, [first + 2]);
    assert_eq!(removed, [first, first + 1]);
    assert_eq!(drain(&source, revision, 10), (revision, vec![], vec![]));
    assert!(
        source
            .facts_of(&[rule_id(JobId(first))], FactMask::EMPTY)
            .is_empty()
    );
}

// Past the removals the rows keep, a torrent held to be given is looked up.
#[tokio::test]
async fn removals_too_long_ago_to_be_told_are_looked_up() {
    let rig = rig().await;
    let like = view(&rig).await;
    let snapshot = rig.torrents.snapshot();
    let first = like.job_id.0;
    put(snapshot, &like, first + 1, 0);
    put(snapshot, &like, first + 2, 0);
    let source = TorrentSource::new(rig.torrents.clone());
    // The other two stay to be given.
    let changed = source.changed_since(0, FactMask::EMPTY, 1);
    let held: Vec<u64> = (first..first + 3)
        .filter(|id| !ids(&changed.jobs).contains(id))
        .collect();
    take(snapshot, held[0]);
    // More come and go than the rows keep a note of.
    let mut passing = first + 10;
    while snapshot.since(changed.revision).removed.is_some() {
        put(snapshot, &like, passing, 0);
        take(snapshot, passing);
        passing += 1;
    }
    let (_, given, removed) = drain(&source, changed.revision, 10);
    assert_eq!(given, [held[1]]);
    assert_eq!(removed, [held[0]]);
}

// Past the removals the rows keep, a torrent already given is looked up too,
// and told gone once.
#[tokio::test]
async fn a_given_torrent_gone_too_long_ago_to_be_told_is_told_gone() {
    let rig = rig().await;
    let like = view(&rig).await;
    let snapshot = rig.torrents.snapshot();
    let first = like.job_id.0;
    put(snapshot, &like, first + 1, 0);
    let source = TorrentSource::new(rig.torrents.clone());
    let (revision, given, removed) = drain(&source, 0, 10);
    assert_eq!((given, removed), (vec![first, first + 1], vec![]));
    take(snapshot, first);
    let mut passing = first + 10;
    let pass = |passing: &mut u64, since: u64| {
        while snapshot.since(since).removed.is_some() {
            put(snapshot, &like, *passing, 0);
            take(snapshot, *passing);
            *passing += 1;
        }
    };
    pass(&mut passing, revision);
    let (revision, given, removed) = drain(&source, revision, 10);
    assert_eq!((given, removed), (vec![], vec![first]));
    pass(&mut passing, revision);
    let (_, given, removed) = drain(&source, revision, 10);
    assert_eq!((given, removed), (vec![], vec![]));
}

// Of an address with a key in it, the host alone is given.
#[tokio::test]
async fn a_torrent_gives_the_hosts_and_states_of_its_trackers_alone() {
    let rig = rig().await;
    let id = rig.add("a torrent").await;
    let row = rig.torrents.snapshot().row(id).unwrap();
    assert_eq!(*row.trackers.hosts, ["tracker.test".into()]);
    let source = TorrentSource::new(rig.torrents.clone());
    let changed = source.changed_since(0, FactMask::ALL, 10);
    assert_eq!(changed.jobs.len(), 1);
    // Not printed on failure, as it would be the address itself.
    let printed = format!("{:?}", changed.jobs[0]);
    assert!(
        !printed.contains("SECRETKEY"),
        "a tracker's address got out"
    );

    let list = |text: &str| Observation::Known(Scalar::TextList([text.into()].into()));
    for (name, value) in [
        (JobFact::TrackerHosts, list("tracker.test")),
        // None has answered, which is a state of its own.
        (JobFact::TrackerStatuses, list("not_contacted")),
    ] {
        let jobs = source.facts_of(&[rule_id(id)], only(name));
        assert_fact(&jobs[0], name, value);
    }
}
