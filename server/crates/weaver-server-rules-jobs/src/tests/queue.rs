// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::advance;
use weaver_rules::job::{JobFact, JobField};
use weaver_rules::{Observation, Scalar};
use weaver_server_composition::Database;
use weaver_server_disk::store::Location;
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::control::{RestartRead, RestoreJobRequest, StoredRuntimeValues};
use weaver_server_jobs::jobs::model::{
    ActiveStatus, JobSpec, JobStatus, Protocol, StoredState, StoredStatus,
};
use weaver_server_jobs::jobs::record::RecoveredJob;
use weaver_server_pipeline::{SchedulerHandle, SharedPipelineState};
use weaver_server_rules::{FactMask, JobFacts, JobSource};
use weaver_server_settings::tags::TagsQueries;

use super::{NOT_READ, assert_fact, gone, ids, info, known_to_tags, only, only_field, queue_of};
use crate::queue::LAP_EVERY;
use crate::{QueueSource, rule_id};

const MOMENT: Duration = Duration::from_millis(1);

// A source over `state`, once its tags are read.
async fn source(state: &SharedPipelineState, db: &Database) -> QueueSource {
    let source = QueueSource::new(state.clone(), db.clone());
    // The ringer has not run yet, so the tags are not read.
    assert!(!source.ready());
    source.subscribe().changed().await.unwrap();
    assert!(source.ready());
    source
}

// Whether the bell rang since this was last asked, once every task that has
// something to do has done it.
async fn rang(bell: &mut watch::Receiver<u64>) -> bool {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let rang = bell.has_changed().unwrap();
    bell.mark_unchanged();
    rang
}

#[tokio::test(start_paused = true)]
async fn a_lap_gives_every_job_a_few_at_a_time() {
    let state = queue_of(1..=5);
    let mut torrent = info(9);
    torrent.protocol = Protocol::Torrent;
    state.publish_class_jobs(Protocol::Torrent, vec![torrent]);
    let db = Database::open_in_memory().unwrap();
    let source = source(&state, &db).await;
    assert_eq!(source.len(), 5);

    let mut revision = 0;
    let mut laps = Vec::new();
    loop {
        let changed = source.changed_since(revision, FactMask::ALL, 2);
        assert!(changed.removed.is_empty());
        laps.push(ids(&changed.jobs));
        revision = changed.revision;
        if !changed.more {
            break;
        }
    }
    // Never the torrent.
    assert_eq!(laps, [vec![1, 2], vec![3, 4], vec![5]]);
    let torrent = [rule_id(JobId(9))];
    assert!(source.facts_of(&torrent, FactMask::EMPTY).is_empty());

    // Nothing moved, so no lap begins.
    let changed = source.changed_since(revision, FactMask::ALL, 2);
    assert_eq!(changed.revision, revision);
    assert!(changed.jobs.is_empty() && !changed.more);

    // One began again from the start does.
    let changed = source.changed_since(0, FactMask::ALL, 9);
    assert_eq!(ids(&changed.jobs), [1, 2, 3, 4, 5]);
    assert_ne!(changed.revision, 0);
}

#[tokio::test(start_paused = true)]
async fn a_job_gone_is_said_when_the_next_lap_begins() {
    let state = queue_of(1..=3);
    let db = Database::open_in_memory().unwrap();
    let source = source(&state, &db).await;
    let mut bell = source.subscribe();
    let first = source.changed_since(0, FactMask::EMPTY, 2);

    // It goes in the middle of a lap, before its turn.
    state.publish_jobs(vec![info(1), info(2)]);
    let rest = source.changed_since(first.revision, FactMask::EMPTY, 2);
    assert!(rest.jobs.is_empty() && rest.removed.is_empty() && !rest.more);
    advance(LAP_EVERY).await;
    assert!(rang(&mut bell).await);
    let next = source.changed_since(rest.revision, FactMask::EMPTY, 2);
    assert_eq!(gone(&next), [3]);
    assert_eq!(ids(&next.jobs), [1, 2]);
    assert!(!next.more);
}

#[tokio::test(start_paused = true)]
async fn a_change_of_the_queue_or_of_a_tag_rings_and_begins_a_lap() {
    let state = queue_of(1..=2);
    let db = Database::open_in_memory().unwrap();
    known_to_tags(&db, 1);
    let source = source(&state, &db).await;
    let mut bell = source.subscribe();
    let lap = source.changed_since(0, only_field(JobField::Tags), 9);
    assert_tags(&lap.jobs[0], &[]);

    state.publish_jobs(vec![info(1), info(2), info(3)]);
    advance(LAP_EVERY).await;
    assert!(rang(&mut bell).await);
    let lap = source.changed_since(lap.revision, only_field(JobField::Tags), 9);
    assert_eq!(ids(&lap.jobs), [1, 2, 3]);

    let tagger = db.clone();
    tokio::task::spawn_blocking(move || tagger.add_job_tags(&[JobId(1)], ["kept"]))
        .await
        .unwrap()
        .unwrap();
    advance(LAP_EVERY).await;
    assert!(rang(&mut bell).await);
    let lap = source.changed_since(lap.revision, only_field(JobField::Tags), 9);
    assert_tags(&lap.jobs[0], &["kept"]);
    assert_tags(&lap.jobs[1], &[]);
}

#[tokio::test(start_paused = true)]
async fn changes_within_the_time_of_a_lap_ring_once_when_it_ends() {
    let state = queue_of(1..=2);
    let db = Database::open_in_memory().unwrap();
    let source = source(&state, &db).await;
    let mut bell = source.subscribe();
    let first = source.changed_since(0, FactMask::EMPTY, 9);

    // No ring and no lap while it lasts, whatever moves.
    for id in [3, 4] {
        state.publish_jobs((1..=id).map(info).collect());
        assert!(!rang(&mut bell).await);
        let early = source.changed_since(first.revision, FactMask::EMPTY, 9);
        assert_eq!(early.revision, first.revision);
        assert!(early.jobs.is_empty() && early.removed.is_empty() && !early.more);
    }
    advance(LAP_EVERY - MOMENT).await;
    assert!(!rang(&mut bell).await);
    advance(MOMENT).await;
    assert!(rang(&mut bell).await);
    let second = source.changed_since(first.revision, FactMask::EMPTY, 9);
    assert_eq!(ids(&second.jobs), [1, 2, 3, 4]);

    // Nothing moved since: no ring and no lap, however long.
    advance(3 * LAP_EVERY).await;
    assert!(!rang(&mut bell).await);
    let none = source.changed_since(second.revision, FactMask::EMPTY, 9);
    assert_eq!(none.revision, second.revision);
    assert!(none.jobs.is_empty() && !none.more);

    // Past the time, a change rings at once.
    state.publish_jobs(vec![info(1)]);
    assert!(rang(&mut bell).await);
    let third = source.changed_since(second.revision, FactMask::EMPTY, 9);
    assert_eq!(gone(&third), [2, 3, 4]);
}

// A ring heard in the middle of a lap is not the last word on what moved
// during it.
#[tokio::test(start_paused = true)]
async fn a_change_during_a_long_lap_rings_after_it() {
    let state = queue_of(1..=2);
    let db = Database::open_in_memory().unwrap();
    let source = source(&state, &db).await;
    let mut bell = source.subscribe();
    let first = source.changed_since(0, FactMask::EMPTY, 1);
    state.publish_jobs(vec![info(1), info(2), info(3)]);
    advance(LAP_EVERY).await;
    assert!(rang(&mut bell).await);
    let rest = source.changed_since(first.revision, FactMask::EMPTY, 1);
    assert_eq!((ids(&rest.jobs), rest.more), (vec![2], false));
    advance(LAP_EVERY).await;
    assert!(rang(&mut bell).await);
    let next = source.changed_since(rest.revision, FactMask::EMPTY, 9);
    assert_eq!(ids(&next.jobs), [1, 2, 3]);
}

// A lap begun late keeps the next from beginning, and ringing, too soon.
#[tokio::test(start_paused = true)]
async fn the_time_runs_from_the_start_of_the_lap() {
    let state = queue_of([1]);
    let db = Database::open_in_memory().unwrap();
    let source = source(&state, &db).await;
    let mut bell = source.subscribe();
    advance(LAP_EVERY / 2).await;
    let first = source.changed_since(0, FactMask::EMPTY, 9);
    state.publish_jobs(vec![info(1), info(2)]);
    advance(LAP_EVERY - MOMENT).await;
    assert!(!rang(&mut bell).await);
    advance(MOMENT).await;
    assert!(rang(&mut bell).await);
    let next = source.changed_since(first.revision, FactMask::EMPTY, 9);
    assert_eq!(ids(&next.jobs), [1, 2]);
}

#[track_caller]
fn assert_tags(job: &JobFacts, tags: &[&str]) {
    let mut expected = JobFacts::new(job.id);
    let tags = tags.iter().map(|tag| Arc::from(*tag)).collect();
    expected.field(JobField::Tags, Scalar::TextList(tags));
    assert_eq!(format!("{job:?}"), format!("{expected:?}"));
}

fn restored(id: u64, outline_pending: bool, on_disk: bool) -> RestoreJobRequest {
    let row = RecoveredJob {
        job_id: JobId(id),
        nzb_hash: [0; 32],
        nzb_path: "restored.nzb".into(),
        output_dir: Location::local("restored"),
        detected_archives: Default::default(),
        file_identities: Default::default(),
        complete_files: Default::default(),
        status: StoredStatus::Known(ActiveStatus::Queued),
        download_state: StoredState::Unset,
        post_state: StoredState::Unset,
        run_state: StoredState::Unset,
        error: None,
        failure_cause: None,
        created_at: 0,
        queued_repair_at_epoch_ms: None,
        queued_extract_at_epoch_ms: None,
        paused_resume_status: None,
        paused_resume_download_state: StoredState::Unset,
        paused_resume_post_state: StoredState::Unset,
        category: None,
        metadata: Vec::new(),
        queue_position: None,
        password_override: None,
    };
    RestoreJobRequest {
        job_id: JobId(id),
        job_hash: [0; 32],
        spec: JobSpec {
            name: "restored".to_owned(),
            password: None,
            category: None,
            metadata: Default::default(),
            files: Vec::new(),
            total_bytes: 500,
        },
        detected_archives: Default::default(),
        file_identities: Default::default(),
        status: JobStatus::Queued,
        download_state: None,
        post_state: None,
        run_state: None,
        queued_repair_at_epoch_ms: None,
        queued_extract_at_epoch_ms: None,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        working_dir: Location::local("restored"),
        restart: Some(RestartRead {
            runtime: StoredRuntimeValues::of(&row),
            summaries: Default::default(),
            created_at_epoch_ms: 0.0,
            outline_pending,
            on_disk,
        }),
    }
}

// A job a restart found, waiting to be installed, does not say what it holds.
#[tokio::test]
async fn figures_a_row_does_not_state_are_unknown() {
    let state = queue_of([]);
    let (events, _) = tokio::sync::broadcast::channel(16);
    let scheduler = SchedulerHandle::new(events, state.clone());
    for request in [
        restored(1, true, true),
        restored(2, false, true),
        restored(3, false, false),
    ] {
        scheduler.restore_job(request).await.unwrap();
    }
    let db = Database::open_in_memory().unwrap();
    let source = source(&state, &db).await;
    let read = |id: u64, name: JobFact| {
        let mut jobs = source.facts_of(&[rule_id(JobId(id))], only(name));
        jobs.remove(0)
    };
    let none = || Observation::Known(Scalar::Uint(0));
    for (name, stated) in [
        (JobFact::DownloadedBytes, none()),
        (JobFact::HaveBytes, none()),
        (JobFact::RemainingBytes, none()),
        (JobFact::FailedBytes, none()),
        (JobFact::Health, Observation::Known(Scalar::Uint(1000))),
        (JobFact::CompletedFiles, none()),
    ] {
        assert_fact(&read(1, name), name, NOT_READ);
        assert_fact(&read(2, name), name, NOT_READ);
        // It never started, so it holds nothing.
        assert_fact(&read(3, name), name, stated);
    }
    for name in [
        JobFact::WantedBytes,
        JobFact::TotalFiles,
        JobFact::RemainingParFiles,
    ] {
        assert_fact(&read(1, name), name, NOT_READ);
        assert_fact(&read(2, name), name, none());
        assert_fact(&read(3, name), name, none());
    }
}
