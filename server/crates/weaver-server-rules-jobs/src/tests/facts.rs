// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use weaver_rules::job::{Job, JobFact, JobField, JobState, Unmeasured};
use weaver_rules::{Family, FieldSpec, Observation, Scalar};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::control::{Hold, HoldOrigin, HoldOwner, JobInfo};
use weaver_server_jobs::jobs::model::{JobStatus, RunState};
use weaver_server_jobs::jobs::phase_progress::{JobPhase, JobPhaseProgress};
use weaver_server_posting::LiveProgress;
use weaver_server_posting_store::{UploadCounters, UploadKind, UploadOutline, UploadStatus};
use weaver_server_rules::FactMask;
use weaver_server_torrents::torrents::model::{
    CrossSeed, CrossSeedOrigin, CrossSeedSourceKind, LinkedFiles,
};
use weaver_server_torrents::torrents::service::TorrentView;
use weaver_server_torrents::torrents::{
    TorrentSource, TorrentState, TorrentVersion, TrackerStatus,
};

use super::{NOT_READ, info, queue_of, rig};
use crate::facts::{
    MAX_TEXT_BYTES, MAX_TRACKER_HOSTS, QUEUE, QueueJob, Run, TORRENT, Table, Texts, UPLOAD,
    UploadJob, UploadRow, cross_seed_origin, cross_seed_source, cut, pauser, queue_state, source,
    torrent_state, tracker_hosts, tracker_status, upload_state, version,
};

const HOUR_MS: i64 = 3_600_000;

fn choices(fact: JobFact) -> &'static [&'static str] {
    Job::FACTS
        .iter()
        .find(|spec| spec.field == fact)
        .unwrap()
        .choices
}

// Whether `value` is one the catalog says `field` may hold.
fn fits<N>(field: &FieldSpec<N>, value: &Scalar) -> bool {
    let chosen = |text: &Arc<str>| field.choices.is_empty() || field.choices.contains(&&**text);
    value.kind() == field.kind
        && match value {
            Scalar::Text(text) => chosen(text),
            Scalar::TextList(list) => list.iter().all(chosen),
            Scalar::Bool(_) | Scalar::Int(_) | Scalar::Uint(_) | Scalar::Float(_) => true,
        }
}

// Every entry of the catalog, in its order, holds what the catalog says.
fn assert_in_catalog<J>(table: &Table<J>, job: &J) {
    for (spec, (field, read)) in Job::FIELDS.iter().zip(&table.fields) {
        assert_eq!(spec.field, *field);
        let value = read(job, HOUR_MS);
        assert!(fits(spec, &value), "{field:?}: {value:?}");
    }
    for (spec, (fact, read)) in Job::FACTS.iter().zip(&table.facts) {
        assert_eq!(spec.field, *fact);
        match read(job, HOUR_MS) {
            Observation::Known(value) => assert!(fits(spec, &value), "{fact:?}: {value:?}"),
            Observation::Absent | Observation::Unknown(_) => {}
        }
    }
}

fn field<J>(table: &Table<J>, job: &J, field: JobField) -> Scalar {
    let (_, read) = table.fields.iter().find(|entry| entry.0 == field).unwrap();
    read(job, 10 * HOUR_MS)
}

fn fact<J>(table: &Table<J>, job: &J, fact: JobFact) -> Observation<Scalar, Unmeasured> {
    let (_, read) = table.facts.iter().find(|entry| entry.0 == fact).unwrap();
    read(job, 10 * HOUR_MS)
}

fn uint(value: u64) -> Observation<Scalar, Unmeasured> {
    Observation::Known(Scalar::Uint(value))
}

fn text(value: &str) -> Observation<Scalar, Unmeasured> {
    Observation::Known(Scalar::Text(value.into()))
}

fn queue_job(job: JobInfo) -> QueueJob {
    let id = job.job_id;
    let state = queue_of([]);
    state.publish_jobs(vec![job]);
    state.read_queue(|queue| {
        let row = queue.row(id).unwrap();
        QueueJob::of(row, &queue.globals, Texts::of(FactMask::ALL))
    })
}

#[test]
fn every_upload_status_has_a_state_of_its_own() {
    for (status, state) in [
        (UploadStatus::Queued, JobState::Queued),
        (UploadStatus::Preparing, JobState::Preparing),
        (UploadStatus::Posting, JobState::Posting),
        (UploadStatus::Checking, JobState::Checking),
        (UploadStatus::Paused, JobState::Paused),
        (UploadStatus::Held, JobState::Held),
        (UploadStatus::Posted, JobState::Posted),
        (UploadStatus::Failed, JobState::Failed),
        (UploadStatus::Cancelled, JobState::Cancelled),
        (UploadStatus::Created, JobState::Created),
    ] {
        assert_eq!(upload_state(status), state);
    }
}

#[test]
fn what_an_operator_has_to_act_on_has_a_state_of_its_own() {
    assert_eq!(queue_state(&JobStatus::Partial), JobState::Partial);
    let certificate = torrent_state(TorrentState::NeedsCertificate);
    assert_eq!(certificate, JobState::NeedsCertificate);
    let missing = torrent_state(TorrentState::FilesMissing);
    assert_eq!(missing, JobState::FilesMissing);
}

#[test]
fn every_origin_source_version_and_tracker_state_is_one_the_catalog_names() {
    for origin in [
        HoldOrigin::Manual,
        HoldOrigin::Scheduled,
        HoldOrigin::SpeedTest,
        HoldOrigin::Wifi,
    ] {
        assert!(choices(JobFact::PausedBy).contains(&pauser(origin).as_str()));
    }
    for from in [TorrentSource::Magnet, TorrentSource::Metainfo] {
        assert!(choices(JobFact::Source).contains(&source(from).as_str()));
    }
    for kind in CrossSeedSourceKind::ALL {
        assert!(choices(JobFact::CrossSeedSource).contains(&cross_seed_source(kind).as_str()));
    }
    for origin in CrossSeedOrigin::ALL {
        assert!(choices(JobFact::CrossSeedOrigin).contains(&cross_seed_origin(origin).as_str()));
    }
    for held in [
        TorrentVersion::V1,
        TorrentVersion::V2,
        TorrentVersion::Hybrid,
    ] {
        assert!(choices(JobFact::Version).contains(&version(held).as_str()));
    }
    let statuses = [
        TrackerStatus::NotContacted,
        TrackerStatus::Working,
        TrackerStatus::NotWorking,
        TrackerStatus::TrackerError,
        TrackerStatus::Unreachable,
        TrackerStatus::Disabled,
        TrackerStatus::Unsupported,
    ];
    let named = choices(JobFact::TrackerStatuses);
    assert_eq!(
        statuses.map(|status| tracker_status(status).as_str()),
        named
    );
}

#[test]
fn a_text_is_cut_at_the_end_of_a_character() {
    let short = "a".repeat(MAX_TEXT_BYTES);
    assert_eq!(cut(&short), short);
    // The last two-byte character would straddle the end.
    let long = format!("a{}", "\u{e9}".repeat(MAX_TEXT_BYTES));
    assert_eq!(cut(&long).len(), MAX_TEXT_BYTES - 1);
    assert!(long.starts_with(cut(&long)));
}

#[tokio::test]
async fn a_torrents_row_gives_every_entry() {
    let rig = rig().await;
    let id = rig.add("a torrent").await;
    let row = rig.torrents.snapshot().row(id).unwrap();
    assert_in_catalog(&TORRENT, &*row);

    // One with every value a row may lack.
    let view = TorrentView {
        name: "\u{e9}".repeat(MAX_TEXT_BYTES),
        progress: 0.999,
        total_bytes: 1000,
        wanted_bytes: 900,
        wanted_have_bytes: 300,
        added_at_ms: 0,
        seeding_seconds: 7199,
        last_activity_ms: Some(8 * HOUR_MS),
        completed_at_ms: Some(9 * HOUR_MS),
        swarm_seeds: Some(0),
        eta_seconds: Some(5),
        upload_limit: Some(6),
        queue_position: Some(3),
        paused_by: Some(HoldOrigin::SpeedTest),
        comment: Some("a comment".to_owned()),
        ..row.view.clone()
    };
    let snapshot = rig.torrents.snapshot();
    snapshot.put_one(id, Some(&view), snapshot.stamp());
    let row = snapshot.row(id).unwrap();
    assert_in_catalog(&TORRENT, &*row);
    let name = field(&TORRENT, &*row, JobField::Name);
    assert_eq!(name, Scalar::Text(cut(&view.name).into()));
    let percent = field(&TORRENT, &*row, JobField::ProgressPercent);
    assert_eq!(percent, Scalar::Uint(99));
    assert_eq!(field(&TORRENT, &*row, JobField::AgeHours), Scalar::Uint(10));
    for (name, value) in [
        (JobFact::RemainingBytes, uint(600)),
        (JobFact::SeedingHours, uint(1)),
        (JobFact::IdleHours, uint(2)),
        (JobFact::CompletedHours, uint(1)),
        (JobFact::SwarmSeeds, uint(0)),
        // No tracker has said, which is not that there are none.
        (
            JobFact::SwarmLeechers,
            Observation::Unknown(Unmeasured::NoTrackerAnswer),
        ),
        (JobFact::EtaSeconds, uint(5)),
        (JobFact::UploadLimit, uint(6)),
        (JobFact::DownloadLimit, Observation::Absent),
        (JobFact::QueuePosition, uint(3)),
        (JobFact::PausedBy, text("speed_test")),
        (JobFact::Comment, text("a comment")),
        (JobFact::Version, text("v1")),
        (JobFact::Source, text("metainfo")),
        (JobFact::DiskFreeBytes, NOT_READ),
        (JobFact::Health, Observation::Absent),
    ] {
        assert_eq!(fact(&TORRENT, &*row, name), value, "{name:?}");
    }

    // Before its metainfo is in hand.
    let view = TorrentView {
        version: None,
        comment: None,
        created_by: None,
        ..view
    };
    snapshot.put_one(id, Some(&view), snapshot.stamp());
    let row = snapshot.row(id).unwrap();
    assert_in_catalog(&TORRENT, &*row);
    for name in [
        JobFact::Version,
        JobFact::WantedBytes,
        JobFact::RemainingBytes,
        JobFact::Comment,
        JobFact::CreatedBy,
    ] {
        assert_eq!(fact(&TORRENT, &*row, name), NOT_READ, "{name:?}");
    }
}

// What a torrent was made from, who asked for it and whether it has all its
// files from there are read of one made from another job's files alone.
#[tokio::test]
async fn a_cross_seeds_row_says_what_it_was_made_from() {
    let rig = rig().await;
    let id = rig.add("a torrent").await;
    let snapshot = rig.torrents.snapshot();
    let row = snapshot.row(id).unwrap();
    for name in [
        JobFact::CrossSeedSource,
        JobFact::CrossSeedOrigin,
        JobFact::CrossSeedPartial,
    ] {
        assert_eq!(fact(&TORRENT, &*row, name), Observation::Absent, "{name:?}");
    }
    let flag = |value| Observation::Known(Scalar::Bool(value));
    assert_eq!(fact(&TORRENT, &*row, JobFact::CrossSeed), flag(false));

    let made = CrossSeed {
        source_kind: Some(CrossSeedSourceKind::Usenet),
        source: None,
        usenet_source: Some(JobId(7)),
        link: None,
        origin: Some(CrossSeedOrigin::Search),
        origin_id: Some(1),
        linked_files: Some(LinkedFiles::of(2, [0])),
    };
    let view = TorrentView {
        cross_seed: Some(made.clone()),
        ..row.view.clone()
    };
    snapshot.put_one(id, Some(&view), snapshot.stamp());
    let row = snapshot.row(id).unwrap();
    assert_in_catalog(&TORRENT, &*row);
    for (name, value) in [
        (JobFact::CrossSeed, flag(true)),
        (JobFact::CrossSeedSource, text("usenet")),
        (JobFact::CrossSeedOrigin, text("search")),
        (JobFact::CrossSeedPartial, flag(true)),
    ] {
        assert_eq!(fact(&TORRENT, &*row, name), value, "{name:?}");
    }

    // One whose source and asker are not known, with every file.
    let view = TorrentView {
        cross_seed: Some(CrossSeed {
            source_kind: None,
            origin: None,
            linked_files: None,
            ..made
        }),
        ..view
    };
    snapshot.put_one(id, Some(&view), snapshot.stamp());
    let row = snapshot.row(id).unwrap();
    for (name, value) in [
        (JobFact::CrossSeed, flag(true)),
        (JobFact::CrossSeedSource, Observation::Absent),
        (JobFact::CrossSeedOrigin, Observation::Absent),
        (JobFact::CrossSeedPartial, flag(false)),
    ] {
        assert_eq!(fact(&TORRENT, &*row, name), value, "{name:?}");
    }
}

#[test]
fn a_queue_jobs_row_gives_every_entry() {
    let job = queue_job(info(1));
    assert_in_catalog(&QUEUE, &job);
    assert_eq!(
        field(&QUEUE, &job, JobField::Name),
        Scalar::Text("job 1".into())
    );
    assert_eq!(
        field(&QUEUE, &job, JobField::Category),
        Scalar::Text("tv".into())
    );
    assert_eq!(
        field(&QUEUE, &job, JobField::ProgressPercent),
        Scalar::Uint(25)
    );
    assert_eq!(field(&QUEUE, &job, JobField::AgeHours), Scalar::Uint(10));
    for (name, value) in [
        (JobFact::DownloadedBytes, uint(250)),
        (JobFact::HaveBytes, uint(200)),
        (JobFact::WantedBytes, uint(800)),
        (JobFact::RemainingBytes, uint(600)),
        (JobFact::Health, uint(990)),
        (JobFact::FailedBytes, uint(7)),
        (JobFact::TotalFiles, uint(4)),
        (JobFact::CompletedFiles, uint(1)),
        (JobFact::RemainingParFiles, uint(2)),
        (JobFact::HasPassword, Observation::Known(Scalar::Bool(true))),
        (JobFact::StorageDir, text("/data/job")),
        (JobFact::PausedBy, Observation::Absent),
        (JobFact::Ratio, Observation::Absent),
        (JobFact::CompletedHours, Observation::Absent),
        (JobFact::IdleHours, NOT_READ),
        (JobFact::DiskFreeBytes, NOT_READ),
    ] {
        assert_eq!(fact(&QUEUE, &job, name), value, "{name:?}");
    }
}

#[test]
fn a_download_has_a_rate_once_it_is_measured() {
    let phase = |rate_bps, estimated_remaining_ms| JobPhaseProgress {
        phase: JobPhase::Downloading,
        completed_bytes: 250,
        total_bytes: 1000,
        progress_percent: 25.0,
        rate_bps,
        estimated_remaining_ms,
        started_at_epoch_ms: 0.0,
        updated_at_epoch_ms: 0.0,
    };
    let job = |phase_progress| {
        let mut job = info(1);
        job.phase_progress = phase_progress;
        queue_job(job)
    };
    let idle = job(Vec::new());
    assert_eq!(fact(&QUEUE, &idle, JobFact::DownloadBps), uint(0));
    assert_eq!(
        fact(&QUEUE, &idle, JobFact::EtaSeconds),
        Observation::Absent
    );
    let started = job(vec![phase(None, None)]);
    assert_eq!(fact(&QUEUE, &started, JobFact::DownloadBps), NOT_READ);
    assert_eq!(fact(&QUEUE, &started, JobFact::EtaSeconds), NOT_READ);
    let running = job(vec![phase(Some(40), Some(1500))]);
    assert_eq!(fact(&QUEUE, &running, JobFact::DownloadBps), uint(40));
    assert_eq!(fact(&QUEUE, &running, JobFact::EtaSeconds), uint(2));
}

#[test]
fn a_hold_is_named_and_a_pause_of_the_jobs_own_is_not() {
    let state = queue_of([1]);
    let mut paused = info(2);
    paused.status = JobStatus::Paused;
    paused.run_state = RunState::Paused;
    state.publish_jobs(vec![info(1), paused]);
    let paused_by = |id: u64| {
        let job = state.read_queue(|queue| {
            let row = queue.row(JobId(id)).unwrap();
            QueueJob::of(row, &queue.globals, Texts::of(FactMask::EMPTY))
        });
        fact(&QUEUE, &job, JobFact::PausedBy)
    };
    assert_eq!(paused_by(1), Observation::Absent);
    assert_eq!(paused_by(2), Observation::Absent);
    state.hold(Hold::manual(HoldOwner::All));
    assert_eq!(paused_by(1), text("manual"));
}

#[test]
fn a_torrents_first_hosts_are_read() {
    let hosts: Vec<Box<str>> = (0..MAX_TRACKER_HOSTS + 1)
        .map(|host| format!("{host}.test").into())
        .collect();
    let Scalar::TextList(read) = tracker_hosts(&hosts) else {
        panic!("not a list");
    };
    assert_eq!(read.len(), 64);
    assert_eq!(&*read[0], "0.test");
    assert_eq!(&*read[63], "63.test");
}

// The facts of an upload alone.
const OF_UPLOADS: [JobFact; 7] = [
    JobFact::TotalArticles,
    JobFact::PostedArticles,
    JobFact::AcceptedArticles,
    JobFact::FailedTries,
    JobFact::Reposts,
    JobFact::Profile,
    JobFact::ErrorCode,
];

#[tokio::test]
async fn no_other_job_has_the_facts_of_an_upload() {
    let rig = rig().await;
    let id = rig.add("a torrent").await;
    rig.torrents.publish().await;
    let snapshot = rig.torrents.snapshot();
    let torrent = snapshot.row(id).unwrap();
    let queued = queue_job(info(1));
    for name in OF_UPLOADS {
        assert_eq!(
            fact(&TORRENT, &torrent, name),
            Observation::Absent,
            "{name:?}"
        );
        assert_eq!(fact(&QUEUE, &queued, name), Observation::Absent, "{name:?}");
    }
}

fn upload(kind: UploadKind, status: UploadStatus) -> UploadJob {
    UploadJob {
        row: Arc::new(UploadRow {
            outline: UploadOutline {
                id: 1,
                kind,
                name: "an upload".to_owned(),
                status,
                created_at: 3 * HOUR_MS,
                settled_at: Some(8 * HOUR_MS),
                profile_name: Some("small".to_owned()),
                base_dir: "/data/files".to_owned(),
                total_bytes: 1000,
                total_articles: 200,
                counters: UploadCounters {
                    posted_articles: 50,
                    accepted_articles: 60,
                    failed_tries: 4,
                    reposts: 3,
                    elapsed_ms: 2 * HOUR_MS as u64,
                },
                error_code: Some(weaver_server_posting_store::UploadErrorCode::from_stored(
                    "a_code".to_owned(),
                )),
                has_password: true,
                private: kind == UploadKind::Torrent,
                total_pieces: (kind == UploadKind::Torrent).then_some(200),
            },
            tags: vec!["seen".to_owned()],
        }),
        run: None,
    }
}

#[test]
fn a_posts_row_gives_every_entry() {
    let mut job = upload(UploadKind::Usenet, UploadStatus::Posting);
    assert_in_catalog(&UPLOAD, &job);
    for (name, value) in [
        (JobField::Kind, Scalar::Text("usenet_upload".into())),
        (JobField::Name, Scalar::Text("an upload".into())),
        (JobField::Category, Scalar::Text("".into())),
        (JobField::Tags, Scalar::TextList([Arc::from("seen")].into())),
        (JobField::State, Scalar::Text("posting".into())),
        (JobField::Private, Scalar::Bool(false)),
        (JobField::SizeBytes, Scalar::Uint(1000)),
        (JobField::ProgressPercent, Scalar::Uint(25)),
        (JobField::AgeHours, Scalar::Uint(7)),
    ] {
        assert_eq!(field(&UPLOAD, &job, name), value, "{name:?}");
    }
    let known = [
        (JobFact::ActiveHours, uint(2)),
        (JobFact::HasPassword, Observation::Known(Scalar::Bool(true))),
        (JobFact::StorageDir, text("/data/files")),
        (JobFact::TotalArticles, uint(200)),
        (JobFact::PostedArticles, uint(50)),
        (JobFact::AcceptedArticles, uint(60)),
        (JobFact::FailedTries, uint(4)),
        (JobFact::Reposts, uint(3)),
        (JobFact::Profile, text("small")),
        (JobFact::ErrorCode, text("a_code")),
    ];
    for described in Job::FACTS {
        let name = described.field;
        let value = known.iter().find(|known| known.0 == name);
        let value = value.map_or(Observation::Absent, |known| known.1.clone());
        assert_eq!(fact(&UPLOAD, &job, name), value, "{name:?}");
    }

    // The run under way says more than the row.
    job.run = Some(Run::Posting(LiveProgress {
        phase: UploadStatus::Checking,
        hold: None,
        posted_articles: 199,
        sent_articles: 200,
        checked_articles: 0,
        bytes: 0,
        failed_tries: 5,
        reposts: 6,
        elapsed_ms: 3 * HOUR_MS as u64,
    }));
    assert_eq!(
        field(&UPLOAD, &job, JobField::State),
        Scalar::Text("checking".into())
    );
    // Not whole until the last one is posted.
    assert_eq!(
        field(&UPLOAD, &job, JobField::ProgressPercent),
        Scalar::Uint(99)
    );
    for (name, value) in [
        (JobFact::PostedArticles, 199),
        (JobFact::AcceptedArticles, 200),
        (JobFact::FailedTries, 5),
        (JobFact::Reposts, 6),
        (JobFact::ActiveHours, 3),
    ] {
        assert_eq!(fact(&UPLOAD, &job, name), uint(value), "{name:?}");
    }
}

#[test]
fn a_torrent_being_made_gives_every_entry() {
    let mut job = upload(UploadKind::Torrent, UploadStatus::Preparing);
    assert_in_catalog(&UPLOAD, &job);
    let kind = field(&UPLOAD, &job, JobField::Kind);
    assert_eq!(kind, Scalar::Text("torrent_upload".into()));
    assert_eq!(field(&UPLOAD, &job, JobField::Private), Scalar::Bool(true));
    // Pieces are not articles.
    for name in &OF_UPLOADS[..5] {
        assert_eq!(fact(&UPLOAD, &job, *name), Observation::Absent, "{name:?}");
    }
    let progress = |job: &UploadJob| field(&UPLOAD, job, JobField::ProgressPercent);
    assert_eq!(progress(&job), Scalar::Uint(0));
    job.run = Some(Run::Hashing(150));
    assert_eq!(progress(&job), Scalar::Uint(75));
}

#[test]
fn an_upload_is_completed_once_it_made_all_it_was_to() {
    use UploadKind::{Torrent, Usenet};
    for (kind, status, progress) in [
        (Usenet, UploadStatus::Posted, 100),
        (Torrent, UploadStatus::Created, 100),
        (Usenet, UploadStatus::Failed, 25),
        (Torrent, UploadStatus::Cancelled, 0),
    ] {
        let job = upload(kind, status);
        let whole = progress == 100;
        let completed = if whole { uint(2) } else { Observation::Absent };
        assert_eq!(fact(&UPLOAD, &job, JobFact::CompletedHours), completed);
        assert_eq!(
            field(&UPLOAD, &job, JobField::ProgressPercent),
            Scalar::Uint(progress),
            "{status:?}"
        );
    }
}
