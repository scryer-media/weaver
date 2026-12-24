// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use weaver_rules::job::{Job, Unmeasured};
use weaver_rules::{Family, Field, Observation, Scalar};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::control::{Hold, HoldOrigin, HoldOwner, JobInfo};
use weaver_server_jobs::jobs::model::{JobStatus, RunState};
use weaver_server_jobs::jobs::phase_progress::{JobPhase, JobPhaseProgress};
use weaver_server_posting::LiveProgress;
use weaver_server_posting_store::{UploadCounters, UploadKind, UploadOutline, UploadStatus};
use weaver_server_rules::FactMask;
use weaver_server_torrents::torrents::service::TorrentView;
use weaver_server_torrents::torrents::{
    TorrentSource, TorrentState, TorrentVersion, TrackerStatus,
};

use super::{NOT_READ, info, queue_of, rig};
use crate::facts::{
    MAX_TEXT_BYTES, MAX_TRACKER_HOSTS, QUEUE, QueueJob, Run, TORRENT, Table, Texts, UPLOAD,
    UploadJob, UploadRow, cut, pauser, queue_state, source, torrent_state, tracker_hosts,
    tracker_status, upload_state, version,
};

const HOUR_MS: i64 = 3_600_000;

fn choices(list: &'static [Field], name: &str) -> &'static [&'static str] {
    list.iter()
        .find(|field| field.name == name)
        .unwrap()
        .choices
}

// Whether `value` is one the catalog says `field` may hold.
fn fits(field: &Field, value: &Scalar) -> bool {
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
    for (field, (name, read)) in Job::FIELDS.iter().zip(&table.fields) {
        assert_eq!(field.name, *name);
        let value = read(job, HOUR_MS);
        assert!(fits(field, &value), "{name}: {value:?}");
    }
    for (fact, (name, read)) in Job::FACTS.iter().zip(&table.facts) {
        assert_eq!(fact.name, *name);
        match read(job, HOUR_MS) {
            Observation::Known(value) => assert!(fits(fact, &value), "{name}: {value:?}"),
            Observation::Absent | Observation::Unknown(_) => {}
        }
    }
}

fn field<J>(table: &Table<J>, job: &J, name: &str) -> Scalar {
    let (_, read) = table.fields.iter().find(|entry| entry.0 == name).unwrap();
    read(job, 10 * HOUR_MS)
}

fn fact<J>(table: &Table<J>, job: &J, name: &str) -> Observation<Scalar, Unmeasured> {
    let (_, read) = table.facts.iter().find(|entry| entry.0 == name).unwrap();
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
fn every_state_is_one_the_catalog_names() {
    let states = choices(Job::FIELDS, "state");
    for state in [
        TorrentState::Queued,
        TorrentState::CheckingResumeData,
        TorrentState::FetchingMetadata,
        TorrentState::CheckingFiles,
        TorrentState::Downloading,
        TorrentState::Stalled,
        TorrentState::Seeding,
        TorrentState::Paused,
        TorrentState::Stopped,
        TorrentState::Moving,
        TorrentState::NeedsCertificate,
        TorrentState::FilesMissing,
    ] {
        assert!(states.contains(&torrent_state(state)), "{state:?}");
    }
    let failed = JobStatus::Failed {
        error: "a reason".to_owned(),
    };
    for status in [
        JobStatus::AwaitingQueueScripts,
        JobStatus::Queued,
        JobStatus::Downloading,
        JobStatus::Checking,
        JobStatus::Verifying,
        JobStatus::QueuedRepair,
        JobStatus::Repairing,
        JobStatus::QueuedExtract,
        JobStatus::Extracting,
        JobStatus::Moving,
        JobStatus::QueuedPostProcessing,
        JobStatus::PostProcessing,
        JobStatus::Sending,
        JobStatus::Complete,
        JobStatus::Partial,
        failed,
        JobStatus::Paused,
        JobStatus::FetchingMetadata,
        JobStatus::CheckingFiles,
        JobStatus::Seeding,
        JobStatus::Stalled,
    ] {
        assert!(states.contains(&queue_state(&status)), "{status:?}");
    }
    for (status, state) in [
        (UploadStatus::Queued, "queued"),
        (UploadStatus::Preparing, "preparing"),
        (UploadStatus::Posting, "posting"),
        (UploadStatus::Checking, "checking"),
        (UploadStatus::Paused, "paused"),
        (UploadStatus::Held, "held"),
        (UploadStatus::Posted, "posted"),
        (UploadStatus::Failed, "failed"),
        (UploadStatus::Cancelled, "cancelled"),
        (UploadStatus::Created, "created"),
    ] {
        assert_eq!(upload_state(status), state);
    }
    for status in UploadStatus::ALL {
        assert!(states.contains(&upload_state(status)), "{status:?}");
    }
    // What an operator has to act on has a name of its own.
    assert_eq!(queue_state(&JobStatus::Partial), "partial");
    let certificate = torrent_state(TorrentState::NeedsCertificate);
    assert_eq!(certificate, "needs_certificate");
    let missing = torrent_state(TorrentState::FilesMissing);
    assert_eq!(missing, "files_missing");
}

#[test]
fn every_origin_source_version_and_tracker_state_is_one_the_catalog_names() {
    for origin in [
        HoldOrigin::Manual,
        HoldOrigin::Scheduled,
        HoldOrigin::SpeedTest,
        HoldOrigin::Wifi,
    ] {
        assert!(choices(Job::FACTS, "paused_by").contains(&pauser(origin)));
    }
    for from in [TorrentSource::Magnet, TorrentSource::Metainfo] {
        assert!(choices(Job::FACTS, "source").contains(&source(from)));
    }
    for held in [
        TorrentVersion::V1,
        TorrentVersion::V2,
        TorrentVersion::Hybrid,
    ] {
        assert!(choices(Job::FACTS, "version").contains(&version(held)));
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
    let named = choices(Job::FACTS, "tracker_statuses");
    assert_eq!(statuses.map(tracker_status), named);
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
    let name = field(&TORRENT, &*row, "name");
    assert_eq!(name, Scalar::Text(cut(&view.name).into()));
    let percent = field(&TORRENT, &*row, "progress_percent");
    assert_eq!(percent, Scalar::Uint(99));
    assert_eq!(field(&TORRENT, &*row, "age_hours"), Scalar::Uint(10));
    for (name, value) in [
        ("remaining_bytes", uint(600)),
        ("seeding_hours", uint(1)),
        ("idle_hours", uint(2)),
        ("completed_hours", uint(1)),
        ("swarm_seeds", uint(0)),
        // No tracker has said, which is not that there are none.
        (
            "swarm_leechers",
            Observation::Unknown(Unmeasured::NoTrackerAnswer),
        ),
        ("eta_seconds", uint(5)),
        ("upload_limit", uint(6)),
        ("download_limit", Observation::Absent),
        ("queue_position", uint(3)),
        ("paused_by", text("speed_test")),
        ("comment", text("a comment")),
        ("version", text("v1")),
        ("source", text("metainfo")),
        ("disk_free_bytes", NOT_READ),
        ("health", Observation::Absent),
    ] {
        assert_eq!(fact(&TORRENT, &*row, name), value, "{name}");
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
        "version",
        "wanted_bytes",
        "remaining_bytes",
        "comment",
        "created_by",
    ] {
        assert_eq!(fact(&TORRENT, &*row, name), NOT_READ, "{name}");
    }
}

#[test]
fn a_queue_jobs_row_gives_every_entry() {
    let job = queue_job(info(1));
    assert_in_catalog(&QUEUE, &job);
    assert_eq!(field(&QUEUE, &job, "name"), Scalar::Text("job 1".into()));
    assert_eq!(field(&QUEUE, &job, "category"), Scalar::Text("tv".into()));
    assert_eq!(field(&QUEUE, &job, "progress_percent"), Scalar::Uint(25));
    assert_eq!(field(&QUEUE, &job, "age_hours"), Scalar::Uint(10));
    for (name, value) in [
        ("downloaded_bytes", uint(250)),
        ("have_bytes", uint(200)),
        ("wanted_bytes", uint(800)),
        ("remaining_bytes", uint(600)),
        ("health", uint(990)),
        ("failed_bytes", uint(7)),
        ("total_files", uint(4)),
        ("completed_files", uint(1)),
        ("remaining_par_files", uint(2)),
        ("has_password", Observation::Known(Scalar::Bool(true))),
        ("storage_dir", text("/data/job")),
        ("paused_by", Observation::Absent),
        ("ratio", Observation::Absent),
        ("completed_hours", Observation::Absent),
        ("idle_hours", NOT_READ),
        ("disk_free_bytes", NOT_READ),
    ] {
        assert_eq!(fact(&QUEUE, &job, name), value, "{name}");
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
    assert_eq!(fact(&QUEUE, &idle, "download_bps"), uint(0));
    assert_eq!(fact(&QUEUE, &idle, "eta_seconds"), Observation::Absent);
    let started = job(vec![phase(None, None)]);
    assert_eq!(fact(&QUEUE, &started, "download_bps"), NOT_READ);
    assert_eq!(fact(&QUEUE, &started, "eta_seconds"), NOT_READ);
    let running = job(vec![phase(Some(40), Some(1500))]);
    assert_eq!(fact(&QUEUE, &running, "download_bps"), uint(40));
    assert_eq!(fact(&QUEUE, &running, "eta_seconds"), uint(2));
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
        fact(&QUEUE, &job, "paused_by")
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
const OF_UPLOADS: [&str; 7] = [
    "total_articles",
    "posted_articles",
    "accepted_articles",
    "failed_tries",
    "reposts",
    "profile",
    "error_code",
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
            "{name}"
        );
        assert_eq!(fact(&QUEUE, &queued, name), Observation::Absent, "{name}");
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
        ("kind", Scalar::Text("usenet_upload".into())),
        ("name", Scalar::Text("an upload".into())),
        ("category", Scalar::Text("".into())),
        ("tags", Scalar::TextList([Arc::from("seen")].into())),
        ("state", Scalar::Text("posting".into())),
        ("private", Scalar::Bool(false)),
        ("size_bytes", Scalar::Uint(1000)),
        ("progress_percent", Scalar::Uint(25)),
        ("age_hours", Scalar::Uint(7)),
    ] {
        assert_eq!(field(&UPLOAD, &job, name), value, "{name}");
    }
    let known = [
        ("active_hours", uint(2)),
        ("has_password", Observation::Known(Scalar::Bool(true))),
        ("storage_dir", text("/data/files")),
        ("total_articles", uint(200)),
        ("posted_articles", uint(50)),
        ("accepted_articles", uint(60)),
        ("failed_tries", uint(4)),
        ("reposts", uint(3)),
        ("profile", text("small")),
        ("error_code", text("a_code")),
    ];
    for described in Job::FACTS {
        let name = described.name;
        let value = known.iter().find(|known| known.0 == name);
        let value = value.map_or(Observation::Absent, |known| known.1.clone());
        assert_eq!(fact(&UPLOAD, &job, name), value, "{name}");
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
        field(&UPLOAD, &job, "state"),
        Scalar::Text("checking".into())
    );
    // Not whole until the last one is posted.
    assert_eq!(field(&UPLOAD, &job, "progress_percent"), Scalar::Uint(99));
    for (name, value) in [
        ("posted_articles", 199),
        ("accepted_articles", 200),
        ("failed_tries", 5),
        ("reposts", 6),
        ("active_hours", 3),
    ] {
        assert_eq!(fact(&UPLOAD, &job, name), uint(value), "{name}");
    }
}

#[test]
fn a_torrent_being_made_gives_every_entry() {
    let mut job = upload(UploadKind::Torrent, UploadStatus::Preparing);
    assert_in_catalog(&UPLOAD, &job);
    let kind = field(&UPLOAD, &job, "kind");
    assert_eq!(kind, Scalar::Text("torrent_upload".into()));
    assert_eq!(field(&UPLOAD, &job, "private"), Scalar::Bool(true));
    // Pieces are not articles.
    for name in &OF_UPLOADS[..5] {
        assert_eq!(fact(&UPLOAD, &job, name), Observation::Absent, "{name}");
    }
    let progress = |job: &UploadJob| field(&UPLOAD, job, "progress_percent");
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
        assert_eq!(fact(&UPLOAD, &job, "completed_hours"), completed);
        assert_eq!(
            field(&UPLOAD, &job, "progress_percent"),
            Scalar::Uint(progress),
            "{status:?}"
        );
    }
}
