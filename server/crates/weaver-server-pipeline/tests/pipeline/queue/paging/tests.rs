// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::handle::CancellationOrigin;
use crate::jobs::model::{FieldUpdate, PostState};
use crate::jobs::phase_progress::JobPhase;
use crate::jobs::{JobUpdate, epoch_ms_now};

fn job(id: u64, status: JobStatus, download: DownloadState, post: PostState) -> JobInfo {
    let mut job = state_only(&JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        job_id: JobId(id),
        protocol: Default::default(),
        job_hash: None,
        name: String::new(),
        status,
        download_state: download,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state: post,
        run_state: RunState::Active,
        progress: 0.25,
        total_bytes: 1000,
        downloaded_bytes: 250,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        phase_progress: Vec::new(),
        failed_bytes: 0,
        health: 1000,
        critical_health: None,
        feed_stop: None,
        terminal_discards: Vec::new(),
        total_files: 3,
        completed_files: 1,
        file_remaining_bytes: Vec::new(),
        file_parked_bytes: Vec::new(),
        remaining_bytes: 0,
        wanted_bytes: 0,
        remaining_par_files: 0,
        password: None,
        category: None,
        metadata: Default::default(),
        output_dir: None,
        server_attribution: Vec::new(),
        failure_cause: None,
        error: None,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 1.0,
    });
    job.name = format!("Release.{id}.1080p");
    job.category = Some("tv".into());
    job.metadata = vec![("weaver.priority".into(), "HIGH".into())].into();
    job.file_remaining_bytes = vec![10, 20, 30];
    job
}

// Every row shape `info` treats differently, under every global hold.
fn rows() -> Vec<JobRow> {
    let mut rows = Vec::new();
    let shapes = [
        (JobStatus::Queued, DownloadState::Queued, PostState::Idle),
        (
            JobStatus::Downloading,
            DownloadState::Downloading,
            PostState::Idle,
        ),
        (
            JobStatus::Downloading,
            DownloadState::Queued,
            PostState::Idle,
        ),
        (JobStatus::Paused, DownloadState::Queued, PostState::Idle),
        (
            JobStatus::Extracting,
            DownloadState::Complete,
            PostState::Extracting,
        ),
        (
            JobStatus::AwaitingQueueScripts,
            DownloadState::Queued,
            PostState::Idle,
        ),
    ];
    let mut id = 0;
    for (status, download, post) in shapes {
        for variant in 0..8u8 {
            id += 1;
            let mut row = JobRow::new(job(id, status.clone(), download, post));
            row.report.download_active = variant & 1 != 0;
            row.report.download_work_pending = variant & 2 != 0;
            if variant & 4 != 0 {
                row.report.propagation_until_epoch_ms = Some(epoch_ms_now() + 3_600_000.0);
                row.report.job.download_wait_reason =
                    Some(crate::jobs::wait_reason::WaitCode::NzbSlot.into());
            }
            match variant % 3 {
                0 => {}
                1 => {
                    row.intents.paused = Some(true);
                    row.intents.seq = 1;
                    row.intents.pause_seq = 1;
                }
                _ => {
                    row.intents.paused = Some(false);
                    row.intents.seq = 2;
                    row.intents.pause_seq = 2;
                    row.report.seen_intent_seq = 1;
                }
            }
            if variant == 5 {
                row.counters
                    .last_byte_at_ms
                    .store(10, std::sync::atomic::Ordering::Relaxed);
            }
            if variant == 6 {
                row.sampled_phases = vec![JobPhaseProgress {
                    phase: JobPhase::Downloading,
                    completed_bytes: 1,
                    total_bytes: 2,
                    progress_percent: 50.0,
                    rate_bps: Some(7),
                    estimated_remaining_ms: None,
                    started_at_epoch_ms: 0.0,
                    updated_at_epoch_ms: 0.0,
                }];
            }
            if variant == 7 {
                row.intents.cancelled = Some(CancellationOrigin::User);
                row.intents.update = Some(JobUpdate {
                    category: FieldUpdate::Set("movies".into()),
                    name: Some("Renamed".into()),
                    ..JobUpdate::default()
                });
            }
            rows.push(row);
        }
    }
    rows
}

fn held(hold: crate::jobs::Hold) -> crate::jobs::HoldSet {
    let mut holds = crate::jobs::HoldSet::default();
    holds.hold(hold);
    holds
}

#[test]
fn a_view_reads_every_state_field_as_info_does() {
    let holds = [
        Globals::default(),
        Globals {
            holds: held(crate::jobs::Hold::manual(crate::jobs::HoldOwner::All)),
            ..Globals::default()
        },
        Globals {
            holds: held(crate::jobs::Hold {
                origin: crate::jobs::HoldOrigin::SpeedTest,
                scope: crate::jobs::HoldScope::Everything,
                owner: crate::jobs::HoldOwner::All,
            }),
            ..Globals::default()
        },
    ];
    let queue = super::super::Queue::new(Vec::new());
    let rows = rows();
    let sampled: Vec<JobId> = rows
        .iter()
        .filter(|row| !row.sampled_phases.is_empty())
        .map(|row| row.id)
        .collect();
    queue.write(|inner| {
        for row in rows {
            inner.push_job(row);
        }
        super::super::Change::changed(())
    });
    // A phase the pipeline samples replaces the stored phase progress.
    for id in sampled {
        queue.begin_phase(id, JobPhase::Downloading, Arc::default(), 0.0);
    }
    for globals in &holds {
        queue.read(|inner| {
            for row in &inner.jobs {
                let info = row.info(globals);
                let view = row.view(globals);
                let id = row.id;
                assert_eq!(view.status(), &info.status, "{id:?}");
                assert_eq!(view.run_state(), info.run_state, "{id:?}");
                assert_eq!(view.download_state(), info.download_state, "{id:?}");
                assert_eq!(
                    view.download_wait_reason(),
                    info.download_wait_reason.as_ref(),
                    "{id:?}"
                );
                assert_eq!(
                    view.download_retry_at_epoch_ms(),
                    info.download_retry_at_epoch_ms,
                    "{id:?}"
                );
                assert_eq!(view.phase_progress(), info.phase_progress.as_slice());
                let (seen, owned) = (view.job(), &info);
                assert_eq!(seen.name, owned.name);
                assert_eq!(seen.category, owned.category);
                assert_eq!(seen.metadata, owned.metadata);
                assert_eq!(seen.post_state, owned.post_state);
                assert_eq!(seen.total_bytes, owned.total_bytes);
            }
        });
    }
}

#[test]
fn a_row_is_found_through_the_position_index() {
    let queue = super::super::Queue::new(
        (1..=5)
            .map(|id| {
                job(
                    id,
                    JobStatus::Queued,
                    DownloadState::Queued,
                    PostState::Idle,
                )
            })
            .collect(),
    );
    queue.read(|inner| {
        assert_eq!(inner.row(JobId(4)).map(|row| row.id), Some(JobId(4)));
        assert!(inner.row(JobId(9)).is_none());
    });
}
