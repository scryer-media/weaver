// SPDX-License-Identifier: GPL-3.0-or-later

use std::sync::atomic::Ordering;

use weaver_server_core::pipeline::queue::{Change, Queue};
use weaver_server_core::{DownloadState, JobStatus, PostState, RunState};

use super::super::nzbget::ended_queue_jobs;
use super::sample_job;

const DOWNLOAD: [DownloadState; 5] = [
    DownloadState::Queued,
    DownloadState::Downloading,
    DownloadState::Checking,
    DownloadState::Complete,
    DownloadState::Failed,
];

const POST: [PostState; 15] = [
    PostState::AwaitingQueueScripts,
    PostState::Idle,
    PostState::QueuedRepair,
    PostState::Repairing,
    PostState::QueuedExtract,
    PostState::Extracting,
    PostState::WaitingForVolumes,
    PostState::AwaitingRepair,
    PostState::Verifying,
    PostState::Finalizing,
    PostState::Sending,
    PostState::QueuedPostProcessing,
    PostState::PostProcessing,
    PostState::Completed,
    PostState::Failed,
];

fn statuses() -> Vec<JobStatus> {
    vec![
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
        JobStatus::Sending,
        JobStatus::QueuedPostProcessing,
        JobStatus::PostProcessing,
        JobStatus::Complete,
        JobStatus::Partial,
        JobStatus::Failed {
            error: weaver_server_core::jobs::job_failure::JobFailure::unclassified("lost"),
        },
        JobStatus::Paused,
        JobStatus::FetchingMetadata,
        JobStatus::CheckingFiles,
        JobStatus::Seeding,
        JobStatus::Stalled,
    ]
}

#[derive(Clone, Copy)]
enum Pause {
    None,
    Reported,
    Intent,
    ResumeIntent,
}

const PAUSES: [Pause; 4] = [
    Pause::None,
    Pause::Reported,
    Pause::Intent,
    Pause::ResumeIntent,
];

// A queue with one row for every download state, post state, status, pause,
// finalizing flag and whether a byte came after the last report.
fn every_row() -> Queue {
    let mut rows = Vec::new();
    let mut extra = Vec::new();
    let mut id = 0;
    for download in DOWNLOAD {
        for post in POST {
            for status in statuses() {
                for pause in PAUSES {
                    for finalizing in [false, true] {
                        for newer_byte in [false, true] {
                            id += 1;
                            let mut job = sample_job(id, "row", status.clone());
                            job.download_state = download;
                            job.post_state = post;
                            job.finalizing_download = finalizing;
                            if matches!(pause, Pause::Reported) {
                                job.run_state = RunState::Paused;
                            }
                            rows.push(job);
                            extra.push((id, pause, newer_byte));
                        }
                    }
                }
            }
        }
    }
    let queue = Queue::new(Vec::new());
    queue.write(|inner| {
        for job in rows {
            inner.push_job(weaver_server_core::pipeline::queue::JobRow::new(job));
        }
        for (id, pause, newer_byte) in extra {
            let mut row = inner
                .job_mut(weaver_server_core::jobs::ids::JobId(id))
                .unwrap();
            match pause {
                Pause::Intent => {
                    row.intents.paused = Some(true);
                    row.intents.pause_seq = row.report.seen_intent_seq + 1;
                }
                Pause::ResumeIntent => {
                    row.intents.paused = Some(false);
                    row.intents.pause_seq = row.report.seen_intent_seq + 1;
                }
                Pause::None | Pause::Reported => {}
            }
            if newer_byte {
                row.counters
                    .last_byte_at_ms
                    .store(row.report.observed_byte_at_ms + 1, Ordering::Relaxed);
            }
        }
        Change::changed(())
    });
    queue
}

// Over every combination, the poll reads the rows the queue keeps as
// possibly ended and answers with those that read as completed or failed,
// in queue order. The counts are the ones the walk of the whole queue gave
// over the same rows. Among them are the rows whose download is complete,
// post-processing idle or waiting for volumes and status ended, unpaused,
// not finalizing and with no newer byte: twelve rows only the status names
// as ended.
#[test]
fn the_ended_rows_answer_over_every_combination() {
    let queue = every_row();
    queue.read(|inner| {
        assert_eq!(inner.ended_rows().count(), 7344);
        let read = ended_queue_jobs(inner);
        assert_eq!(read.len(), 3272);
        assert!(
            read.windows(2)
                .all(|pair| pair[0].job_id.0 < pair[1].job_id.0)
        );
        let by_status_alone = read
            .iter()
            .filter(|job| {
                job.download_state == DownloadState::Complete
                    && matches!(
                        job.post_state,
                        PostState::Idle | PostState::WaitingForVolumes
                    )
            })
            .count();
        assert_eq!(by_status_alone, 12);
    });
}

// A row that changes through the queue's write step enters and leaves the
// kept ids, and a row that leaves the queue leaves them.
#[test]
fn the_kept_ended_rows_follow_each_write() {
    let id = weaver_server_core::jobs::ids::JobId(1);
    let queue = Queue::new(vec![sample_job(1, "row", JobStatus::Downloading)]);
    let kept = |queue: &Queue| queue.read(|inner| inner.ended_rows().count());
    assert_eq!(kept(&queue), 0);
    queue.write(|inner| {
        let mut row = inner.job_mut(id).unwrap();
        row.report.job.download_state = DownloadState::Complete;
        row.report.job.post_state = PostState::Completed;
        row.report.job.status = JobStatus::Complete;
        Change::changed(())
    });
    assert_eq!(kept(&queue), 1);
    queue.write(|inner| {
        inner.job_mut(id).unwrap().report.job.download_state = DownloadState::Queued;
        Change::changed(())
    });
    assert_eq!(kept(&queue), 0);
    queue.write(|inner| {
        inner.job_mut(id).unwrap().report.job.post_state = PostState::Failed;
        Change::changed(())
    });
    assert_eq!(kept(&queue), 1);
    queue.write(|inner| {
        inner.remove_job(id);
        Change::changed(())
    });
    assert_eq!(kept(&queue), 0);
}
