// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A final move that fails: the job ends in part when a file someone can use
// is in its folder, and fails when none is.

use std::path::{Path, PathBuf};

use weaver_server_base::events::model::PipelineEvent;
use weaver_server_base::jobs::job_failure::JobFailureCode;
use weaver_server_composition::{JobHistoryRow, JobId, JobInfo, JobStatus};
use weaver_server_disk::store::Location;
use weaver_server_pipeline::Pipeline;
use weaver_server_pipeline::history::queries::HistoryQueries;
use weaver_server_pipeline::jobs::model::HistoryStatus;
use weaver_server_pipeline::jobs::working_dir::{sanitize_dirname, stamp_working_dir};
use weaver_server_pipeline::pipeline::tests::{
    control_fixture::CompletedMove,
    delivery_fixture::*,
    engines::harness::{Post, payload, spec},
    history_fixture::{database, finished_jobs},
    insert_active_job, new_direct_pipeline, retire_pipeline_database,
    terminal_fixture::settle_moves,
};

// A job of `names`, one article a file and every article in hand, up to its
// final move, whose done message is unhandled.
async fn moved(
    pipeline: &mut Pipeline,
    intermediate_dir: &Path,
    job_id: JobId,
    job_name: &str,
    names: &[&str],
) -> (PathBuf, CompletedMove) {
    let posts: Vec<Post> = names
        .iter()
        .zip(1u8..)
        .map(|(name, seed)| Post::plain(name, body(seed)))
        .collect();
    let working_dir = insert_active_job(pipeline, job_id, spec(job_name, &posts, 1 << 20)).await;
    stamp_working_dir(
        &Location::local(intermediate_dir),
        &Location::local(&working_dir),
        job_id,
    )
    .await
    .unwrap();
    let works = drain_delivery_work(pipeline, job_id);
    assert_eq!(works.len(), posts.len());
    deliver_posts(pipeline, job_id, &works, &posts).await;
    until_the_move(pipeline, job_id, working_dir).await
}

fn body(seed: u8) -> Vec<u8> {
    payload(4096, seed)
}

async fn ended(pipeline: &mut Pipeline, job_id: JobId) -> (JobInfo, JobHistoryRow) {
    let job = finished_jobs(pipeline)
        .await
        .into_iter()
        .find(|job| job.job_id == job_id)
        .expect("the job ends");
    database(pipeline).flush_write_queue().await.unwrap();
    let row = database(pipeline)
        .get_job_history(job_id.0)
        .unwrap()
        .expect("the job has its history row");
    (job, row)
}

// What a job that ended in part says: the move's cause, the folder that has
// what was delivered, and where the rest stays.
fn assert_in_part(job: &JobInfo, row: &JobHistoryRow, destination: &Path, left_in: &Path) {
    assert_eq!(job.status, JobStatus::Partial);
    assert_eq!(job.failure_cause, Some(JobFailureCode::MoveFailed));
    assert_eq!(row.status, HistoryStatus::Partial);
    assert_eq!(row.failure_code(), Some(JobFailureCode::MoveFailed));
    assert_eq!(
        row.output_dir.as_deref(),
        Some(destination.to_string_lossy().as_ref())
    );
    let said = row.error_message.as_deref().unwrap();
    assert!(said.contains(&*left_in.to_string_lossy()), "{said}");
    assert_eq!(job.error.as_deref(), Some(said));
}

// One file could not be read as it was copied, after another reached the
// job's folder: the job ends in part, for the failed move, with the file
// that did not move left where it was.
#[tokio::test]
async fn a_move_that_fails_beside_a_delivered_file_ends_the_job_in_part() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate_dir, complete_dir) = new_direct_pipeline(&temp).await;
    let job_id = JobId(10401);
    let job_name = "Slate Harbour Part Way";
    let destination = complete_dir.join(sanitize_dirname(job_name));
    let mut events = heard_events(&pipeline);
    working_files_unreadable(&pipeline, &intermediate_dir, &["shore.mkv"]);
    let (working_dir, done) = moved(
        &mut pipeline,
        &intermediate_dir,
        job_id,
        job_name,
        &["harbor.mkv", "shore.mkv"],
    )
    .await;
    assert!(!done.succeeded());
    done.deliver(&mut pipeline).await;

    let (job, row) = ended(&mut pipeline, job_id).await;
    assert_in_part(&job, &row, &destination, &working_dir);
    assert_eq!(
        std::fs::read(destination.join("harbor.mkv")).unwrap(),
        body(1)
    );
    assert!(!destination.join("shore.mkv").exists());
    assert_eq!(
        std::fs::read(working_dir.join("shore.mkv")).unwrap(),
        body(2)
    );

    let mut told = Vec::new();
    let mut failed = false;
    while let Ok(event) = events.try_recv() {
        match event {
            PipelineEvent::MoveToCompleteFailed {
                job_id: heard,
                failure,
            } if heard == job_id => told.push(failure),
            PipelineEvent::JobFailed { job_id: heard, .. } => failed |= heard == job_id,
            _ => {}
        }
    }
    assert_eq!(told.len(), 1, "the failed move is told once");
    assert_eq!(told[0].code(), JobFailureCode::MoveFailed);
    assert_eq!(Some(told[0].to_string()), row.error_message);
    assert!(!failed, "a job that delivered in part did not fail");
}

// The job's folder could not be listed, so nothing was moved: the job fails.
#[tokio::test]
async fn a_move_that_delivers_nothing_fails_the_job() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate_dir, complete_dir) = new_direct_pipeline(&temp).await;
    let job_id = JobId(10402);
    let job_name = "Slate Harbour Unlisted";
    working_dir_listing_fails(&pipeline, &intermediate_dir, 1, 5);
    let (working_dir, done) = moved(
        &mut pipeline,
        &intermediate_dir,
        job_id,
        job_name,
        &["harbor.mkv", "shore.mkv"],
    )
    .await;
    assert!(!done.succeeded());
    done.deliver(&mut pipeline).await;

    let (job, row) = ended(&mut pipeline, job_id).await;
    assert!(matches!(job.status, JobStatus::Failed { .. }));
    assert_eq!(row.failure_code(), Some(JobFailureCode::MoveFailed));
    assert_eq!(std::fs::read_dir(&complete_dir).unwrap().count(), 0);
    assert!(working_dir.join("harbor.mkv").exists());
    assert!(working_dir.join("shore.mkv").exists());
}

// What reached the job's folder is a recovery file and one that says nothing
// of what it is: nothing there is usable, so the job fails.
#[tokio::test]
async fn a_move_that_delivers_nothing_usable_fails_the_job() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate_dir, complete_dir) = new_direct_pipeline(&temp).await;
    let job_id = JobId(10403);
    let job_name = "Slate Harbour Recovery";
    let destination = complete_dir.join(sanitize_dirname(job_name));
    let recovery = "harbor.vol00+01.par2";
    let intermediate = Location::local(&intermediate_dir);
    before_first_move(&pipeline, move |job_id| {
        let working_dir =
            weaver_server_pipeline::jobs::working_dir::find_job_working_dir(&intermediate, job_id)
                .unwrap()
                .unwrap()
                .into_local()
                .unwrap();
        std::fs::write(working_dir.join(recovery), b"recovery").unwrap();
        unreadable_once(&[working_dir.join("harbor.mkv")]);
    });
    let (working_dir, done) = moved(
        &mut pipeline,
        &intermediate_dir,
        job_id,
        job_name,
        &["harbor.mkv", "harbor.bin"],
    )
    .await;
    assert!(!done.succeeded());
    done.deliver(&mut pipeline).await;

    assert!(destination.join(recovery).exists());
    assert!(destination.join("harbor.bin").exists());
    let (job, row) = ended(&mut pipeline, job_id).await;
    assert!(matches!(job.status, JobStatus::Failed { .. }));
    assert_eq!(row.failure_code(), Some(JobFailureCode::MoveFailed));
    assert!(working_dir.join("harbor.mkv").exists());
}

// A move that a restart goes on with and that fails again: the graph that
// ruled the job is gone, and what its folder holds still ends it in part.
#[tokio::test]
async fn a_resumed_move_that_fails_beside_a_delivered_file_ends_the_job_in_part() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate_dir, complete_dir) = new_direct_pipeline(&temp).await;
    let job_id = JobId(10404);
    let job_name = "Slate Harbour Resumed";
    let destination = complete_dir.join(sanitize_dirname(job_name));
    working_files_unreadable(&pipeline, &intermediate_dir, &["shore.mkv"]);
    let (working_dir, done) = moved(
        &mut pipeline,
        &intermediate_dir,
        job_id,
        job_name,
        &["harbor.mkv", "shore.mkv"],
    )
    .await;
    assert!(!done.succeeded());
    // The restart comes before the failure is heard, and the file cannot be
    // read after it either.
    working_files_unreadable(&pipeline, &intermediate_dir, &["shore.mkv"]);
    retire_pipeline_database(pipeline).await;

    let mut restored = restart_and_restore(&temp, &intermediate_dir, job_id).await;
    settle_moves(&mut restored).await;
    let (job, row) = ended(&mut restored, job_id).await;
    assert_in_part(&job, &row, &destination, &working_dir);
    assert!(destination.join("harbor.mkv").exists());
    assert!(working_dir.join("shore.mkv").exists());
}
