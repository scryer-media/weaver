// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The events a graph job's run says, which the history timeline builds its
// stages from: each posted file that lands, and each stage the job enters
// and leaves.

use sevenz_turbo::encoder_options::Lzma2Options;

use super::harness::{ARTICLE, JOB, Outcome, Post, Scenario, par2_set, par3_set, payload, run};
use super::rar::posts;
use crate::pipeline::tests::direct_store::single_member_store_set;
use weaver_server_base::events::model::PipelineEvent;
use weaver_server_pipeline::jobs::model::JobStatus;
use weaver_server_pipeline::pipeline::tests::engines::restart_fixtures::run_restarted_after_repairing;

// The run's stage events as words a row can compare.
fn stages(outcome: &Outcome) -> Vec<String> {
    outcome
        .events
        .iter()
        .filter_map(|event| match event {
            PipelineEvent::JobVerificationStarted { job_id } if *job_id == JOB => {
                Some("JobVerificationStarted".to_string())
            }
            PipelineEvent::JobVerificationComplete { job_id, passed } if *job_id == JOB => {
                Some(format!("JobVerificationComplete {passed}"))
            }
            PipelineEvent::RepairStarted { job_id } if *job_id == JOB => {
                Some("RepairStarted".to_string())
            }
            PipelineEvent::RepairComplete { job_id, .. } if *job_id == JOB => {
                Some("RepairComplete".to_string())
            }
            PipelineEvent::RepairFailed { job_id, .. } if *job_id == JOB => {
                Some("RepairFailed".to_string())
            }
            PipelineEvent::ExtractionReady { job_id } if *job_id == JOB => {
                Some("ExtractionReady".to_string())
            }
            PipelineEvent::ExtractionComplete { job_id } if *job_id == JOB => {
                Some("ExtractionComplete".to_string())
            }
            _ => None,
        })
        .collect()
}

// The verify, repair and extract lanes the run left held.
fn lanes(outcome: &Outcome) -> (usize, usize, usize) {
    (
        outcome.metrics.verify_active,
        outcome.metrics.repair_active,
        outcome.metrics.extract_active,
    )
}

// The files the run said landed, by name, in the order they landed.
fn landed(outcome: &Outcome) -> Vec<(String, u64)> {
    outcome
        .events
        .iter()
        .filter_map(|event| match event {
            PipelineEvent::FileComplete {
                file_id,
                filename,
                total_bytes,
            } if file_id.job_id == JOB => Some((filename.clone(), *total_bytes)),
            _ => None,
        })
        .collect()
}

// A two-volume store set beside a PAR2 set, one article of its first volume
// damaged: every posted file lands once, at its posted size. The member
// streams out of the store volumes as they arrive, so no extraction stage
// is said; the repair of the damaged slice follows, and is said complete as
// it comes back. Work is still lent out after that return, so the job
// verifies once before it ends.
#[tokio::test]
async fn a_repaired_store_set_says_each_file_and_each_stage() {
    let body = payload(7 * ARTICLE + 13, 91);
    let volumes = single_member_store_set("ember.bin", &body, 2);
    let described: Vec<(&str, &[u8])> = volumes
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let mut all = posts(volumes.clone());
    all.extend(par2_set("ember", &described, 2));
    let scenario = Scenario::new(all).damaged(0, 2);
    let mut expected: Vec<(String, u64)> = scenario
        .posts
        .iter()
        .map(|post| (post.name.clone(), post.bytes.len() as u64))
        .collect();
    let graph = run(&scenario).await;
    assert!(graph.completed(), "{:?}", graph.failure);
    let mut files = landed(&graph);
    files.sort();
    expected.sort();
    assert_eq!(files, expected, "each posted file lands once");
    assert_eq!(
        lanes(&graph),
        (0, 0, 0),
        "the job leaves no verify, repair or extract lane held"
    );
    assert_eq!(
        stages(&graph),
        [
            "RepairStarted",
            "RepairComplete",
            "JobVerificationStarted",
            "JobVerificationComplete true"
        ]
    );
}

// A coded 7z the engine reads after it lands: the job enters extraction and
// leaves it as it ends.
#[tokio::test]
async fn a_coded_7z_says_its_extraction() {
    let archive = super::sevenz::container(Lzma2Options::from_level(1).into(), None);
    let scenario = Scenario::new(vec![Post::plain("lantern.7z", archive)]);
    let graph = run(&scenario).await;
    assert!(graph.completed(), "{:?}", graph.failure);
    assert_eq!(
        landed(&graph),
        [(
            "lantern.7z".to_string(),
            scenario.posts[0].bytes.len() as u64
        )]
    );
    assert_eq!(stages(&graph), ["ExtractionReady", "ExtractionComplete"]);
    let articles = scenario.posts[0].bytes.len().div_ceil(ARTICLE) as u64;
    assert_eq!(
        graph.metrics.bytes_committed,
        scenario.posts[0].bytes.len() as u64
    );
    assert_eq!(graph.metrics.segments_committed, articles);
    assert_eq!(lanes(&graph), (0, 0, 0));
}

// One plain file damaged in two slices beside one PAR2 set of a single
// recovery block: the set cannot rebuild it, the job does not end
// complete, and it says the repair failed.
#[tokio::test]
async fn a_repair_the_job_fails_on_says_it_failed() {
    let body = payload(6 * ARTICLE + 11, 74);
    let files: [(&str, &[u8]); 1] = [("ember.bin", &body)];
    let mut all = vec![Post::plain("ember.bin", body.clone())];
    all.extend(par2_set("ember", &files, 1));
    let scenario = Scenario::new(all).damaged(0, 1).damaged(0, 4);
    let graph = run(&scenario).await;
    assert!(!graph.completed(), "{:?}", graph.status);
    let said = stages(&graph);
    assert_eq!(
        said.iter().filter(|stage| *stage == "RepairFailed").count(),
        1,
        "{said:?}"
    );
    // The failure is said as the job ends and carries when its repair
    // stopped running, for the timeline to record it there.
    assert!(graph.events.iter().any(|event| matches!(
        event,
        PipelineEvent::RepairFailed {
            job_id,
            ended_at_ms: Some(_),
            ..
        } if *job_id == JOB
    )));
}

// The repair failures and the job's end a restarted run said, in order.
fn failures_and_end(events: &[PipelineEvent]) -> Vec<&'static str> {
    events
        .iter()
        .filter_map(|event| match event {
            PipelineEvent::RepairStarted { job_id } if *job_id == JOB => Some("RepairStarted"),
            PipelineEvent::RepairFailed { job_id, .. } if *job_id == JOB => Some("RepairFailed"),
            PipelineEvent::JobFailed { job_id, .. } if *job_id == JOB => Some("JobFailed"),
            PipelineEvent::JobCompleted { job_id } if *job_id == JOB => Some("JobCompleted"),
            _ => None,
        })
        .collect()
}

// A coded 7z with one damaged article beside a PAR2 set that repairs it, and
// a plain file damaged in two slices beside a PAR2 set of one block, which
// cannot. The job repairs the 7z, then extracts it, and the pipeline goes
// down while it extracts: past its repair, before its end. The restored job
// never reports Repairing again, and still ends saying the repair failed,
// once.
#[tokio::test]
async fn a_job_restarted_after_its_repair_still_says_the_repair_failed_once() {
    let archive = super::sevenz::container(Lzma2Options::from_level(1).into(), None);
    let body = payload(6 * ARTICLE + 11, 74);
    let mut all = vec![Post::plain("lantern.7z", archive.clone())];
    all.extend(par2_set(
        "lantern",
        &[("lantern.7z", archive.as_slice())],
        2,
    ));
    let ember = all.len() as u32;
    all.push(Post::plain("ember.bin", body.clone()));
    all.extend(par2_set("ember", &[("ember.bin", body.as_slice())], 1));
    let scenario = Scenario::new(all)
        .damaged(0, 0)
        .damaged(ember, 1)
        .damaged(ember, 4);
    // Unrestarted, the job repairs, extracts, and ends saying the failure.
    let whole = run(&scenario).await;
    assert_eq!(
        stages(&whole),
        [
            "RepairStarted",
            "ExtractionReady",
            "ExtractionComplete",
            "RepairFailed"
        ]
    );
    let restarted = run_restarted_after_repairing(&scenario).await;
    assert_eq!(restarted.status, whole.status);
    assert_eq!(restarted.status, Some(JobStatus::Partial));
    let said = failures_and_end(&restarted.events);
    assert_eq!(
        said.iter()
            .filter(|stage| **stage == "RepairFailed")
            .count(),
        1,
        "{said:?}"
    );
}

// One plain file damaged in two slices beside a PAR2 set of one recovery
// block and a PAR3 set of eight. The PAR2 set rules first that it cannot
// rebuild the damage and the job leaves repair with the PAR3 set still to
// repair; the PAR3 set then rebuilds the file and the job ends Complete. A
// ruling that a later repair made good is no failure of the job: no repair
// is said to have failed.
#[tokio::test]
async fn a_short_set_outdone_by_a_later_repair_says_no_repair_failure() {
    let body = payload(6 * ARTICLE + 11, 74);
    let files: [(&str, &[u8]); 1] = [("ember.bin", &body)];
    let mut all = vec![Post::plain("ember.bin", body.clone())];
    all.extend(par2_set("ember", &files, 1));
    all.extend(par3_set("ember.c", &files, 8));
    let scenario = Scenario::new(all).damaged(0, 1).damaged(0, 4);
    let graph = run(&scenario).await;
    assert_eq!(
        graph.status,
        Some(JobStatus::Complete),
        "{:?}",
        graph.failure
    );
    assert_eq!(
        stages(&graph),
        [
            "RepairStarted",
            "RepairStarted",
            "RepairComplete",
            "JobVerificationStarted",
            "JobVerificationComplete true"
        ]
    );
}

// Two plain files, one of which every server failed an article of: only the
// file whose every article arrived is said to land. The one that lost an
// article is closed short and never raises a file downloaded.
#[tokio::test]
async fn a_file_that_lost_an_article_is_not_said_to_land() {
    let whole = payload(3 * ARTICLE + 5, 17);
    let short = payload(3 * ARTICLE + 9, 29);
    let scenario = Scenario::new(vec![
        Post::plain("whole.bin", whole.clone()),
        Post::plain("short.bin", short),
    ])
    .lost(1, 1);
    let graph = run(&scenario).await;
    assert_eq!(
        landed(&graph),
        [("whole.bin".to_string(), whole.len() as u64)],
        "only the file whose every article arrived lands"
    );
}
